"""Step 8 of the personal database proof: a record and its file, written on several devices at once.

A record has three parts that a write can set on its own: the fields, the file and the inline
file. A write that names no file keeps the file of the record. The newest write to each part
wins, on every device, whichever device syncs first:

- the fields are those of the write with the newest edit time;
- the file is the one of the newest write that set or cleared a file, or of the newest delete;
- a create or a replace that names no file does not change the file.

The cases, each with the relay stopped while the devices write:

a. A sets a file, B sets another file later, A edits the text last. Every device holds A's text
   and B's file, with A syncing first and with B syncing first.
b. A file arrives at a device that holds a later text edit it has not sent yet. A sets a file, B
   sets another file later, C edits the text after both. C syncs, then A. A edits the text again
   and stops before it sends. B syncs, then A. Every device holds A's last text and B's file.
c. Two devices create the same record, the earlier one with a file. Every device holds the text of
   the later create and the file of the earlier one, with either device syncing first.
d. A deletes a record that has a file, and B edits its text later. Every device holds B's text and
   no file: the delete is the newest write to the file.
e. A sets a new file, B clears the file (`"file": null`) later, and A edits the text last. Every
   device holds A's text and no file, with A syncing first and with B syncing first.
"""
import hashlib
import os
from pathlib import Path
import time

from personal_proof_nodes import FIELDS, wait
from personal_proof_steps import sync_in_order
from record_runs import definition, held, require, system_seed
import v1_records as v1

ZETA, THETA, IOTA, KAPPA, LAMBDA = "proofmarkerzeta", "proofmarkertheta", "proofmarkeriota", "proofmarkerkappa", "proofmarkerlambda"
MU, NU, XI, PI, RHO = "proofmarkermu", "proofmarkernu", "proofmarkerxi", "proofmarkerpi", "proofmarkerrho"
# Long enough for a turn that would change a settled record to run.
SETTLE_SECONDS, _KEEP = 8, object()


def zeta_create(key, text, file=None):
    return v1.create_item(ZETA, {"hash": key}, {"id": key, "note": text}, file=file)


def zeta_replace(key, text, file=_KEEP):
    """A replace that names no file keeps the file of the record; `file=None` clears it."""
    item = {"schema": ZETA, "op": "replace", "key": {"hash": key}, "record": {"id": key, "note": text}}
    if file is not _KEEP:
        item["file"] = file
    return item


def zeta_delete(key):
    return {"schema": ZETA, "op": "delete", "key": {"hash": key}}


def zeta_view(device, key, directory):
    """(text, SHA-256 of the file or None) of one record, or None when the device holds no record."""
    item = v1.point(ZETA, {"hash": key}, file=True)
    item["file_dir"] = str(directory)
    rows = v1.read_items(device.node, [item])[0]["records"]
    if not rows:
        return None
    text = held(rows[0]["record"]).get("note")
    info = rows[0].get("file")
    if not info or not info.get("path"):
        return (text, None)
    return (text, hashlib.sha256(Path(info["path"]).read_bytes()).hexdigest())


def zeta_seen(device, key, directory):
    """The view, or the error text while the device does not hold the schema or the file yet."""
    try:
        return zeta_view(device, key, directory)
    except RuntimeError as error:
        return f"unreadable: {error}"


def schema_row(device, name):
    """Full schema catalog entry (including `fields` and `field_keys`), or None while absent."""
    listed = v1.reply_body(device.node.call("/api/schemas?include_full=true&include_definition_ids=true"))["schemas"]
    return next((row for row in listed if row.get("name") == name), None)


class Merge:
    """The devices, their read folders and the two files of the step."""

    def __init__(self, relay, devices, out):
        self.relay, self.devices = relay, devices
        self.folders = {}
        for device in devices:
            self.folders[device.name] = device.out / "merge-dir"
            self.folders[device.name].mkdir(mode=0o700, exist_ok=True)
        source = out / "merge-files"
        source.mkdir(mode=0o700)
        self.files, self.digests = {}, {}
        for index, name in enumerate(("one", "two", "lose")):
            data = os.urandom(40_000 + index * 1_000)
            path = source / f"{name}.bin"
            path.write_bytes(data)
            self.files[name] = {"path": str(path), "name": f"merge-{name}.bin", "media_type": "application/x-proof"}
            self.digests[name] = hashlib.sha256(data).hexdigest()

    def views(self, key, devices=None):
        return {device.name: zeta_seen(device, key, self.folders[device.name]) for device in devices or self.devices}

    def holds(self, key, text, file, devices=None):
        """True when every device reads this text and this file (a name of `files`, or None)."""
        expected = (text, self.digests[file] if file else None)
        return all(view == expected for view in self.views(key, devices).values())

    def settled(self, case, key, text, file):
        """Every device reaches the expected record, and still holds it after more turns."""
        try:
            wait(f"every device to hold {text!r} with file {file!r} ({case})", lambda: self.holds(key, text, file))
        except RuntimeError as error:
            raise RuntimeError(f"{error}; the devices read {self.views(key)!r}, files {self.digests!r}") from error
        time.sleep(SETTLE_SECONDS)
        require(self.holds(key, text, file),
                f"{case}: the devices changed after they agreed and now read {self.views(key)!r}, files {self.digests!r}")

    def base(self, key, file=None):
        """A record that every device holds before the case begins."""
        a = self.devices[0]
        a.write([zeta_create(key, "base", file=self.files[file] if file else None)])
        wait(f"every device to hold the base of {key}", lambda: self.holds(key, "base", file))


def file_under_a_later_edit(merge, a, b):
    """a. The older of two files does not come back when the text is edited after both."""
    for key, uploads_first, other in (("under-edit-a-first", a, b), ("under-edit-b-first", b, a)):
        merge.base(key)
        merge.relay.stop()
        a.change([zeta_replace(key, "base", file=merge.files["one"])])
        time.sleep(1.5)
        b.change([zeta_replace(key, "base", file=merge.files["two"])])
        time.sleep(1.5)
        a.change([zeta_replace(key, "text-of-A")])
        sync_in_order(merge.relay, uploads_first, other)
        merge.settled(f"a, {uploads_first.name} syncs first", key, "text-of-A", "two")


def file_while_an_edit_waits(merge, a, b, c):
    """b. A file of another device arrives while this device holds a later edit it has not sent."""
    key = "file-while-edit-waits"
    merge.base(key)
    merge.relay.stop()
    a.change([zeta_replace(key, "base", file=merge.files["one"])])
    time.sleep(1.5)
    b.change([zeta_replace(key, "base", file=merge.files["two"])])
    time.sleep(1.5)
    c.change([zeta_replace(key, "text-of-C")])
    a.stop()
    b.stop()
    merge.relay.start()
    wait("C to upload its edit", c.synced_up)
    a.start()
    wait("A to upload its file and hold the edit of C",
         lambda: a.synced_up() and merge.holds(key, "text-of-C", "one", (a,)))
    merge.relay.stop()
    time.sleep(1.5)
    a.change([zeta_replace(key, "last-text-of-A")])
    a.stop()
    merge.relay.start()
    b.start()
    wait("B to upload its file", b.synced_up)
    a.start()
    wait("A to upload its last edit", a.synced_up)
    merge.settled("b", key, "last-text-of-A", "two")


def two_creates(merge, a, b):
    """c. The later of two creates gives the text, and the file of the earlier one stays."""
    for key, uploads_first, other in (("two-creates-a-first", a, b), ("two-creates-b-first", b, a)):
        merge.relay.stop()
        a.write([zeta_create(key, "create-of-A", file=merge.files["one"])])
        time.sleep(1.5)
        b.write([zeta_create(key, "create-of-B")])
        sync_in_order(merge.relay, uploads_first, other)
        merge.settled(f"c, {uploads_first.name} syncs first", key, "create-of-B", "one")


def delete_under_a_later_edit(merge, a, b):
    """d. A later edit brings a deleted record back with its text and without the file."""
    for key, uploads_first, other in (("delete-a-first", a, b), ("delete-b-first", b, a)):
        merge.base(key, file="one")
        merge.relay.stop()
        a.change([zeta_delete(key)])
        time.sleep(1.5)
        b.change([zeta_replace(key, "text-of-B")])
        sync_in_order(merge.relay, uploads_first, other)
        merge.settled(f"d, {uploads_first.name} syncs first", key, "text-of-B", None)


def clear_under_a_later_edit(merge, a, b):
    """e. Clearing the file (`"file": null`) beats an earlier file write and stays cleared under a later edit."""
    for key, uploads_first, other in (("clear-a-first", a, b), ("clear-b-first", b, a)):
        merge.base(key, file="one")
        merge.relay.stop()
        a.change([zeta_replace(key, "base", file=merge.files["two"])])
        time.sleep(1.5)
        b.change([zeta_replace(key, "cleared-by-B", file=None)])
        time.sleep(1.5)
        a.change([zeta_replace(key, "text-of-A")])
        sync_in_order(merge.relay, uploads_first, other)
        merge.settled(f"e, {uploads_first.name} syncs first", key, "text-of-A", None)


def schema_conflicts_do_not_stall(merge, a, b, c):
    """f. Incompatible and additive schema conflicts with attachments advance every stream and apply later edits."""
    for idx, (uploads_first, other) in enumerate(((a, b), (b, a))):
        theta, iota, kappa, lam, mu = f"{THETA}{idx}", f"{IOTA}{idx}", f"{KAPPA}{idx}", f"{LAMBDA}{idx}", f"{MU}{idx}"
        after_a, after_b = f"after-conflict-a-{idx}", f"after-conflict-b-{idx}"
        merge.relay.stop()
        # Earlier offline device defines incompatible schema `theta` (conflicting `id` description + `legacy`)
        # + attachment `lose`, v1 schema `iota`, v1 schema `kappa` with a pre-conflict record, concurrent
        # additive superset schema `lam` with disjoint field + `alternate_key` on `a_tag`, and incompatible
        # T1 schema `mu` (testing C(T3)->A(T1)->B(T2) and A(T1)->C(T3)->B(T2) convergence).
        system_seed(a.node, definition(theta, "Hash", ["id", "legacy"], description_prefix="Legacy proof "))
        a.write([v1.create_item(theta, {"hash": "t-lose"}, {"id": "t-lose", "legacy": "old-shape"}, file=merge.files["lose"])])
        system_seed(a.node, definition(iota, "Hash", FIELDS, description_prefix="Personal proof "))
        a.write([v1.create_item(iota, {"hash": "i-v1"}, {"id": "i-v1", "note": "from-a"})])
        system_seed(a.node, definition(kappa, "Hash", FIELDS, description_prefix="Personal proof "))
        a.write([v1.create_item(kappa, {"hash": "k-early"}, {"id": "k-early", "note": "pre-conflict"})])
        system_seed(a.node, definition(mu, "Hash", FIELDS, description_prefix="Legacy mu "))
        system_seed(a.node, definition(lam, "Hash", ["id", "note", "a_tag", "x"], description_prefix="Personal proof ",
                                       field_keys={"a_tag": {"alternate_key": True}, "x": {"alternate_key": True}}))
        a.write([v1.create_item(lam, {"hash": "s-a"}, {"id": "s-a", "note": "from-a", "a_tag": "alpha", "x": "xa"})])
        time.sleep(1.5)
        # Later offline device defines incompatible winning schema `theta` + attachment `two`,
        # compatible additive v2 schema `iota`, an incompatible intermediate schema `kappa`,
        # compatible T2 schema `mu` adding `b_only`, and concurrent compatible `lam`.
        system_seed(b.node, definition(theta, "Hash", FIELDS, description_prefix="Personal proof "))
        b.write([v1.create_item(theta, {"hash": "t-win"}, {"id": "t-win", "note": "new-shape"}, file=merge.files["two"])])
        system_seed(b.node, definition(iota, "Hash", ["id", "note", "extra"], description_prefix="Personal proof "))
        b.write([v1.create_item(iota, {"hash": "i-v2"}, {"id": "i-v2", "note": "from-b", "extra": "kept"})])
        system_seed(b.node, definition(kappa, "Hash", ["id", "note", "alt_only"], description_prefix="Incompatible proof "))
        system_seed(b.node, definition(mu, "Hash", ["id", "note", "b_only"], description_prefix="Personal proof "))
        b.write([v1.create_item(mu, {"hash": "m-b"}, {"id": "m-b", "note": "from-b", "b_only": "kept"})])
        system_seed(b.node, definition(lam, "Hash", ["id", "note", "b_tag", "x"], description_prefix="Personal proof ",
                                       field_keys={"b_tag": {"sorted": "ascending"}}))
        b.write([v1.create_item(lam, {"hash": "s-b"}, {"id": "s-b", "note": "from-b", "b_tag": "beta", "x": "xb"})])
        time.sleep(1.5)
        # Device A upgrades `kappa` additively after B's incompatible schema, writes `k-late`, and writes
        # offline against its losing `theta` plus unrelated ZETA edits. Device C (newest stamp T3) declares
        # `mu` (compatible with B, incompatible with A) and `lam` with disjoint `c_tag`.
        system_seed(a.node, definition(kappa, "Hash", ["id", "note", "extra"], description_prefix="Personal proof "))
        a.write([v1.create_item(kappa, {"hash": "k-late"}, {"id": "k-late", "note": "kept", "extra": "v2"})])
        a.write([v1.create_item(theta, {"hash": "t-late-lose"}, {"id": "t-late-lose", "legacy": "stale"})])
        a.write([zeta_create(after_a, "unrelated-after-a", file=merge.files["one"])])
        b.write([zeta_create(after_b, "unrelated-after-b", file=merge.files["two"])])
        system_seed(c.node, definition(mu, "Hash", FIELDS, description_prefix="Personal proof "))
        system_seed(c.node, definition(lam, "Hash", ["id", "note", "c_tag"], description_prefix="Personal proof "))
        c.write([v1.create_item(lam, {"hash": "s-c"}, {"id": "s-c", "note": "from-c", "c_tag": "gamma"})])
        other.stop()
        merge.relay.start()
        first_lam_key = "s-a" if uploads_first is a else "s-b"
        wait(f"{uploads_first.name} to upload and C to apply {lam}/{first_lam_key}",
             lambda lm=lam, k=first_lam_key: uploads_first.synced_up() and k in c.records(lm))
        other.start()
        merge.settled(f"f-after-a-{idx}", after_a, "unrelated-after-a", "one")
        merge.settled(f"f-after-b-{idx}", after_b, "unrelated-after-b", "two")
        expected_theta = {"t-win": {"id": "t-win", "note": "new-shape"}}
        expected_iota = {"i-v1": {"id": "i-v1", "note": "from-a"}, "i-v2": {"id": "i-v2", "note": "from-b", "extra": "kept"}}
        expected_kappa = {"k-late": {"id": "k-late", "note": "kept", "extra": "v2"}}
        expected_lam = {"s-a": {"id": "s-a", "note": "from-a", "a_tag": "alpha", "x": "xa"},
                        "s-b": {"id": "s-b", "note": "from-b", "b_tag": "beta", "x": "xb"},
                        "s-c": {"id": "s-c", "note": "from-c", "c_tag": "gamma"}}
        expected_lam_keys = {"a_tag": {"alternate_key": True}, "b_tag": {"sorted": "ascending"}}
        expected_mu = {"m-b": {"id": "m-b", "note": "from-b", "b_only": "kept"}}
        wait(f"every device to converge on {theta}, {iota}, {kappa}, {lam}, and {mu}",
             lambda th=theta, io=iota, ka=kappa, lm=lam, mu_s=mu, et=expected_theta, ei=expected_iota, ek=expected_kappa,
             el=expected_lam, elk=expected_lam_keys, em=expected_mu: all(
                 dev.has_schema(th) and dev.records(th) == et and dev.has_schema(io) and dev.records(io) == ei
                 and dev.has_schema(ka) and dev.records(ka) == ek and dev.has_schema(lm) and dev.records(lm) == el
                 and (row := schema_row(dev, lm)) is not None and row.get("field_keys") == elk
                 and sorted(row.get("fields") or []) == ["a_tag", "b_tag", "c_tag", "id", "note", "x"]
                 and (mu_row := schema_row(dev, mu_s)) is not None and dev.records(mu_s) == em
                 and sorted(mu_row.get("fields") or []) == ["b_only", "id", "note"]
                 and dev.sync_status().get("databases", {}).get(dev.database, {}).get("download", {}).get("last_error") is None
                 for dev in (a, b, c)))


def _converged(devs, name, expected):
    return all(dev.synced_up() and dev.has_schema(name) and dev.records(name) == expected
               and dev.sync_status().get("databases", {}).get(dev.database, {}).get("download", {}).get("last_error") is None
               for dev in devs)


def late_loser_preserves_evolved_records(merge, a, b, c):
    """g. Late incompatible schema losers preserve post-replacement records and prune fenced fields."""
    for idx, (uploads_first, other) in enumerate(((a, b), (b, a))):
        nu, om = f"{NU}{idx}", f"proofmarkerom{idx}"
        merge.relay.stop()
        system_seed(a.node, definition(nu, "Hash", ["id", "legacy"], description_prefix="Legacy nu "))
        a.write([v1.create_item(nu, {"hash": "n-lose"}, {"id": "n-lose", "legacy": "old"}),
                 v1.create_item(nu, {"hash": "n-compat"}, {"id": "n-compat"})])
        a.change([{"schema": nu, "op": "replace", "key": {"hash": "n-compat"}, "record": {"id": "n-compat", "legacy": "overwritten"}}])
        system_seed(a.node, definition(om, "Hash", ["id", "legacy"], description_prefix="Legacy om "))
        time.sleep(1.5)
        system_seed(b.node, definition(nu, "Hash", FIELDS, description_prefix="Personal proof "))
        b.write([v1.create_item(nu, {"hash": "n-win"}, {"id": "n-win", "note": "between-t3-and-t4"})])
        system_seed(b.node, definition(om, "Hash", FIELDS, description_prefix="Personal proof "))
        time.sleep(1.5)
        system_seed(b.node, definition(nu, "Hash", ["id", "note", "extra"], description_prefix="Personal proof "))
        b.write([v1.create_item(nu, {"hash": "n-after"}, {"id": "n-after", "note": "after-t4", "extra": "v2"})])
        system_seed(c.node, definition(om, "Hash", FIELDS, description_prefix=None))
        other.stop()
        merge.relay.start()
        first_key = "n-lose" if uploads_first is a else "n-after"
        wait(f"{uploads_first.name} to upload and C to apply {nu}/{first_key}",
             lambda n=nu, o=om, k=first_key, af=(uploads_first is a): uploads_first.synced_up() and c.has_schema(n)
             and k in c.records(n) and (not af or "legacy" in ((schema_row(c, o) or {}).get("fields") or [])))
        om_writes = [v1.create_item(om, {"hash": "o-good"}, {"id": "o-good", "note": "kept"}),
                     v1.create_item(om, {"hash": "o-over"}, {"id": "o-over", "note": "compat-predecessor"})]
        if uploads_first is a:
            om_writes.append(v1.create_item(om, {"hash": "o-bad"}, {"id": "o-bad", "legacy": "pruned", "note": "c"}))
        c.write(om_writes)
        # The first version of `o-over` is then in the snapshot alone, and the one of `o-late` in the log.
        wait(f"C to upload its records of {om}", c.synced_up)
        c.snapshot_now()
        c.write([v1.create_item(om, {"hash": "o-late"}, {"id": "o-late", "note": "after-snapshot"})])
        if uploads_first is a:
            c.change([{"schema": om, "op": "replace", "key": {"hash": key}, "record": {"id": key, "legacy": "pruned-overwrite", "note": "incompat"}}
                      for key in ("o-over", "o-late")])
        other.start()
        exp_nu = {"n-win": {"id": "n-win", "note": "between-t3-and-t4"}, "n-after": {"id": "n-after", "note": "after-t4", "extra": "v2"}}
        exp_om = {"o-good": {"id": "o-good", "note": "kept"}, "o-over": {"id": "o-over", "note": "compat-predecessor"},
                  "o-late": {"id": "o-late", "note": "after-snapshot"}}
        wait(f"every device to converge on {nu} and {om}", lambda n=nu, o=om, en=exp_nu, eo=exp_om: (
            _converged((a, b, c), n, en) and _converged((a, b, c), o, eo)
            and all(sorted((schema_row(d, o) or {}).get("fields") or []) == FIELDS for d in (a, b, c))))


def out_of_order_drop_reconciles_records(merge, a, b, c):
    """h. An out-of-order schema drop arriving after a newer schema put still prunes pre-drop records."""
    for idx, (uploads_first, other) in enumerate(((a, b), (b, a))):
        xi = f"{XI}{idx}"
        system_seed(a.node, definition(xi, "Hash", FIELDS, description_prefix="Personal proof "))
        a.write([v1.create_item(xi, {"hash": "x-pre"}, {"id": "x-pre", "note": "before-drop"})])
        wait(f"every device to hold {xi}/x-pre", lambda x=xi: all(dev.has_schema(x) and "x-pre" in dev.records(x) for dev in (a, b, c)))
        merge.relay.stop()
        reply = b.node.call("/api/schemas/drop", {"schema": xi, "must_exist": True})[0]
        require(reply.get("existed"), f"schema drop did not find {xi}: {reply!r}")
        time.sleep(1.5)
        system_seed(a.node, definition(xi, "Hash", ["id", "note", "extra"], description_prefix="Personal proof "))
        a.write([v1.create_item(xi, {"hash": "x-post"}, {"id": "x-post", "note": "after-drop", "extra": "kept"})])
        other.stop()
        merge.relay.start()
        if uploads_first is a:
            wait(f"A to upload and C to apply {xi}/x-post", lambda x=xi: a.synced_up() and c.has_schema(x) and "x-post" in c.records(x))
        else:
            wait(f"B to upload and C to drop {xi}", lambda x=xi: b.synced_up() and not c.has_schema(x))
        other.start()
        wait(f"every device to converge on {xi}", lambda x=xi: _converged((a, b, c), x, {"x-post": {"id": "x-post", "note": "after-drop", "extra": "kept"}}))


def epoch_declarations_and_lowered_floor_converge(merge, a, b, c):
    """i. Intermediate schema declarations and out-of-order lowered conflict floors preserve records."""
    seed = lambda dev, name, flds: system_seed(dev.node, definition(name, "Hash", flds, description_prefix="Personal proof "))
    for idx, (held_back, pair) in enumerate(((c, (a, b)), (a, (b, c)))):
        pi, _ = f"{PI}{idx}", merge.relay.stop()
        e1 = definition(pi, "Hash", ["id", "legacy"], description_prefix="Personal proof ")
        e1["fields"]["legacy"]["description"] = "Legacy pi "
        system_seed(a.node, e1)
        a.write([v1.create_item(pi, {"hash": "p-e1"}, {"id": "p-e1", "legacy": "fenced"})])
        for step in (lambda p=pi: (seed(b, p, FIELDS), b.write([v1.create_item(p, {"hash": "p-mid"}, {"id": "p-mid", "note": "between-e2-e3"})])),
                     lambda p=pi: seed(b, p, ["id", "note", "extra"]), lambda p=pi: seed(c, p, ["id", "note", "extra", "legacy"])):
            time.sleep(1.5)
            step()
        held_back.stop()
        merge.relay.start()
        wait(f"{pi} pre-merge", lambda p=pi, ds=pair: all(d.synced_up() and "p-mid" in d.records(p) for d in ds))
        held_back.start()
        wait(f"converge {pi}", lambda p=pi: _converged((a, b, c), p, {"p-mid": {"id": "p-mid", "note": "between-e2-e3"}}))
    merge.relay.stop()
    r1 = definition(RHO, "Hash", FIELDS, description_prefix="Personal proof ")
    r1["fields"]["note"]["description"] = "Legacy rho "
    system_seed(a.node, r1)
    a.write([v1.create_item(RHO, {"hash": "r-pre"}, {"id": "r-pre"})])
    for step in (lambda: seed(b, RHO, ["id", "extra"]), lambda: a.write([v1.create_item(RHO, {"hash": "r-win"}, {"id": "r-win"})]),
                 lambda: seed(c, RHO, ["id", "note", "extra"])):
        time.sleep(1.5)
        step()
    b.stop()
    merge.relay.start()
    wait("A and C temporary E4 floor", lambda: a.synced_up() and c.synced_up() and c.has_schema(RHO) and not c.records(RHO) and not a.records(RHO))
    b.start()
    wait(f"recover {RHO}/r-win", lambda: _converged((a, b, c), RHO, {"r-win": {"id": "r-win"}}))


def prove_merge(relay, a, b, c, out):
    """8. Fields and files written on several devices at once end the same on every device."""
    merge = Merge(relay, (a, b, c), out)
    system_seed(a.node, definition(ZETA, "Hash", FIELDS, description_prefix="Personal proof "))
    for fn in (file_under_a_later_edit, two_creates, delete_under_a_later_edit, clear_under_a_later_edit):
        fn(merge, a, b)
    for fn in (file_while_an_edit_waits, schema_conflicts_do_not_stall, late_loser_preserves_evolved_records,
               out_of_order_drop_reconciles_records, epoch_declarations_and_lowered_floor_converge):
        fn(merge, a, b, c)
    wait("A, B and C to upload", lambda: a.synced_up() and b.synced_up() and c.synced_up())
    print("8. A record and its file written on two and three devices at once ended the same on every "
          "device: the newest text, the file of the newest attachment write, and schema conflicts converged", flush=True)
    return {"cases": ["file under a later edit", "file while an edit waits", "two creates", "delete under a later edit",
                      "clear under a later edit", "schema conflicts do not stall", "late loser preserves evolved records",
                      "out-of-order drop reconciles records", "epoch declarations and lowered floor converge"]}
