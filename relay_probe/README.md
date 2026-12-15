# relay_probe

The checks of a relay that a real node cannot make.

Real `lastdbd` nodes prove the product: `scripts/operations/shared_database_proof.py`,
`personal_database_proof.py` and `grant_renewal_proof.py`, on the reference relay and on the LastDB Cloud DEV
relay. A node never sends a forged entry, a grant with no end, or a call from a key that holds no grant.
This binary sends them. It builds raw signed entries with `mutation_log`, the node's own wire and signing
code, and calls the relay at `RELAY_URL`. It keeps no model of a database and no rule of which entries
count: the one copy of those rules is the one the node runs.

Its blobs move through `relay_transfer`, the one uploader and the one downloader that real nodes run
(`put_presigned`, `get_presigned_file`). The probe has no transfer code of its own for them, so the times,
the tries and the replaced connections it reports are those of the product. The only transfers of the
probe's own are the wrong uploads that the store must refuse and one ranged GET (see `Range` below).

It is the executable behind `LASTDB_RELAY_PROBE_BIN` in the deploy proof of the hosted LastDB Cloud
service (not in this repository) and behind the jobs `relay_probe` and `blob_stream` of
`.github/workflows/log-sync-proofs.yml`. It needs no secrets: every run makes fresh keys and databases.

## Build

```
cargo build --locked -p relay_probe --bin relay_probe --release
export RELAY_URL=...   # relay origin, e.g. the DEV relay or a local reference_relay
target/release/relay_probe
```

CI builds only (this repo's rule); do not build it on a developer machine.

## Steps

| Step | What the relay or the node's rule must do |
|---|---|
| Append and read-back | The creation (on the creation stream), grants, a member proposal, direct entries that name files and a `heads` entry go up on two publisher device streams. A node with a `read` grant lists the streams, reads each from sequence 1 (every entry is a frame whose signature verifies when the answer is read), and checks each chain (`prev_hash`) and the listed head. |
| Blobs | About 300 MiB in 7 blobs go up through `relay_transfer` (the node's uploader) and come back to files through `relay_transfer` (the node's downloader), which lets a file stand only with the length and SHA-256 its entry names. Each phase must finish under the limit. The default 60 s is the reference_relay perf SLO; the LastDB Cloud DEV job sets `LASTDB_RELAY_PROBE_LIMIT_SECONDS=240` as a hang limit so shared-relay congestion does not fail a functionally green probe. The report has the time and every try of each upload (`blob_puts`) and the time and every connection of each download (`blob_gets`). |
| Range | One `Range` request on the presigned GET of a blob, the request the downloader sends to continue a download. The report has the answer (`range_get`); CI requires HTTP 206 with exactly the bytes asked for. |
| Member roles | A proposal from a `read` member and a `blob.put` from a `submit` member: HTTP 403. |
| A grant that ends | After the `write` grant's `until_ms` (plus 5 s for the clock difference) the member's `log.append` and `blob.put`: HTTP 403. |
| Never granted | A proposal, a direct entry and a `log.read` from a key with no grant: HTTP 403. |
| Admission table | `mutation_log::admit` is the one rule of who may do what in a database, given its birth and its grants; both relays call it. Seven callers (the owner, a `read`, a `submit` and a `write` member, a member whose `write` grant ended, a key with no grant, and a key with no grant in a database with the `any` read grant) each try six operations (read, deposit a proposal, deposit a direct entry, `blob.put`, `log.trim`, `blob.drop`). For each case the probe asks `admit` with the grants it signed and makes the call; the relay must answer HTTP 403 exactly where `admit` refuses. The report has every case (`admission.cases`). |
| Grants add up | One database, two members (`grant_union.rs`). `short_submit` holds one `submit` grant with a short end; `unioned` holds `read` with a long end, `write` with the short end and a later `read` with an earlier end. Before the short end both read and propose and `unioned` puts a blob. After it `short_submit` is refused its read, its proposal and a `blob.put`, and `unioned` still reads but no longer proposes or puts a blob. A new `submit` grant with a later end and `renew_until_ms` gives `short_submit` back its read and its next proposal, at sequence 2 of the same stream. Each call is compared with `admit` asked with the grants the probe signed, and with what the union must give. Also: the same batch of grants appended twice is stored once; a `write` member's proposals on two devices come back from one read by writer, and from two pages of one entry; a signed frame of a label that is no kind of entry (`log.lease`) and a grant with a role byte that is no role, from the owner and from a member, are refused (HTTP 400). The report has every case (`grant_union.cases`). |
| Publisher grants | A grant frame with a changed signature: HTTP 400. A signed grant frame whose body has no `until_ms`: HTTP 400. A grant with `renew_until_ms`: stored, and its member reads. |
| Forged entries | The probe asks the node's own rule. The publisher's entry is accepted by `mutation_log::evaluate`, the function the node calls for every entry it reads; a frame with a changed signature and one with a made-up signature are refused where the node reads a frame (`SignedEntry::from_frame`); another key's direct entry and a proposal that cites no grant are refused by `evaluate`. |
| `log.streams` (opt-in) | `streams_empty_writer`, `streams_two_devices`, `streams_granted_callers_list`, `streams_head_advances`, `streams_contiguous_head`, `streams_nongrantee_refused`, `streams_ended_refused`. |
| Large file (opt-in) | A generated file goes up from disk and comes back to disk through the blob routes (the download through the node's downloader); a wrong upload (no checksum header, other bytes, another checksum) is refused. CI reads the relay's peak memory. |
| Slow download (opt-in, reference relay) | On three `reference_relay` processes of the probe's own that slow their downloads, with the floor and window the node ships with (under 2 MiB/s over 5 s). `replaced`: the first connection trickles, is replaced after one window, and the second continues at the offset the first reached (`Range`, HTTP 206) and delivers exactly the rest. `range_ignored`: the same on a store that answers a `Range` request with HTTP 200; the download starts over on that answer. `slow_link`: every connection is under the floor; one is replaced, the fresh one is no faster, so it is kept to the end. Each file read back from disk has the SHA-256 of the blob. |
| Slow upload (opt-in, reference relay) | On two `reference_relay` processes of the probe's own that read uploads slowly. `replaced`: the first upload connection is read at a trickle, is replaced after its first window, the blob is sent again on a second connection and answered 200, and the blob that comes back has its SHA-256. `slow_link`: every upload is read at a trickle; one connection is replaced, the fresh one is no faster, so it is kept to its answer. `slow_link_remembered`: the next blob goes up on one connection, because the verdict of a slow uplink is kept for ten minutes. |
| Shared trim (opt-in, reference relay) | On a `reference_relay` of the probe's own: one owner snapshot names the owner's and a member's streams, `log/trim` drops the grant, the write, the heads and the proposals and keeps the birth, a read from 1 is 410, the member is admitted after a restart although its grant entry is gone, and `blob/drop` drops a file. |

## Contract

Environment (flags exist for each):

| Variable | Default | Meaning |
|---|---|---|
| `RELAY_URL` | required | Relay origin |
| `LASTDB_RELAY_PROBE_TOTAL_BYTES` | 300 MiB | Blob bytes to upload |
| `LASTDB_RELAY_PROBE_CONCURRENCY` | 4 | Blobs in flight, clamped to 1..=8 |
| `LASTDB_RELAY_PROBE_LIMIT_SECONDS` | 60 | Each phase must finish under this. 60 is the reference_relay perf SLO (the binary default). The LastDB Cloud DEV job in `log-sync-proofs.yml` sets 240, a hang limit, so congestion does not fail a functionally green probe. |
| `LASTDB_RELAY_PROBE_WORK_DIR` | temp dir | Scratch directory; removed on exit |
| `LASTDB_RELAY_PROBE_STREAMS` | off | `true` also proves `log.streams` |
| `LASTDB_RELAY_PROBE_BLOB_FILE_BYTES` | 0 (off) | Also puts and gets one generated file of this size, from and to disk |
| `LASTDB_RELAY_PROBE_RELAY_BIN` | unset | A `reference_relay` binary: also proves the shared trim and the slow download and slow upload steps on relays of the probe's own |
| `LASTDB_RELAY_PROBE_CLEANUP` | true | Delete the blobs the run uploaded at the end; `false` keeps them |

stdout ends with exactly one JSON object; progress goes to stderr. Exit 0 only when every step passed and
both phases are under the limit. A failure prints `{"ok": false, "error": "..."}` and exits 1.

```json
{"ok": true, "error": null, "upload_seconds": 0.0, "restore_seconds": 0.0, "limit_seconds": 60.0,
 "bytes_uploaded": 314572800, "blobs": 7, "roles": ["read", "write", "submit"],
 "grant_end_ok": true, "ended_http_status": 403, "nongrantee_http_status": 403,
 "tampered_grant_refused": true, "grant_without_end_refused": true, "renew_until_ms_accepted": true,
 "forged_entry_refused": true,
 "admission": {"cases": [{"caller": "read", "operation": "blob_put", "admitted": false, "http_status": 403}],
   "blobs": 2, "bytes": 64},
 "grant_union": {"cases": [{"when": "after_end", "caller": "unioned", "operation": "read", "admitted": true,
   "http_status": 200}], "blobs": 1, "bytes": 32, "duplicate_batch_stored_once": true, "two_device_entries": 3,
   "retired_kinds_refused": true, "unknown_kind_kept": true,
   "renewed_stream_seq": 2},
 "streams_read": 2, "database_id": "<64 hex>",
 "streams_steps": null, "blobs_seconds": 0.0, "blob_puts": [], "blob_gets_seconds": 0.0,
 "blob_gets": [{"index": 0, "bytes": 47185920, "get_seconds": 0.0, "download_seconds": 0.0,
   "attempts": [{"seconds": 0.0, "offset": 0, "received_bytes": 47185920, "outcome": "HTTP 200", "replaced": null}]}],
 "range_get": {"status": 206, "start": 47184896, "bytes": 1024, "expected_bytes": 1024,
   "content_range": "bytes 47184896-47185919/47185920", "expected_content_range": "bytes 47184896-47185919/47185920"},
 "slow_download": null, "slow_upload": null, "blob_file_stream": null,
 "shared_trim": null, "cleanup": {"ok": true, "error": null, "blobs_dropped": 7, "released_bytes": 314572800,
 "databases": []}}
```

`upload_seconds` covers the keys, the birth and the grants, the member's proposal, `blob.put` of every blob
and `log.append` of the entries. `restore_seconds` covers `log.streams`, `log.read`, the signature and chain
checks, and `blob.get` with the download of every blob to a file and its digest check. An attempt of a
download is one connection: `offset` is the first byte it asked for, `replaced` says why a connection that
had not failed was replaced (it was slow). `scripts/relay_proofs/check_relay_probe.py`
reads the report in CI.

## Cleanup

On by default. After the steps end, also after one failed, the run deletes the blobs it uploaded, as the
publisher of each database it made (`src/cleanup.rs`): `blob/list`, a control GET of each object, one
`snapshot` entry for `blob/drop` to name, `blob/drop` with the stream heads as its fence, then a read-back
(`blob/list` empty, `blob/get` 404, the presigned GET refused). Log entries stay (a few KB). The report goes
under `cleanup`; a failed cleanup fails the run and never hides the first error.

## Where the retired proofs went

`signed_history_dev` and `signed_history_relay_e2e` kept a second model of a database (`VerifiedHistory`)
and proved it. The product does not run that model. What each of their steps proved is proven now by real
nodes, or by this probe where a node cannot make the call.

| Retired step | Proven now by |
|---|---|
| `forge_reject`: a tampered or unsigned entry is refused | Probe, forged entries (`evaluate`); probe, a grant with a changed signature (HTTP 400) |
| `grant_end`: a proposal changes no record until the publisher signs; a member's direct entry is refused; after the end the relay answers 403 | `shared_database_proof.py` steps 2 to 5 (direct write 403, published and not accepted proposals, the write grant ends); `grant_renewal_proof.py`; probe, a grant that ends and forged entries |
| `converge`: two devices write apart and agree | `personal_database_proof.py` (the later edit wins whichever device syncs first); `shared_database_proof.py` step 6 (two publisher devices create one key) |
| `restore_replay`, e2e restore into FoldDB with stream discovery | `personal_database_proof.py` (restored homes C and D from the recovery phrase; snapshot restore equals a full replay); `shared_proof_restore.py` (a member, a publisher device and a new member restore and read on) |
| `nongrantee_reject`, e2e never-granted 403 | Probe, never granted; probe, forged entries |
| `blob_perf`, e2e ~300 MiB of bundles under 60 s | Probe, blobs (60 s on reference_relay; the LastDB Cloud DEV job uses a 240 s hang limit); the large file step |
| `shared_trim` | Probe, shared trim; `shared_database_proof.py` steps 8 and 9 on both relays |
| e2e member roles (read, submit, write) | Probe, member roles; `shared_database_proof.py` step 2 |
| e2e `log.streams` steps | Probe, `log.streams` |
| e2e large file with bounded relay memory | Probe, large file (job `blob_stream`) |
| e2e cleanup with read-back | Probe, cleanup |
