"""What the app key move proof concludes from its reads, and its job summary."""
import json

from harness import append_step_summary


def canonical(item):
    return json.dumps(item, sort_keys=True, separators=(",", ":"))


def shown(text):
    """The slug of an item, or the start of it."""
    item = json.loads(text)
    return str(item["slug"]) if isinstance(item, dict) and "slug" in item else text[:120]


def compare(before, after):
    """Each read before and after the move: [{label, before, after, same_records, same_order, detail}]."""
    rows = []
    for label in sorted(set(before) | set(after)):
        old, new = ([canonical(item) for item in side.get(label, [])] for side in (before, after))
        row = {"label": label, "before": len(old), "after": len(new), "same_records": sorted(old) == sorted(new),
               "same_order": old == new, "detail": ""}
        if label not in before or label not in after:
            row.update(same_records=False, detail="the read is in one side only")
        elif not row["same_records"]:
            lost, gained = sorted(set(old) - set(new)), sorted(set(new) - set(old))
            row["detail"] = (f"{len(lost)} records only before (first: {shown(lost[0]) if lost else '-'}), "
                             f"{len(gained)} only after (first: {shown(gained[0]) if gained else '-'})")
        elif not row["same_order"]:
            place = next(index for index, pair in enumerate(zip(old, new)) if pair[0] != pair[1])
            row["detail"] = f"first difference at place {place}: before {shown(old[place])}, after {shown(new[place])}"
        rows.append(row)
    return rows


def report(result, error):
    """The job summary: the numbers, and every read compared."""
    old, new, rows = result.get("from", {}), result.get("candidate", {}), result.get("reads", [])
    lines = [f"## App key move: {result['app']} {old.get('version', '?')} to {new.get('version', '?')}: "
             f"{'FAIL' if error else 'pass'}", "",
             f"From `{result['from_commit']}`, candidate `{result['candidate_commit']}`, LastDB build `{result['revision']}`. "
             f"Both commits were listed on the DEV registry `{result['channel']}` channel by publisher key `{result['publisher_key']}`."]
    if error:
        lines += ["", f"**Failure:** {error}"]
    if old:
        lines += ["", f"- Version to move from: named keys {old.get('named_keys')}; {old.get('write_commands')} commands "
                      f"wrote the data in {old.get('write_seconds')} s.",
                  f"- Index before the move (`lastdb admin alternate-keys check`): {old.get('index')}."]
    if new:
        lines += [f"- `lastdb app upgrade` took {new['upgrade_seconds']} s. Every key was ready {new['fill_seconds']} s "
                  f"after the schema report first showed the marks ({new['ready_after_upgrade_returned_seconds']} s after "
                  f"the upgrade returned). Keys seen filling: {new['keys_seen_filling'] or 'none'}.",
                  f"- Marked fields after the move: {new['marked_fields']}. Named keys left: {new['named_keys'] or 'none'}.",
                  f"- Index after the move: {new['index']}. After the new writes: {new.get('index_after_new_writes', '-')}."]
    if rows:
        reordered = [row for row in rows if row["same_records"] and not row["same_order"]]
        lines += ["", f"### Reads before and after the move: {len(rows)} compared, "
                      f"{sum(row['same_records'] for row in rows)} return the same records, "
                      f"{len(reordered)} of those in another order", "",
                  "| Read | Records before | Records after | Same records | Same order | Difference |", "|---|---|---|---|---|---|"]
        lines += [f"| `{row['label']}` | {row['before']} | {row['after']} | {'yes' if row['same_records'] else 'NO'} | "
                  f"{'yes' if row['same_order'] else 'no'} | {row['detail']} |" for row in rows]
    if result.get("after"):
        lines += ["", "### New writes on the moved database", *(f"- {line}" for line in result["after"])]
    lines += ["", f"DEV listing cleanup: {result.get('cleanup', 'not reached')}. {result.get('commands', 0)} app commands ran."]
    append_step_summary("\n".join(lines) + "\n")
