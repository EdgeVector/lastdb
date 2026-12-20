"""Keep the first measurements and show which calls contribute to each speed warning."""

from collections import defaultdict
import gzip
import json
import math


def speed_repeat(recipe):
    """Extend mixed cases without changing the cold-read key space or other batch sizes."""
    result = dict(recipe, pairs=max(4, recipe["pairs"]))
    if not recipe.get("insert_only"):
        result["mixed_samples"] = max(2048, recipe.get("mixed_samples", recipe["samples"]))
    return result


def validate_repeat(first, repeat, kind):
    for name in ("profile", "driver_revision", "drivers", "binaries", "host"):
        if first[name] != repeat[name]:
            raise ValueError(f"The confirmation differs in {name}")
    expected = speed_repeat(first["recipe"]) if kind == "speed" else first["recipe"]
    if repeat["recipe"] != expected:
        raise ValueError("The confirmation differs from the required recipe")
    if kind == "speed":
        labels = ("candidate",) if first.get("candidate_only") else ("baseline", "candidate")
        order = [(i, side) for i in range(expected["pairs"]) for side in (labels if i % 2 == 0 else labels[::-1])]
        if [(r["pair"], r["label"]) for r in repeat["runs"]] != order:
            raise ValueError("Missing or out-of-order speed confirmation runs")


def _tail(values, metric, case):
    """Use the exact nearest-rank cutoff from the measured round and retain ties."""
    if not values or len(values) != metric["requests"] or metric["errors"]:
        raise ValueError(f"Incomplete request samples in {case}")
    cutoff = sorted(values)[math.ceil(len(values) * .95) - 1]
    if cutoff != metric["p95_ms"]:
        raise ValueError(f"Per-request and reported p95 differ in {case}")
    return cutoff, sum(v >= cutoff for v in values)


def _mixed_line(label, case, samples, metrics, recipe):
    metric = metrics[case]
    clients = metric["clients"]
    expected = recipe.get("mixed_samples", recipe["samples"])
    if expected != len(samples) or not clients or expected % clients or case != f"concurrent-mixed/{clients}":
        raise ValueError(f"Unexpected number of requests or clients in {case}")
    calls = defaultdict(list)
    times = {"read": [], "write": []}
    for row in samples:
        calls[row["client"]].append((row["client_request"], row["kind"]))
        times[row["kind"]].append(row["elapsed_ms"])
    for client in range(clients):
        turns = sorted(calls[client])
        if (len(turns) != expected // clients or len(turns) % 2
                or any(turn != i or kind != ("write" if (client + i) % 2 else "read")
                       for i, (turn, kind) in enumerate(turns))):
            raise ValueError(f"{case}: a client did not alternate equal read/write calls")
    reads, writes = times["read"], times["write"]
    all_p95, all_count = _tail(reads + writes, metric, case)
    read_p95, read_count = _tail(reads, metrics[f"{case}/read"], case)
    write_p95, write_count = _tail(writes, metrics[f"{case}/write"], case)
    shared = sum(ms >= max(all_p95, write_p95) for ms in writes)
    observed = metric.get("phase_coverage", {}).get("observed_writes")
    return (f"| {label} | {clients}/{clients} | {len(reads)} / {len(writes)} | "
            f"{observed if observed is not None else 'unreported'} | "
            f"{all_p95:.3f} / {read_p95:.3f} / {write_p95:.3f} | "
            f"{all_count} / {read_count} / {write_count} | {shared} | "
            f"{sum(ms >= 50 for ms in reads)} / {sum(ms >= 50 for ms in writes)} | "
            f"{metric['requests_per_second']:.1f} |")


def _timing_line(label, case, timing):
    item = timing.get(case)
    if not item:
        return f"| {label} | {case} | unavailable | — | — | — | — |"
    means = item["read"]["mean_tail_ms"] or {}

    def values(row, names):
        return " / ".join(f"{row[k]:.3f}" if row.get(k) is not None else "—" for k in names)

    return (f"| {label} | {case} | {item['timed']}/{item['requests']} | {item['linked_writes'] if item['linked_writes'] is not None else '—'} | "
            f"{values(item, ['write_ms', 'sync_ms'])} | {item['host_pressure']} | "
            f"{values(means, ['queue', 'admission', 'headers', 'body', 'route', 'client'])} |")


def _round_lines(path, manifest, phase, flagged, mixed, others, clocks):
    recipe = manifest["recipe"]
    cases = [] if recipe.get("insert_only") else [f"concurrent-mixed/{n}" for n in recipe["clients"]]
    extra = sorted(k for k in flagged if not k.startswith("concurrent-mixed/"))
    if not cases and not extra:
        return
    for run in manifest["runs"]:
        folder = path / run["directory"]
        label = f"{phase} {run['pair'] + 1} {run['label']}"
        metrics = json.loads((folder / "metrics.json").read_text())
        samples = {case: [] for case in cases + extra}
        with gzip.open(folder / "samples.jsonl.gz", "rt") as source:
            for line in source:
                row = json.loads(line)
                if row["case"] in samples:
                    samples[row["case"]].append(row)
        timing = folder / "mixed-timing.json"
        data = json.loads(timing.read_text()) if timing.exists() else {}
        for case in cases:
            clocks.append(_timing_line(label, case, data))
            mixed.append(_mixed_line(label, case, samples[case], metrics, recipe))
        for case in extra:
            values = [row["elapsed_ms"] for row in samples[case]]
            p95, count = _tail(values, metrics[case], case)
            others.append(f"| {label} | {case} | {len(values)} | {p95:.3f} | {count} | "
                          f"{metrics[case]['requests_per_second']:.1f} |")


def tail_lines(output, manifest, repeated, flagged):
    mixed, others, lines, clocks = [], [], [], []
    _round_lines(output, manifest, "Initial", flagged, mixed, others, clocks)
    if repeated:
        directory = output / "confirmation"
        repeat = json.loads((directory / "benchmark.json").read_text())
        _round_lines(directory, repeat, "Repeat", flagged, mixed, others, clocks)
    if mixed:
        lines.extend(["", "## Mixed requests by round", "",
                      "Each client alternated equal numbers of reads and writes. Adjacent clients started with opposite kinds.",
                      "Each tail counts calls at or above that round’s p95, including ties. Shared writes reached both "
                      "the overall and write p95. These calls can contribute to two advisories.",
                      "The server count covers the entire case. It cannot identify when an individual client finished.", "",
                      "| Pass / pair / build | Alternating clients | Reads / writes | Server writes | "
                      "P95 ms (all / read / write) | Tail calls (all / read / write) | Shared writes | "
                      "≥50 ms (read / write) | Calls/s |",
                      "|---|---:|---:|---:|---:|---:|---:|---:|---:|", *mixed])
    if clocks:
        lines.extend(["", "## Timing on the measured mixed rounds", "",
                      "Physical totals count each log append once. Pressure counts calls bracketed by host I/O samples. "
                      "Read stages are means in ms for the same reads at or above each round’s p95. "
                      "A dash indicates unavailable timing on this binary.", "",
                      "| Pass / pair / build | Case | Socket clocks | Linked writes | Physical write / sync ms | "
                      "Pressure coverage | Queue / admission / headers / body / route / client ms |",
                      "|---|---|---:|---:|---:|---:|---|", *clocks])
    if others:
        lines.extend(["", "## Other flagged cases by round", "",
                      "| Pass / pair / build | Case | Calls | P95 ms | Calls ≥ p95 | Calls/s |",
                      "|---|---|---:|---:|---:|---:|", *others])
    return "\n".join(lines) + "\n"
