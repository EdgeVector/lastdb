# LastDB benchmarks in GitHub Actions

## Call-local metadata reuse and compression admission

Ordinary keyed reads share authenticated index blocks across lookups in the same held native read call.
The workspace admits at most 64 blocks and 256 KiB, including reference entries and their vector capacity.
It also limits admission to one sixteenth of the call's byte budget.
Oversize blocks and allocation failures use the normal decode path.
The workspace retains no data blocks, opens no extra files, and ends with the call.
It never enters the logical warm set. Bounded backup reads do not use it.
Preparation receipts distinguish actual metadata decode attempts from metadata decode reuses.
Reuses add no file bytes or authentication work to the receipt.

Writers retain zstd level 3 compression for block payloads of at least 256 bytes only when
the compressed bytes, including the eight-byte length prefix, save at least 64 bytes and 10%.
Smaller payloads bypass the compressor; weak savings retain the original bytes.
Numeric commit and compaction counters report size and savings skips separately.
Existing compressed and uncompressed frames use the same version, encryption and read validation.
Compare complete paired CI results and actual generated-home disk sizes, not cumulative rewrite bytes.
Sustained diagnostics also retain the private `write_reads` event as a separate count-only family.
Its four numeric reuse/retention counters and lifecycle bounds receive strict validation.
The report does not infer a duration or invent phase timings for this event.

## Compare the two update clients

Select `compare_clients` in the manual historical comparison with `standard` or `nightly`.
The additional `clients` job uses one verified candidate binary and its default workers.
Four alternating pairs run the complete speed recipe. Each side has a fresh generated database.
The baseline reads the records before editing. The candidate keeps the 256 complete point reads
from the existing warm-up and advances them with each applied write. All requested reads
still go to the node. Both timers include the client work and every revision read and retry.
Compare within this job to isolate client behavior. Ordinary product comparisons use the same
client for both program revisions and retain the existing gates and confirmation rules.

The job counts physical requests, verifies the revisions of the retained records after restart
and compares the final content of all eight databases. A separate two-writer workload edits
different fields on 256 shared keys from independent snapshots. It times competing writes
and requires one initial success and one successful rebased edit per key. A revision conflict can
precede visibility of the competing write. Each of up to eight retries must follow a revision
conflict and a successful keyed read. CI counts edits needing multiple refreshes separately and
checks both fields and the last acknowledged revision on every key after restart. The artifact includes the raw timings, summary,
client counts, readback digests and cleanup receipts.

## Mixed traffic

On paired standard and nightly runs, the mixed job compares the same two binaries in four
alternating pairs. Each fresh generated home runs 32 clients and 2,048 operations per mode.
The order rotates once per pair. Each mode has 1,024 reads and 1,024 edits. Steady measures
closed-loop throughput, paced schedules 800 operations/s with a 20 ms start lead, process splits
the same closed-loop load over four independent Python processes and joined sends each small
request in one socket call. The paced timer excludes intentional sleep from request latency.
Inspect achieved rate, start lateness and missed slots before comparing paced latency. Process
creation and result transfer stay outside timed work. The parent checks key ownership, final
revisions and records after restart. Compare the two request and result digests within each pair.

The mixed job and ordinary speed measurements retain socket stages in mixed-timing.jsonl.gz
and per-case coverage and tail means in mixed-timing.json. Only isolated numeric request IDs
enable correlation. Join the final RPC of each logical call within one case and home. Header
and body times partition receive time, including waiting for bytes. The client may read a
reply while the server finishes bookkeeping. Review overlapping physical writes and syncs
separately from the writer’s own append in commit-timing.json. The pressure files bracket
each mixed request with host-wide Linux I/O pressure totals sampled about every 10 ms.
Clock gaps on older programs and unavailable host counters remain unknown. All stage times
include scheduling effects. Compare runs with the same driver. These measurements preserve
the worker count, admission budgets and durable acknowledgement policy.

## Cost of reading before a write

On the manual historical comparison, `write_paths` adds `paths10` and `paths100` for the verified candidate with default workers.
Each runner measures inserts, updates with the latest returned revision, and read-modify-write in all six orders on fresh generated homes.
Each update changes the same fields on the same keys. The extra read fetches current records in groups of at most 64.
The timer includes request construction and reply decoding. Direct read time measures the read exchanges alone.
Compare paired elapsed times separately from time inside the reads. Queueing, batching and disk stalls can change the difference.
Review `write-paths.json`, per-home compressed samples, write counts, flushes, verified values and revisions after restart, and cleanup.
This optional comparison leaves the required benchmark cases and limits unchanged.

## Paired current 16-writer comparison

The optional `writer16` comparison reuses the normal verified build artifact in a separate hosted measurement job.
It is available in the manual historical comparison.
Three alternating pairs each use a fresh 100,000-record home, one schema, one hash, and 16 clients with disjoint keys.
Each ordinary case completes 2,048 single-record durable writes and verifies the final values.
The final pair records native clocks after a restart. Only ordinary runs contribute to the latency comparison.
The summary compares median p95 and throughput and reports physical log appends separately from request phases.
Each `*-samples.json` includes the write RPCs and any revision reads involved in a logical update.
All generated daemons stop and their owned homes are removed.
Speed changes remain advisory. Required standard speed, growth, disk/delete and upload checks still run.
The additional job uses the same source revisions and programs, without another build or local operation.

Select both `writer16` and `investigation` for a separate storage comparison after the six homes.
On hosted Linux runners with a second mounted block disk, the candidate program repeats three
alternating pairs on `/tmp` and `/mnt` with the same durability policy. The job records the devices,
verified program, clocks and cleanup under `writers/volume-control`. It reports an unavailable
comparison when the runner lacks a second disk or scratch space. Distinct virtual disks do
not guarantee distinct physical media. These extra cases never enter the ordinary speed result.

The current 16-writer measurement is `write_gate.py`. The optional comparison is the `writer16` job above.

The `LastDB benchmarks` workflow checks each PR update and merge group.
Product changes require the `benchmark-complete` check before merge.
It requires completed measurements and verified artifact uploads. Relative slowdowns remain advisory.
The single-pass 1.5× total settled database-size limit also blocks merge.
The absolute response-time limits in `limits.py` also block merge (see [Absolute response-time limits](#absolute-response-time-limits)).
Build failures, rejected requests, incomplete measurements, and upload failures block completion.
Documentation-only PRs pass the path check without measurements. Unknown paths require measurements.
The workflow also measures each main push. The larger nightly run starts at 09:27 UTC.
That nightly run publishes `benchmark-nightly` and does not replace `benchmark-complete` from a pull request, merge group, or main push.
The standard PR/main feedback target is under ten minutes, with complete measurements and all required gates.
The daily/manual cloud backup operation owns account-wide cleanup and source-free recovery outside that commit path.
PR edits to titles or descriptions do not repeat a benchmark.

One build job prepares the exact candidate and baseline programs.
Independent hosted jobs measure speed, resource growth, and the absolute disk/delete cap.
They use the same verified programs. Each suite compares both versions on its own machine.
A speed timeout or failure cannot cancel or skip the disk/delete job.
All required jobs and their verified uploads must complete before `benchmark-complete` passes.
Each nightly speed pass has a 90-minute limit; each standard speed pass keeps 65 minutes.
This preserves the full workload and one confirmation pass when required.

Use the CI summary and run link in the PR. Do not commit a duplicate report or receipt.
The required `generated-evidence` check keeps raw output outside Git.

Benchmarks run only on GitHub-hosted runners, through the PR process, not on developer machines.
LastDB builds run in CI. Format and source lint checks can run locally.

## Recipes

| Measure | Standard | Nightly |
|---|---:|---:|
| Seed records | 10,000 | 100,000 |
| Read and concurrency requests per case | 256 | 2,048 |
| Single-record insert/update requests per case | 256 | 512 |
| 128-record insert requests | 32 | 128 |
| 128-record update requests | 128 | 128 |
| Complete base/candidate pairs | 2 | 3 |
| Fields per record | 4 | 4 |
| Body bytes per record | 1,024 | 1,024 |

The manual comparison also offers `batch-insert` for a focused insert review.
It keeps the standard 10,000 records and the same cold and hot read preparation.
It measures 256 insert requests at each batch size, with three alternating pairs.
Each version supplies 768 requests per batch size. Updates and concurrency are excluded.
All successful write samples retain `resident_stages_us` from each response.
A missing field is null, not a measured zero.
The recipe records `single_write_samples`, `write_samples` and `batch_update_samples` explicitly.
Single-record cases previously had only 32 standard calls: p95 was the second-slowest request.
The larger sample count gives that percentile more observations; it does not remove host or storage variability.
The 128-record batch counts and all read/concurrency counts stay unchanged.
The extra single-record calls change the home history before later cases.
Compare both product revisions with this same driver. Do not compare this recipe with older run numbers.

Each case uses actual product requests through the daemon's Unix socket:

- Cold reads use exact keys once after the owned daemon restarts.
- Hot reads use 256 keys after an explicit warm-up.
- Read batches contain one record or 32 records.
- Write batches contain one record or 128 records. Each request requires a durable ack.
- Insert cases use new keys. Update cases change existing values on the hot keys.
- Concurrent reads, writes, and mixed work use 1, 4, 16, and 32 clients.
- Mixed work has equal read and write request counts. Its report separates their response times.
- Each mixed client alternates reads and writes. Adjacent clients start with opposite kinds.
- The CI summary verifies each client's sequence and reports completed reads and writes.
- Mixed readers and writers use the same hot keys.

Each read requires a complete result with valid generated values and a storage receipt.
Mixed clients retain equal call counts, so both kinds continue through the case, apart from the final calls.
The raw samples record the client and its request number. The summary checks actual completed calls after the case.
The aggregate write count cannot identify individual server completion times.
The summary also partitions mixed reads by client request order: read-first clients' turn 0,
write-first clients' turn 1, and later reads. Every sample stays in the original aggregate metrics
and advisories. Per-group RPC, socket queue, storage percentiles and payload-fetch counts remain
diagnostics; their percentiles cannot be subtracted or added. Missing receipt fields stay unreported.
The artifact retains these partitions in `mixed-read-cohorts.json`. Group names do not prove cache state.
Mixed reads also record how many validated values were written during the current case.
The initial read/write neighbors address the same key, so snapshot selection depends on their actual order.
Older values can be valid captured snapshots; this count is diagnostic and does not reject them.
Missing observations from earlier artifacts remain unreported.
The corrected mixed assignment changes the recipe. Compare product revisions with the same corrected driver; do not pool earlier mixed results.
The cold boundary purges clean records from the warm set after the daemon restarts.
Each cold read uses fresh keys and requires disk-read operations plus payload bytes in its receipt.
A home keeps one warm entry per record, so each hot read requires at least one warm hit per requested key.
The native unknown-path fallback does not always increment the logical miss counter.
The cold control therefore uses the purge boundary and actual disk-read receipts.
These checks reject invalid measurements. They do not form a test suite.

## Base and candidate

A PR run compares its exact merge revision with that merge's first parent.
The event's base value can lag the base used for the candidate merge tree.
The plan records that value and uses the actual merge parent for the comparison.
The candidate includes current base changes, so the comparison measures the proposed merge result.
An older branch cannot turn unrelated changes on main into a claimed PR speed change.
A main push uses its new commit and the previous commit from the push event.
A nightly run uses the selected commit and its first parent.
The workflow records complete SHAs and executable hashes.
The running daemon must report the expected revision.

Manual comparisons accept `baseline_workers` and `candidate_workers`: 0, 4, 8, 16, or 32.
Zero keeps the product default. Automatic PR, main, and nightly runs keep zero for both versions.
The worker override requires a GitHub-hosted runner and changes only the owned generated daemon.
The recipe and summary record both counts. Startup checks each explicit count against `/api/status` and retains the result.
Use two revisions with identical product source for a worker comparison. Retain the fresh candidate build and separate executable identities.
The worker count also controls active mutation replies and the request-byte allowance. These measurements cover the combined change.
Compare latency, request rate, queue wait, and sampled daemon memory before a recommendation.
The native diagnostic pass collects process observations around single-record updates.
Those observations stay outside the RPC timer and run only in the separate diagnostic pass.

The driver uses the workflow's exact source revision, separate from both product checkouts.
For a PR, this is the event's merge tree, which includes the current base driver.
An older PR head need not contain any benchmark scripts. The summary records the driver revision.

The separate `LastDB historical benchmark comparison` manual workflow accepts exact baseline
and candidate SHAs. An empty candidate uses the selected workflow revision.
An empty baseline uses the candidate's first parent. All three recipes are available.
The two revisions must differ. The plan rejects identical revisions before builds or cache restores.
This prevents a baseline cache restore from replacing the fresh candidate at the same source path.
Manual comparisons do not emit `benchmark-complete` and cannot supply the PR completion gate.

Every measured home is a home in the current format on disk format v2, with blinded hashes and typed ranges.
The driver reads the `format=` number of each node marker and reports it in the summary.
The benchmark build retains and verifies the matching `lastdbd` and `lastdb` programs. It never reuses an unverified CLI.

Both builds use one Rust toolchain and the optimized `dev-release` profile.
The workflow caches dependency downloads, compiled external dependencies, and exact compiled baseline programs.
Main pushes build and save the accepted candidate before baseline work or measurements.
Only trusted main pushes publish reusable programs.
The cache key includes the full source SHA, Rust compiler, architecture, build flags, and build recipe.
It also includes the Ubuntu release, native compiler/linker versions, and native library package versions.
The hosted runner image label stays in the build record, outside the compatibility key.
Unrelated image software updates therefore do not discard a compatible program.
An exact cache hit must also pass metadata, executable SHA-256, and executable revision checks.
The candidate always compiles from source. The dependency cache excludes workspace outputs.
Before a restored target enters a build, Cargo removes every local path package's outputs, including vendored packages.
The build refuses a target outside the runner temporary directory or a retained LastDB executable after that cleanup.
The build receipt records the cleaned packages and cleanup time. This preparation runs only in CI.
PR candidate compilation overlaps the main cache producer before the baseline restore.
On a miss, a PR waits up to ten minutes only while the exact baseline's main run can publish its cache.
A missing producer, incompatible environment, failed lookup, expired wait, or rejected cache uses a fresh baseline build.
The compiler, native toolchain, recipe, Cargo manifests, and lock file identify the dependency cache.
PR dependency caches stay within GitHub's PR scope. Only main publishes reusable complete programs.
The runner checks free disk space before builds and again before measurements.
It reserves 32 GiB for two fresh build trees, plus the selected corpus budget.
Standard and batch-insert runs reserve 16 GiB for one generated home and output.
Nightly runs reserve 48 GiB; the 100,000-record run 40082466885 reached 29.8 GiB.
The driver removes each owned home before the next version starts.
Cleanup runs only below the required budget. A second check rejects insufficient space after cleanup.
The CI summary records free space before builds, before measurements, and after the run.
The summary states the build mode, preparation time, producer run, source, and executable hash.
The first main run fills the new cache. Native toolchain, compiler, source, or recipe changes require another build.
Cache expiry or upload failure affects speed only; the source build remains available.
Builds finish before measurements start. Each suite runs one daemon at a time.
The build job uploads a bundle with both matching daemons and CLIs.
Each measurement job checks the bundle SHA-256 from that producer job before extraction.
It verifies the OS, architecture, build recipe, program hashes, source revisions, and program versions.
Hosted image updates can overlap. Each consumer checks all daemon and CLI runtime dependencies with `ldd -r`.
A missing library, symbol, or required version fails the job. Compiler differences do not require another build.
The transfer receipt records the producer image, consumer image, native packages, and resolved runtime dependencies.
The transfer adds no build and does not restore another cached candidate.
Each pair reverses the prior pair's base/candidate order.
Every run starts with independent generated data. No data from a real home and no archive data enters a run.
Old benchmark numbers and generated database homes never supply a new measurement.
Both versions run on the current GitHub machine, even when the baseline program comes from the cache.
The daemon uses its default storage, memory limits, and automatic maintenance settings.
Cloud stays off because the generated home has no cloud configuration.

## Disk and memory growth

Each measured PR update, merge group, and main push also uses the short resource recipe.
Nightly runs use the larger resource recipe. Documentation-only PRs still skip measurements.
The resource run uses the same verified programs and new generated homes after the speed run.
It adds no build. It requires a GitHub-hosted runner and does not run on developer machines.

| Resource recipe | Standard | Nightly |
|---|---:|---:|
| Seed records | 512 | 2,048 |
| Rounds per case | 3 | 8 |
| Complete base/candidate pairs | 2 | 3 |
| Idle seconds per checkpoint | 1 | 3 |
| Final records after inserts | 2,048 | 18,432 |

Each run uses four fields and a 1,024-byte body per record.
The cases run in this order on each fresh generated home:

- `fixed-read` reads the same seeded keys each round. The record count stays fixed.
- `fixed-update` replaces the title and body at every seeded key each round. The record count stays fixed.
- `insert` adds one seed-sized set of new keys each round.

Writes use durable batches of at most 128 records. Reads use at most 64 exact keys per call.
Each write requires its complete durable ack and a keyed read of the new values.
Each case records an initial checkpoint and one checkpoint after each round.
A checkpoint requires a durable flush. A v2 home has no explicit compaction.
The checkpoint then waits until the disk size stays constant for three seconds, within 90 seconds.
After the wait, keyed reads verify all known records and their latest values before the idle period.
The normal daemon memory limits and automatic maintenance stay enabled.

The artifact retains disk bytes before and after compaction, bytes per live record, and every compaction receipt.
It also retains daemon memory samples at 200 ms and memory samples through each idle period.
Idle memory uses the median after compaction. The peak includes the case, compaction, and idle period.
Seed and startup stay outside the peak. The seeded warm records remain part of daemon memory.
The summary reports growth from the initial checkpoint and the slope through all checkpoints.
Baseline and candidate results use medians across alternating pairs. Per-pair changes remain in the artifact.

Resource regressions stay advisory. A suspected change requires both a 20% increase and an absolute excess:

- Peak memory, final idle memory, or memory growth: at least 16 MiB more than the baseline.
- Final compacted disk size or disk growth: at least 1 MiB more than the baseline.

Zero or negative baseline growth uses zero for the percentage reference. The absolute excess still applies.
Every change appears in the summary, even below the notice threshold.
CI repeats the resource suite once when a measure crosses both limits.
Only the same case and measure above both limits again produces a notice.
Resource regressions do not fail `benchmark-complete`. Missing samples, incomplete compaction, and failed uploads remain errors.
Each resource pass has a 40-minute limit. Its independent job has a 130-minute limit.
Raw results stay under `resource-growth/` in the growth job artifact and expire after 14 days.
The manual comparison accepts `resource_only` to measure either resource recipe without the ordinary speed cases.
Automatic PR, merge group, main, and nightly runs always require both speed and resource measurements.

CAUTION: A positive slope alone does not establish a memory leak or unwanted disk growth.
Inserts increase the record count. Memory allocators can retain space, and automatic maintenance can change disk use.
Growth checkpoints report file lengths and allocated blocks (`st_blocks × 512`) from the same bounded generated-home walk.
The report separates allocated space before and after compaction. These checkpoints exclude short-lived disk peaks and device write traffic.

### Home format

Each driver reads the home format from the node marker that the daemon writes when it creates the home.
Every new home is in the current format (`scripts/harness.py`), and the program opens no other home format.
A home stores one record per key. The speed lane then requires one warm hit per key, not per field.
The size passes use the stored record values as the logical measure. The record count must drop after each delete round.
All checkpoints of one size case must show the same home format.
Every summary states the home format of each version.
Each version creates its own home.

### V2 disk size budget

Every measured PR update, merge group, main push, and nightly run also checks the compact v2 disk format.
This separate pass reuses the verified programs. It adds no build and keeps the ordinary growth recipe.
It reports the node marker format of both generated homes.
Every home uses disk format v2.
An unsupported format or missing logical-size report fails completion. The pass does not fall back to a different format.

The pass uses the resource counts above: 512 seed records and three rounds on PRs; 2,048 and eight rounds at night.
It uses one baseline/candidate pair on PRs and at night, with no automatic disk-size repeat.
Reads, updates, inserts, and deletes use the same four generated fields.
The delete case uses a separate fresh generated home in both profiles.
The driver extends its seed to at least **10 MiB of record data on PRs and nightly runs**.
The seed must start below that target. The larger nightly insert corpus does not enter this case.
It adds at most 128 records per batch and records the actual byte count. The seed has a five-minute and 512-batch bound.
The delete rounds then remove 75% of those records and retain 25%, with rounding of at most one record.
Every delete needs a durable acknowledgement. Checkpoints verify remaining values and the absence of every deleted key.
The record bytes and the live record count must decrease after each delete round.
Each delete checkpoint also records a bounded, complete inventory of current storage collections.
The inventory follows the size sample and does not alter the measured bytes.
The artifact retains delete-case memory samples, ownership, and cleanup records under `delete/` in each program's result directory.
Each checkpoint requires a durable flush and exact keyed reads of all live values.
The pass then waits for three seconds of unchanged file lengths and allocated blocks, with a 90-second deadline.
The v2 engine keeps its default automatic run merges.
The isolated size pass enables native counters and records physical published, stale, held, and temporary file totals at each checkpoint.
It does not request explicit cleanup. Read and write speed measurements keep their normal settings.

The ratio is retained disk bytes divided by record bytes:

- Database disk uses the greater of file lengths and allocated blocks under each database's `data/` folder (`databases/<id>/data`).
  Other home files and the whole home stay in their own columns. Each raw category retains both byte counts.
- Logical size uses `GET /api/db/schemas`: the stored value bytes of the live records (`total_record_bytes`).
  Tombstones stay out. The report names this value `stored_record_bytes`.
  This is the same measure as `lastdb admin storage inventory --by-schema` and the existing disk-v2 node proof.
  It is not the request payload size or the file-length measure called `logical_bytes` in filesystem samples.
- The required maximum ratio includes every settled checkpoint in the single candidate run.
  The report states the room below the cap in bytes and as a percent of the limit at each case's highest ratio.

The required ceiling is **1.5×**. Equality is within the budget.
This is total database size. For example, 10 MiB of records permits at most 15 MiB of database files.
After deletes, the denominator is the logical data that remains.
CI also notes a final database increase of **at least 10% and 64 KiB** against the base commit.
That rule also acts below 1.5×. Every measured change stays in the summary and artifact.
Any candidate checkpoint above 1.5× fails the report step and the required `benchmark-complete` check after one pass.
CI retains the measurements and verified upload even when this limit fails. The failure blocks merge.
Relative database growth stays advisory, with a notice from this single size pass.
Invalid measurements, an unstable checkpoint, and failed uploads also block `benchmark-complete`.
The absolute limit fails even when the base also exceeds 1.5×. This states current excess, not PR causation.

The result stays under `disk-budget/` in the independent disk job’s verified artifact, including logical reports and every settled-size sample.
This pass checks a generated data shape. It does not read a real LastDB home, copy its data, or measure transient disk peaks.
Do not compare these ratios with a different workload.

The resource-growth disk fields describe database storage. Other home files and the whole home stay in their own columns.
Before/after comparisons use the same driver and category rules. Do not compare an older whole-home ratio with the database ratio.

## Request phases and physical log appends

Before and after each timed write or mixed case, CI reads the default database's `commit_log` from
`/api/status` and the daemon's `write_phases` from `/api/ops`. These calls stay outside the latency
and throughput timers. They can give maintenance extra time between cases, so compare revisions with
the same driver. The artifact keeps the counter observations and case deltas in `request-phases/`.

The difference in `flushes` counts each physical commit log append once. The difference in
`total_flush_micros` measures time spent writing and synchronizing the log file. Divide by flushes
for the mean. The cumulative maximum cannot be subtracted to obtain a case maximum.
Requests per flush divides the observed write count by flushes only when the successful request
count agrees with the daemon and at least one flush occurred. Other database work can also append
to the log. This ratio cannot identify which writes shared an append.

`phase_coverage.complete` describes agreement between aggregate write counts. It does not match
request IDs to individual phase samples. The daemon charges the same group commit time to every
participant. `commit.log_flush` includes other store work around the append and ordered sync.
Gate wait is measured inside the handler. The mean time outside the handler covers the rest of the
server write call, including admission and scheduling. CI subtracts the handler total from server write
time only when both counts agree with the benchmark. That remainder cannot isolate a semaphore wait.
Dotted sub-phases overlap their parents. Unsupported counters remain unreported.

Each single-client 128-record update request retains bounded Linux counter observations before and after its RPC.
The observations occur outside the response-time timer and keep each exact request ID.
The samples retain both raw observations and their counter deltas, with missing values explicit.
The observer interval also includes counter reads and response decode, so it differs from the RPC interval.
Daemon CPU and I/O counters include all daemon threads and concurrent maintenance.
Host CPU and pressure counters describe the whole CI machine, including other processes.
Thread runqueue totals can overlap across CPUs. Do not subtract process CPU time from wall time to infer a wait.
These observations affect throughput and can change the work schedule. Compare only runs from the same driver.

The summary shows each update run's p50, p95, and p99, followed by its five slowest exact requests.
Each slow update keeps its own elapsed time, physical RPCs, available resident stages and counter deltas together.
No difference between unrelated percentiles supplies a stage duration.
The `apply_us` request phase is residual batch time after named stages, not a direct CPU or disk measurement.

## Manual investigation mode

The manual bench-compare `investigation` input uses four ordinary base/candidate pairs with the standard request sizes and case order.
This repeat retains the mixed-read P99 for each pair. The ordinary daemon leaves snapshot diagnostics off.
Pull requests, main pushes, and nightly runs leave that input off.

A separate diagnostic pair uses fresh generated homes with `LASTDB_SNAPSHOT_TIMING=1` and `LASTDB_COMMIT_TIMING=1`.
This mode requires a GitHub-hosted Actions runner. It follows the ordinary measurements and uses the same exact programs.
The diagnostic results stay in `native-diagnostics/` within the run artifact.
They supply phase evidence, not the ordinary speed comparison.

The native speed pass requires the daemon's committed write count to match successful write calls for each case.
The artifact retains the UTC case bounds, the physical counters and request phase summaries.
The separate `commit-timing.json` contains the available numeric clocks for writes, synchronization,
lock waits and background maintenance. The final pair of the focused writer comparison uses the
same opt-in diagnostics for its `native-16` case. Ordinary speed runs also retain commit timing for mixed cases. Ordinary focused writer runs leave it off.
For each diagnostic write, join the client's numeric `diagnostic_id` to the server admission,
then the task to its queued sequence and the queue turn to its one enclosed append. Read
`append_index` in the same case's `physical_appends`. Missing or ambiguous data leaves
`complete` false. Historical binaries without clocks have no case data. `sync_overlap` covers
the sync itself. A maintenance interval can overlap without causing the stall.

## Results and limits

Open the workflow summary from the PR checks.
Download `lastdb-benchmarks-speed-*`, `lastdb-benchmarks-growth-*`, or `lastdb-benchmarks-disk-*` for each suite.
The separate `lastdb-benchmark-build-*` artifact retains the shared programs, build context, receipts, and build logs.
The artifact retains raw samples, read receipts, p50/p95/p99 response times, and requests per second.
It also retains records per second, sampled daemon memory size, disk growth, and build logs.
Per-pair changes and each run's metrics remain available beside the combined result.
Artifacts expire after 14 days. Raw results do not enter the source repository.
Each run keeps raw output in its unique runner temporary directory.
The workflow verifies the archive ID, nonzero size, SHA-256 digest, and expiration through the GitHub API.
The job summary records the download URL, digest, source revision, and expiration.
A separate compact receipt artifact retains those fields as `artifact.json`.
The driver stops each owned daemon and removes its generated home before it completes.
The artifact contains no generated identity or database home.

CAUTION: Shared GitHub machines vary. A small change does not establish a product slowdown.
The report shows every change. A p95 increase or request-rate decrease of 20% starts an automatic confirmation pass.
CI repeats only the affected suite: speed, resource growth, or both. No suspect measure means no extra pass.
Each suite repeats at most once. It keeps all cases and their order to preserve the prior work on each home.
The repeat uses the same verified programs, source revisions, driver, worker counts, and profile. Growth retains its pair count.
It adds no build or cache restore. Both versions use fresh generated homes on the same GitHub machine.
Initial standard runs use two alternating pairs and nightly runs use three. A speed confirmation
uses at least four pairs and at least 2,048 requests at each mixed client count. Candidate-only
speed confirmations use four or more fresh homes. The summary shows individual p95 values,
tail counts and how many writes crossed both the overall and write-only cutoffs. The two
warnings can refer to the same requests. Each keeps its own advisory decision.
Each speed pass has a 65-minute standard limit or a 90-minute nightly limit. Each resource and disk pass has a separate 40-minute limit.
A warning requires the same case and measure across its original limit in both complete comparisons.
A p95 change cannot confirm a request-rate change. One resource measure cannot confirm another.
Unconfirmed changes appear as `Did not repeat; no warning` in the summary, with both base and candidate values.
A new suspect in the repeat produces no warning because it lacks confirmation. CI does not repeat it again.
Both passes retain their raw results and comparisons in the same artifact, under each suite's `confirmation/` directory.
The artifact also retains `repeat-plan.json` and `advisory-confirmation.json` for the decision.
An absent, failed, invalid, or mismatched required repeat means incomplete evidence and fails `benchmark-complete`.
Relative speed and growth notices do not change the exit status.
The absolute disk-size limit uses one pass and fails `benchmark-complete` through the measurement job's result.

### Absolute response-time limits

Fixed response-time limits apply (set 2026-11-25). A slow absolute level never shows up as a change
against the base, so the relative comparison alone let write latency drift for weeks.
`limits.py` holds one table. Each limit applies to the candidate's median across pairs, except
`update/128` p95. That gate normalizes a same-run runner slowdown as
`candidate p95 − base p95` before it applies the 60 ms limit. The raw base and candidate values
remain in the summary and artifact.

| Cases | p50 ms | p95 ms |
|---|---:|---:|
| `insert/1`, `update/1`, `concurrent-write/1` | 5 | 10 |
| `insert/128`, `update/128` | 30 | 60 |
| `cold-read/1`, `cold-read-spread/1`, `hot-read/1`, `concurrent-read/1` | 1 | 2 |
| `cold-read/32`, `cold-read-spread/32`, `hot-read/32` | 10 | 15 |
| `concurrent-write/16` | 50 | — |
| `concurrent-read/16` | 15 | — |

The limits sit above the highest median seen in the 10 main pushes and the nightly run before they started.
On those runs the single-record write p50 was 1.5–4.0 ms and the single-record read p50 was 0.25–0.46 ms.
A first-pass breach starts the same automatic confirmation pass as a relative suspect.
Only the same case and measure above its limit in both complete passes fails the speed job and `benchmark-complete`.
One past run (insert/128 p95 88 ms) would have cleared in its repeat (21.6 ms).
The limits also apply to the nightly run, which then opens the scheduled-failure issue.
The summary shows every limit, the base and candidate values, the gated value, and the room left.
`limit-decision.json` keeps the verdict. A 59 ms base and 87 ms candidate for `update/128` p95
normalize to 28 ms, so a slow runner does not fail the gate merely because it slowed both revisions.
Other limits still apply directly to the candidate. This states the current level, not PR causation.
Linux runners flush much faster than a Mac; the macOS capture lane stays advisory.

Cold means a LastDB warm-set miss. The operating system file cache stays uncontrolled.
The workflow does not claim a physical-device cold read.
Each physical RPC measures socket dispatch through receipt of the complete response.
Logical updates include all required revision reads and client work as described below.
Throughput includes client validation and scheduler costs. It does not prove maximum daemon throughput.
The workload uses a closed loop. It sends each client's next request after the prior response.
Memory samples occur every 200 ms during a case. They exclude seed and startup.
Disk size counts file lengths, not allocated blocks. Background maintenance can change disk size during a sample.
Files and directories removed before their size read contribute no bytes to that sample.
The standard 128-record insert p99 uses 32 samples per run; single-record insert and single-record update use 256 samples per run.
The 128-record update p99 uses 128 samples per run. Read the raw samples before a speed decision.
The workload has no cloud, external file blobs, or crash-recovery phase.

### Whole-record protocol adapter

Benchmark drivers explicitly opt into `RecordProtocol` in `node.py` (`record_protocol=True`). Operational
proofs do not use this adapter.
Current declarations carry explicit key definitions. The speed and 16-writer workloads supply the complete
records and revisions from their existing hot-key reads. Each successful replacement
advances the record and revision together. Drafts without a supplied record use point
reads in groups of at most 64. Disk and growth cases retain their read-first workload.
An edit always sends a complete replacement conditioned on its revision. Only an
edit expressed only as changed fields can be rebuilt after a revision conflict. The client fetches
the current row and reapplies the original edit. Explicit revision conditions, creates,
deletes and other errors never trigger that refresh. The timer includes required reads,
merging, serialization, conflicts, and up to eight revision refreshes. Physical RPC IDs and byte counts accompany
the sample; `client-protocol.json` retains totals.
No payload cache, retry suppression, or write-interface compatibility path is added
to the engine. Speed advisories and disk/completion gates retain their existing rules.
