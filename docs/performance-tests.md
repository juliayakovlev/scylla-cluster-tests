# Performance Tests

## HDR investigate utility

The hdr_investigate utility is essential for performance analysis because it allows users to scan HDR (High Dynamic Range) histogram files
with fine-grained time intervals, rather than only looking at overall or coarse-grained metrics.
By analyzing latency metrics (such as P99) in smaller intervals, the tool helps pinpoint the exact time windows where latency spikes occur.
This makes it possible to correlate these spikes with specific events or Scylla processes, enabling users to identify which Scylla process
or operation is causing performance problems.
This targeted approach greatly improves the efficiency and accuracy of performance troubleshooting in distributed database environments.

Key features:
- Supports multiple stress tools and operations (READ/WRITE).
- Can fetch HDR files from Argus by test ID or use a local folder.
- Allows specifying the time window and scan interval for analysis.
- Reports intervals where P99 latency exceeds a user-defined threshold.

Usage example:

```bash
hydra hdr-investigate \
  --stress-operation READ \
  --throttled-load true \
  --test-id 8732ecb1-7e1f-44e7-b109-6d789b15f4b5 \
  --start-time "2025-09-14\ 20:45:18" \
  --duration-from-start-min 30
```

Main options:
- --test-id: Test run identifier (fetches logs from Argus if --hdr-folder is not provided).
- --stress-tool: Name of the stress tool (cassandra-stress, scylla-bench, or latte) (default: cassandra-stress).
- --stress-operation: Operation type (READ or WRITE).
- --throttled-load: Whether the load was throttled (True or False).
- --start-time: Start time for analysis (format: YYYY-MM-DD\ HH:MM:SS).
- --duration-from-start-min: Duration in minutes to analyze from the start time.
- --error-threshold-ms: P99 latency threshold in milliseconds (default: 10).
- --hdr-summary-interval-sec: Interval in seconds for summary scan (default: 600).
- --hdr-folder: Path to local folder with HDR files (optional).

This utility is useful for performance engineers and developers investigating latency issues in distributed database clusters.

## Loader JVM safepoint logging

Throttled perf steps sometimes fail a fixed P99 threshold because of a short (~1-2s) stall that the aggregate
tail magnifies through coordinated-omission correction. The cassandra-stress JVM frequently shows **0 GC** in
those runs, so the GC log cannot explain the pause and there is no way to tell a **non-GC safepoint** in the
loader JVM (biased lock revocation, JIT deoptimization, thread dump, class redefinition, monitor deflation, the
periodic "guaranteed safepoint") apart from a server-side or network stall.

`cs_safepoint_logging` makes every cassandra-stress JVM log all of its safepoints, so the loaders can be
implicated or exonerated within a single run.

### Enabling it

```yaml
cs_safepoint_logging: true
```

or `SCT_CS_SAFEPOINT_LOGGING=true`. It is off by default; enable it for the pipeline that is being diagnosed.
Before turning it on for a throughput-sensitive baseline, do one control run and compare the tail latency -
`-Xlog:safepoint` only emits at safepoints that happen anyway and is cheap, but `safepoint+stats` is a bit
heavier.

The flag appends the unified logging options to whatever `cs_extra_jvm_opts` already carries (the ZGC and heap
flags used by the perf pipelines are kept), so both end up in the `JVM_OPTS` of the c-s container:

```
-Xlog:safepoint*=info:file=/cs-safepoint-<operation>-<log-id>.log:time,uptime,level,tags:filecount=0
```

`safepoint*=info` selects both the `safepoint` and the `safepoint+stats` tag sets; a bare `safepoint=info`
would match the exact tag set only and drop the stats.

Not supported for k8s backends or `use_prepared_loaders: true` - `JVM_OPTS` is only injected into the c-s
docker container, so the configuration is rejected at validation time.

### Where the log ends up

The log file is bind mounted into the c-s container from the loader host (the container is removed as soon as
the stress command finishes), pulled into the loader log directory when the stress thread is over, and
collected into the run log archive as `cs-safepoint-<operation>-l<loader_idx>-c<cpu_idx>-k<keyspace_idx>-<timestamp>-<uuid>.log`
next to the `hdrh-*.hdr` files - one file per stress thread, sharing the log id with the `cassandra-stress-*.log`
and `hdrh-*.hdr` files of the same thread. Empty logs are dropped instead of being collected.

### Reading it

Each safepoint is one line:

```
[2026-06-09T17:10:55.207+0000][0.278s][info][safepoint] Safepoint "G1CollectForAllocation", Time since last: 64444016 ns, Reaching safepoint: 3047 ns, Cleanup: 34865 ns, At safepoint: 2472966 ns, Leaving safepoint: 2519 ns, Total: 2513397 ns
```

- the quoted name is the operation/reason: `G1CollectForAllocation` / `ZMarkStart` (GC), `Deoptimize`,
  `ICBufferFull`, `ThreadDump`, `RevokeBias`, `Cleanup`, `no vm operation` = the periodic guaranteed safepoint;
- **`Total`** is the stop-the-world time, what the application actually lost;
- **`Reaching safepoint`** is the TTSP - how long it took to bring all threads to the safepoint;
- the `time`/`uptime` decorators map every line to a UTC wall clock.

`safepoint+stats` adds, at JVM exit, a per-operation table plus a `Maximum sync time` / `Maximum cleanup time` /
`Maximum vm operation time` summary - a one-line answer to "was there any long safepoint in this run at all".

To attribute a latency-step ERROR that happened at, say, `2026-06-09 17:10:55 UTC`:

1. Find the failing interval in the c-s HDR histograms - `hydra hdr-investigate` (see above) reports the
   intervals whose P99 crosses the threshold.
2. Check the `Maximum vm operation time` summary line of every loader log first - if the worst safepoint of
   the whole run is a couple of ms, the loaders are out of the picture already.
3. Otherwise grep the safepoint logs of all loaders around that wall clock second:

   ```bash
   grep '17:10:5' cs-safepoint-*.log | sort
   ```

4. Interpret what shows up at that second:
   - **A pause of comparable magnitude** (hundreds of ms up to ~2s) - the loader JVM is the cause. A large
     `Total` with a small `Reaching safepoint` means a long VM operation, and the quoted operation name says
     which one.
   - **A small `Total` but a large `Reaching safepoint`** - threads were slow to reach the safepoint: a
     blocked/JNI thread, page faults or swap, CPU steal. Cross-check the loader `node_exporter` CPU steal and
     memory metrics.
   - **Nothing aligned with the stall** - the loader JVM is exonerated. Move to the server side
     (`scylla_reactor_stalls_*`, `scylla_database_queued_reads` per shard on the DB nodes at that second) or to
     the network.

Because the stall is usually visible on all loaders at once, compare the loaders against each other: a
synchronized pause across independent JVMs points away from the loaders and towards the cluster or the network.

## Small-dataset runs for cheap feature testing

The predefined-throughput-steps pipelines populate ~650GB per node and run 30-minute throttle steps, so a
single run takes many hours of loader and DB instance time. When the thing being tested is the *feature* -
a new SCT option, a stress-command change, a pipeline wiring, a nemesis, a reporting change - and not the
absolute numbers, two configuration files cut that down to a fast and cheap run:

| file | what it overrides |
|---|---|
| `configurations/performance/perf-predefined-throughput-steps-small-dataset.yaml` | `prepare_write_cmd`, `stress_cmd_w`, `stress_cmd_r`, `stress_cmd_cache_warmup`, `stress_cmd_m`, `stress_cmd_read_disk` - the dataset of each, divided by 6 |
| `configurations/performance/cassandra_stress_gradual_load_steps_small_dataset.yaml` | `perf_gradual_throttle_steps` - one throttled step plus `unthrottled` per load; `perf_gradual_step_duration` - 30m -> 10m (a copy of `cassandra_stress_gradual_load_steps_i8g.yaml`; `perf_gradual_threads` is left untouched) |

### What the reduction is

| stress command | full size | small dataset |
|---|---|---|
| `prepare_write_cmd`, `stress_cmd_read_disk` | 650,000,004 rows (~650GB) | 108,333,336 rows (~108GB) |
| `stress_cmd_w` | 1,610,612,736 rows | 268,435,456 rows |
| `stress_cmd_r`, `stress_cmd_cache_warmup`, `stress_cmd_m` | 20,000,000 rows | 3,333,336 rows |

Everything else is deliberately unchanged: four commands per parameter (one per loader, `round_robin: true`),
contiguous non-overlapping `-pop seq` ranges, `-col 'size=FIXED(1024) n=FIXED(1)'`, the `threads`/`throttle`
rates and the `$threads` / `$throttle` / `$duration` placeholders the test substitutes per step. The commands
therefore exercise exactly the same code paths as the full-size ones.

The load ramp is shortened the same way - every load keeps its lowest rate and the final `unthrottled` step,
and drops the intermediate ones:

| load | full-size steps (ops) | small-dataset steps (ops) |
|---|---|---|
| `read` | 500000, 900000, 1200000, 1500000, unthrottled | 500000, unthrottled |
| `mixed` | 250000, 480000, 600000, 750000, unthrottled | 250000, unthrottled |
| `write` | 350000, 600000, unthrottled | 350000, unthrottled |
| `read_disk_only` | 110000, 220000, 330000, 400000, unthrottled | 110000, unthrottled |

In practice the population phase drops from ~72 min to ~12 min (four loaders at `throttle=37500/s`), and each
of the read, mixed and read_disk_only workloads from 5x30m of load to 2x10m - the throttled step is still
compared against the unthrottled one, which is what most feature checks need.

### How to use them

Both files are overrides layered on top of the base test case. `test_config` files are merged in order, so
they must come *after* `test-cases/performance/perf-regression-predefined-throughput-steps.yaml` and after any
`cassandra_stress_gradual_load_steps_*.yaml`:

```groovy
perfRegressionParallelPipeline(
    backend: "aws",
    region: "us-east-1",
    test_name: "performance_regression_gradual_grow_throughput.PerformanceRegressionPredefinedStepsTest",
    test_config: '''["test-cases/performance/perf-regression-predefined-throughput-steps.yaml",
                     "configurations/performance/cassandra_stress_gradual_load_steps_small_dataset.yaml",
                     "configurations/performance/perf-predefined-throughput-steps-small-dataset.yaml",
                     "configurations/disable_kms.yaml",
                     "configurations/arm_instance_types/i8g_4xlarge.yaml"]''',
    sub_tests: ["test_mixed_gradual_increase_load"],
)
```

or locally:

```bash
SCT_CONFIG_FILES='["test-cases/performance/perf-regression-predefined-throughput-steps.yaml","configurations/performance/cassandra_stress_gradual_load_steps_small_dataset.yaml","configurations/performance/perf-predefined-throughput-steps-small-dataset.yaml"]' \
  hydra run-test performance_regression_gradual_grow_throughput.PerformanceRegressionPredefinedStepsTest --backend aws
```

The two files are independent - the steps one can be used alone to shorten a full-size run, and the dataset
one alone to shrink a run that keeps the full 30m ramp.

### Caveats

These configurations are for **validating that something works**, not for measuring performance:

- **The results are not comparable to the baseline runs** and must not be used for regression tracking or
  reported as perf numbers. Fewer partitions, a smaller working set and shorter steps all move the throughput
  and latency figures.
- **The surviving throttle rates are not rescaled.** The rates that are kept (500000 / 250000 / 350000 /
  110000 ops) and `perf_gradual_threads` are still the values derived from max-throughput measurements on the
  full-size i8g runs, so a step that was "28% of max" there is a different fraction of max here. The
  `unthrottled` step is the only one that keeps its meaning.
- **There is no load ramp any more.** With one throttled step and one unthrottled step per load, a trend
  across increasing load cannot be read out of the run at all - use the full step list for that.
- **`read_disk_only` is no longer 100% disk.** That workload has no cache warmup and nothing that drops the
  cache - it reads from disk only because the full-size data set is ~5x the node RAM (~650GB per node with
  RF=3, against the 128GiB of an `i8g.4xlarge` / `i4i.4xlarge`). At ~108GB per node the data set is smaller
  than the machine's memory and Scylla populates the cache on the write path, so a large part of it is already
  resident when the population phase ends. The hit rate is not predictable - the row cache is only ~75-90GB
  after the memory reserve and memtables, and each loader sweeps its quarter of the range sequentially, which
  can thrash an LRU cache - but the workload is no longer the disk-bound read its name promises. Keep the
  full-size data set for anything that depends on reading from disk.
- **Two 10m steps are short for latency validation.** `latency_calculator_decorator` and the
  `latency-decorator-error-thresholds-*` thresholds get a third of the samples per step and a fraction of the
  steps, so a threshold breach in a small-dataset run is worth reproducing at full size before believing it.

## Per-step resource usage, disk usage and Scylla internals — `sdcm/utils/perf_step_metrics.py`

The perf steps tests (`performance_regression_gradual_grow_throughput.py`, cassandra-stress and
latte alike) add one column per metric to each step's latency table, `<workload> - <step> -
latencies`, after its own columns: the step's CPU, disk usage and Scylla internals sit in its row,
next to its P99 latency and throughput. Each value is the average over the step of the node that
caps it, not a single-sample spike: the busiest node, `<metric> max`, the highest of the nodes'
averages, or for the cache hit rate the node with the lowest one, `Cache row hit rate min`. The
resource columns tell a step capped by the loaders from one capped by Scylla:

| Columns | Query, per node |
|---|---|
| `DB CPU max` | `100 * (1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[<window>s])))` on the DB nodes |
| `DB reactor utilization max` | `avg by (instance) (avg_over_time(scylla_reactor_utilization[<window>s]))` |
| `Loader CPU max` | the CPU query on the loaders (the monitor scrapes their node_exporter) |

- Every query is evaluated once, at the end of the step's window, over the whole window, so it
  gives each node's exact average whatever the scrape interval. A fixed short range would not
  work: scylla-monitoring scrapes node_exporter only every minute, and `rate(...[1m])` is empty.
- Nodes get their role from their addresses, so the monitor's own node_exporter is not counted.
- A step with several HDR tags has one latency row per tag. The values are the step's, not a
  tag's, so each tag's row has them, next to its own P99 latency and throughput.
- The window leaves out the first `perf_steps_metrics_warmup_sec` (180 by default) of the step,
  counted from its start, before the loaders launch, and its last 60 seconds, where the loaders
  end at different moments. A step no longer than twice the warm-up plus 60 seconds is used
  whole; 0 disables the cut. The window is in the test log, with the step's values.
- `latency_calculator_decorator` takes the columns (`extra_columns`) and a callable for their
  values (`extra_results`): the test's `step_resource_usage`. The decorator calls it right after the
  step's load and sends the values in the step's latency table. The columns are always in the
  table, also for a step without their values: Argus keeps one column list per table and test,
  and the last list sent is the one it shows for every run. A step whose load failed has no HDR tags, so the decorator sends no
  latency table for it: its values are only in the test log.
- `step_resource_usage` is best-effort: a query with no data has no value, and any failure, a failed
  query included, is a WARNING `TestFrameworkEvent`, never a failed test. A monitor that accepts
  connections but doesn't answer holds one query about 11 minutes (30 seconds per attempt, 4
  attempts by the session, 5 times by `PrometheusDBStats.request`), so no more queries are sent
  after the first that can't reach the monitor, nor after 3 minutes (`STEP_METRICS_TIME_LIMIT_SEC`):
  their columns have no values, with one event for all of them. After a step whose monitor
  couldn't be reached, its configuration read included, the next steps send no query and log
  that they have no values: each would wait about 11 minutes again. A window shorter than two
  node_exporter scrapes (about two minutes) has no CPU values. Values are sent with `Status.UNSET`
  and have no validation rules.
- Reading it: loader CPU near 100% with DB reactor utilization well below it means the step
  measured the loaders. Reactor utilization near 100% means Scylla is the cap; more loaders
  will not raise the throughput.
- DB CPU is not a measure of Scylla's load: Seastar busy-polls on its idle shards, so the DB
  nodes' CPU stays near 100% at any rate under load (97% on both steps of a write run, with
  reactor utilization 70% and 94%). Use DB reactor utilization for Scylla's load.

The disk columns have the DB nodes' Scylla data disk, from node_exporter's diskstats:

| Columns | Query, per node, on the data device |
|---|---|
| `Disk read max` / `Disk write max` (MB/s) | `rate(node_disk_read_bytes_total[<window>s])` / `node_disk_written_bytes_total`, / 1e6 |
| `Disk read IOPS max` / `Disk write IOPS max` | `rate(node_disk_reads_completed_total)` / `node_disk_writes_completed_total` |
| `Disk queue depth max` | `rate(node_disk_io_time_weighted_seconds_total)`: the average number of requests in flight |
| `Disk read latency max` / `Disk write latency max` (ms) | `1000 * rate(node_disk_read_time_seconds_total) / rate(node_disk_reads_completed_total)`, and the write counters: the average time of one request |

- The data device is the one mounted at `/var/lib/scylla`
  (`node_filesystem_size_bytes{mountpoint="/var/lib/scylla"}`): `nvme0n1` on a single-disk node,
  `md0` on a RAID of several. Each disk query is joined to it on `instance` and `device`. A device
  name can't pick it: on AWS the instance-store disk is `nvme0n1` on the DB nodes but the root disk
  on the loaders, and the root filesystem is reported as `/dev/root`. The loaders and the monitor
  have no such mount, so they are left out.
- A node with no reads in the window has no read latency (0/0), and a backend whose nodes have no
  data mount has no disk values.
- Reading it: a latency and a queue depth that grow from step to step while the IOPS and the MB/s
  stop growing mean the disk is the limit. For scale, a write run on 3 `i8g.4xlarge` gave
  14.5K write IOPS, 1.8 GB/s, queue depth 2.9 and 0.1 ms at 350K op/s, and 20.3K, 2.5 GB/s, 3.9
  and 0.13 ms unthrottled.

The Scylla internals columns have where Scylla waits, on the DB nodes:

| Columns | Query, per node |
|---|---|
| `I/O wait queries` / `commitlog` / `memtable` / `compaction` / `other` `max` (ms) | `1000 * rate(scylla_io_queue_total_delay_sec{mountpoint="/var/lib/scylla", class=~...}) / rate(scylla_io_queue_total_operations{...})`: the average time a request of those I/O classes waited in Scylla's I/O queue |
| `Blocked writes max` | `increase(scylla_database_requests_blocked_memory)`: writes that waited for the memtables' dirty memory, over the window |
| `Read timeouts max` / `Write timeouts max` | `scylla_storage_proxy_coordinator_read_timeouts` / `write_timeouts` at the window's end minus at its start (0 for a series not there yet) |
| `Cache row hit rate min` (%) | `rate(scylla_cache_row_hits) / (rate(scylla_cache_row_hits) + rate(scylla_cache_row_misses))` |

- The I/O classes are grouped so the columns stay the same whatever service levels a test
  creates: `queries` is every service level (`sl:default`, `sl:driver`, `sl:<name>`),
  `commitlog` includes `schema_commitlog`, and `other` is the rest (`main`, `streaming`,
  `gossip`, ...). Only the data disk's I/O group counts: Scylla's other one has an empty
  `mountpoint`. A group without I/O in the window has no value: a write workload does no
  `queries` I/O.
- Scylla exports the timeout counters only after the first timeout, so their series start above
  0, and `increase()` would miss the first timeouts. The timeout queries take the counter's value
  at the window's end minus its value at the start, counting a series not there yet from 0, and fall
  back to 0 on a DB node without them. A counter reset in the window (a Scylla restart) counts 0.
  `Blocked writes`, `Read timeouts` and `Write timeouts` are counts over the window, of the node
  with the most.
- The cache row hit rate is the node with the lowest one: that node reads from disk and holds the
  step's P99, which the highest one would hide.
- Reading it: a growing I/O wait of `memtable` or `compaction` means the flushes and compactions
  wait for the disk, which ends in blocked writes. For scale, a write run on 3 `i8g.4xlarge` had
  memtable/compaction waits of 24/17 ms at 350K op/s, while a mixed run stayed under 0.4 ms in
  every class up to unthrottled.
