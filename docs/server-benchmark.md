# Local server benchmark, 2026-10-04

Lightweight MB was substantially cheaper to serve for the current musiclib-rs
request mix. Warm sequential requests used about **13 times less CPU** and had
**23 times lower median latency**. With eight continuously active clients,
it handled **2.3 times as many requests per second** using **17 times less CPU
per request**. Docker stayed responsive in these tests; the earlier slow probes
do not demonstrate that it dies under load.

## Parallel readers: updated build

Compressed serving now honors `--connections`, defaulting to eight read-only
connections. These measurements use the same full catalogue and recorded
request mix with eight HTTP clients continuously active for 30 seconds:

| Metric | One reader, updated build | Eight readers, updated build |
| --- | ---: | ---: |
| Throughput | 193 requests/s | 965 requests/s |
| Median latency | 26.2 ms | 4.31 ms |
| p95 latency | 126 ms | 31.0 ms |
| CPU time per HTTP attempt | 5.88 ms | 7.77 ms |
| Mean CPU usage | 1.13 logical cores | 7.50 logical cores |
| Peak memory working set | 49.5 MiB | 241.4 MiB |
| Swap allocation | 0 | 0 |
| Timeouts / HTTP 5xx | 0 / 0 | 0 / 0 |

Both configurations use 16 MiB of inner SQLite cache and 8 MiB of outer cache
per connection, filled on demand. The earlier single-connection build below
used a 64 MiB inner cache; its 285 requests/s is therefore a different cache
configuration from this one-reader control. The updated eight-reader build is
about 5.0 times faster than the updated one-reader control and about
3.4 times faster than that earlier 64 MiB configuration. CPU per request and
RAM increase with the pool, while aggregate throughput improves considerably.
These tests use maximum offered load at eight clients; 7.5 cores is not idle
usage or the CPU cost of a typical low-rate app workload.

Docker was not rerun for this extension of the benchmark; its earlier
124 requests/s and 70.4 ms CPU per request provide the same-host reference.
All successful responses were valid JSON. Both pool sizes returned 404 only
for the same missing ISRC, `JPB602202407`. All 14 existing app-field comparisons
against the saved Docker baseline also passed with eight readers.

Packet downloads and staging retain read access. Each packet apply drains and
closes readers, uses one writer, closes it, then opens fresh readers. Tests cover
parallel read transactions, drain/cancellation, packet commit and rollback,
reopen failure/recovery, integrated HTTP serving/sync, and a real cached packet
on a temporary mirror. Full-catalogue latency during packet apply was not measured.

To repeat this comparison:

```sh
python3 scripts/benchmark-server.py --db /path/to/musicbrainz-zstd.db \
  --servers lightweight --sustained --connections 1 --output /tmp/mb-one.json
python3 scripts/benchmark-server.py --db /path/to/musicbrainz-zstd.db \
  --servers lightweight --sustained --connections 8 --output /tmp/mb-eight.json
```

[Parallel-reader metadata and results](benchmarks/2026-10-04-parallel-readers.json).
The tables below retain the previous implementation's measurements.

## Warm sequential requests

270 HTTP attempts per server, including two shared missing-ISRC responses.
Latency statistics below count successful JSON responses.

| Metric | Docker MusicBrainz | Lightweight MB |
| --- | ---: | ---: |
| Median latency | 44.6 ms | 1.90 ms |
| p95 latency | 84.0 ms | 15.2 ms |
| CPU time per HTTP attempt | 54.6 ms | 4.19 ms |
| Throughput | 19.9 requests/s | 241 requests/s |

## Sustained concurrent requests

Eight closed-loop clients per server for 30 seconds after warmup; each client
issues its next request as soon as the previous response completes. These are
maximum offered load measurements for this concurrency, rather than equal-rate
CPU comparisons. CPU per request provides the normalized comparison.

| Metric | Docker MusicBrainz | Lightweight MB |
| --- | ---: | ---: |
| HTTP attempts | 3,732 | 8,554 |
| Throughput | 124 requests/s | 285 requests/s |
| Median latency | 59.2 ms | 16.8 ms |
| p95 latency | 106 ms | 89.3 ms |
| p99 latency | 220 ms | 139 ms |
| CPU time per HTTP attempt | 70.4 ms | 4.05 ms |
| Mean CPU usage | 8.75 logical cores | 1.15 logical cores |
| Peak memory working set | 2.03 GiB | 96.8 MiB |
| Peak swap allocation | 11.06 GiB | 0 |
| Timeouts / HTTP 5xx | 0 / 0 | 0 / 0 |

Both servers returned 404 for the same missing ISRC, `JPB602202407`: 27 times
for Docker and 63 times for lightweight in the sustained runs. All other
responses were HTTP 200 and valid JSON. Throughput and CPU-per-attempt include
these 404s; latency percentiles exclude them. This benchmark validates status
and JSON parsing, not full field-by-field API equivalence.

Across the short and sustained runs, peak working set was **2.03 GiB** for
Docker and **102.6 MiB** for lightweight. The latter is serving memory, distinct
from the much higher peak during import, replication, or compaction.

The earlier benchmarked build's shared SQLite connection serialized database
queries. Additional clients increase queueing, so the median and p95 advantage
narrows under concurrency. The earlier measured 285 requests/s was specific to this
workload and machine, not a universal capacity limit.

## First pass and short bursts

The initial 135-request pass had median/p95 latency of **75.1/498 ms** for
Docker and **9.76/98.4 ms** for lightweight. Neither pass was a controlled
cold-cache test: the host already had existing OS and service caches. Both
servers had a URL lookup exceeding one second in that pass, so lightweight
is not uniformly sub-millisecond for unfamiliar requests.

Short eight-client bursts achieved 130 requests/s for Docker and 293 for
lightweight. The longer test above is more useful for interpreting CPU strain.
Docker's initial individual probes were around 1.2–1.6 seconds; those timings
were not representative of the warmed workload. Cache and swap state are
plausible contributors, but their separate causal effects were not measured.

## Workload and accounting

- Host: Intel Core i7-11800H, 16 logical CPUs, 31.1 GiB RAM; Linux cgroup v2.
- 135 distinct musiclib-rs-style requests: artists, recordings with normal and
  release/media includes, releases, release groups, works, URL resources,
  ISRCs, and artist browses. Includes app fixtures plus seeded global samples.
- The short comparison made 945 requests per server: one initial pass, two
  warm sequential passes, then two passes each at concurrency four and eight.
- The sustained comparison warmed each server with another 135 requests,
  then ran eight clients continuously for 30 seconds per server.
- HTTP keep-alive, `fmt=json`, app User-Agent, identity encoding, and complete
  response-body reading and JSON parsing. Endpoint includes and parameters
  are identical; lightweight returns its retained projection, which can make
  responses smaller than the original server's full objects.
- Servers ran sequentially; the original Docker services were never restarted.
  No OS cache flush, swap manipulation, replication, or compaction was done.
- The earlier lightweight build served the full global compressed catalogue
  read-only, using its then-default shared connection and cache settings. Its temporary
  systemd user service was stopped after each run.
- Docker accounting covers the web service, PostgreSQL, Valkey, Solr, and
  indexer containers. Lightweight accounting covers its whole temporary
  service. The benchmark client is excluded from both.
- CPU is the change in cgroup `cpu.stat usage_usec`. Memory is cgroup
  `memory.current - memory.stat inactive_file`, sampled every 200 ms, matching
  [Docker's Linux working-set convention](https://docs.docker.com/reference/cli/docker/container/stats/).
  Swap is reported separately from RAM. Definitions of the CPU and memory
  counters are in the [Linux cgroup v2 documentation](https://docs.kernel.org/admin-guide/cgroup-v2.html).
- Docker already had about 11.6 GiB in swap before the first workload. That
  allocation is existing stack footprint, not swap newly generated by the
  benchmark. It also does not measure active swap-in/out rate.
- Docker catalogue sequence: 189481; lightweight: 189491. Docker PostgreSQL
  lives on the main drive; lightweight lives on the temporary external drive.
  This is an operational comparison, not a controlled same-disk experiment.
- Thirty seconds at eight clients does not establish long-term behavior,
  maximum concurrency, or latency while applying replication packets.

## Reproduce

From the lightweight-mb repository, with its executable and compression
extension built, the original five-container Docker stack running on port
5000, and port 5019 free:

```sh
python3 scripts/benchmark-server.py \
  --db /path/to/musicbrainz-zstd.db \
  --docker-sequence 189481 --output /tmp/mb-burst.json
python3 scripts/benchmark-server.py \
  --db /path/to/musicbrainz-zstd.db --sustained \
  --docker-sequence 189481 --output /tmp/mb-sustained.json
```

The runner uses Python's standard library, Docker, and a systemd user manager.
It reads existing cgroup counters and starts only its own temporary lightweight
service. It uses the recorded corpus in `scripts/benchmark-corpus.json`; those
IDs can change or disappear as the catalogue evolves. More than 10% failed
responses stops subsequent phases. The fixed 30-second workload is bounded,
although an in-flight request can finish after its deadline.

[Recorded metadata, statistics, and component memory snapshots](benchmarks/2026-10-04.json)
are included without per-request samples. Full raw samples remain on the
benchmark host in `/tmp/lmb-server-benchmark.json` and
`/tmp/lmb-server-benchmark-sustained.json`.
