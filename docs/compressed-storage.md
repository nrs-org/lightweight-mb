# Experimental Zstandard page storage

`--storage zstd` compresses SQLite table and index pages while preserving the
same logical projection, API routes, and replication transactions. Bootstrap
streams PostgreSQL directly into the compressed destination; it never needs a
full uncompressed copy. PostgreSQL reads use 5,000-row psql cursor batches
to avoid buffering an entire source table in memory. This is optional; `plain` remains the default.

Alternatively, `import-dump --storage zstd` streams an official core
`mbdump.tar.bz2` straight into the same layout, without PostgreSQL or a full
archive extraction. See [dump-import.md](dump-import.md) for commands.

## Build and use

Linux, a C++11 compiler, SQLite development headers, Zstandard development
libraries, pkg-config, curl, tar, patch, and sha256sum are required. The Go
server still has one Go dependency. The extension is about 281 KiB on the tested
x86-64 system, plus the shared Zstandard library; no Rust is involved.

```sh
nix develop
make build compression
make test-compression

# Small schema/storage check. A limited export cannot serve or replicate.
bin/lightweight-mb export --storage zstd --limit 20000 \
  --max-bytes 100000000 --reserve-bytes 2147483648 --db /tmp/lmb-sample.db

# Full export, when sufficient free space is available. Choose a new path.
# Place sorting/staging files on that disk too if the system disk is nearly full.
mkdir -p /path/to/export-disk/lmb-tmp
# The byte cap will reject an oversized export, rather than produce a subset.
TMPDIR=/path/to/export-disk/lmb-tmp SQLITE_TMPDIR=/path/to/export-disk/lmb-tmp LMB_ZSTD_LEVEL=19 bin/lightweight-mb export --storage zstd \
  --max-bytes 9800000000 --reserve-bytes 2147483648 --db data/musicbrainz-zstd.db

# Use the existing MetaBrainz token in the environment.
bin/lightweight-mb serve --db data/musicbrainz-zstd.db --sync-interval 1h
```

The optional extension loads from `bin/lmb_zstd.so` next to the executable.
`LMB_ZSTD_EXTENSION` can override its location. `LMB_ZSTD_LEVEL` accepts 1–19,
defaults to 19, and controls compression of newly written pages. Higher levels
consume more CPU and memory; reading existing pages does not depend on it.
`inspect` reports actual `database_bytes` separately from `logical_bytes`.

The exporter uses 64 KiB inner pages, 2 KiB outer pages, two compression threads,
a 64 MiB inner cache, and an 8 MiB outer cache. It streams source rows in primary
key order and defers secondary indexes. Session-local PostgreSQL planner
settings favor ordered source index scans over whole-table sorts. It omits the upstream VFS's duplicate
interior-page indexes intended for remote database reads: this HTTP server
opens a local file. It retains all application lookup indexes.

## Serving and replication

The pinned [sqlite_zstd_vfs](https://github.com/mlin/sqlite_zstd_vfs) implementation
requires exclusive writer locking and does not support WAL. Read-only connections
can coexist: compressed serving now honors `--connections` (default **8**) and
uses **16 MiB of inner SQLite cache plus 8 MiB of outer cache per reader**.
Caches fill on demand, with additional decompression buffers, threads, and OS
file caching. Lower `--connections` to reduce serving memory.

Use `serve --sync-interval 1h` to replicate in the same process. Packet download
and staging continue alongside reads. To apply each staged packet, the server
pauses new database requests, drains active readers, closes all reader
connections, applies the packet using one writer, closes the writer, and reopens
the read pool. Waiting requests can cancel; requests see a complete committed
state. Readers also reopen after packet rollback or cancellation. Reader caches
are cold after each transition, so requests can temporarily slow down after an
update. Reopen failures return HTTP 503 and are retried on the next sync poll.

Standalone `sync` and `apply` work when the server is stopped. Do not run a
separate writer alongside the compressed API, or open generic SQLite against
the physical file while the server writes. Plain and packed mirrors keep their
existing WAL/separate-worker workflow. A large packet can delay API requests. Eight live packets on the full catalogue
applied in about 99.5 seconds total (including download/staging); peak sync
process RSS was approximately 662 MiB. This does not measure concurrent API
latency during replication.

Runtime uses an in-memory inner rollback journal and `synchronous=FULL`.
The outer SQLite database supplies the persistent rollback journal and durable
transactions. The outer unsafe mode is never enabled. Crash tests force dirty
pages to spill, exit without closing SQLite before/after commit, then verify
exact row values, sequence, row counts, and integrity after recovery.

## Compaction and incremental updates

Replication is incremental: it modifies affected logical SQLite pages, rather
than rebuilding the catalogue. Compressed writes now default to level 19 and
`PRAGMA secure_delete=FAST`: obsolete cell contents are zeroed on pages already
being written, so the compressor does not store discarded data after updates
and page splits. This is incremental and does not rebuild the catalogue.
`FAST` does not add I/O to scrub completely freed pages. Existing untouched
pages retain their encoding. Set `LMB_ZSTD_LEVEL=6` for faster compression at
the cost of larger updated pages.

SQLite reuses freed space. The outer compressed-page database also supports
incremental auto-vacuum. Neither that nor SQLite's incremental vacuum repacks
partially filled logical pages. A full rebuild is optional maintenance to
compact those pages and recompress the entire catalogue at the chosen level;
it is not required after every packet batch. Incremental recompression of
existing compressed pages is not currently implemented as a maintenance job.

For a full rebuild, stop the compressed server and replication worker. Open
the logical database through `vfs=lmb_zstd`, then use `VACUUM INTO` with a new
output URI specifying `vfs=lmb_zstd&level=19&threads=2&web_nodbi=1&outer_page_size=2048`.
Allow space for the second database and temporary files. Verify schema,
replication state, all projected table counts, catalogue structure, and API
results before replacing the original. Running generic SQLite `VACUUM` on the
outer physical file does not repack or recompress the logical catalogue.

## Space safeguards

`--max-bytes` caps the **physical compressed main file**, using a small patch
to the outer database's page-count limit. It excludes rollback journals, source
PostgreSQL growth, index-sort files, and later replication. The export also
checks destination and OS temporary-filesystem free space every second; `--reserve-bytes` defaults to 2 GiB
and cancels the source reader and SQLite work when that reserve is reached.
Failed exports release their uniquely tagged source connection, remove their
unpublished temporary files, and never replace a
destination. No source tables or existing Docker volumes are removed.

Replication needs additional headroom for its downloaded/staged packet and the
outer rollback journal. A file just under 10 GB is not a 10 GB total disk budget.
Bulk index construction also requires temporary space. Allow sufficient free
space on both the destination and temporary filesystems before a full import
or export.

## Measurements, 2026-10-04

The full PostgreSQL export completed on October 4 at replication sequence
189481: **231,717,321 projected rows across 36 tables**, including indexes,
occupied **8,474,916,864 bytes** (8.47 GB / 7.89 GiB). The logical SQLite database
was approximately 17.05 GB. Bootstrap used compression level 19.

Live replication then advanced the same file through eight consecutive packets
to **189489**, applying **40,486 projected operations** in about **99.5 seconds**
of sync runtime. Independent checks found no mismatches among the last
packet's 5,470 final retained row states, and full-catalogue `quick_check`
returned `ok`. Fourteen representative API lookup/browse scenarios matched
the original mirror baseline for compared app-consumed fields. See
[validation.md](validation.md) for scope and timings. The physical file grew to **8,713,441,280 bytes** (8.71 GB),
with runtime writes using the then-default compression level 6. Updated pages and
index growth mean the initial size is not a permanent size guarantee.


Level-19 full compaction at sequence 189489 then reduced the file from
8,713,441,280 to **8,441,946,112 bytes** (8.44 GB), saving
**271.5 MB (3.12%)**. `VACUUM INTO` took **16.8 minutes**
for the rebuild, followed by verification. All 36 projected table counts
(total 231,735,283 rows), schema, and replication state were unchanged; the
last packet's 5,470 final row states, full-catalogue `quick_check`, and all
14 representative API comparisons passed. The verified file replaced the
original at the same path; the previous file was released after publication.
This is one measured compaction, not a measured long-term maintenance schedule.

### Incremental replication growth fix

After compaction, two consecutive packets (189490–189491), totaling 18,288
projected operations, were applied to three copies of the same full catalogue:

| Write policy | Physical growth | Apply/inspect seconds |
|---|---:|---:|
| Previous default: level 6, stale bytes retained | 160,632,832 bytes | 60.1 |
| Level 6, obsolete cell bytes zeroed | 52,752,384 bytes | 62.0 |
| New default: level 19, obsolete cell bytes zeroed | 24,420,352 bytes | 236.2 |

The new policy reduced physical growth by about **85%**, with no full rebuild.
All variants reached packet 189491 and the same logical page count; the result
comes from how unused bytes are stored, not from dropping rows or columns.
The updated catalogue occupies **8,466,366,464 bytes** (8.47 GB). These apply
measurements include inspection and were sequential local runs; they are not
concurrent request latency measurements. Higher compression trades CPU time
for disk space, and API requests still wait during each packet transaction.

A deterministic synthetic catalogue also received 30 batches of 1,500 deletes,
1,500 updates, and 1,500 inserts each (135,000 operations, no net row growth).
The old policy grew by 2,551,808 bytes; the new policy grew by 69,632 bytes and
was nearly flat across most later batches. This is a controlled churn test,
not a month of observed live-feed growth. Real catalogue additions, dictionaries,
and SQLite allocation overhead still require disk headroom. A sub-10-GB file
is not a permanent hard guarantee.

The following earlier sample measurements are retained for comparison. GB are
decimal; the extrapolations used PostgreSQL row estimates from October 3.

| Experiment | Actual sample bytes | Extrapolated catalogue GB |
|---|---:|---:|
| Original page layer, 20,000 rows/table | 24,889,344 | 12.78 |
| Same sample rebuilt compactly, no remote-page copies, level 6 | 18,585,600 | 9.66 |
| Same rebuild, level 19 | 17,745,920 | 9.21 |
| Direct optimized bootstrap in primary-key order, level 6 | 20,865,024 | 10.09 |

The direct bootstrap contains 602,148 projected rows across all 36 tables and
passes `integrity_check`. Estimates attribute compressed inner pages and their
indexes to each source table, allocate physical overhead proportionally, and
scale by estimated source rows. A compact rebuild also changes page occupancy;
its size must not be presented as the direct export's measured size.

Separately, 182,080 rows from 64 complete source-ID blocks per large table
round-trip every field through the VFS. At level 6 the largest three tables
extrapolate to about 6.9 GB combined, versus 9.5 GB for the prior payload-only
packed prototype. Level 19 reduces their combined estimate to about 6.5 GB.
Stronger compression gives modest savings; page layout and duplicate index
storage account for the bigger difference.

Samples were small and source selection was biased; the completed global
export now confirms a sub-10-GB catalogue for this snapshot. Replication
requires additional disk headroom and can grow the main file over time.

API compatibility tests, a real schema-31 replication packet with 5,740
projected changes, rollback and crash recovery, serialized API access, and
compressed byte-cap failure/cleanup tests pass. The real packet's final 4,031
projected rows are compared with upstream after-images.

## Source and licenses

`scripts/build-compression.sh` verifies pinned archive SHA-256 hashes, extracts
only needed source files into a disposable directory, and compiles a small
entry point against the host SQLite extension API. It does not link a second
SQLite library or include the upstream HTTP reader. Source archives and build
trees are removed on exit. Upstream source pins and license copies:

- sqlite_zstd_vfs `228f6d12c55f69e584d909024d8ef9d599f2f398`, Apache-2.0.
- SQLiteCpp `6d089fc`, MIT.
- sqlite_web_vfs generic VFS/thread headers `e316c81`, Apache-2.0.
- readerwriterqueue `v1.0.6`, BSD-2-Clause plus its atomicops notice.

The license texts are in `compression/`. The local storage-cap change is in
`compression/physical-cap.patch`; VFS registration is in `compression/entry.cc`.
