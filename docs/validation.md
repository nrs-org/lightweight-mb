# Validation

Performed against the existing local MusicBrainz mirror on 2026-10-03:

- Live schema-31 diagnostic export: 6,624 rows across 36 projected tables.
  Source table/column names, scalar/null/UUID conversion and deferred index
  creation succeeded. The sample is deliberately marked unservable.
- Real replication packet 189455: 11,758 upstream changes, of which 5,740 are
  projected. Reconstructing affected rows from their first before-images,
  applying the packet, and comparing all 4,031 final retained rows with the
  feed's final after-images succeeded. The source PostgreSQL mirror was never
  modified.
- Automated API coverage: entity and URL/ISRC lookups, relationship direction
  and attributes, track credits/durations, partial release dates, artist browse
  counts/pagination with repeated credits, redirects and invalid parameters.
- Replication failure cases: schema mismatch, missing metadata, sequence gap,
  duplicate packet, malformed retained JSON, a failure after an earlier update,
  compound keys, sparse updates, COPY/JSON escaping and token-safe errors.
- Bootstrap failure cases: truncated stream, source-process failure, destination
  overwrite protection, and diagnostic sample refusal.

Tests:

```sh
go test ./...
go vet ./...

# Optional integration check against another real packet; no live DB access.
LMB_TEST_PACKET=/path/to/replication-N-v2.tar.bz2 \
  go test ./internal/catalog -run TestRealReplicationPacket -v
```

Before replacing the full mirror:

1. Export a full catalogue onto a disk with sufficient space. Measure final DB
   size, peak export temporary space, and throughput.
2. Run the new and existing servers side by side. Compare the current app's
   imported entities, credits, URL/ISRC matches, original-recording edges,
   durations, and complete browse membership. Pagination order can differ.
3. Apply several subsequent real packets to the full snapshot. Compare changed
   retained records and API results with the current PostgreSQL mirror.
4. Measure concurrent import latency, memory, replication duration, WAL growth,
   and queries on very large artist catalogues/works/reissued recordings.
5. Switch musiclib-rs's base URL after those checks. Retire the old containers
   and volumes only after verification and a recoverable replacement exists.

The full Zstandard catalogue has now been exported and updated from the live
feed; see the results below. Concurrent imports, sustained update growth, and
very large artist catalogues still need operational measurement.

## Packed-storage prototype (2026-10-04)

- The API route suite runs against plain and packed storage, including Unicode,
  track credits/durations, browse pagination, ISRCs, redirects, and exact URL
  resource matching. A forced URL-hash collision still selects the exact URL.
- Real packet 189455 is validated in both layouts: 5,740 projected mutations
  and 4,031 expected final rows.
- Packed tests cover sparse/null updates, consecutive changes in one block,
  source-ID moves across blocks, empty-block removal, corrupted payloads,
  reader snapshot isolation, and rollback after dirty-block cache eviction.
- SQLite export-byte-cap failures leave no published or partial database.
- Optional real-sample tests round-trip every value of 182,080 source rows
  across the three packed tables. Source queries are read-only and bounded to
  64 complete ID blocks per table; no full snapshot is exported.

```sh
# Samples contain <table>.sqlite with a data table in projection column order,
# and report.json with table and estimated_source_rows entries.
LMB_TEST_SAMPLES=/path/to/samples go test ./internal/catalog -run TestPackedRealSamples -v
```

Full-catalogue size, sustained replication write amplification, large-artist
browse latency, and long-running memory/WAL behavior remain unmeasured. This
prototype has not established a <10 GB full-catalogue database.

## Optional Zstandard storage

See [compressed-storage.md](compressed-storage.md) for the completed global
export, earlier sample results, and operational limitations. Compression-aware
API tests, real replication packets, rollback, forced process crashes
before/after commit, serialized API reads during a packet, and physical
byte-cap cleanup pass.

Live full-catalogue validation on 2026-10-04:

- Exported 231,717,321 projected rows across 36 tables at sequence 189481;
  physical database size was 8.47 GB including indexes.
- Applied packets 189482–189489: 40,486 projected operations, advancing to
  sequence 189489 in about 99.5 seconds total sync runtime. Physical size
  became 8.71 GB; peak sync process RSS was approximately 662 MiB.
- Independently compared all 5,017 final retained row states from packet
  189486 and all 5,470 from packet 189489 with feed after-images/deletions:
  zero mismatches.
- Full-catalogue `PRAGMA quick_check` returned `ok` after the live updates.
  This validates table/index page structures, not every index-to-row mapping.
- All 14 representative lookup/browse scenarios matched the original server
  baseline for the compared fields consumed by musiclib-rs. Coverage includes
  artist aliases/relations, recordings and track-duration fallbacks, releases,
  release groups, works, URLs, ISRCs, and complete artist browse membership
  (128 recordings, 65 releases, 53 release groups). Order and unused optional
  upstream fields are excluded. This is sampled API parity, not exhaustive
  compatibility with the complete upstream API.
- Fixed recording/group date queries to filter each UNION branch before
  joining release dates. The representative recording lookup decreased from
  11.6 seconds to 62 ms; complete 128-recording browse took 394 ms. These are
  local HTTP measurements after a catalogue scan, not cold-cache benchmarks.
  The web API test suite passed across plain, packed, and Zstandard layouts.

## Full Zstandard compaction (2026-10-04)

- Rebuilt through `VACUUM INTO` at level 19 into a separate compressed file,
  then validated before atomically replacing the active path.
- Size decreased from 8.71 GB to 8.44 GB: 271.5 MB reclaimed (3.12%).
  Rebuild time was 16.8 minutes; validation was additional.
- Exact schema, replication/storage state (packet 189489), and all 36 table
  counts were preserved: 231,735,283 projected rows.
- The latest packet's 5,470 final retained row states matched, full-catalogue
  `quick_check` returned `ok`, and all 14 representative API comparisons had
  zero differences in the compared app-consumed fields.
- Publication retained the original inode until the replacement opened
  successfully, then released it. No extra full-size database was left behind.

## Incremental compressed growth regression (2026-10-04)

- Compressed writes now default to level 19 and zero obsolete bytes on pages
  already being written (`secure_delete=FAST`), including runtime replication.
- Deterministic regression test compares the same inserts/updates against dense
  UUID indexes with and without obsolete-cell clearing; it checks stored rows,
  catalogue structures, and reduced physical file growth.
- Two real packets, 189490–189491 (18,288 projected operations), were replayed
  independently against full-catalogue copies. Previous level-6 policy grew
  by 160.6 MB; clearing obsolete bytes at level 6 grew by 52.8 MB; clearing at
  level 19 grew by 24.4 MB. All variants reached the same sequence and logical
  page count. New policy costs more compression CPU time.
- On the improved full catalogue at packet 189491, all 9,099 final retained
  row states from the last packet matched the feed, full `quick_check` returned
  `ok`, and all 14 representative app-field API comparisons passed.
- Thirty synthetic churn batches, 135,000 operations with no net row growth:
  old policy grew by 2.55 MB, new policy by 69.6 KB. All final row counts and
  structure checks passed. This does not establish month-long live growth.
- `go test ./...` with compression enabled and real packet 189489, and
  `go vet ./...`, passed, including rollback, crash recovery, and API routes.

## Direct COPY dump import (2026-10-04)

- Tar, bzip2 tar, gzip tar, and extracted directories import into plain, packed,
  and Zstandard layouts. A literal COPY fixture covers source/projection column
  ordering, Unicode, escaped tabs/newlines/backslashes, octal/hex escapes,
  literal backslash-N versus SQL NULL, booleans, and UUID redirects.
- The imported API responds correctly and accepts the next replication packet;
  sequence advances atomically and API reads see its updated row.
- Missing/duplicate tables or metadata, schema mismatch, absent/invalid
  replication points, malformed rows, invalid UUID/text/key values, compressed
  checksum failures, and byte-cap failures do not publish a database. Existing
  destinations are preserved. Limited imports cannot serve or replicate.
- A read-only schema-31 PostgreSQL snapshot produced a bounded real COPY
  archive plus independent JSON rows: 849 rows across all 36 retained tables.
  Every projected value matches in all three storage layouts.
- A full official archive import, sustained throughput, and its final physical
  database size have not yet been measured. See [dump-import.md](dump-import.md).

```sh
# Optional real COPY fixture plus <archive>.json oracle from the same snapshot.
LMB_TEST_DUMP=/path/to/bounded-mbdump.tar.bz2 go test ./internal/catalog -run TestRealDumpCOPYProjection -v
```
