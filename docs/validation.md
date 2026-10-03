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

The prototype is working and replication-tested, but the complete-catalogue
rollout and performance checks are pending.
