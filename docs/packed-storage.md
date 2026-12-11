# Experimental packed storage

Enable with `export --storage packed`. The default remains `plain`. Both
formats use the same API and replication worker, and neither modifies the
PostgreSQL source during export. There is no in-place conversion command.

## Layout

The physical `packed_recording`, `packed_track`, and `packed_url` tables keep
source numeric IDs and the keys required for joins and indexed lookups:

- Recording: ID, binary MBID, artist-credit ID.
- Track: ID, medium ID, position, recording ID.
- URL: ID, binary MBID, and an eight-byte SHA-256 prefix of the resource URL.

Other projected fields use a versioned binary encoding in zlib-compressed BLOBs
in `packed_blocks`. A block covers 1,024 consecutive source numeric IDs, with
missing/deleted rows allowed. Blocks use table ID plus source-ID range as their
key. Unrelated tables retain their existing layout. SQL views present the
original recording/track/URL column names to the API.

The bundled SQLite driver registers `lmb_field`, which decodes fields from a
block. The read cache is bounded to approximately 2 MiB per connection and
keys entries by table, block range, and compressed-content SHA-256. A committed
update cannot reuse an old cached value. URL hashes are candidate indexes;
lookup always verifies the complete URL to handle collisions correctly.

The replication writer uses a transaction-local cache, targeting 8 MiB and
at most 32 resident blocks, plus transient space for the current block. Dirty
blocks are flushed on eviction and before committing the packet. Numeric keys,
URL hashes, compressed payloads, and replication sequence all commit together.
No write cache survives rollback. Very large blocks are rejected; decoded
streams are limited to 16 MiB and validate their header, scalar encoding,
record count, offsets, and zlib checksum.

Bootstrap orders packed source tables by ID to fill each block in a bounded
stream. It writes directly to the unpublished destination SQLite database;
it does not first create a complete uncompressed copy. `--max-bytes` caps the
main database via SQLite's page-count limit. Sort temporaries and subsequent
WAL files require additional space.

## Measured first prototype

Measured on 2026-10-04. Each table uses 64 complete source-ID blocks selected
from page-sampled anchor rows in the existing PostgreSQL mirror. Both layouts
receive identical source values. Index construction is deferred. Packed sizes
subtract the shared empty-schema baseline. GB are decimal.

| Table | Rows checked | Plain sample | Packed incremental | Ratio | Extrapolated packed GB |
|---|---:|---:|---:|---:|---:|
| Track | 63,423 | 5,009,408 bytes | 4,382,720 bytes | 0.875 | 3.875 |
| Recording | 56,822 | 5,509,120 bytes | 5,050,368 bytes | 0.917 | 3.578 |
| URL | 61,835 | 9,392,128 bytes | 5,840,896 bytes | 0.622 | 2.050 |
| Combined | 182,080 | | | | **9.503** |

Every projected value round-tripped through the logical SQL views. Row counts
used for extrapolation are PostgreSQL estimates from 2026-10-03 and may be
stale. Block selection is not a uniformly random entity sample; actual
compression and index occupancy vary. The remaining tables are excluded.

The earlier roughly 6.8 GB estimate for these tables compressed SQLite pages
offline, including their indexes. This serving prototype compresses payloads
while leaving lookup/index pages uncompressed. Consequently the earlier
number does not describe this implementation. Sparse page samples also make
fixed source-ID blocks mostly empty and can make the packed layout larger;
the complete-block sample avoids that particular artifact.

**The prototype works but does not yet establish a <10 GB full catalogue.**
The next space reductions need to address index/key storage or use a tested
compression-aware SQLite page layer. Large artist browsing can also incur
extra decompression for title sorting. Measure those costs before replacing
the original mirror.

The optional [Zstandard page layer](compressed-storage.md) now implements that
next experiment and compresses lookup/index pages as well as row payloads.
