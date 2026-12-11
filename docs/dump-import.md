# Import an official MusicBrainz dump

`import-dump` bootstraps directly from the official MusicBrainz dump archives:
`mbdump.tar.bz2` (core), `mbdump-derived.tar.bz2` (`release_meta`), and
`mbdump-cover-art-archive.tar.bz2` (`cover_art_archive.cover_art` and
`cover_art_archive.cover_art_type`). PostgreSQL, Docker, and an extracted copy
of the archives are not required. The importer streams PostgreSQL COPY text,
retains the same 44-table projection as a live export, and discards unused
tables and columns.

Download those three archives from the same snapshot in the
[official dataset downloads](https://musicbrainz.org/doc/MusicBrainz_Database/Download).
This projection does not need edit-history, editor, search, or stats dumps. It
expects schema sequence **31** and verifies that all provided archives share the
same `REPLICATION_SEQUENCE`.

## Compressed database

```sh
cd ~/dev/nrs-org/lightweight-mb
make build compression
mkdir -p data data/import-tmp

# Flags precede the archive paths. Choose a destination that does not exist.
TMPDIR="$PWD/data/import-tmp" SQLITE_TMPDIR="$PWD/data/import-tmp" LMB_ZSTD_LEVEL=19 \
  bin/lightweight-mb import-dump --storage zstd \
  --max-bytes 19000000000 --reserve-bytes 2147483648 \
  --db data/musicbrainz-from-dump.db \
  /path/to/mbdump.tar.bz2 /path/to/mbdump-derived.tar.bz2 /path/to/mbdump-cover-art-archive.tar.bz2

bin/lightweight-mb inspect --db data/musicbrainz-from-dump.db

# Use the existing Live Data Feed token; it is not required for the import.
export METABRAINZ_ACCESS_TOKEN="$(cat ~/dev/musicbrainz-docker/local/secrets/metabrainz_access_token)"
bin/lightweight-mb serve --db data/musicbrainz-from-dump.db --sync-interval 1h
```

Set musiclib-rs's `MUSICBRAINZ_BASE_URL` to
`http://127.0.0.1:5001/ws/2`. The compressed server shares one connection with
its replication worker. See [compressed-storage.md](compressed-storage.md).

The archive's `SCHEMA_SEQUENCE`, `REPLICATION_SEQUENCE`, and `TIMESTAMP` files
are authoritative. Import preserves that replication point; sync starts with
the next packet. Missing/empty replication metadata or a different schema is
rejected. Replication requires the intervening packets to remain available
from the feed, so use a recent dump.

## Other inputs and layouts

```sh
# Plain SQLite needs only the normal Go/C build, without the extension.
bin/lightweight-mb import-dump --db data/musicbrainz-from-dump.db /path/to/mbdump.tar.bz2

# An already extracted directory also works. It contains the three metadata
# files and mbdump/<table> files (or table files directly beside the metadata).
bin/lightweight-mb import-dump --db data/musicbrainz-from-dump.db /path/to/extracted-dump

# A bounded diagnostic; deliberately cannot serve or replicate.
bin/lightweight-mb import-dump --limit 25 --db data/dump-diagnostic.db /path/to/mbdump.tar.bz2
```

Uncompressed tar and gzip tar archives containing the same files are supported,
with compression detected from file contents. `--storage packed` is also
available. Arbitrary `pg_dump` SQL/custom-format backups, JSON dumps, xz
archives, and stdin are not accepted by this command.

## Disk use and validation

Memory is bounded by one COPY row, storage caches, and the compressor. There is
no intermediate full-size PostgreSQL or uncompressed SQLite database. Reading
a compressed tar still requires decompressing unused table entries as the
stream advances. Standard archives put metadata first; a reordered archive
with metadata at the end requires another read before importing its rows.

Budget for the downloaded archive **plus** the output database, index-sort
files, and journals. `--max-bytes` caps the output main file, not total disk
use; `--reserve-bytes` checks the destination and OS temporary filesystem.
Direct-dump imports follow source row order, which can affect page occupancy
and compressed size. The full PostgreSQL export measured 8.47 GB, but a full
official archive import has not yet been benchmarked.

All 44 retained table files must be present; an empty table file is allowed.
The importer checks COPY column counts, retained value types and escaping,
UUIDs, duplicate retained entries, and compression checksums. It constructs
indexes before atomically publishing the completed database. Failed imports
remove their temporary database and never overwrite an existing destination.
No archive entries are extracted to filesystem paths.

Tests cover plain, packed, and Zstandard layouts; tar, bzip2, gzip, and directory
inputs; metadata at the end; Unicode/escaping/nulls/booleans; API lookup and
redirects; applying the next replication packet; size-cap failures during
schema/index creation; malformed metadata/rows; and corrupt compression trailers.
An additional bounded live COPY fixture verifies every projected value from
849 source rows across all 36 tables. This is not a full archive import benchmark.

The positional COPY mapping is pinned in `internal/catalog/dump_columns.go`,
verified against schema 31 of
[musicbrainz-server revision 81be870a](https://github.com/metabrainz/musicbrainz-server/tree/81be870a113021ce0329f7ecd3893ea67196372c).
It must be reviewed alongside the projection when upgrading schemas.
