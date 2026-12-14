# lightweight-mb

A compact, read-only MusicBrainz JSON service for musiclib-rs, written in Go
with SQLite. It retains global catalogue coverage while discarding columns and
tables the current app does not use. Standard MusicBrainz dbmirror v2 packets
keep it current without retaining PostgreSQL after bootstrap.

Bootstrap accepts either an existing PostgreSQL mirror (`export`) or an
official core MusicBrainz dump (`import-dump`). Direct archive import does not
require PostgreSQL or Docker.

The global catalogue, real replication packets, and the current
application's retained fields have been validated against the schema-31 mirror.
The default plain layout needs about 20 GB. The compressed layout is
experimental and no longer recommended (see below). See
[compressed storage](docs/compressed-storage.md) for its measured sizes and
[server benchmarks](docs/server-benchmark.md) for response time, CPU, and memory
comparisons against the original Docker stack.

## Build

Go 1.25+ and a C compiler are required. The only external Go dependency is
`github.com/mattn/go-sqlite3`; SQLite is compiled into the executable.

```sh
nix develop                 # optional Nix development shell
make build
make test
make check
```

The stripped initial Linux executable is about 8.4 MiB. There are no Rust build
artifacts. Go's build/module caches are outside the repository by default.

## Bootstrap from a dump

```sh
mkdir -p data
bin/lightweight-mb import-dump --db data/musicbrainz-from-dump.db /path/to/mbdump.tar.bz2
bin/lightweight-mb inspect --db data/musicbrainz-from-dump.db
```

This streams the core archive directly into the retained projection, including
its replication state. It also accepts extracted dump directories, uncompressed
tar, and gzip tar; supports `--storage plain|packed|zstd`; and uses the export's
disk safeguards and atomic publication. No full archive extraction is needed.
Only schema-31 dumps with valid replication metadata and all retained table
files are accepted. See [docs/dump-import.md](docs/dump-import.md) for compressed
imports, disk budgeting, and replication commands.

## Bootstrap from the existing mirror

```sh
mkdir -p data
bin/lightweight-mb export --db data/musicbrainz.db \
  --docker-container musicbrainz-docker-db-1
bin/lightweight-mb inspect --db data/musicbrainz.db
```

The exporter uses `docker exec ... psql` with one repeatable-read, read-only
PostgreSQL transaction. Source rows and replication state come from the same
snapshot. Nothing in PostgreSQL is changed. An incomplete or failed export is
never published, and an existing destination is never overwritten. Export to a
new filename for a replacement snapshot.

The output directory must already exist. A long source snapshot can retain
PostgreSQL's old row versions while replication writes continue; bootstrap
during a quiet period or pause the source replication job for its duration.

For the default plain layout, budget approximately **20–30 GB for the database**, **30–40 GB for normal
operation**, and extra space for index construction, another snapshot, or full
compaction. These are estimates, not measurements of a complete export. The
existing mirror remains on disk during bootstrap. An external disk is useful
when the current drive has insufficient free space.

Other options:

```sh
# Connect using local psql and its usual PGHOST/PGPORT/PGPASSWORD variables.
bin/lightweight-mb export --docker-container '' --postgres-db musicbrainz_db \
  --postgres-user musicbrainz --db data/musicbrainz.db

# Validate source column definitions without exporting the full catalogue.
# This sample deliberately CANNOT be served or replicated.
bin/lightweight-mb export --limit 200 --db data/diagnostic.db

# Review the exact allowlist and source transaction before running an export.
bin/lightweight-mb export-sql
```

## Experimental compressed storage

> **Not recommended.** Compressed pages work poorly with incremental
> replication updates, so the maintained setup uses the default plain layout
> (about 20 GB for the global catalogue, plus the WAL file). The sizes in this
> section describe the compressed layout and are kept for reference.

`export --storage zstd` compresses table and index pages through an optional
Zstandard SQLite extension. The server can query it directly and apply normal
MusicBrainz replication packets. Build with `make compression`, then run
`serve --sync-interval 1h` to use parallel readers and coordinated replication. The source mirror is read-only during export.

The completed global export contains **231,717,321 projected rows across 36
tables in 8.47 GB** (7.89 GiB), including indexes. Applying eight subsequent
live packets grew it to **8.71 GB**; a verified level-19 compaction reduced it
to **8.44 GB**. A 2 GiB filesystem reserve is enabled by
default for exports, and `--max-bytes` can cap the compressed main file. Extra space is
needed for sorting, journals, and replication staging. See
[docs/compressed-storage.md](docs/compressed-storage.md) for build/use commands,
measurements, and the exclusive-locking constraint.

Compressed writes default to level 19 and clear obsolete bytes on pages being
updated. In a two-packet full-catalogue comparison, this reduced physical growth
from 161 MB to 24 MB without rebuilding, with more compression CPU time.
`LMB_ZSTD_LEVEL=6` opts into faster writes. See the measurements and limits below.

The earlier `--storage packed` payload-only prototype remains available. It
leaves large lookup indexes uncompressed and extrapolates to 9.5 GB for just
three tables; see [docs/packed-storage.md](docs/packed-storage.md). Both optional
layouts auto-detect in `serve`, `sync`, `apply`, and `inspect`. Plain remains the
default.

## Serve musiclib-rs

```sh
bin/lightweight-mb serve --db data/musicbrainz.db --listen 127.0.0.1:5001
```

Set musiclib-rs's existing provider base URL to:

```sh
MUSICBRAINZ_BASE_URL=http://127.0.0.1:5001/ws/2
```

`GET /healthz` returns schema and replication sequence. No application code
changes are needed. Default serving uses eight read connections with a 16 MiB
SQLite page cache each. Compressed readers also have an 8 MiB outer SQLite cache;
packed readers have a 2 MiB decoded-block cache per connection. `--connections`
changes the pool size and memory budget. OS file caching is additional and does
not require loading the whole catalogue into RAM.

## Replication

For compressed Zstandard storage, use `serve --sync-interval 1h` and set the
token below before starting the server. Standalone `sync`/`apply` require the
compressed server to be stopped. Integrated sync downloads packets while serving
reads, then drains and closes readers for each apply before reopening the pool.
The separate-worker examples here apply to
plain and packed storage.

Use the same MetaBrainz Live Data Feed token as the existing mirror. Put it in
the environment, rather than passing it as a command-line argument:

```sh
export METABRAINZ_ACCESS_TOKEN="$(cat ~/dev/musicbrainz-docker/local/secrets/metabrainz_access_token)"

# Catch up once; suitable for an hourly timer/cron job.
bin/lightweight-mb sync --db data/musicbrainz.db

# Or run a separate polling worker alongside the API server.
bin/lightweight-mb sync --db data/musicbrainz.db --interval 1h

# Inspect or apply a downloaded packet.
bin/lightweight-mb packet-info replication-189455-v2.tar.bz2
bin/lightweight-mb apply --db data/musicbrainz.db replication-189455-v2.tar.bz2
```

The worker downloads and decompresses into a disposable SQLite staging file
under the OS temporary directory. It retains only allowlisted operations,
decodes PostgreSQL COPY escaping before JSON, accepts six- and eight-column v2
change rows, and orders transactions/operations as upstream does. Staging and
database caches are bounded; the packet is not held as a large in-memory list.

Each complete packet applies in one SQLite transaction, including its sequence
and timestamp. Schema mismatches, sequence gaps/replays, missing updated/deleted
rows, malformed packets, and interrupted downloads fail without advancing the
mirror. Sparse updates preserve unchanged columns; unknown fields/tables are
discarded. Redirects and compound source keys are retained. Each API request
uses a read transaction, so it sees one complete mirror state.

Release dates and artist browsing are queried from replicated source rows;
there are no independently refreshed discography or date caches to drift.
For plain/packed storage, WAL mode lets the API read while the worker writes. Run one replication worker
per database, on the same host/local filesystem as the API. Do not place the
SQLite file on a network filesystem. Long-lived readers or very large catch-up
packets can increase WAL disk use. Run catch-up regularly.

The initial projection supports upstream **schema sequence 31**. A future
MusicBrainz schema change stops replication and requires reviewing the
projection and migrating/rebuilding the database. The current worker retries
transient HTTP errors, but ultimately exits on failure; configure restart-on-
failure if running it as a daemon. It does not perform arbitrary backward undo.

## Supported API surface

- Lookup: artist, recording, release, release-group, work, URL (MBID or exact
  `resource=`), and ISRC.
- Browse: recordings, releases, and release-groups credited to an artist, and
  recordings linked to a work (`recording?work=`), with `limit`/`offset` and
  accurate de-duplicated counts.
- The `inc=` combinations currently used by musiclib-rs: artist aliases;
  credits; relevant URL, artist, recording, and work relationships (including
  work `artist-rels`); release tracks; release-group releases; recording
  releases/media and ISRCs.
- Canonical MBIDs and redirects, partial dates, release status/country and
  `cover-art-archive` summary (`artwork`, `front`, `back`, `darkened`, `count`),
  release-group primary/secondary types, work `language`/`languages`, video
  flags, per-track credits and durations, relationship directions, dates,
  `type-id`, `source-credit`/`target-credit`, and attributes (`attribute-ids`,
  `attribute-values`, `attribute-credits`).

Only JSON is implemented. Search, editing, unrelated entities, and unrequested
metadata are outside scope. Unsupported parameters fail explicitly. This is
compatibility with the current musiclib-rs workload, not the whole public API.

Browse pagination has stable name/ID ordering rather than MusicBrainz's exact
ICU/date/catalog-number sorting. Embedded release lists currently cap at 25
with stable numeric-ID ordering; heavily reissued recordings/groups should be
included in the later full-mirror parity check. Records are retained globally,
including numeric keys required by replication, even where those keys never
appear in an API response. Small relationship/type rows are retained to handle
later link/type changes without having to retrieve discarded dependencies.

See [docs/projection.md](docs/projection.md) for retained/dropped data and
[docs/validation.md](docs/validation.md) for the checks already performed and
the remaining rollout checks.
