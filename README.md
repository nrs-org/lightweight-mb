# lightweight-mb

A compact, read-only MusicBrainz JSON service for musiclib-rs, written in Go
with SQLite. It retains global catalogue coverage while discarding columns and
tables the current app does not use. Standard MusicBrainz dbmirror v2 packets
keep it current without retaining PostgreSQL after bootstrap.

This is a first implementation, validated against a small export from a live
schema-31 mirror and one real replication packet. Full-catalogue size and
performance have not yet been measured. Keep the original mirror until the full
export and application comparison succeed.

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

Budget approximately **20–30 GB for the database**, **30–40 GB for normal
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
SQLite page cache each; `--connections` changes that budget. OS file caching is
additional and does not require loading the whole catalogue into RAM.

## Replication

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
WAL mode lets the API read while the worker writes. Run one replication worker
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
- Browse: recordings, releases, and release-groups credited to an artist, with
  `limit`/`offset` and accurate de-duplicated counts.
- The `inc=` combinations currently used by musiclib-rs: artist aliases;
  credits; relevant URL, artist, recording, and work relationships; release
  tracks; release-group releases; recording releases/media and ISRCs.
- Canonical MBIDs and redirects, partial dates, release status/country,
  release-group primary/secondary types, video flags, per-track credits and
  durations, relationship directions and attributes.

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
