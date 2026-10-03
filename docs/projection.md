# Projection and synchronization

`internal/catalog/schema.go` is the explicit source-table/column allowlist used
by both bootstrap and incremental replication. Source primary keys are copied
unchanged. Public MBIDs occupy 16-byte BLOBs rather than 36-character strings.
One integer primary key uses SQLite's rowid; compound/BLOB/string primary keys
use WITHOUT ROWID tables. Secondary indexes exist only for supported lookups
and joins.

Retained:

- Artists: MBID, numeric ID, name, disambiguation, artist alias names/primary
  flags. No geography, gender, life spans, sort names, or unused alias metadata.
- Recordings: MBID, numeric ID, title, artist credit, aggregate duration,
  disambiguation, video flag. No recording aliases, ratings, or tags.
- Releases/groups: identity, title, credits, disambiguation, status/types,
  group membership, release-country/unknown-country dates. Group first-release
  date is derived from current release events. No barcode, packaging, language,
  script, cover-art metadata, or unused aliases.
- Credits: ordered artist/name/join-phrase rows. The redundant credit entity's
  MBID, display-name concatenation, reference counters, and timestamps are
  omitted.
- Media/tracks: numeric keys, positions, counts, titles, credits, recordings,
  durations and the data-track flag. No track/medium MBID indexes; no track
  printed number, medium format/name, or edit metadata. Data tracks/pregaps
  remain identifiable so they do not silently become ordinary track children.
- URLs/ISRCs: mappings and identifiers; URLs of all domains remain usable,
  including unrecognized domains returned as unknown_url by musiclib-rs.
- Works: identity/title and relationships required for originals, covers,
  remixes, arrangements, and orchestrations.
- Artist-recording and selected entity-URL relationship tables; recording-work,
  recording-recording and work-work tables; their link/type/attribute names.
- Redirects for all six lookup entity kinds.

Discarded entirely: editing/user/session infrastructure, search indexes,
statistics, annotations, tags/ratings/genres, cover-art databases, unrelated
entity tables, derived artist-release/release-group lookup tables,
recording_meta, recording_first_release_date, and unused metadata columns.

The primary source rows needed to derive date and browse results are kept.
For ordinary artist browsing, membership is the entity's artist credit, as in
MusicBrainz's default non-VA browse calls. Track-only artist participation and
artist-to-recording relationships do not get mixed into that browse result.
musiclib-rs fetches relationship appearances through its separate source.

No SQL foreign keys/triggers try to recreate the entire upstream schema.
Upstream packet transactions may temporarily insert a reference before its
target; the API never sees this intermediate state because a whole packet
commits atomically. Updates/deletes of retained rows must match an existing
source key; mismatches stop the worker rather than silently corrupt state.

Future app fields can be added by extending the allowlist and re-exporting.
Dropping data is an intentional product constraint, not a promise to support
every future musiclib-rs feature with the original projection.
