package catalog

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	_ "github.com/mattn/go-sqlite3"
	"net/url"
	"path/filepath"
	"strings"
)

const SchemaSequence = 31
const FormatVersion = 1

type Table struct {
	Name       string
	Columns    []string
	Definition string
	Keys       []string
	Indexes    []string
}

func table(name, definition, keys string, indexes ...string) Table {
	cols := []string{}
	for _, d := range strings.Split(definition, ",") {
		cols = append(cols, strings.Fields(strings.TrimSpace(d))[0])
	}
	return Table{name, cols, definition, strings.Split(keys, ","), indexes}
}

// This manifest is shared by bootstrap and replication. Columns absent here
// are deliberately discarded; source primary keys are always retained.
var Tables = []Table{
	table("artist", "id INTEGER,gid BLOB NOT NULL,name TEXT NOT NULL,comment TEXT NOT NULL", "id", "UNIQUE(gid)"),
	table("artist_alias", "id INTEGER,artist INTEGER NOT NULL,name TEXT NOT NULL,primary_for_locale INTEGER NOT NULL", "id", "(artist)"),
	table("recording", "id INTEGER,gid BLOB NOT NULL,name TEXT NOT NULL,artist_credit INTEGER NOT NULL,length INTEGER,comment TEXT NOT NULL,video INTEGER NOT NULL", "id", "UNIQUE(gid)", "(artist_credit)"),
	table("release", "id INTEGER,gid BLOB NOT NULL,name TEXT NOT NULL,artist_credit INTEGER NOT NULL,release_group INTEGER NOT NULL,status INTEGER,comment TEXT NOT NULL", "id", "UNIQUE(gid)", "(artist_credit)", "(release_group)"),
	table("release_group", "id INTEGER,gid BLOB NOT NULL,name TEXT NOT NULL,artist_credit INTEGER NOT NULL,type INTEGER,comment TEXT NOT NULL", "id", "UNIQUE(gid)", "(artist_credit)"),
	table("work", "id INTEGER,gid BLOB NOT NULL,name TEXT NOT NULL", "id", "UNIQUE(gid)"),
	table("artist_credit_name", "artist_credit INTEGER NOT NULL,position INTEGER NOT NULL,artist INTEGER NOT NULL,name TEXT NOT NULL,join_phrase TEXT NOT NULL", "artist_credit,position", "(artist,artist_credit)"),
	table("medium", "id INTEGER,release INTEGER NOT NULL,position INTEGER NOT NULL,track_count INTEGER NOT NULL", "id", "(release,position)"),
	table("track", "id INTEGER,medium INTEGER NOT NULL,position INTEGER NOT NULL,name TEXT NOT NULL,artist_credit INTEGER NOT NULL,recording INTEGER NOT NULL,length INTEGER,is_data_track INTEGER NOT NULL", "id", "(medium,position)", "(recording)"),
	table("url", "id INTEGER,gid BLOB NOT NULL,url TEXT NOT NULL", "id", "UNIQUE(gid)", "(url)"),
	table("isrc", "id INTEGER,recording INTEGER NOT NULL,isrc TEXT NOT NULL", "id", "(isrc,recording)", "(recording)"),
	table("release_country", "release INTEGER NOT NULL,country INTEGER NOT NULL,date_year INTEGER,date_month INTEGER,date_day INTEGER", "release,country"),
	table("release_unknown_country", "release INTEGER,date_year INTEGER,date_month INTEGER,date_day INTEGER", "release"),
	table("iso_3166_1", "code TEXT NOT NULL,area INTEGER NOT NULL", "code", "(area)"),
	table("release_status", "id INTEGER,name TEXT NOT NULL", "id"),
	table("release_group_primary_type", "id INTEGER,name TEXT NOT NULL,child_order INTEGER NOT NULL", "id"),
	table("release_group_secondary_type", "id INTEGER,name TEXT NOT NULL,child_order INTEGER NOT NULL", "id"),
	table("release_group_secondary_type_join", "release_group INTEGER NOT NULL,secondary_type INTEGER NOT NULL", "release_group,secondary_type"),
	table("link", "id INTEGER,link_type INTEGER NOT NULL", "id"),
	table("link_type", "id INTEGER,name TEXT NOT NULL", "id"),
	table("link_attribute_type", "id INTEGER,name TEXT NOT NULL", "id"),
	table("link_attribute", "link INTEGER NOT NULL,attribute_type INTEGER NOT NULL", "link,attribute_type"),
}

func init() {
	for _, n := range []string{"l_artist_recording", "l_artist_url", "l_recording_url", "l_release_url", "l_release_group_url", "l_recording_work", "l_recording_recording", "l_work_work"} {
		Tables = append(Tables, table(n, "id INTEGER,link INTEGER NOT NULL,entity0 INTEGER NOT NULL,entity1 INTEGER NOT NULL", "id", "(entity0)", "(entity1)"))
	}
	for _, n := range []string{"artist", "recording", "release", "release_group", "work", "url"} {
		Tables = append(Tables, table(n+"_gid_redirect", "gid BLOB NOT NULL,new_id INTEGER NOT NULL", "gid"))
	}
}

func LookupTable(name string) (Table, bool) {
	if !strings.HasPrefix(name, "musicbrainz.") {
		return Table{}, false
	}
	name = strings.TrimPrefix(name, "musicbrainz.")
	for _, t := range Tables {
		if t.Name == name {
			return t, true
		}
	}
	return Table{}, false
}

func Quote(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func quoted(cols []string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = Quote(c)
	}
	return strings.Join(out, ",")
}

func ParseMBID(s string) ([]byte, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return nil, fmt.Errorf("invalid MBID")
	}
	b, e := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	if e != nil || len(b) != 16 {
		return nil, fmt.Errorf("invalid MBID")
	}
	return b, nil
}
func MBID(v any) string {
	b, ok := v.([]byte)
	if !ok || len(b) != 16 {
		return ""
	}
	s := hex.EncodeToString(b)
	return s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:]
}

func Open(path string, write bool, connections int) (*sql.DB, error) {
	abs, e := filepath.Abs(path)
	if e != nil {
		return nil, e
	}
	u := url.URL{Scheme: "file", Path: abs}
	q := url.Values{}
	if write {
		q.Set("mode", "rw")
		q.Set("_txlock", "immediate")
		q.Set("_cache_size", "-65536")
	} else {
		q.Set("mode", "ro")
		q.Set("_query_only", "true")
		q.Set("_cache_size", "-16384")
	}
	q.Set("_busy_timeout", "10000")
	u.RawQuery = q.Encode()
	db, e := sql.Open("sqlite3", u.String())
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(connections)
	db.SetMaxIdleConns(connections)
	if e = db.Ping(); e != nil {
		db.Close()
		return nil, e
	}
	if _, e = State(context.Background(), db); e != nil {
		db.Close()
		return nil, e
	}
	if write {
		if _, e = db.Exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL"); e != nil {
			db.Close()
			return nil, e
		}
	}
	return db, nil
}

type Queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}
type MirrorState struct {
	Schema    int64  `json:"schema_sequence"`
	Sequence  int64  `json:"replication_sequence"`
	Timestamp string `json:"timestamp"`
}

func State(ctx context.Context, q Queryer) (MirrorState, error) {
	var s MirrorState
	var v, ready int
	e := q.QueryRowContext(ctx, "SELECT format_version,schema_sequence,replication_sequence,timestamp,ready FROM mirror_state WHERE id=1").Scan(&v, &s.Schema, &s.Sequence, &s.Timestamp, &ready)
	if e != nil {
		return s, fmt.Errorf("read mirror state: %w", e)
	}
	if v != FormatVersion || ready != 1 || s.Schema != SchemaSequence {
		return s, fmt.Errorf("unsupported or incomplete database: format=%d schema=%d ready=%d", v, s.Schema, ready)
	}
	return s, nil
}

func Create(ctx context.Context, db *sql.DB) error {
	if _, e := db.ExecContext(ctx, `CREATE TABLE mirror_state(id INTEGER PRIMARY KEY CHECK(id=1),format_version INTEGER NOT NULL,schema_sequence INTEGER NOT NULL,replication_sequence INTEGER NOT NULL,timestamp TEXT NOT NULL,ready INTEGER NOT NULL)`); e != nil {
		return e
	}
	for _, t := range Tables {
		def := t.Definition
		suffix := ""
		if len(t.Keys) == 1 && strings.HasPrefix(def, t.Keys[0]+" INTEGER") {
			def = strings.Replace(def, t.Keys[0]+" INTEGER", t.Keys[0]+" INTEGER PRIMARY KEY", 1)
		} else {
			def += ",PRIMARY KEY(" + quoted(t.Keys) + ")"
			suffix = " WITHOUT ROWID"
		}
		if _, e := db.ExecContext(ctx, "CREATE TABLE "+Quote(t.Name)+"("+def+")"+suffix); e != nil {
			return fmt.Errorf("create %s: %w", t.Name, e)
		}
	}
	return nil
}
func CreateIndexes(ctx context.Context, db *sql.DB) error {
	for _, t := range Tables {
		for i, idx := range t.Indexes {
			unique := ""
			if strings.HasPrefix(idx, "UNIQUE") {
				unique = "UNIQUE "
				idx = strings.TrimPrefix(idx, "UNIQUE")
			}
			if _, e := db.ExecContext(ctx, fmt.Sprintf("CREATE %sINDEX %s ON %s%s", unique, Quote(fmt.Sprintf("%s_idx%d", t.Name, i)), Quote(t.Name), idx)); e != nil {
				return e
			}
		}
	}
	_, e := db.ExecContext(ctx, "ANALYZE")
	return e
}
