package catalog_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
	"github.com/nrs-org/lightweight-mb/internal/testutil"
)

func applyPacked(t *testing.T, db *sql.DB, seq int, data string) error {
	t.Helper()
	p, e := catalog.ReadPacket(context.Background(), bytes.NewReader(packet(t, 31, seq, data, true)))
	if e != nil {
		return e
	}
	defer p.Close()
	return catalog.ApplyPacket(context.Background(), db, p)
}

func TestPackedSparseUpdatesKeysAndDeletion(t *testing.T) {
	db := testutil.DatabaseStorage(t, true, "packed")
	// Warm the reader cache before changing a block, including nullable fields.
	var name string
	if e := db.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e != nil {
		t.Fatal(e)
	}
	data := operation(1, 1, "recording", "u", map[string]any{"id": 10}, map[string]any{"name": "日本語\nquoted \"title\"\\", "length": nil}) +
		operation(2, 1, "recording", "u", map[string]any{"id": 10}, map[string]any{"comment": "changed twice"}) +
		operation(3, 1, "track", "u", map[string]any{"id": 70}, map[string]any{"artist_credit": 100, "length": nil}) +
		operation(4, 1, "url", "u", map[string]any{"id": 50}, map[string]any{"url": "https://example.org/new"}) +
		operation(5, 1, "recording", "u", map[string]any{"id": 11}, map[string]any{"id": 4097})
	if e := applyPacked(t, db, 101, data); e != nil {
		t.Fatal(e)
	}
	var comment string
	var length sql.NullInt64
	var credit int
	if e := db.QueryRow("SELECT name,comment,length,artist_credit FROM recording WHERE id=10").Scan(&name, &comment, &length, &credit); e != nil {
		t.Fatal(e)
	}
	if name != "日本語\nquoted \"title\"\\" || comment != "changed twice" || length.Valid || credit != 100 {
		t.Fatalf("bad sparse row %q %q %+v %d", name, comment, length, credit)
	}
	if e := db.QueryRow("SELECT artist_credit,length FROM track WHERE id=70").Scan(&credit, &length); e != nil || credit != 100 || length.Valid {
		t.Fatalf("bad track: %d %+v %v", credit, length, e)
	}
	var hash []byte
	if e := db.QueryRow("SELECT url_hash FROM packed_url WHERE id=50").Scan(&hash); e != nil || !bytes.Equal(hash, catalog.URLHash("https://example.org/new")) {
		t.Fatalf("URL index stale: %x %v", hash, e)
	}
	if e := db.QueryRow("SELECT name FROM recording WHERE id=4097").Scan(&name); e != nil || name != "Cover" {
		t.Fatalf("key move lost payload: %q %v", name, e)
	}
	if e := applyPacked(t, db, 102, operation(1, 1, "recording", "d", map[string]any{"id": 4097}, nil)); e != nil {
		t.Fatal(e)
	}
	var n int
	if e := db.QueryRow("SELECT count(*) FROM packed_blocks WHERE table_id=1 AND block_id=4").Scan(&n); e != nil || n != 0 {
		t.Fatalf("empty block retained: %d %v", n, e)
	}
}

func TestPackedRollbackAfterCacheEviction(t *testing.T) {
	db := testutil.DatabaseStorage(t, true, "packed")
	var before int
	if e := db.QueryRow("SELECT count(*) FROM packed_blocks").Scan(&before); e != nil {
		t.Fatal(e)
	}
	data := operation(1, 1, "recording", "u", map[string]any{"id": 10}, map[string]any{"name": "must roll back"})
	for i := 0; i < 40; i++ {
		data += operation(i+2, 1, "recording", "i", nil, map[string]any{"id": (100 + i) * 1024, "gid": fmt.Sprintf("00000000-0000-4000-8000-%012d", 1000+i), "name": "new block", "artist_credit": 100, "length": nil, "comment": "", "video": false})
	}
	data += operation(42, 1, "track", "d", map[string]any{"id": 999999}, nil)
	if e := applyPacked(t, db, 101, data); e == nil {
		t.Fatal("failed packet accepted")
	}
	var name string
	var count int
	if e := db.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e != nil || name != "Original" {
		t.Fatalf("row did not roll back: %q %v", name, e)
	}
	if e := db.QueryRow("SELECT count(*) FROM recording").Scan(&count); e != nil || count != 2 {
		t.Fatalf("inserted keys survived rollback: %d %v", count, e)
	}
	if e := db.QueryRow("SELECT count(*) FROM packed_blocks").Scan(&count); e != nil || count != before {
		t.Fatalf("flushed blocks survived rollback: %d %v", count, e)
	}
	state, e := catalog.State(context.Background(), db)
	if e != nil || state.Sequence != 100 {
		t.Fatalf("sequence advanced: %+v %v", state, e)
	}
}

func TestPackedReadersSeeOnePacketSnapshot(t *testing.T) {
	db := testutil.DatabaseStorage(t, true, "packed")
	db.SetMaxOpenConns(2)
	if _, e := db.Exec("PRAGMA journal_mode=WAL"); e != nil {
		t.Fatal(e)
	}
	ctx := context.Background()
	var seq int
	var dbname, path string
	if e := db.QueryRow("PRAGMA database_list").Scan(&seq, &dbname, &path); e != nil {
		t.Fatal(e)
	}
	readDB, e := catalog.Open(path, false, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer readDB.Close()
	reader, e := readDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		t.Fatal(e)
	}
	defer reader.Rollback()
	var name string
	if e = reader.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e != nil {
		t.Fatal(e)
	}
	if e = applyPacked(t, db, 101, operation(1, 1, "recording", "u", map[string]any{"id": 10}, map[string]any{"name": "after"})); e != nil {
		t.Fatal(e)
	}
	state, e := catalog.State(ctx, reader)
	if e != nil || state.Sequence != 100 {
		t.Fatalf("reader sequence crossed packet: %+v %v", state, e)
	}
	if e = reader.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e != nil || name != "Original" {
		t.Fatalf("reader crossed packet: %q %v", name, e)
	}
	if e = reader.Commit(); e != nil {
		t.Fatal(e)
	}
	if e = readDB.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e != nil || name != "after" {
		t.Fatalf("reader cache stale: %q %v", name, e)
	}
}

func TestPackedBootstrapAndCorruptBlock(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "packed.db")
	snapshot := `{"state":{"schema_sequence":31,"replication_sequence":100,"timestamp":"before"}}` + "\n" +
		`{"table":"musicbrainz.recording","row":{"id":10,"gid":"00000000-0000-4000-8000-000000000010","name":"title","artist_credit":100,"length":null,"comment":"","video":false}}` + "\n" + `{"complete":true}` + "\n"
	if e := catalog.ImportSnapshotStorage(ctx, strings.NewReader(snapshot), path, true, "packed", nil); e != nil {
		t.Fatal(e)
	}
	db, e := catalog.Open(path, true, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var name string
	if e = db.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e != nil || name != "title" {
		t.Fatalf("bootstrap unreadable %q %v", name, e)
	}
	if _, e = db.Exec("UPDATE packed_blocks SET data=X'00010203'"); e != nil {
		t.Fatal(e)
	}
	if e = db.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e == nil {
		t.Fatal("corrupt block accepted")
	}
}

// Optional, bounded benchmark against the three 50k-row SQLite samples from
// the compression experiment. No Docker access, full snapshot, or new deps.
func TestPackedRealSamples(t *testing.T) {
	dir := os.Getenv("LMB_TEST_SAMPLES")
	if dir == "" {
		t.Skip("set LMB_TEST_SAMPLES to the sample directory")
	}
	statsData, e := os.ReadFile(filepath.Join(dir, "report.json"))
	if e != nil {
		t.Fatal(e)
	}
	var stats []struct {
		Table string `json:"table"`
		Rows  int64  `json:"estimated_source_rows"`
	}
	if e = json.Unmarshal(statsData, &stats); e != nil {
		t.Fatal(e)
	}
	for _, stat := range stats {
		t.Run(stat.Table, func(t *testing.T) {
			source, e := sql.Open("sqlite3", "file:"+filepath.Join(dir, stat.Table+".sqlite")+"?mode=ro")
			if e != nil {
				t.Fatal(e)
			}
			defer source.Close()
			tbl, ok := catalog.LookupTable("musicbrainz." + stat.Table)
			if !ok {
				t.Fatal("unknown table")
			}
			db := testutil.DatabaseStorage(t, false, "packed")
			var basePages int64
			if e = db.QueryRow("PRAGMA page_count").Scan(&basePages); e != nil {
				t.Fatal(e)
			}
			indexes, e := db.Query("SELECT name FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL")
			if e != nil {
				t.Fatal(e)
			}
			names := []string{}
			for indexes.Next() {
				var name string
				if e = indexes.Scan(&name); e != nil {
					t.Fatal(e)
				}
				names = append(names, name)
			}
			if e = indexes.Err(); e != nil {
				t.Fatal(e)
			}
			indexes.Close()
			for _, name := range names {
				if _, e = db.Exec("DROP INDEX " + catalog.Quote(name)); e != nil {
					t.Fatal(e)
				}
			}
			if _, e = db.Exec("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF"); e != nil {
				t.Fatal(e)
			}
			tx, e := db.BeginTx(context.Background(), nil)
			if e != nil {
				t.Fatal(e)
			}
			defer tx.Rollback()
			writer, e := catalog.NewRowWriter(context.Background(), tx)
			if e != nil {
				t.Fatal(e)
			}
			rows, e := source.Query("SELECT * FROM data ORDER BY id")
			if e != nil {
				t.Fatal(e)
			}
			n := int64(0)
			for rows.Next() {
				vs := make([]any, len(tbl.Columns))
				ptrs := make([]any, len(vs))
				for i := range vs {
					ptrs[i] = &vs[i]
				}
				if e = rows.Scan(ptrs...); e != nil {
					t.Fatal(e)
				}
				if e = writer.Insert(tbl, vs); e != nil {
					t.Fatal(e)
				}
				n++
			}
			if e = rows.Err(); e != nil {
				t.Fatal(e)
			}
			rows.Close()
			if e = writer.Flush(); e != nil {
				t.Fatal(e)
			}
			if e = tx.Commit(); e != nil {
				t.Fatal(e)
			}
			if e = catalog.CreateIndexes(context.Background(), db); e != nil {
				t.Fatal(e)
			}
			var pages, size int64
			if e = db.QueryRow("PRAGMA page_count").Scan(&pages); e != nil {
				t.Fatal(e)
			}
			if e = db.QueryRow("PRAGMA page_size").Scan(&size); e != nil {
				t.Fatal(e)
			}
			plain, e := os.Stat(filepath.Join(dir, stat.Table+".sqlite"))
			if e != nil {
				t.Fatal(e)
			}
			allocated := (pages - basePages) * size
			t.Logf("%s: %d rows; plain=%d packed_incremental=%d packed_total=%d ratio=%.3f extrapolated=%.3fGB", stat.Table, n, plain.Size(), allocated, pages*size, float64(allocated)/float64(plain.Size()), float64(allocated)*float64(stat.Rows)/float64(n)/1e9)
			want, e := source.Query("SELECT * FROM data ORDER BY id")
			if e != nil {
				t.Fatal(e)
			}
			defer want.Close()
			got, e := db.Query("SELECT * FROM " + catalog.Quote(tbl.Name) + " ORDER BY id")
			if e != nil {
				t.Fatal(e)
			}
			defer got.Close()
			read := func(rows *sql.Rows) []any {
				vs := make([]any, len(tbl.Columns))
				ptrs := make([]any, len(vs))
				for i := range vs {
					ptrs[i] = &vs[i]
				}
				if e := rows.Scan(ptrs...); e != nil {
					t.Fatal(e)
				}
				return vs
			}
			for want.Next() {
				if !got.Next() {
					t.Fatal("packed row missing")
				}
				a, b := read(want), read(got)
				if !reflect.DeepEqual(a, b) {
					t.Fatalf("roundtrip mismatch: %v != %v", a, b)
				}
			}
			if got.Next() {
				t.Fatal("extra packed row")
			}
			if e = want.Err(); e != nil {
				t.Fatal(e)
			}
			if e = got.Err(); e != nil {
				t.Fatal(e)
			}
		})
	}
}
