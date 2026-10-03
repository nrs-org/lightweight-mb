package catalog

import (
	"bytes"
	"compress/bzip2"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// Opt-in feed integration test. Reconstruct only the rows touched by a real
// packet from their first before-image, apply the packet, and compare every
// projected final row with its last feed after-image. Never alters PostgreSQL.
func TestRealReplicationPacket(t *testing.T) {
	path := os.Getenv("LMB_TEST_PACKET")
	if path == "" {
		t.Skip("set LMB_TEST_PACKET to a real v2 .tar.bz2 packet")
	}
	ctx := context.Background()
	f, e := os.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	p, e := ReadPacket(ctx, bzip2.NewReader(f))
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	db, e := sql.Open("sqlite3", filepath.Join(t.TempDir(), "mirror.db")+"?_txlock=immediate")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if e = Create(ctx, db); e != nil {
		t.Fatal(e)
	}
	if e = CreateIndexes(ctx, db); e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("INSERT INTO mirror_state VALUES(1,?,?,?,?,1)", FormatVersion, p.Schema, p.Sequence-1, "before"); e != nil {
		t.Fatal(e)
	}
	type expectedRow struct {
		table  Table
		values []any
	}
	initial := map[string]bool{}
	expected := map[string]expectedRow{}
	key := func(tbl Table, r RawRow) string {
		vs, e := tbl.Values(r, tbl.Keys)
		if e != nil {
			t.Fatal(e)
		}
		b, _ := json.Marshal(vs)
		return tbl.Name + string(b)
	}
	rows, e := p.db.Query("SELECT o.tablename,o.op,o.olddata,o.newdata FROM transactions t JOIN ops o ON o.xid=t.xid ORDER BY t.final_seq,o.seq")
	if e != nil {
		t.Fatal(e)
	}
	changes := 0
	for rows.Next() {
		var name, op string
		var oldS, newS sql.NullString
		if e = rows.Scan(&name, &op, &oldS, &newS); e != nil {
			t.Fatal(e)
		}
		table, _ := LookupTable(name)
		var old, new RawRow
		if oldS.Valid {
			old, e = DecodeRow([]byte(oldS.String))
			if e != nil {
				t.Fatal(e)
			}
		}
		if newS.Valid {
			new, e = DecodeRow([]byte(newS.String))
			if e != nil {
				t.Fatal(e)
			}
		}
		var identity string
		if op == "i" {
			identity = key(table, new)
		} else {
			identity = key(table, old)
		}
		if !initial[identity] {
			initial[identity] = true
			if op != "i" {
				vs, e := table.Values(old, table.Columns)
				if e != nil {
					t.Fatalf("real packet before-image missing required column (%s): %v", name, e)
				}
				if _, e = db.Exec(table.InsertSQL(), vs...); e != nil {
					t.Fatal(e)
				}
				expected[identity] = expectedRow{table, vs}
			}
		}
		if op == "d" {
			delete(expected, identity)
		} else {
			vs, e := table.Values(new, table.Columns)
			if e != nil {
				t.Fatalf("real after-image incomplete (%s): %v", name, e)
			}
			delete(expected, identity)
			newKey := key(table, new)
			initial[newKey] = true
			expected[newKey] = expectedRow{table, vs}
		}
		changes++
	}
	if e = rows.Err(); e != nil {
		t.Fatal(e)
	}
	rows.Close()
	if e = ApplyPacket(ctx, db, p); e != nil {
		t.Fatal(e)
	}
	for identity, want := range expected {
		table := want.table
		keys := []any{}
		for _, k := range table.Keys {
			for i, c := range table.Columns {
				if k == c {
					keys = append(keys, want.values[i])
				}
			}
		}
		got := make([]any, len(table.Columns))
		ptrs := make([]any, len(got))
		for i := range got {
			ptrs[i] = &got[i]
		}
		if e = db.QueryRow("SELECT "+quoted(table.Columns)+" FROM "+Quote(table.Name)+" WHERE "+table.KeyWhere(), keys...).Scan(ptrs...); e != nil {
			t.Fatal(e)
		}
		a, _ := json.Marshal(got)
		b, _ := json.Marshal(want.values)
		if !bytes.Equal(a, b) {
			t.Fatalf("final row mismatch %s: got %s want %s", identity, a, b)
		}
	}
	state, e := State(ctx, db)
	if e != nil || state.Sequence != p.Sequence {
		t.Fatalf("bad final state: %+v %v", state, e)
	}
	var count int
	for _, table := range Tables {
		db.QueryRow("SELECT count(*) FROM " + Quote(table.Name)).Scan(&count)
		wantCount := 0
		for _, r := range expected {
			if r.table.Name == table.Name {
				wantCount++
			}
		}
		if count != wantCount {
			t.Fatal(fmt.Sprintf("%s row count %d expected %d", table.Name, count, wantCount))
		}
	}
	t.Logf("validated %d real projected changes, %d final rows", changes, len(expected))
}
