package catalog_test

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
	"github.com/nrs-org/lightweight-mb/internal/testutil"
)

func encoded(s string) string {
	return strings.NewReplacer("\\", "\\\\", "\t", "\\t", "\n", "\\n", "\r", "\\r").Replace(s)
}
func operation(seq, xid int, name, op string, old, new any) string {
	field := func(v any) string {
		if v == nil {
			return `\N`
		}
		b, _ := json.Marshal(v)
		return encoded(string(b))
	}
	return fmt.Sprintf("%d\tmusicbrainz.%s\t%s\t%d\t%s\t%s\n", seq, name, op, xid, field(old), field(new))
}
func packet(t *testing.T, schema, seq int, data string, withMetadata bool) []byte {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	entries := [][2]string{{"mbdump/pending_data", data}}
	if withMetadata {
		entries = append(entries, [2]string{"REPLICATION_SEQUENCE", fmt.Sprint(seq) + "\n"}, [2]string{"SCHEMA_SEQUENCE", fmt.Sprint(schema) + "\n"}, [2]string{"TIMESTAMP", "after\n"})
	}
	for _, entry := range entries {
		if e := w.WriteHeader(&tar.Header{Name: entry[0], Mode: 0600, Size: int64(len(entry[1]))}); e != nil {
			t.Fatal(e)
		}
		if _, e := w.Write([]byte(entry[1])); e != nil {
			t.Fatal(e)
		}
	}
	if e := w.Close(); e != nil {
		t.Fatal(e)
	}
	return b.Bytes()
}

func TestPacketSparseUpdatesEscapesAndDerivedDate(t *testing.T) {
	db := testutil.Database(t, true)
	ctx := context.Background()
	name := "日本語 \"quoted\"\nline\\path"
	// Archive rows deliberately arrive out of sequence and metadata comes last.
	data := operation(2, 3, "release_country", "u", map[string]any{"release": 21, "country": 1}, map[string]any{"date_year": 2024}) + operation(1, 2, "artist", "u", map[string]any{"id": 1}, map[string]any{"name": name, "ignored": true})
	p, e := catalog.ReadPacket(ctx, bytes.NewReader(packet(t, 31, 101, data, true)))
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	if e = catalog.ApplyPacket(ctx, db, p); e != nil {
		t.Fatal(e)
	}
	var got, comment string
	if e = db.QueryRow("SELECT name,comment FROM artist WHERE id=1").Scan(&got, &comment); e != nil {
		t.Fatal(e)
	}
	if got != name || comment != "" {
		t.Fatalf("bad sparse update: %q %q", got, comment)
	}
	state, e := catalog.State(ctx, db)
	if e != nil || state.Sequence != 101 || state.Timestamp != "after" {
		t.Fatalf("bad state %+v %v", state, e)
	}
	var year int
	if e = db.QueryRow("SELECT min(date_year) FROM release_country").Scan(&year); e != nil || year != 2020 {
		t.Fatalf("date was not updated: %d %v", year, e)
	}
	if e = catalog.ApplyPacket(ctx, db, p); e == nil {
		t.Fatal("replayed packet accepted")
	}
}

func TestPacketFailureRollsBackRowsAndSequence(t *testing.T) {
	for _, tc := range []struct {
		name        string
		schema, seq int
		data        string
		metadata    bool
	}{
		{"late mutation failure", 31, 101, operation(1, 1, "artist", "u", map[string]any{"id": 1}, map[string]any{"name": "changed"}) + operation(2, 1, "artist", "d", map[string]any{"id": 999}, nil), true},
		{"schema mismatch", 30, 101, "", true}, {"sequence gap", 31, 102, "", true}, {"missing metadata", 31, 101, "", false},
		{"invalid retained JSON", 31, 101, "1\tmusicbrainz.artist\tu\t1\t{bad}\t{bad}\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testutil.Database(t, true)
			ctx := context.Background()
			p, e := catalog.ReadPacket(ctx, bytes.NewReader(packet(t, tc.schema, tc.seq, tc.data, tc.metadata)))
			if e == nil {
				defer p.Close()
				e = catalog.ApplyPacket(ctx, db, p)
			}
			if e == nil {
				t.Fatal("bad packet accepted")
			}
			state, e := catalog.State(ctx, db)
			if e != nil || state.Sequence != 100 {
				t.Fatalf("sequence advanced: %+v %v", state, e)
			}
			var name string
			db.QueryRow("SELECT name FROM artist WHERE id=1").Scan(&name)
			if name != "Artist A" {
				t.Fatal("failed packet changed row")
			}
		})
	}
}

func TestPacketInsertDeleteCompositeAndDiscardedTables(t *testing.T) {
	db := testutil.Database(t, true)
	ctx := context.Background()
	data := operation(1, 1, "artist", "i", nil, map[string]any{"id": 3, "gid": "00000000-0000-4000-8000-000000000003", "name": "New", "comment": "", "area": 123}) + operation(2, 1, "link_attribute", "d", map[string]any{"link": 2, "attribute_type": 7}, nil) + operation(3, 1, "annotation", "i", nil, map[string]any{"id": 99, "text": "discarded"})
	p, e := catalog.ReadPacket(ctx, bytes.NewReader(packet(t, 31, 101, data, true)))
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	if e = catalog.ApplyPacket(ctx, db, p); e != nil {
		t.Fatal(e)
	}
	var n int
	db.QueryRow("SELECT count(*) FROM artist WHERE id=3").Scan(&n)
	if n != 1 {
		t.Fatal("insert missing")
	}
	db.QueryRow("SELECT count(*) FROM link_attribute WHERE link=2").Scan(&n)
	if n != 0 {
		t.Fatal("composite delete missing")
	}
}

func TestSyncAuthenticationErrorsDoNotLeakToken(t *testing.T) {
	db := testutil.Database(t, false)
	const token = "secret-token-never-log"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != token {
			t.Error("token missing")
		}
		w.WriteHeader(403)
	}))
	defer server.Close()
	e := catalog.Sync(context.Background(), db, server.URL, token, server.Client())
	if e == nil || strings.Contains(e.Error(), token) {
		t.Fatalf("unsafe auth error: %v", e)
	}
}
