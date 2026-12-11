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
	if !strings.Contains(name, ".") {
		name = "musicbrainz." + name
	}
	field := func(v any) string {
		if v == nil {
			return `\N`
		}
		b, _ := json.Marshal(v)
		return encoded(string(b))
	}
	return fmt.Sprintf("%d\t%s\t%s\t%d\t%s\t%s\n", seq, name, op, xid, field(old), field(new))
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

func TestPacketReplicatesCAAAndWorkCredits(t *testing.T) {
	db := testutil.Database(t, true)
	ctx := context.Background()
	data := operation(1, 1, "cover_art_archive.cover_art", "i", nil, map[string]any{"id": 9004, "release": 21, "comment": ""}) +
		operation(2, 1, "cover_art_archive.cover_art_type", "i", nil, map[string]any{"id": 9004, "type_id": 1}) +
		operation(3, 1, "musicbrainz.release_meta", "u", map[string]any{"id": 21}, map[string]any{"cover_art_presence": "present"}) +
		operation(4, 1, "musicbrainz.l_artist_work", "i", nil, map[string]any{"id": 2, "link": 7, "entity0": 1, "entity1": 61, "entity0_credit": "Lyricist", "entity1_credit": ""}) +
		operation(5, 1, "musicbrainz.link", "u", map[string]any{"id": 7}, map[string]any{"begin_date_year": 2023, "ended": true})
	p, e := catalog.ReadPacket(ctx, bytes.NewReader(packet(t, 31, 101, data, true)))
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	if e = catalog.ApplyPacket(ctx, db, p); e != nil {
		t.Fatal(e)
	}
	var presence string
	if e = db.QueryRow("SELECT cover_art_presence FROM release_meta WHERE id=21").Scan(&presence); e != nil || presence != "present" {
		t.Fatalf("release_meta update failed: %q %v", presence, e)
	}
	var count int
	if e = db.QueryRow("SELECT count(*) FROM cover_art c JOIN cover_art_type t ON t.id=c.id WHERE c.id=9004 AND c.release=21 AND t.type_id=1").Scan(&count); e != nil || count != 1 {
		t.Fatalf("cover_art insert failed: %d %v", count, e)
	}
	var credit string
	if e = db.QueryRow("SELECT entity0_credit FROM l_artist_work WHERE id=2").Scan(&credit); e != nil || credit != "Lyricist" {
		t.Fatalf("l_artist_work insert failed: %q %v", credit, e)
	}
	var year, ended int
	if e = db.QueryRow("SELECT begin_date_year,ended FROM link WHERE id=7").Scan(&year, &ended); e != nil || year != 2023 || ended != 1 {
		t.Fatalf("link update failed: %d %d %v", year, ended, e)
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
