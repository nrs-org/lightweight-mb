package webapi_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
	"github.com/nrs-org/lightweight-mb/internal/testutil"
	"github.com/nrs-org/lightweight-mb/internal/webapi"
)

func TestPackedURLHashCollisionChecksExactResource(t *testing.T) {
	db := testutil.DatabaseStorage(t, true, "packed")
	tx, e := db.BeginTx(context.Background(), nil)
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	tbl, _ := catalog.LookupTable("musicbrainz.url")
	row, e := catalog.DecodeRow([]byte(`{"id":49,"gid":"00000000-0000-4000-8000-000000000049","url":"https://example.org/unrelated"}`))
	if e != nil {
		t.Fatal(e)
	}
	if e = catalog.Mutation(context.Background(), tx, tbl, "i", nil, row); e != nil {
		t.Fatal(e)
	}
	// Force two candidates into the same hash bucket. The unrelated one sorts
	// first, so accepting the hash alone would produce the wrong API response.
	if _, e = tx.Exec("UPDATE packed_url SET url_hash=? WHERE id=49", catalog.URLHash("https://www.youtube.com/watch?v=test")); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	w := httptest.NewRecorder()
	(&webapi.API{DB: db}).ServeHTTP(w, httptest.NewRequest("GET", "/ws/2/url?resource=https%3A%2F%2Fwww.youtube.com%2Fwatch%3Fv%3Dtest", nil))
	var o map[string]any
	if e = json.Unmarshal(w.Body.Bytes(), &o); e != nil {
		t.Fatal(e)
	}
	if w.Code != 200 || o["id"] != "00000000-0000-4000-8000-000000000050" {
		t.Fatalf("wrong collision candidate: %d %v", w.Code, o)
	}
}

func TestMusiclibRoutes(t *testing.T) {
	for _, storage := range testutil.Storages() {
		t.Run(storage, func(t *testing.T) { testMusiclibRoutes(t, storage) })
	}
}

func TestRecordingDateAndMediaExcludeUnrelatedTracks(t *testing.T) {
	for _, storage := range testutil.Storages() {
		t.Run(storage, func(t *testing.T) {
			db := testutil.DatabaseStorage(t, true, storage)
			tx, e := db.BeginTx(context.Background(), nil)
			if e != nil {
				t.Fatal(e)
			}
			defer tx.Rollback()
			if _, e = tx.Exec("INSERT INTO medium VALUES(42,21,2,1)"); e != nil {
				t.Fatal(e)
			}
			table, _ := catalog.LookupTable("musicbrainz.track")
			row, e := catalog.DecodeRow([]byte(`{"id":73,"medium":42,"position":1,"name":"Unrelated bonus disc","artist_credit":100,"recording":11,"length":1111,"is_data_track":false}`))
			if e != nil {
				t.Fatal(e)
			}
			if e = catalog.Mutation(context.Background(), tx, table, "i", nil, row); e != nil {
				t.Fatal(e)
			}
			if e = tx.Commit(); e != nil {
				t.Fatal(e)
			}
			read := func() map[string]any {
				t.Helper()
				w := httptest.NewRecorder()
				(&webapi.API{DB: db}).ServeHTTP(w, httptest.NewRequest("GET", "/ws/2/recording/00000000-0000-4000-8000-000000000010?fmt=json&inc=releases%2Bmedia", nil))
				var obj map[string]any
				if e := json.Unmarshal(w.Body.Bytes(), &obj); e != nil || w.Code != 200 {
					t.Fatalf("recording lookup: %d %s %v", w.Code, w.Body.String(), e)
				}
				return obj
			}
			obj := read()
			if obj["first-release-date"] != "2019" {
				t.Fatal("missing earliest partial recording date", obj)
			}
			for _, release := range obj["releases"].([]any) {
				r := release.(map[string]any)
				if r["id"] != "00000000-0000-4000-8000-000000000021" {
					continue
				}
				media := r["media"].([]any)
				if len(media) != 1 {
					t.Fatal("unrelated bonus medium included", media)
				}
				m := media[0].(map[string]any)
				tracks := m["tracks"].([]any)
				if m["track-count"] != float64(2) || len(tracks) != 1 || tracks[0].(map[string]any)["title"] != "Original" {
					t.Fatal("embedded media must keep total count but only matching tracks", m)
				}
			}
			if _, e = db.Exec("UPDATE release_country SET date_year=2024 WHERE release=21"); e != nil {
				t.Fatal(e)
			}
			if got := read()["first-release-date"]; got != "2020-01-02" {
				t.Fatalf("recording date did not follow changed source date: %v", got)
			}
			if _, e = db.Exec("INSERT INTO release_unknown_country VALUES(21,2018,6,NULL)"); e != nil {
				t.Fatal(e)
			}
			if got := read()["first-release-date"]; got != "2018-06" {
				t.Fatalf("unknown-country recording date: %v", got)
			}
			w := httptest.NewRecorder()
			(&webapi.API{DB: db}).ServeHTTP(w, httptest.NewRequest("GET", "/ws/2/release-group/00000000-0000-4000-8000-000000000030?fmt=json", nil))
			var group map[string]any
			if e := json.Unmarshal(w.Body.Bytes(), &group); e != nil || w.Code != 200 || group["first-release-date"] != "2018-06" {
				t.Fatalf("unknown-country group date: %d %s %v", w.Code, w.Body.String(), e)
			}
		})
	}
}

func testMusiclibRoutes(t *testing.T, storage string) {
	db := testutil.DatabaseStorage(t, true, storage)
	api := &webapi.API{DB: db}
	tests := []struct {
		path   string
		status int
		check  func(*testing.T, map[string]any)
	}{
		{"/ws/2/artist/00000000-0000-4000-8000-000000000001?fmt=json&inc=aliases%2Brecording-rels%2Burl-rels", 200, func(t *testing.T, o map[string]any) {
			if o["name"] != "Artist A" || len(o["aliases"].([]any)) != 1 || len(o["relations"].([]any)) != 2 {
				t.Fatal(o)
			}
		}},
		{"/ws/2/recording?artist=00000000-0000-4000-8000-000000000001&limit=1&offset=1&fmt=json", 200, func(t *testing.T, o map[string]any) {
			if o["recording-count"] != float64(2) || o["recording-offset"] != float64(1) || len(o["recordings"].([]any)) != 1 {
				t.Fatal(o)
			}
		}},
		{"/ws/2/release?artist=00000000-0000-4000-8000-000000000001&fmt=json", 200, func(t *testing.T, o map[string]any) {
			if o["release-count"] != float64(2) {
				t.Fatal(o)
			}
		}},
		{"/ws/2/release-group?artist=00000000-0000-4000-8000-000000000001&fmt=json", 200, func(t *testing.T, o map[string]any) {
			if o["release-group-count"] != float64(1) {
				t.Fatal(o)
			}
		}},
		{"/ws/2/release/00000000-0000-4000-8000-000000000020?fmt=json&inc=recordings%2Bartist-credits%2Burl-rels", 200, func(t *testing.T, o map[string]any) {
			m := o["media"].([]any)[0].(map[string]any)
			track := m["tracks"].([]any)[0].(map[string]any)
			if track["title"] != "Release title" || track["length"] != float64(110000) || o["date"] != "2020-01-02" || o["country"] != "JP" {
				t.Fatal(o)
			}
			if track["artist-credit"].([]any)[0].(map[string]any)["name"] != "Artist B" {
				t.Fatal("track credit not preserved")
			}
			caa := o["cover-art-archive"].(map[string]any)
			if caa["artwork"] != true || caa["front"] != true || caa["back"] != true || caa["darkened"] != false || caa["count"] != float64(2) {
				t.Fatal("unexpected cover-art-archive", caa)
			}
		}},
		{"/ws/2/release/00000000-0000-4000-8000-000000000021?fmt=json", 200, func(t *testing.T, o map[string]any) {
			caa := o["cover-art-archive"].(map[string]any)
			if caa["artwork"] != false || caa["front"] != false || caa["back"] != false || caa["darkened"] != true || caa["count"] != float64(0) {
				t.Fatal("darkened release must hide cover art", caa)
			}
		}},
		{"/ws/2/release-group/00000000-0000-4000-8000-000000000030?fmt=json&inc=artists%2Breleases%2Burl-rels", 200, func(t *testing.T, o map[string]any) {
			if o["first-release-date"] != "2019" || o["primary-type"] != "Album" || len(o["releases"].([]any)) != 2 || o["secondary-types"].([]any)[0] != "Live" {
				t.Fatal(o)
			}
		}},
		{"/ws/2/recording/00000000-0000-4000-8000-000000000010?fmt=json&inc=artist-rels", 200, func(t *testing.T, o map[string]any) {
			rels := o["relations"].([]any)
			if len(rels) != 1 {
				t.Fatal(o)
			}
			r := rels[0].(map[string]any)
			if r["type"] != "vocal" || r["type-id"] != "00000000-0000-4000-8000-000000000223" ||
				r["direction"] != "backward" || r["target-credit"] != "Credited Singer" || r["source-credit"] != "" ||
				r["begin"] != "2021-01-01" || r["end"] != "2021-01-02" || r["ended"] != true {
				t.Fatal("missing recording artist relation metadata", r)
			}
			attrIDs := r["attribute-ids"].(map[string]any)
			attrValues := r["attribute-values"].(map[string]any)
			if attrIDs["task"] != "00000000-0000-4000-8000-000000000309" || attrValues["task"] != "lead" {
				t.Fatal("missing attribute-ids/attribute-values", r)
			}
		}},
		{"/ws/2/recording/00000000-0000-4000-8000-000000000011?fmt=json&inc=artist-credits%2Bartist-rels%2Burl-rels%2Brecording-rels%2Bwork-rels", 200, func(t *testing.T, o map[string]any) {
			if o["video"] != true {
				t.Fatal(o)
			}
			rels := o["relations"].([]any)
			if len(rels) != 2 {
				t.Fatal(o)
			}
			for _, r := range rels {
				v := r.(map[string]any)
				if v["type"] == "remix" && v["direction"] != "forward" {
					t.Fatal(v)
				}
				if v["type"] == "performance" {
					if v["attributes"].([]any)[0] != "cover" || v["begin"] != "2020-05" || v["end"] != nil || v["ended"] != false {
						t.Fatal(v)
					}
					if v["attribute-ids"].(map[string]any)["cover"] != "00000000-0000-4000-8000-000000000307" {
						t.Fatal(v)
					}
				}
			}
		}},
		{"/ws/2/recording/00000000-0000-4000-8000-000000000010?inc=releases%2Bmedia", 200, func(t *testing.T, o map[string]any) {
			if len(o["releases"].([]any)) != 2 {
				t.Fatal(o)
			}
		}},
		{"/ws/2/recording?work=00000000-0000-4000-8000-000000000060&inc=isrcs&limit=100&fmt=json", 200, func(t *testing.T, o map[string]any) {
			if o["recording-count"] != float64(1) || o["recording-offset"] != float64(0) {
				t.Fatal(o)
			}
			recs := o["recordings"].([]any)
			if len(recs) != 1 {
				t.Fatal(o)
			}
			rec := recs[0].(map[string]any)
			if rec["id"] != "00000000-0000-4000-8000-000000000010" || rec["first-release-date"] != "2019" || rec["isrcs"].([]any)[0] != "JPB602202407" {
				t.Fatal(rec)
			}
		}},
		{"/ws/2/work/00000000-0000-4000-8000-000000000060?inc=artist-rels%2Bwork-rels&fmt=json", 200, func(t *testing.T, o map[string]any) {
			if o["language"] != "jpn" || len(o["languages"].([]any)) != 1 || o["languages"].([]any)[0] != "jpn" {
				t.Fatal("work language mismatch", o)
			}
			rels := o["relations"].([]any)
			if len(rels) != 3 {
				t.Fatal("expected composer + arrangement + other version relations", rels)
			}
			var sawComposer, sawOtherVersion bool
			for _, raw := range rels {
				r := raw.(map[string]any)
				if r["target-type"] == "artist" && r["type"] == "composer" {
					sawComposer = true
					if r["direction"] != "backward" || r["target-credit"] != "Credited Writer" ||
						r["type-id"] != "00000000-0000-4000-8000-000000000225" ||
						r["artist"].(map[string]any)["id"] != "00000000-0000-4000-8000-000000000002" {
						t.Fatal("bad work composer relation", r)
					}
					if r["attribute-ids"].(map[string]any)["additional"] != "00000000-0000-4000-8000-000000000308" ||
						r["attribute-credits"].(map[string]any)["additional"] != "extra composer" {
						t.Fatal("bad work relation attributes", r)
					}
				}
				if r["target-type"] == "work" && r["type"] == "other version" {
					sawOtherVersion = true
					if r["direction"] != "forward" || r["work"].(map[string]any)["id"] != "00000000-0000-4000-8000-000000000062" {
						t.Fatal("bad work other-version relation", r)
					}
				}
			}
			if !sawComposer || !sawOtherVersion {
				t.Fatal("missing expected work relations", rels)
			}
		}},
		{"/ws/2/work/00000000-0000-4000-8000-000000000061?inc=work-rels", 200, func(t *testing.T, o map[string]any) {
			if o["language"] != "mul" || len(o["languages"].([]any)) != 2 {
				t.Fatal("multi-language work mismatch", o)
			}
			r := o["relations"].([]any)[0].(map[string]any)
			if r["direction"] != "backward" || r["work"].(map[string]any)["id"] != "00000000-0000-4000-8000-000000000060" {
				t.Fatal(r)
			}
		}},
		{"/ws/2/work/00000000-0000-4000-8000-000000000060?inc=recording-rels", 200, func(t *testing.T, o map[string]any) {
			r := o["relations"].([]any)[0].(map[string]any)
			if len(r["attributes"].([]any)) != 0 {
				t.Fatal(r)
			}
		}},
		{"/ws/2/url?resource=https%3A%2F%2Fwww.youtube.com%2Fwatch%3Fv%3Dtest&inc=artist-rels%2Brecording-rels%2Brelease-rels%2Brelease-group-rels", 200, func(t *testing.T, o map[string]any) {
			if len(o["relations"].([]any)) != 4 {
				t.Fatal(o)
			}
		}},
		{"/ws/2/recording/00000000-0000-4000-8000-000000000010?inc=isrcs", 200, func(t *testing.T, o map[string]any) {
			if v := o["isrcs"].([]any); len(v) != 1 || v[0] != "JPB602202407" {
				t.Fatal(o)
			}
		}},
		{"/ws/2/isrc/JPB602202407?fmt=json", 200, func(t *testing.T, o map[string]any) {
			if len(o["recordings"].([]any)) != 2 {
				t.Fatal(o)
			}
		}},
		{"/ws/2/recording/00000000-0000-4000-8000-000000000099?inc=artist-credits", 301, nil},
		{"/ws/2/artist/not-an-mbid", 400, nil}, {"/ws/2/artist/00000000-0000-4000-8000-000000000088", 404, nil},
		{"/ws/2/recording?work=00000000-0000-4000-8000-000000000088", 404, nil},
		{"/ws/2/recording?artist=00000000-0000-4000-8000-000000000001&work=00000000-0000-4000-8000-000000000060", 400, nil},
		{"/ws/2/release?work=00000000-0000-4000-8000-000000000060", 400, nil},
		{"/ws/2/recording?query=foo", 400, nil}, {"/ws/2/isrc/invalid", 400, nil},
		{"/ws/2/recording?artist=00000000-0000-4000-8000-000000000001&limit=101", 400, nil},
		{"/ws/2/recording/00000000-0000-4000-8000-000000000010?inc=recordings", 400, nil},
		{"/ws/2/artist/00000000-0000-4000-8000-000000000001?fmt=json&fmt=xml", 400, nil},
	}
	for _, tc := range tests {
		t.Run(tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			api.ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
			if w.Code != tc.status {
				t.Fatalf("status %d expected %d: %s", w.Code, tc.status, w.Body.String())
			}
			if tc.check != nil {
				var obj map[string]any
				if e := json.Unmarshal(w.Body.Bytes(), &obj); e != nil {
					t.Fatal(e)
				}
				tc.check(t, obj)
			}
		})
	}
}
func TestDerivedReleaseGroupDateReflectsUpdates(t *testing.T) {
	db := testutil.Database(t, true)
	if _, e := db.Exec("UPDATE release_country SET date_year=2024 WHERE release=21"); e != nil {
		t.Fatal(e)
	}
	w := httptest.NewRecorder()
	(&webapi.API{DB: db}).ServeHTTP(w, httptest.NewRequest("GET", "/ws/2/release-group/00000000-0000-4000-8000-000000000030", nil))
	var o map[string]any
	json.Unmarshal(w.Body.Bytes(), &o)
	if o["first-release-date"] != "2020-01-02" {
		t.Fatal(o)
	}
}
