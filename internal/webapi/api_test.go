package webapi_test

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/nrs-org/lightweight-mb/internal/testutil"
	"github.com/nrs-org/lightweight-mb/internal/webapi"
)

func TestMusiclibRoutes(t *testing.T) {
	db := testutil.Database(t, true)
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
		}},
		{"/ws/2/release-group/00000000-0000-4000-8000-000000000030?fmt=json&inc=artists%2Breleases%2Burl-rels", 200, func(t *testing.T, o map[string]any) {
			if o["first-release-date"] != "2019" || o["primary-type"] != "Album" || len(o["releases"].([]any)) != 2 || o["secondary-types"].([]any)[0] != "Live" {
				t.Fatal(o)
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
				if v["type"] == "performance" && v["attributes"].([]any)[0] != "cover" {
					t.Fatal(v)
				}
			}
		}},
		{"/ws/2/recording/00000000-0000-4000-8000-000000000010?inc=releases%2Bmedia", 200, func(t *testing.T, o map[string]any) {
			if len(o["releases"].([]any)) != 2 {
				t.Fatal(o)
			}
		}},
		{"/ws/2/work/00000000-0000-4000-8000-000000000061?inc=work-rels", 200, func(t *testing.T, o map[string]any) {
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
