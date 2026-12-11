package catalog_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
	"github.com/nrs-org/lightweight-mb/internal/webapi"
)

type dumpFile struct{ name, data string }

func dumpFixture() []dumpFile {
	// Literal upstream COPY rows: source order deliberately differs from our
	// projection (iso_3166_1, track), and source-only columns must be discarded.
	rows := map[string]string{
		"musicbrainz.artist":              "1\t00000000-0000-4000-8000-000000000001\t日本語\\tname\\nline\\\\path\tsort\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t1\t\\N\t\\N\t\\\\N\t0\t2026-10-04 00:00:00+00\tf\t\\N\t\\N\n",
		"musicbrainz.artist_alias":        "2\t1\t別名\tja\t0\t2026-10-04 00:00:00+00\t\\N\t別名\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\tt\tf\n",
		"musicbrainz.artist_credit_name":  "100\t0\t1\t日本語\\tname\\nline\\\\path\t\n",
		"musicbrainz.recording":           "10\t00000000-0000-4000-8000-000000000010\tRecording\t100\t\\N\t\t0\t2026-10-04 00:00:00+00\tt\n",
		"musicbrainz.track":               "70\t00000000-0000-4000-8000-000000000070\t10\t40\t2\tA2\tTrack\\011title\t100\t12345\t0\t2026-10-04 00:00:00+00\tf\n",
		"musicbrainz.iso_3166_1":          "123\tJP\n",
		"musicbrainz.release_country":     "20\t123\t2024\t\\N\t\\N\n",
		"musicbrainz.release_meta":        "20\t2026-10-04 00:00:00+00\t\\N\t\\N\tpresent\n",
		"musicbrainz.url":                 "50\t00000000-0000-4000-8000-000000000050\thttps://example.com/\\x61\t0\t2026-10-04 00:00:00+00\n",
		"musicbrainz.artist_gid_redirect": "00000000-0000-4000-8000-000000000099\t1\t2026-10-04 00:00:00+00\n",
		"musicbrainz.link":                "1\t20\t2021\t1\t2\t\\N\t\\N\t\\N\t0\t2026-10-04 00:00:00+00\tt\n",
		"cover_art_archive.cover_art":     "9001\t20\t\t1\t1\t2026-10-04 00:00:00+00\t0\timage/jpeg\t1000\t100\t200\t300\n",
		"cover_art_archive.cover_art_type": "9001\t1\n",
	}
	files := []dumpFile{{"SCHEMA_SEQUENCE", "31\n"}, {"REPLICATION_SEQUENCE", "100\n"}, {"TIMESTAMP", "2026-10-04 00:00:00.123+00\n"}}
	for _, table := range catalog.Tables {
		files = append(files, dumpFile{"mbdump/" + table.DumpFileName(), rows[table.QualifiedName()]})
	}
	return append(files, dumpFile{"mbdump/annotation", "an unused table, with no need to decode its columns\n"})
}

func dumpTar(t *testing.T, files []dumpFile) []byte {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, f := range files {
		if e := w.WriteHeader(&tar.Header{Name: f.name, Mode: 0600, Size: int64(len(f.data))}); e != nil {
			t.Fatal(e)
		}
		if _, e := w.Write([]byte(f.data)); e != nil {
			t.Fatal(e)
		}
	}
	if e := w.Close(); e != nil {
		t.Fatal(e)
	}
	return b.Bytes()
}

func writeDump(t *testing.T, format string, files []dumpFile) string {
	t.Helper()
	root := t.TempDir()
	if format == "directory" {
		for _, f := range files {
			path := filepath.Join(root, f.name)
			if e := os.MkdirAll(filepath.Dir(path), 0700); e != nil {
				t.Fatal(e)
			}
			if e := os.WriteFile(path, []byte(f.data), 0600); e != nil {
				t.Fatal(e)
			}
		}
		return root
	}
	data := dumpTar(t, files)
	if format == "gzip" {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		if _, e := w.Write(data); e != nil {
			t.Fatal(e)
		}
		if e := w.Close(); e != nil {
			t.Fatal(e)
		}
		data = b.Bytes()
	} else if format == "bzip2" {
		if _, e := exec.LookPath("bzip2"); e != nil {
			t.Skip("bzip2 needed only to generate the compressed test fixture")
		}
		cmd := exec.Command("bzip2", "-c")
		cmd.Stdin = bytes.NewReader(data)
		var e error
		if data, e = cmd.Output(); e != nil {
			t.Fatal(e)
		}
	}
	path := filepath.Join(root, "dump.archive") // format detection is by content
	if e := os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
	return path
}

func TestDumpStorageAPIAndReplication(t *testing.T) {
	for _, storage := range []string{"plain", "packed", "zstd"} {
		for _, format := range []string{"tar", "gzip", "bzip2", "directory"} {
			t.Run(storage+"/"+format, func(t *testing.T) {
				if storage == "zstd" && os.Getenv("LMB_ZSTD_EXTENSION") == "" {
					t.Skip("optional compression extension")
				}
				path := filepath.Join(t.TempDir(), "mirror.db")
				input := writeDump(t, format, dumpFixture())
				ctx := context.Background()
				if e := catalog.ImportDump(ctx, input, path, catalog.DumpOptions{Storage: storage}); e != nil {
					t.Fatal(e)
				}
				db, e := catalog.Open(path, true, 8)
				if e != nil {
					t.Fatal(e)
				}
				defer db.Close()
				var code string
				var area int
				if e = db.QueryRow("SELECT code,area FROM iso_3166_1").Scan(&code, &area); e != nil || code != "JP" || area != 123 {
					t.Fatalf("COPY order: %s %d %v", code, area, e)
				}
				api := &webapi.API{DB: db}
				request := func(resource string) map[string]any {
					w := httptest.NewRecorder()
					api.ServeHTTP(w, httptest.NewRequest("GET", "/ws/2/"+resource+"?fmt=json&inc=aliases", nil))
					if w.Code == 301 {
						location := w.Header().Get("Location")
						if !strings.Contains(location, "00000000-0000-4000-8000-000000000001") {
							t.Fatalf("bad dump redirect: %s", location)
						}
						w = httptest.NewRecorder()
						api.ServeHTTP(w, httptest.NewRequest("GET", location, nil))
					}
					if w.Code != 200 {
						t.Fatalf("API %d: %s", w.Code, w.Body.String())
					}
					var v map[string]any
					if e := json.Unmarshal(w.Body.Bytes(), &v); e != nil {
						t.Fatal(e)
					}
					return v
				}
				artist := request("artist/00000000-0000-4000-8000-000000000099") // redirect
				if artist["name"] != "日本語\tname\nline\\path" || artist["disambiguation"] != `\N` {
					t.Fatalf("COPY escaping: %+v", artist)
				}
				aliases := artist["aliases"].([]any)
				if len(aliases) != 1 || aliases[0].(map[string]any)["primary"] != true {
					t.Fatalf("COPY boolean: %+v", aliases)
				}
				var duration any
				var video int
				if e = db.QueryRow("SELECT length,video FROM recording WHERE id=10").Scan(&duration, &video); e != nil || duration != nil || video != 1 {
					t.Fatalf("recording null/video: %v %d %v", duration, video, e)
				}
				var medium, position, recording, length int
				var title string
				if e = db.QueryRow("SELECT medium,position,name,recording,length FROM track WHERE id=70").Scan(&medium, &position, &title, &recording, &length); e != nil || medium != 40 || position != 2 || title != "Track\ttitle" || recording != 10 || length != 12345 {
					t.Fatalf("track projection: %d %d %q %d %d %v", medium, position, title, recording, length, e)
				}
				p, e := catalog.ReadPacket(ctx, bytes.NewReader(packet(t, 31, 101, operation(1, 1, "artist", "u", map[string]any{"id": 1}, map[string]any{"name": "After dump"}), true)))
				if e != nil {
					t.Fatal(e)
				}
				defer p.Close()
				if e = catalog.ApplyPacket(ctx, db, p); e != nil {
					t.Fatal(e)
				}
				state, e := catalog.State(ctx, db)
				if e != nil || state.Sequence != 101 {
					t.Fatalf("dump replication state: %+v %v", state, e)
				}
				if request("artist/00000000-0000-4000-8000-000000000001")["name"] != "After dump" {
					t.Fatal("API did not see replicated change")
				}
			})
		}
	}
}

func TestDumpFailureNeverPublishes(t *testing.T) {
	cases := []struct {
		name   string
		mutate func([]dumpFile) []dumpFile
	}{
		{"missing metadata", func(f []dumpFile) []dumpFile { return f[1:] }},
		{"schema mismatch", func(f []dumpFile) []dumpFile { f[0].data = "30\n"; return f }},
		{"no replication point", func(f []dumpFile) []dumpFile { f[1].data = "\n"; return f }},
		{"negative sequence", func(f []dumpFile) []dumpFile { f[1].data = "-1\n"; return f }},
		{"missing required empty table", func(f []dumpFile) []dumpFile { return append(f[:4], f[5:]...) }},
		{"duplicate table", func(f []dumpFile) []dumpFile { return append(f, f[3]) }},
		{"duplicate metadata", func(f []dumpFile) []dumpFile { return append(f, f[0]) }},
		{"wrong column count", func(f []dumpFile) []dumpFile { f[3].data = "1\tbad\n"; return f }},
		{"bad integer", func(f []dumpFile) []dumpFile { f[3].data = strings.Replace(f[3].data, "1\t", "bad\t", 1); return f }},
		{"null key", func(f []dumpFile) []dumpFile { f[3].data = strings.Replace(f[3].data, "1\t", `\N`+"\t", 1); return f }},
		{"invalid UUID", func(f []dumpFile) []dumpFile {
			f[3].data = strings.Replace(f[3].data, "00000000-0000-4000-8000-000000000001", "bad-uuid", 1)
			return f
		}},
		{"invalid UTF-8", func(f []dumpFile) []dumpFile {
			f[3].data = strings.Replace(f[3].data, "日本語", string([]byte{255}), 1)
			return f
		}},
		{"bad COPY escape", func(f []dumpFile) []dumpFile {
			f[3].data = strings.Replace(f[3].data, `日本語\t`, `日本語\x`, 1)
			return f
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := writeDump(t, "tar", tc.mutate(dumpFixture()))
			root := t.TempDir()
			path := filepath.Join(root, "mirror.db")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if e := catalog.ImportDump(ctx, input, path, catalog.DumpOptions{}); e == nil {
				t.Fatal("invalid dump published")
			}
			files, e := os.ReadDir(root)
			if e != nil || len(files) != 0 {
				t.Fatalf("failed import left files: %v %v", files, e)
			}
		})
	}
}

func TestDumpByteCapCancelsReaderAndIndexFailureCleansUp(t *testing.T) {
	input := writeDump(t, "tar", dumpFixture())
	for _, cap := range []int64{4096, 262144} {
		t.Run(strconv.FormatInt(cap, 10), func(t *testing.T) {
			root := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			e := catalog.ImportDump(ctx, input, filepath.Join(root, "mirror.db"), catalog.DumpOptions{MaxBytes: cap})
			if e == nil {
				t.Fatal("physical cap ignored")
			}
			if ctx.Err() != nil {
				t.Fatal("archive reader was not stopped after destination failure")
			}
			files, e := os.ReadDir(root)
			if e != nil || len(files) != 0 {
				t.Fatalf("byte-cap failure left files: %v %v", files, e)
			}
		})
	}
}

func TestDumpLateMetadataLimitsOverwriteAndCorruption(t *testing.T) {
	files := dumpFixture()
	files = append(files[3:], files[:3]...)
	input := writeDump(t, "gzip", files)
	path := filepath.Join(t.TempDir(), "mirror.db")
	if e := catalog.ImportDump(context.Background(), input, path, catalog.DumpOptions{Limit: 1}); e != nil {
		t.Fatal(e)
	}
	if db, e := catalog.Open(path, false, 1); e == nil {
		db.Close()
		t.Fatal("limited dump became servable")
	}
	before, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	if e = catalog.ImportDump(context.Background(), input, path, catalog.DumpOptions{}); e == nil {
		t.Fatal("overwritten destination")
	}
	after, e := os.ReadFile(path)
	if e != nil || !bytes.Equal(before, after) {
		t.Fatal("existing destination changed")
	}
	// Corrupt the gzip trailer after a complete tar end marker.
	data, e := os.ReadFile(input)
	if e != nil {
		t.Fatal(e)
	}
	data[len(data)-8] ^= 1
	if e = os.WriteFile(input, data, 0600); e != nil {
		t.Fatal(e)
	}
	path = filepath.Join(t.TempDir(), "corrupt.db")
	if e = catalog.ImportDump(context.Background(), input, path, catalog.DumpOptions{}); e == nil {
		t.Fatal("damaged compression checksum accepted")
	}
	if _, e = os.Stat(path); !os.IsNotExist(e) {
		t.Fatal("corrupt dump published")
	}
}

func TestMultiArchiveDumpImportAndSequenceMismatch(t *testing.T) {
	all := dumpFixture()
	meta := all[:3]
	var core, derived, caa []dumpFile
	core = append(core, meta...)
	derived = append(derived, meta...)
	caa = append(caa, meta...)
	for _, f := range all[3:] {
		switch {
		case f.name == "mbdump/release_meta":
			derived = append(derived, f)
		case strings.HasPrefix(f.name, "mbdump/cover_art_archive."):
			caa = append(caa, f)
		default:
			core = append(core, f)
		}
	}
	corePath := writeDump(t, "tar", core)
	derivedPath := writeDump(t, "tar", derived)
	caaPath := writeDump(t, "tar", caa)
	dest := filepath.Join(t.TempDir(), "multi.db")
	if e := catalog.ImportDumps(context.Background(), []string{corePath, derivedPath, caaPath}, dest, catalog.DumpOptions{}); e != nil {
		t.Fatal(e)
	}
	db, e := catalog.Open(dest, false, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var presence string
	if e = db.QueryRow("SELECT cover_art_presence FROM release_meta WHERE id=20").Scan(&presence); e != nil || presence != "present" {
		t.Fatalf("release_meta missing: %q %v", presence, e)
	}
	var releaseID, typeID int64
	if e = db.QueryRow("SELECT c.release,t.type_id FROM cover_art c JOIN cover_art_type t ON t.id=c.id WHERE c.id=9001").Scan(&releaseID, &typeID); e != nil || releaseID != 20 || typeID != 1 {
		t.Fatalf("cover_art missing: %d %d %v", releaseID, typeID, e)
	}
	var ended int
	if e = db.QueryRow("SELECT ended FROM link WHERE id=1").Scan(&ended); e != nil || ended != 1 {
		t.Fatalf("link ended boolean: %d %v", ended, e)
	}

	// Mismatched replication sequence across archives must be rejected.
	badCAA := append([]dumpFile(nil), caa...)
	badCAA[1] = dumpFile{"REPLICATION_SEQUENCE", "101\n"}
	badCAAPath := writeDump(t, "tar", badCAA)
	badDest := filepath.Join(t.TempDir(), "mismatch.db")
	if e = catalog.ImportDumps(context.Background(), []string{corePath, derivedPath, badCAAPath}, badDest, catalog.DumpOptions{}); e == nil {
		t.Fatal("mismatched dump sequences accepted")
	}
	if _, e = os.Stat(badDest); !os.IsNotExist(e) {
		t.Fatal("mismatched dump published")
	}
}
