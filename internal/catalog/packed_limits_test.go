package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExportByteCapDoesNotPublishOrLeavePartialDatabase(t *testing.T) {
	storages := []string{"plain", "packed"}
	if os.Getenv("LMB_ZSTD_EXTENSION") != "" {
		storages = append(storages, "zstd")
	}
	for _, storage := range storages {
		t.Run(storage, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "mirror.db")
			snapshot := `{"state":{"schema_sequence":31,"replication_sequence":100,"timestamp":"before"}}` + "\n" + `{"complete":true}` + "\n"
			// A single page cannot fit the schema. The SQLite growth cap must
			// fail even before row loading, and publication must never happen.
			if e := importSnapshot(context.Background(), strings.NewReader(snapshot), path, true, storage, 4096, nil); e == nil {
				t.Fatal("byte cap ignored")
			}
			if _, e := os.Stat(path); !os.IsNotExist(e) {
				t.Fatalf("failed export published: %v", e)
			}
			entries, e := os.ReadDir(dir)
			if e != nil {
				t.Fatal(e)
			}
			if len(entries) != 0 {
				t.Fatalf("partial export left behind: %v", entries)
			}
		})
	}
}

func TestCompressedByteCapStopsRowGrowth(t *testing.T) {
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "mirror.db")
	var snapshot strings.Builder
	snapshot.WriteString(`{"state":{"schema_sequence":31,"replication_sequence":100,"timestamp":"before"}}` + "\n")
	rng := rand.New(rand.NewSource(42))
	for i := 1; i <= 256; i++ {
		name := make([]byte, 8192)
		for j := range name {
			name[j] = byte('a' + rng.Intn(26))
		}
		row := map[string]any{"id": i, "gid": fmt.Sprintf("00000000-0000-4000-8000-%012d", i), "name": string(name), "artist_credit": 1, "length": nil, "comment": "", "video": false}
		encoded, e := json.Marshal(map[string]any{"table": "musicbrainz.recording", "row": row})
		if e != nil {
			t.Fatal(e)
		}
		snapshot.Write(encoded)
		snapshot.WriteByte('\n')
	}
	snapshot.WriteString("{\"complete\":true}\n")
	e := importSnapshot(context.Background(), strings.NewReader(snapshot.String()), path, true, "zstd", 262144, nil)
	if e == nil {
		t.Fatal("compressed row growth bypassed byte cap")
	}
	entries, e := os.ReadDir(dir)
	if e != nil || len(entries) != 0 {
		t.Fatalf("failed export left files: %v %v", entries, e)
	}
}
