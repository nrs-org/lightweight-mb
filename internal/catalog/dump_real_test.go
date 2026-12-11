package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// Optional bounded real COPY fixture plus JSON rows from the same read-only
// PostgreSQL snapshot. Compare every retained value, including empty tables.
func TestRealDumpCOPYProjection(t *testing.T) {
	input := os.Getenv("LMB_TEST_DUMP")
	if input == "" {
		t.Skip("set LMB_TEST_DUMP to a bounded real COPY archive with its .json oracle")
	}
	b, e := os.ReadFile(input + ".json")
	if e != nil {
		t.Fatal(e)
	}
	var oracle struct {
		State  MirrorState         `json:"state"`
		Tables map[string][]RawRow `json:"tables"`
	}
	if e = json.Unmarshal(b, &oracle); e != nil {
		t.Fatal(e)
	}
	storages := []string{"plain", "packed"}
	if os.Getenv("LMB_ZSTD_EXTENSION") != "" {
		storages = append(storages, "zstd")
	}
	for _, storage := range storages {
		t.Run(storage, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "sample.db")
			if e := ImportDump(ctx, input, path, DumpOptions{Storage: storage, Limit: 25}); e != nil {
				t.Fatal(e)
			}
			db, e := NewStorageDatabase(path, storage, 0)
			if e != nil {
				t.Fatal(e)
			}
			defer db.Close()
			var schema, sequence int64
			var ready int
			if e = db.QueryRow("SELECT schema_sequence,replication_sequence,ready FROM mirror_state").Scan(&schema, &sequence, &ready); e != nil || schema != oracle.State.Schema || sequence != oracle.State.Sequence || ready != 0 {
				t.Fatalf("bad diagnostic state: %d %d %d %v", schema, sequence, ready, e)
			}
			count := 0
			for _, table := range Tables {
				expected, ok := oracle.Tables[table.Name]
				if !ok {
					t.Fatalf("oracle missing %s", table.Name)
				}
				rows, e := db.Query("SELECT " + quoted(table.Columns) + " FROM " + Quote(table.Name) + " ORDER BY " + quoted(table.Keys))
				if e != nil {
					t.Fatal(e)
				}
				index := 0
				for rows.Next() {
					if index >= len(expected) {
						t.Fatalf("extra row in %s", table.Name)
					}
					actual := make([]any, len(table.Columns))
					ptrs := make([]any, len(actual))
					for i := range actual {
						ptrs[i] = &actual[i]
					}
					if e = rows.Scan(ptrs...); e != nil {
						t.Fatal(e)
					}
					want, e := table.Values(expected[index], table.Columns)
					if e != nil {
						t.Fatal(e)
					}
					a, _ := json.Marshal(actual)
					w, _ := json.Marshal(want)
					if !bytes.Equal(a, w) {
						t.Fatalf("%s row %d: got %s want %s", table.Name, index, a, w)
					}
					index++
				}
				if e = rows.Err(); e != nil {
					t.Fatal(e)
				}
				rows.Close()
				if index != len(expected) {
					t.Fatalf("%s row count: got %d want %d", table.Name, index, len(expected))
				}
				count += index
			}
			t.Logf("verified every retained value of %d real COPY rows in %d tables", count, len(Tables))
		})
	}
}
