package catalog_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
)

const snapshot = `{"state":{"schema_sequence":31,"replication_sequence":100,"timestamp":"snapshot"}}
{"table":"musicbrainz.artist","row":{"id":1,"gid":"00000000-0000-4000-8000-000000000001","name":"Artist","comment":""}}
{"complete":true}
`

func TestBootstrapPublicationAndOverwriteProtection(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "mirror.db")
	if e := catalog.ImportSnapshot(ctx, strings.NewReader(snapshot), path, true, nil); e != nil {
		t.Fatal(e)
	}
	db, e := catalog.Open(path, false, 1)
	if e != nil {
		t.Fatal(e)
	}
	db.Close()
	if e = catalog.ImportSnapshot(ctx, strings.NewReader(snapshot), path, true, nil); e == nil {
		t.Fatal("existing destination overwritten")
	}
}
func TestBootstrapFailureNeverPublishes(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		done        func() error
	}{
		{"truncated", strings.Replace(snapshot, "{\"complete\":true}", "", 1), nil},
		{"source failed", snapshot, func() error { return errors.New("source failed") }},
		{"schema mismatch", strings.Replace(snapshot, "31", "30", 1), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mirror.db")
			if e := catalog.ImportSnapshot(context.Background(), strings.NewReader(tc.input), path, true, tc.done); e == nil {
				t.Fatal("broken snapshot accepted")
			}
			if _, e := os.Stat(path); !os.IsNotExist(e) {
				t.Fatal("failed import published a database")
			}
			files, _ := os.ReadDir(filepath.Dir(path))
			if len(files) != 0 {
				t.Fatal("failed import left temporary files")
			}
		})
	}
}
func TestDiagnosticSampleCannotServeOrReplicate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sample.db")
	if e := catalog.ImportSnapshot(context.Background(), strings.NewReader(snapshot), path, false, nil); e != nil {
		t.Fatal(e)
	}
	if db, e := catalog.Open(path, true, 1); e == nil {
		db.Close()
		t.Fatal("sample marked production-ready")
	}
}
