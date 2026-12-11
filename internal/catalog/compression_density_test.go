package catalog_test

import (
	"context"
	"encoding/hex"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
)

// A dense UUID index splits when new keys arrive. Without clearing obsolete
// cells, the VFS compresses stale content too. Both branches must store exactly
// the same updates; this checks storage growth, not just the PRAGMA setting.
func TestCompressedUpdatesDoNotStoreObsoleteCells(t *testing.T) {
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	t.Setenv("LMB_ZSTD_LEVEL", "6")
	ctx := context.Background()
	source, e := catalog.NewStorageDatabase(filepath.Join(t.TempDir(), "source.db"), "plain", 0)
	if e != nil {
		t.Fatal(e)
	}
	defer source.Close()
	if _, e = source.Exec("PRAGMA page_size=65536; CREATE TABLE data(id INTEGER PRIMARY KEY,gid BLOB NOT NULL,name TEXT NOT NULL,credit INTEGER NOT NULL)"); e != nil {
		t.Fatal(e)
	}
	rng := rand.New(rand.NewSource(501))
	randomBytes := func(n int) []byte { b := make([]byte, n); _, _ = rng.Read(b); return b }
	tx, e := source.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	insert, e := tx.Prepare("INSERT INTO data VALUES(?,?,?,?)")
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 50000; i++ {
		if _, e = insert.Exec(i, randomBytes(16), "Recording "+hex.EncodeToString(randomBytes(20)), rng.Intn(10000)); e != nil {
			t.Fatal(e)
		}
	}
	insert.Close()
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	if _, e = source.Exec("CREATE UNIQUE INDEX gid ON data(gid); CREATE INDEX credit ON data(credit)"); e != nil {
		t.Fatal(e)
	}
	paths := []string{filepath.Join(t.TempDir(), "control.db"), filepath.Join(t.TempDir(), "cleared.db")}
	for _, path := range paths {
		if _, e = source.Exec("VACUUM INTO ?", "file:"+path+"?vfs=lmb_zstd&level=19&threads=2&web_nodbi=1&outer_page_size=2048"); e != nil {
			t.Fatal(e)
		}
	}
	ids := rng.Perm(50000)[:5000]
	type addition struct {
		id     int
		gid    []byte
		name   string
		credit int
	}
	added := make([]addition, 5000)
	for i := range added {
		added[i] = addition{50000 + i, randomBytes(16), "New " + hex.EncodeToString(randomBytes(20)), rng.Intn(10000)}
	}
	growth := make([]int64, 2)
	for branch, path := range paths {
		before, e := os.Stat(path)
		if e != nil {
			t.Fatal(e)
		}
		db, e := catalog.NewStorageDatabase(path, "zstd", 0)
		if e != nil {
			t.Fatal(e)
		}
		var policy int
		if e = db.QueryRow("PRAGMA secure_delete").Scan(&policy); e != nil || policy != 2 {
			t.Fatalf("default secure_delete=%d: %v", policy, e)
		}
		if branch == 0 {
			if _, e = db.Exec("PRAGMA secure_delete=OFF"); e != nil {
				t.Fatal(e)
			}
		}
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		update, e := tx.Prepare("UPDATE data SET name=?,credit=? WHERE id=?")
		if e != nil {
			t.Fatal(e)
		}
		for _, id := range ids {
			if _, e = update.Exec("Changed record content padded to a similar length", id%10000, id); e != nil {
				t.Fatal(e)
			}
		}
		update.Close()
		insert, e := tx.Prepare("INSERT INTO data VALUES(?,?,?,?)")
		if e != nil {
			t.Fatal(e)
		}
		for _, row := range added {
			if _, e = insert.Exec(row.id, row.gid, row.name, row.credit); e != nil {
				t.Fatal(e)
			}
		}
		insert.Close()
		if e = tx.Commit(); e != nil {
			t.Fatal(e)
		}
		var total, changed int
		if e = db.QueryRow("SELECT count(*),sum(name LIKE 'Changed%') FROM data").Scan(&total, &changed); e != nil || total != 55000 || changed != 5000 {
			t.Fatalf("contents %d/%d: %v", total, changed, e)
		}
		var check string
		if e = db.QueryRow("PRAGMA quick_check").Scan(&check); e != nil || check != "ok" {
			t.Fatalf("structure %s: %v", check, e)
		}
		if e = db.Close(); e != nil {
			t.Fatal(e)
		}
		after, e := os.Stat(path)
		if e != nil {
			t.Fatal(e)
		}
		growth[branch] = after.Size() - before.Size()
	}
	t.Logf("growth: obsolete bytes retained=%d, cleared=%d", growth[0], growth[1])
	if growth[0] <= 0 || growth[1] >= growth[0]*3/4 {
		t.Fatalf("obsolete page contents were not reclaimed: %v", growth)
	}
}
