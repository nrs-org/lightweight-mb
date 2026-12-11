package catalog_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
	"github.com/nrs-org/lightweight-mb/internal/testutil"
	"github.com/nrs-org/lightweight-mb/internal/webapi"
)

func TestCompressedPacketRollback(t *testing.T) {
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	db := testutil.DatabaseStorage(t, true, "zstd")
	data := operation(1, 1, "recording", "u", map[string]any{"id": 10}, map[string]any{"name": "uncommitted"}) + operation(2, 1, "artist", "d", map[string]any{"id": 99999}, nil)
	if e := applyPacked(t, db, 101, data); e == nil {
		t.Fatal("failed packet accepted")
	}
	var name string
	if e := db.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&name); e != nil || name != "Original" {
		t.Fatalf("packet did not roll back: %q %v", name, e)
	}
	state, e := catalog.State(context.Background(), db)
	if e != nil || state.Sequence != 100 {
		t.Fatalf("sequence advanced: %+v %v", state, e)
	}
}

func TestCompressedAPIWaitsForPacketCommit(t *testing.T) {
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	db := testutil.DatabaseStorage(t, true, "zstd")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "UPDATE recording SET name='Committed'; UPDATE mirror_state SET replication_sequence=101"); e != nil {
		t.Fatal(e)
	}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		request := httptest.NewRequest("GET", "/ws/2/recording/00000000-0000-4000-8000-000000000010?fmt=json", nil).WithContext(ctx)
		(&webapi.API{DB: db}).ServeHTTP(w, request)
		done <- w
	}()
	select {
	case w := <-done:
		t.Fatalf("API crossed uncommitted packet: %d %s", w.Code, w.Body.String())
	case <-time.After(50 * time.Millisecond):
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	select {
	case w := <-done:
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"title":"Committed"`) {
			t.Fatalf("API after commit: %d %s", w.Code, w.Body.String())
		}
	case <-ctx.Done():
		t.Fatal("API did not resume after commit")
	}
	state, e := catalog.State(ctx, db)
	if e != nil || state.Sequence != 101 {
		t.Fatalf("packet state: %+v %v", state, e)
	}
}

func TestCompressedOpenAutoDetectsReadOnly(t *testing.T) {
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	db := testutil.DatabaseStorage(t, true, "zstd")
	var seq int
	var name, path string
	if e := db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); e != nil {
		t.Fatal(e)
	}
	path = strings.TrimSuffix(path, "-inner")
	if e := db.Close(); e != nil {
		t.Fatal(e)
	}
	reader, e := catalog.Open(path, false, 8)
	if e != nil {
		t.Fatal(e)
	}
	defer reader.Close()
	if reader.Stats().MaxOpenConnections != 8 {
		t.Fatal("compressed read pool size was not preserved")
	}
	var title string
	if e = reader.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&title); e != nil || title != "Original" {
		t.Fatalf("read-only reopen: %q %v", title, e)
	}
	if _, e = reader.Exec("UPDATE recording SET name='unexpected'"); e == nil {
		t.Fatal("read-only database accepted writes")
	}
}

// Exit without closing SQLite to exercise journal recovery after dirty pages
// have actually spilled to the compressed backing store.
func TestCompressedCrashHelper(t *testing.T) {
	path := os.Getenv("LMB_CRASH_PATH")
	if path == "" {
		t.Skip("subprocess-only crash helper")
	}
	db, e := catalog.Open(path, true, 1)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("PRAGMA cache_size=4"); e != nil {
		t.Fatal(e)
	}
	tx, e := db.BeginTx(context.Background(), nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = tx.Exec("UPDATE recording SET name='after crash' WHERE id=10"); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 1500; i++ {
		gid, e := catalog.ParseMBID(fmt.Sprintf("00000000-0000-4000-8000-%012d", 10000+i))
		if e != nil {
			t.Fatal(e)
		}
		if _, e = tx.Exec("INSERT INTO recording VALUES(?,?,?,?,?,?,?)", 10000+i, gid, fmt.Sprintf("%d ", i)+strings.Repeat("padding", 500), 100, nil, "", 0); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = tx.Exec("UPDATE mirror_state SET replication_sequence=101"); e != nil {
		t.Fatal(e)
	}
	if os.Getenv("LMB_CRASH_COMMIT") == "yes" {
		if e = tx.Commit(); e != nil {
			t.Fatal(e)
		}
	}
	os.Exit(7)
}

func TestCompressedCrashRecovery(t *testing.T) {
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprint(committed), func(t *testing.T) {
			db := testutil.DatabaseStorage(t, true, "zstd")
			var seq int
			var name, path string
			if e := db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); e != nil {
				t.Fatal(e)
			}
			// VFS's logical name has an -inner suffix; the actual file doesn't.
			path = strings.TrimSuffix(path, "-inner")
			if e := db.Close(); e != nil {
				t.Fatal(e)
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestCompressedCrashHelper$")
			commit := "no"
			if committed {
				commit = "yes"
			}
			cmd.Env = append(os.Environ(), "LMB_CRASH_PATH="+path, "LMB_CRASH_COMMIT="+commit)
			output, e := cmd.CombinedOutput()
			if exit, ok := e.(*exec.ExitError); !ok || exit.ExitCode() != 7 {
				t.Fatalf("crash helper: %v %s", e, output)
			}
			recovered, e := catalog.Open(path, true, 1)
			if e != nil {
				t.Fatal(e)
			}
			defer recovered.Close()
			state, e := catalog.State(context.Background(), recovered)
			if e != nil {
				t.Fatal(e)
			}
			var title string
			var count int
			if e = recovered.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&title); e != nil {
				t.Fatal(e)
			}
			if e = recovered.QueryRow("SELECT count(*) FROM recording").Scan(&count); e != nil {
				t.Fatal(e)
			}
			if committed {
				if state.Sequence != 101 || title != "after crash" || count != 1502 {
					t.Fatalf("commit lost: %+v %q %d", state, title, count)
				}
			} else {
				if state.Sequence != 100 || title != "Original" || count != 2 {
					t.Fatalf("partial transaction survived: %+v %q %d", state, title, count)
				}
			}
			var integrity string
			if e = recovered.QueryRow("PRAGMA integrity_check").Scan(&integrity); e != nil || integrity != "ok" {
				t.Fatalf("recovery integrity: %q %v", integrity, e)
			}
		})
	}
}

func TestDiskReserveRefusesBeforeStartingExport(t *testing.T) {
	ctx, stop, _, e := catalog.WatchFreeSpace(context.Background(), t.TempDir()+"/db", 1<<62)
	if e == nil {
		stop()
		t.Fatal("impossible reserve accepted", ctx)
	}
}
