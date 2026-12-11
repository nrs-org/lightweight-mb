package catalog_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"net/http"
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

func compressedPath(t *testing.T) string {
	t.Helper()
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	db := testutil.DatabaseStorage(t, true, "zstd")
	var seq int
	var name, path string
	if e := db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); e != nil {
		t.Fatal(e)
	}
	if e := db.Close(); e != nil {
		t.Fatal(e)
	}
	return strings.TrimSuffix(path, "-inner")
}

func readerPool(t *testing.T, path string, connections int) *catalog.ReadPool {
	t.Helper()
	pool, e := catalog.OpenReadPool(context.Background(), path, connections)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { pool.Close() })
	return pool
}

func recordingResponse(ctx context.Context, pool *catalog.ReadPool) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/ws/2/recording/00000000-0000-4000-8000-000000000010?fmt=json", nil).WithContext(ctx)
	(&webapi.API{Pool: pool}).ServeHTTP(w, r)
	return w
}

func TestCompressedParallelReaders(t *testing.T) {
	pool := readerPool(t, compressedPath(t), 2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, release, e := pool.Acquire(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	// Keep a real SQLite read transaction pinned on the first connection.
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	var title string
	if e = tx.QueryRow("SELECT name FROM recording WHERE id=10").Scan(&title); e != nil {
		t.Fatal(e)
	}
	w := recordingResponse(ctx, pool)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"title":"Original"`) {
		t.Fatalf("second reader blocked or failed: %d %s", w.Code, w.Body.String())
	}
	if db.Stats().OpenConnections != 2 {
		t.Fatalf("not two actual readers: %+v", db.Stats())
	}
	conn, e := db.Conn(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	var cache int
	if e = conn.QueryRowContext(ctx, "PRAGMA cache_size").Scan(&cache); e != nil || cache != -16384 {
		t.Fatalf("reader cache: %d %v", cache, e)
	}
	if _, e = conn.ExecContext(ctx, "UPDATE recording SET name='forbidden'"); e == nil {
		t.Fatal("read pool accepted writes")
	}
}

func TestCompressedWriterDrainsReadersAndRestoresPool(t *testing.T) {
	for _, outcome := range []string{"commit", "rollback", "cancel"} {
		t.Run(outcome, func(t *testing.T) {
			pool := readerPool(t, compressedPath(t), 2)
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			db, release, e := pool.Acquire(ctx)
			if e != nil {
				t.Fatal(e)
			}
			defer release()
			conn, e := db.Conn(ctx)
			if e != nil {
				t.Fatal(e)
			}
			defer conn.Close()
			writerCtx, cancelWriter := context.WithCancel(ctx)
			defer cancelWriter()
			entered, finish := make(chan struct{}), make(chan struct{})
			defer close(finish)
			done := make(chan error, 1)
			go func() {
				done <- pool.WithWriter(writerCtx, func(writer *sql.DB) error {
					if writer.Stats().MaxOpenConnections != 1 {
						return errors.New("writer has multiple connections")
					}
					tx, e := writer.BeginTx(writerCtx, nil)
					if e != nil {
						return e
					}
					defer tx.Rollback()
					if _, e = tx.ExecContext(writerCtx, "UPDATE recording SET name='New'; UPDATE mirror_state SET replication_sequence=101"); e != nil {
						return e
					}
					close(entered)
					select {
					case <-finish:
					case <-writerCtx.Done():
						return writerCtx.Err()
					}
					if outcome == "rollback" {
						return errors.New("test rollback")
					}
					return tx.Commit()
				})
			}()
			select {
			case <-entered:
				t.Fatal("writer crossed an active reader lease")
			case e := <-done:
				t.Fatalf("writer failed before drain: %v", e)
			case <-time.After(30 * time.Millisecond):
			}
			conn.Close()
			release()
			select {
			case <-entered:
			case e := <-done:
				t.Fatalf("writer open failed after closing readers: %v", e)
			case <-ctx.Done():
				t.Fatal("writer did not drain")
			}
			waitCtx, cancelWait := context.WithTimeout(ctx, 30*time.Millisecond)
			_, _, e = pool.Acquire(waitCtx)
			cancelWait()
			if !errors.Is(e, context.DeadlineExceeded) {
				t.Fatalf("request did not wait cancellably: %v", e)
			}
			response := make(chan *httptest.ResponseRecorder, 1)
			go func() { response <- recordingResponse(ctx, pool) }()
			if outcome == "cancel" {
				cancelWriter()
			} else {
				finish <- struct{}{}
			}
			select {
			case e := <-done:
				if (e == nil) != (outcome == "commit") {
					t.Fatalf("writer outcome: %v", e)
				}
			case <-ctx.Done():
				t.Fatal("writer did not finish")
			}
			want, sequence := "Original", int64(100)
			if outcome == "commit" {
				want, sequence = "New", 101
			}
			select {
			case w := <-response:
				if w.Code != 200 || !strings.Contains(w.Body.String(), `"title":"`+want+`"`) {
					t.Fatalf("reader after writer: %d %s", w.Code, w.Body.String())
				}
			case <-ctx.Done():
				t.Fatal("queued request did not resume")
			}
			state, e := pool.State(ctx)
			if e != nil || state.Sequence != sequence {
				t.Fatalf("mixed packet state: %+v %v", state, e)
			}
			// The old sql.DB must be fully closed, including its idle connections.
			if e = db.PingContext(ctx); e == nil {
				t.Fatal("old pool survived writer transition")
			}
		})
	}
}

func TestCompressedCancelDuringDrainKeepsReaders(t *testing.T) {
	pool := readerPool(t, compressedPath(t), 2)
	db, release, e := pool.Acquire(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	e = pool.WithWriter(ctx, func(*sql.DB) error {
		t.Error("writer ran before readers drained")
		return nil
	})
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("drain cancellation: %v", e)
	}
	if e = db.Ping(); e != nil {
		t.Fatalf("cancelled drain closed readers: %v", e)
	}
	if w := recordingResponse(context.Background(), pool); w.Code != 200 {
		t.Fatalf("readers remained paused: %d", w.Code)
	}
}

func TestCompressedReopenFailureAndRecovery(t *testing.T) {
	path := compressedPath(t)
	pool := readerPool(t, path, 2)
	ctx := context.Background()
	e := pool.WithWriter(ctx, func(db *sql.DB) error {
		return os.Rename(path, path+".moved")
	})
	if e == nil || !strings.Contains(e.Error(), "reopen readers") {
		t.Fatalf("reopen failure was hidden: %v", e)
	}
	if w := recordingResponse(ctx, pool); w.Code != 503 {
		t.Fatalf("unavailable pool response: %d", w.Code)
	}
	if e = os.Rename(path+".moved", path); e != nil {
		t.Fatal(e)
	}
	if e = pool.Recover(ctx); e != nil {
		t.Fatal(e)
	}
	if w := recordingResponse(ctx, pool); w.Code != 200 {
		t.Fatalf("recovered pool response: %d", w.Code)
	}
}

func TestCompressedSyncKeepsReadersDuringDownloadAndAppliesPackets(t *testing.T) {
	pool := readerPool(t, compressedPath(t), 2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	data := operation(1, 1, "recording", "u", map[string]any{"id": 10}, map[string]any{"name": "Replicated"})
	cmd := exec.Command("bzip2", "-c")
	cmd.Stdin = bytes.NewReader(packet(t, 31, 101, data, true))
	compressed, e := cmd.Output()
	if e != nil {
		t.Fatal(e)
	}
	download, proceed := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "test-token" {
			t.Error("missing token")
		}
		if !strings.Contains(r.URL.Path, "replication-101-") {
			w.WriteHeader(404)
			return
		}
		close(download)
		select {
		case <-proceed:
		case <-r.Context().Done():
			return
		}
		w.Write(compressed)
	}))
	defer server.Close()
	defer close(proceed)
	done := make(chan error, 1)
	go func() { done <- pool.Sync(ctx, server.URL, "test-token", server.Client()) }()
	select {
	case <-download:
	case <-ctx.Done():
		t.Fatal("no packet download")
	}
	if w := recordingResponse(ctx, pool); w.Code != 200 || !strings.Contains(w.Body.String(), `"title":"Original"`) {
		t.Fatalf("download paused reads: %d %s", w.Code, w.Body.String())
	}
	proceed <- struct{}{}
	select {
	case e = <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal("sync did not finish")
	}
	if w := recordingResponse(ctx, pool); w.Code != 200 || !strings.Contains(w.Body.String(), `"title":"Replicated"`) {
		t.Fatalf("packet not served after reopen: %d %s", w.Code, w.Body.String())
	}
	state, e := pool.State(ctx)
	if e != nil || state.Sequence != 101 {
		t.Fatalf("sync sequence: %+v %v", state, e)
	}
}
