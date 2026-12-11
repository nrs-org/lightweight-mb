package catalog

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// SnapshotSQL runs in a single PostgreSQL repeatable-read, read-only snapshot.
// It does not export derived mirror tables: API queries derive dates and
// artist browse membership from the replicated source rows.
func SnapshotSQL(limit int) string { return SnapshotSQLStorage(limit, "plain") }

func SnapshotSQLStorage(limit int, storage string) string {
	var s strings.Builder
	s.WriteString("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSET search_path=musicbrainz;\n")
	if storage == "zstd" || storage == "packed" {
		// Ordered bulk reads should stream from source indexes, rather than
		// sorting entire catalogue tables on the source's nearly-full disk.
		s.WriteString("SET LOCAL enable_seqscan=off;\nSET LOCAL enable_bitmapscan=off;\n")
	}
	s.WriteString("SELECT json_build_object('state',json_build_object('schema_sequence',current_schema_sequence,'replication_sequence',current_replication_sequence,'timestamp',last_replication_date::text)) FROM replication_control;\n")
	for _, t := range Tables {
		lim := ""
		if limit > 0 {
			lim = fmt.Sprintf(" LIMIT %d", limit)
		}
		order := ""
		if _, packed := layout(t); packed && storage == "packed" {
			order = " ORDER BY id"
		}
		if storage == "zstd" {
			order = " ORDER BY " + quoted(t.Keys)
		}
		fmt.Fprintf(&s, "SELECT json_build_object('table','%s','row',row_to_json(t)) FROM (SELECT %s FROM %s.%s%s%s) t;\n", t.QualifiedName(), quoted(t.Columns), Quote(t.Schema), Quote(t.Name), order, lim)
	}
	s.WriteString("SELECT '{\"complete\":true}';\nCOMMIT;\n")
	return s.String()
}

type Source struct {
	Container, Database, User string
	Limit                     int
	Storage                   string
	MaxBytes                  int64
	ReserveBytes              int64
	applicationName           string
}

func (s Source) Command(ctx context.Context) *exec.Cmd {
	// psql otherwise buffers the entire SELECT result before printing it.
	// Cursor batches bound reader memory even for tens of millions of rows.
	args := []string{"-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-v", "FETCH_COUNT=5000", "-d", s.Database}
	if s.User != "" {
		args = append(args, "-U", s.User)
	}
	var cmd *exec.Cmd
	if s.Container != "" {
		dockerArgs := []string{"exec", "-i"}
		if s.applicationName != "" {
			dockerArgs = append(dockerArgs, "-e", "PGAPPNAME="+s.applicationName)
		}
		cmd = exec.CommandContext(ctx, "docker", append(append(dockerArgs, s.Container, "psql"), args...)...)
	} else {
		cmd = exec.CommandContext(ctx, "psql", args...)
		if s.applicationName != "" {
			cmd.Env = append(os.Environ(), "PGAPPNAME="+s.applicationName)
		}
	}
	cmd.Stdin = strings.NewReader(SnapshotSQLStorage(s.Limit, s.Storage))
	cmd.Stderr = os.Stderr
	return cmd
}

// Killing a docker exec client does not necessarily stop its psql child.
// Explicitly release only this export's tagged, read-only source connection.
func (s Source) stopSnapshot() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := s.Command(ctx)
	name := strings.ReplaceAll(s.applicationName, "'", "''")
	cmd.Stdin = strings.NewReader("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='" + name + "' AND pid<>pg_backend_pid();\n")
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if e := cmd.Run(); e != nil {
		log.Printf("could not release export source connection: %v", e)
	}
}

func Bootstrap(ctx context.Context, source Source, path string) error {
	ctx, stop, diskFailure, e := WatchFreeSpace(ctx, path, source.ReserveBytes)
	if e != nil {
		return e
	}
	defer stop()
	if _, e := os.Stat(path); e == nil {
		return fmt.Errorf("destination already exists: %s", path)
	} else if !os.IsNotExist(e) {
		return e
	}
	source.applicationName = fmt.Sprintf("lmb-export-%d-%x", os.Getpid(), time.Now().UnixNano())
	cmd := source.Command(ctx)
	killClient := cmd.Cancel
	var cancelOnce sync.Once
	cmd.Cancel = func() error {
		cancelOnce.Do(source.stopSnapshot)
		return killClient()
	}
	r, e := cmd.StdoutPipe()
	if e != nil {
		return e
	}
	if e = cmd.Start(); e != nil {
		return e
	}
	storage := source.Storage
	if storage == "" {
		storage = "plain"
	}
	e = importSnapshot(ctx, r, path, source.Limit == 0, storage, source.MaxBytes, func() error { return cmd.Wait() })
	if failure := diskFailure(); failure != nil {
		e = failure
	}
	if e != nil {
		if cmd.Process != nil {
			_ = cmd.Cancel()
		}
		_ = cmd.Wait()
	}
	return e
}

// ImportSnapshot publishes only a complete, indexed database. Failed imports
// are disposable and never replace an existing database. A capped export is a
// diagnostic sample and cannot be served or replicated.
func ImportSnapshot(ctx context.Context, r io.Reader, path string, production bool, sourceDone func() error) error {
	return ImportSnapshotStorage(ctx, r, path, production, "plain", sourceDone)
}

func ImportSnapshotStorage(ctx context.Context, r io.Reader, path string, production bool, storage string, sourceDone func() error) error {
	return importSnapshot(ctx, r, path, production, storage, 0, sourceDone)
}

// MaxBytes caps the SQLite main file during bootstrap. Index-sort temporaries
// and the existing PostgreSQL source are outside this limit.
func importSnapshot(ctx context.Context, r io.Reader, path string, production bool, storage string, maxBytes int64, sourceDone func() error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 65536), 16<<20)
	return importSnapshotEntries(ctx, func() (snapshotEntry, error) {
		var entry snapshotEntry
		if !scanner.Scan() {
			if e := scanner.Err(); e != nil {
				return entry, e
			}
			return entry, io.EOF
		}
		if e := json.Unmarshal(scanner.Bytes(), &entry); e != nil {
			return entry, fmt.Errorf("decode snapshot: %w", e)
		}
		return entry, nil
	}, path, production, storage, maxBytes, sourceDone)
}

// Both sources share batching, storage, index construction and atomic publication.
// COPY dumps supply typed values directly, avoiding a JSON encode/decode per row.
type snapshotEntry struct {
	State    *MirrorState    `json:"state"`
	Table    string          `json:"table"`
	Row      json.RawMessage `json:"row"`
	Complete bool            `json:"complete"`
	Values   []any           `json:"-"`
}

func importSnapshotEntries(ctx context.Context, next func() (snapshotEntry, error), path string, production bool, storage string, maxBytes int64, sourceDone func() error) error {
	if maxBytes < 0 || (maxBytes != 0 && maxBytes < 4096) {
		return fmt.Errorf("max-bytes must be zero or at least 4096")
	}
	version := FormatVersion
	if storage == "packed" {
		version = PackedFormatVersion
	} else if storage != "plain" && storage != "zstd" {
		return fmt.Errorf("unknown storage %q", storage)
	}
	abs, e := filepath.Abs(path)
	if e != nil {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(abs), ".lightweight-mb-import-*.db")
	if e != nil {
		return e
	}
	tmp := f.Name()
	f.Close()
	defer func() {
		_ = os.Remove(tmp)
		_ = os.Remove(tmp + "-journal")
		_ = os.Remove(tmp + "-wal")
		_ = os.Remove(tmp + "-shm")
		_ = os.Remove(tmp + "-inner-journal")
	}()
	db, e := NewStorageDatabase(tmp, storage, maxBytes)
	if e != nil {
		return e
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, e = db.ExecContext(ctx, "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE"); e != nil {
		return e
	}
	if maxBytes != 0 && storage != "zstd" {
		var pageSize int64
		if e = db.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); e != nil {
			return e
		}
		if maxBytes < pageSize {
			return fmt.Errorf("max-bytes is smaller than one SQLite page")
		}
		if _, e = db.ExecContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", maxBytes/pageSize)); e != nil {
			return e
		}
	}
	if e = CreateStorage(ctx, db, storage); e != nil {
		return e
	}
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	var state *MirrorState
	complete := false
	count := 0
	counts := map[string]int64{}
	seen := map[string]bool{}
	stmts := map[string]*sql.Stmt{}
	var writer *RowWriter
	flush := func() error {
		if writer != nil {
			if e := writer.Flush(); e != nil {
				return e
			}
		}
		for _, s := range stmts {
			s.Close()
		}
		stmts = map[string]*sql.Stmt{}
		if e := tx.Commit(); e != nil {
			return e
		}
		var e error
		tx, e = db.BeginTx(ctx, nil)
		if e == nil {
			writer, e = NewRowWriter(ctx, tx)
		}
		return e
	}
	for {
		if e = ctx.Err(); e != nil {
			return e
		}
		v, readErr := next()
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
		if complete {
			return fmt.Errorf("data after completion marker")
		}
		if v.State != nil {
			if state != nil || count != 0 {
				return fmt.Errorf("duplicate/misplaced snapshot state")
			}
			state = v.State
			if state.Schema != SchemaSequence || state.Sequence < 0 {
				return fmt.Errorf("unsupported snapshot schema/sequence: %+v", state)
			}
			if _, e = tx.ExecContext(ctx, "INSERT INTO mirror_state VALUES(1,?,?,?,?,0)", version, state.Schema, state.Sequence, state.Timestamp); e != nil {
				return e
			}
			writer, e = NewRowWriter(ctx, tx)
			if e != nil {
				return e
			}
			continue
		}
		if v.Complete {
			if state == nil {
				return fmt.Errorf("snapshot has no state")
			}
			complete = true
			continue
		}
		if state == nil {
			return fmt.Errorf("row before snapshot state")
		}
		t, ok := LookupTable(v.Table)
		if !ok {
			return fmt.Errorf("unexpected snapshot table %q", v.Table)
		}
		if !seen[t.Name] {
			log.Printf("importing %s", t.Name)
			seen[t.Name] = true
		}
		vs := v.Values
		if vs == nil {
			row, e := DecodeRow(v.Row)
			if e != nil {
				return e
			}
			vs, e = t.Values(row, t.Columns)
			if e != nil {
				return fmt.Errorf("%s: %w", t.Name, e)
			}
		}
		if _, packed := layout(t); storage == "packed" && packed {
			if e = writer.Insert(t, vs); e != nil {
				return fmt.Errorf("import %s: %w", t.Name, e)
			}
		} else {
			stmt := stmts[t.Name]
			if stmt == nil {
				stmt, e = tx.PrepareContext(ctx, t.InsertSQL())
				if e != nil {
					return e
				}
				stmts[t.Name] = stmt
			}
			if _, e = stmt.ExecContext(ctx, vs...); e != nil {
				return fmt.Errorf("import %s: %w", t.Name, e)
			}
		}
		count++
		counts[t.Name]++
		if count%20000 == 0 {
			if e = flush(); e != nil {
				return e
			}
		}
		if count%1000000 == 0 {
			log.Printf("imported %d rows", count)
		}
	}
	if !complete || state == nil {
		return fmt.Errorf("incomplete snapshot")
	}
	if sourceDone != nil {
		if e = sourceDone(); e != nil {
			return fmt.Errorf("source export failed: %w", e)
		}
	}
	for _, s := range stmts {
		s.Close()
	}
	if e = writer.Flush(); e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return e
	}
	log.Printf("building indexes for %d rows", count)
	if e = CreateIndexes(ctx, db); e != nil {
		return e
	}
	ready := 0
	if production {
		ready = 1
	}
	if _, e = db.ExecContext(ctx, "UPDATE mirror_state SET ready=? WHERE id=1", ready); e != nil {
		return e
	}
	journal := "DELETE"
	if storage == "zstd" {
		journal = "MEMORY"
	}
	if _, e = db.ExecContext(ctx, "PRAGMA journal_mode="+journal+"; PRAGMA synchronous=FULL"); e != nil {
		return e
	}
	if e = db.Close(); e != nil {
		return e
	}
	// Bulk loading disables journaling only on this unpublished disposable
	// file. Flush it before publishing the final database directory entry.
	file, e := os.OpenFile(tmp, os.O_RDWR, 0)
	if e != nil {
		return e
	}
	e = file.Sync()
	closeErr := file.Close()
	if e != nil {
		return e
	}
	if closeErr != nil {
		return closeErr
	}
	// Hard-link publication is atomic and cannot overwrite a concurrent creator.
	if e = os.Link(tmp, abs); e != nil {
		return fmt.Errorf("publish database: %w", e)
	}
	dir, e := os.Open(filepath.Dir(abs))
	if e != nil {
		return e
	}
	e = dir.Sync()
	dir.Close()
	if e != nil {
		return e
	}
	log.Printf("export complete: %s (%d rows; production=%t)", abs, count, production)
	return nil
}
