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
)

// SnapshotSQL runs in a single PostgreSQL repeatable-read, read-only snapshot.
// It does not export derived mirror tables: API queries derive dates and
// artist browse membership from the replicated source rows.
func SnapshotSQL(limit int) string {
	var s strings.Builder
	s.WriteString("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSET search_path=musicbrainz;\n")
	s.WriteString("SELECT json_build_object('state',json_build_object('schema_sequence',current_schema_sequence,'replication_sequence',current_replication_sequence,'timestamp',last_replication_date::text)) FROM replication_control;\n")
	for _, t := range Tables {
		lim := ""
		if limit > 0 {
			lim = fmt.Sprintf(" LIMIT %d", limit)
		}
		fmt.Fprintf(&s, "SELECT json_build_object('table','musicbrainz.%s','row',row_to_json(t)) FROM (SELECT %s FROM musicbrainz.%s%s) t;\n", t.Name, quoted(t.Columns), Quote(t.Name), lim)
	}
	s.WriteString("SELECT '{\"complete\":true}';\nCOMMIT;\n")
	return s.String()
}

type Source struct {
	Container, Database, User string
	Limit                     int
}

func (s Source) Command(ctx context.Context) *exec.Cmd {
	args := []string{"-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-d", s.Database}
	if s.User != "" {
		args = append(args, "-U", s.User)
	}
	var cmd *exec.Cmd
	if s.Container != "" {
		cmd = exec.CommandContext(ctx, "docker", append([]string{"exec", "-i", s.Container, "psql"}, args...)...)
	} else {
		cmd = exec.CommandContext(ctx, "psql", args...)
	}
	cmd.Stdin = strings.NewReader(SnapshotSQL(s.Limit))
	cmd.Stderr = os.Stderr
	return cmd
}

func Bootstrap(ctx context.Context, source Source, path string) error {
	if _, e := os.Stat(path); e == nil {
		return fmt.Errorf("destination already exists: %s", path)
	} else if !os.IsNotExist(e) {
		return e
	}
	cmd := source.Command(ctx)
	r, e := cmd.StdoutPipe()
	if e != nil {
		return e
	}
	if e = cmd.Start(); e != nil {
		return e
	}
	e = ImportSnapshot(ctx, r, path, source.Limit == 0, func() error { return cmd.Wait() })
	if e != nil {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}
	return e
}

// ImportSnapshot publishes only a complete, indexed database. Failed imports
// are disposable and never replace an existing database. A capped export is a
// diagnostic sample and cannot be served or replicated.
func ImportSnapshot(ctx context.Context, r io.Reader, path string, production bool, sourceDone func() error) error {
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
	}()
	db, e := sql.Open("sqlite3", tmp+"?_cache_size=-65536")
	if e != nil {
		return e
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, e = db.ExecContext(ctx, "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE"); e != nil {
		return e
	}
	if e = Create(ctx, db); e != nil {
		return e
	}
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 65536), 16<<20)
	var state *MirrorState
	complete := false
	count := 0
	counts := map[string]int64{}
	seen := map[string]bool{}
	stmts := map[string]*sql.Stmt{}
	flush := func() error {
		for _, s := range stmts {
			s.Close()
		}
		stmts = map[string]*sql.Stmt{}
		if e := tx.Commit(); e != nil {
			return e
		}
		var e error
		tx, e = db.BeginTx(ctx, nil)
		return e
	}
	for scanner.Scan() {
		if e = ctx.Err(); e != nil {
			return e
		}
		if complete {
			return fmt.Errorf("data after completion marker")
		}
		var v struct {
			State    *MirrorState    `json:"state"`
			Table    string          `json:"table"`
			Row      json.RawMessage `json:"row"`
			Complete bool            `json:"complete"`
		}
		if e = json.Unmarshal(scanner.Bytes(), &v); e != nil {
			return fmt.Errorf("decode snapshot: %w", e)
		}
		if v.State != nil {
			if state != nil || count != 0 {
				return fmt.Errorf("duplicate/misplaced snapshot state")
			}
			state = v.State
			if state.Schema != SchemaSequence || state.Sequence < 0 {
				return fmt.Errorf("unsupported snapshot schema/sequence: %+v", state)
			}
			if _, e = tx.ExecContext(ctx, "INSERT INTO mirror_state VALUES(1,?,?,?,?,0)", FormatVersion, state.Schema, state.Sequence, state.Timestamp); e != nil {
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
		row, e := DecodeRow(v.Row)
		if e != nil {
			return e
		}
		vs, e := t.Values(row, t.Columns)
		if e != nil {
			return fmt.Errorf("%s: %w", t.Name, e)
		}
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
	if e = scanner.Err(); e != nil {
		return e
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
	if _, e = db.ExecContext(ctx, "PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL"); e != nil {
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
