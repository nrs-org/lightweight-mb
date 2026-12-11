package catalog

import (
	"archive/tar"
	"bufio"
	"compress/bzip2"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Packet struct {
	Schema, Sequence int64
	Timestamp        string
	db               *sql.DB
	path             string
}

func (p *Packet) Info(ctx context.Context) (map[string]any, error) {
	var n int64
	if e := p.db.QueryRowContext(ctx, "SELECT count(*) FROM ops").Scan(&n); e != nil {
		return nil, e
	}
	return map[string]any{"schema_sequence": p.Schema, "replication_sequence": p.Sequence, "timestamp": p.Timestamp, "projected_operations": n}, nil
}

func (p *Packet) Close() {
	if p.db != nil {
		p.db.Close()
	}
	if p.path != "" {
		os.Remove(p.path)
		os.Remove(p.path + "-journal")
	}
}

// COPY escaping is a transport layer outside JSON escaping. Always decode it
// first, including backslashes inside JSON strings (newline, quote, Unicode).
func copyText(s string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		i++
		if i == len(s) {
			return "", fmt.Errorf("trailing COPY escape")
		}
		switch s[i] {
		case 'b':
			b.WriteByte('\b')
		case 'f':
			b.WriteByte('\f')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'v':
			b.WriteByte('\v')
		case 'x':
			start := i + 1
			end := start
			for end < len(s) && end < start+2 && strings.ContainsRune("0123456789abcdefABCDEF", rune(s[end])) {
				end++
			}
			if end == start {
				return "", fmt.Errorf("invalid hex COPY escape")
			}
			v, e := strconv.ParseUint(s[start:end], 16, 8)
			if e != nil {
				return "", e
			}
			b.WriteByte(byte(v))
			i = end - 1
		default:
			if s[i] >= '0' && s[i] <= '7' {
				start := i
				end := i + 1
				for end < len(s) && end < start+3 && s[end] >= '0' && s[end] <= '7' {
					end++
				}
				v, e := strconv.ParseUint(s[start:end], 8, 8)
				if e != nil {
					return "", e
				}
				b.WriteByte(byte(v))
				i = end - 1
			} else {
				b.WriteByte(s[i])
			}
		}
	}
	return b.String(), nil
}

func ReadPacket(ctx context.Context, r io.Reader) (p *Packet, err error) {
	f, e := os.CreateTemp("", "lightweight-mb-packet-*.db")
	if e != nil {
		return nil, e
	}
	path := f.Name()
	f.Close()
	db, e := sql.Open("sqlite3", path+"?_cache_size=-16384")
	if e != nil {
		os.Remove(path)
		return nil, e
	}
	db.SetMaxOpenConns(1)
	p = &Packet{db: db, path: path}
	staged := p
	defer func() {
		if err != nil {
			staged.Close()
		}
	}()
	if _, e = db.ExecContext(ctx, "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; CREATE TABLE ops(seq INTEGER PRIMARY KEY,xid INTEGER NOT NULL,tablename TEXT NOT NULL,op TEXT NOT NULL,olddata TEXT,newdata TEXT); CREATE TABLE transactions(xid INTEGER PRIMARY KEY,final_seq INTEGER NOT NULL)"); e != nil {
		return nil, e
	}
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	stmt, e := tx.PrepareContext(ctx, "INSERT INTO ops VALUES(?,?,?,?,?,?)")
	if e != nil {
		return nil, e
	}
	defer stmt.Close()
	seen := map[string]bool{}
	tr := tar.NewReader(r)
	for {
		h, e := tr.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return nil, fmt.Errorf("read packet archive: %w", e)
		}
		name := strings.TrimPrefix(h.Name, "./")
		if name != "SCHEMA_SEQUENCE" && name != "REPLICATION_SEQUENCE" && name != "TIMESTAMP" && name != "mbdump/pending_data" {
			continue
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate packet entry %s", name)
		}
		seen[name] = true
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA {
			return nil, fmt.Errorf("packet entry is not a regular file: %s", name)
		}
		if name != "mbdump/pending_data" {
			if h.Size > 4096 {
				return nil, fmt.Errorf("oversized packet metadata")
			}
			b, e := io.ReadAll(tr)
			if e != nil {
				return nil, e
			}
			s := strings.TrimSpace(string(b))
			switch name {
			case "SCHEMA_SEQUENCE":
				p.Schema, e = strconv.ParseInt(s, 10, 64)
			case "REPLICATION_SEQUENCE":
				p.Sequence, e = strconv.ParseInt(s, 10, 64)
			case "TIMESTAMP":
				p.Timestamp = s
			}
			if e != nil {
				return nil, e
			}
			continue
		}
		scanner := bufio.NewScanner(tr)
		scanner.Buffer(make([]byte, 65536), 16<<20)
		line := 0
		for scanner.Scan() {
			line++
			if e = ctx.Err(); e != nil {
				return nil, e
			}
			fields := strings.Split(scanner.Text(), "\t")
			if len(fields) != 6 && len(fields) != 8 {
				return nil, fmt.Errorf("pending_data line %d: expected six or eight columns, got %d", line, len(fields))
			}
			seq, e := strconv.ParseInt(fields[0], 10, 64)
			if e != nil {
				return nil, e
			}
			xid, e := strconv.ParseInt(fields[3], 10, 64)
			if e != nil {
				return nil, e
			}
			name, e := copyText(fields[1])
			if e != nil {
				return nil, e
			}
			if _, e = tx.ExecContext(ctx, "INSERT INTO transactions VALUES(?,?) ON CONFLICT(xid) DO UPDATE SET final_seq=max(final_seq,excluded.final_seq)", xid, seq); e != nil {
				return nil, e
			}
			if _, ok := LookupTable(name); !ok {
				continue
			}
			if fields[2] != "i" && fields[2] != "u" && fields[2] != "d" {
				return nil, fmt.Errorf("unknown operation %q", fields[2])
			}
			var vals [2]any
			for i, s := range fields[4:6] {
				if s == `\N` {
					continue
				}
				s, e = copyText(s)
				if e != nil {
					return nil, e
				}
				if _, e = DecodeRow([]byte(s)); e != nil {
					return nil, fmt.Errorf("pending_data line %d JSON: %w", line, e)
				}
				vals[i] = s
			}
			if _, e = stmt.ExecContext(ctx, seq, xid, name, fields[2], vals[0], vals[1]); e != nil {
				return nil, e
			}
		}
		if e = scanner.Err(); e != nil {
			return nil, e
		}
	}
	// Tar ends before the compressor necessarily reaches its footer. Drain the
	// remaining compressed stream so truncation/checksum errors prevent commit.
	if _, e = io.Copy(io.Discard, r); e != nil {
		return nil, fmt.Errorf("packet stream incomplete: %w", e)
	}
	if !seen["SCHEMA_SEQUENCE"] || !seen["REPLICATION_SEQUENCE"] || !seen["mbdump/pending_data"] {
		return nil, fmt.Errorf("packet missing required entry")
	}
	if p.Schema < 0 || p.Sequence < 0 {
		return nil, fmt.Errorf("negative sequence")
	}
	if e = tx.Commit(); e != nil {
		return nil, e
	}
	// Match upstream transaction ordering, including omitted-table operations.
	if _, e = db.ExecContext(ctx, "CREATE INDEX ops_xid ON ops(xid,seq); CREATE INDEX transaction_order ON transactions(final_seq)"); e != nil {
		return nil, e
	}
	return p, nil
}

func ApplyPacket(ctx context.Context, db *sql.DB, p *Packet) error {
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	state, e := State(ctx, tx)
	if e != nil {
		return e
	}
	if p.Schema != state.Schema {
		return fmt.Errorf("schema mismatch: mirror=%d packet=%d", state.Schema, p.Schema)
	}
	if p.Sequence != state.Sequence+1 {
		return fmt.Errorf("out-of-order packet: mirror=%d packet=%d expected=%d", state.Sequence, p.Sequence, state.Sequence+1)
	}
	rows, e := p.db.QueryContext(ctx, "SELECT o.tablename,o.op,o.olddata,o.newdata FROM transactions t JOIN ops o ON o.xid=t.xid ORDER BY t.final_seq,o.seq")
	if e != nil {
		return e
	}
	defer rows.Close()
	writer, e := NewRowWriter(ctx, tx)
	if e != nil {
		return e
	}
	n := 0
	for rows.Next() {
		var name, op string
		var oldS, newS sql.NullString
		if e = rows.Scan(&name, &op, &oldS, &newS); e != nil {
			return e
		}
		t, _ := LookupTable(name)
		var old, new RawRow
		if oldS.Valid {
			old, e = DecodeRow([]byte(oldS.String))
			if e != nil {
				return e
			}
		}
		if newS.Valid {
			new, e = DecodeRow([]byte(newS.String))
			if e != nil {
				return e
			}
		}
		if e = writer.Mutation(t, op, old, new); e != nil {
			return fmt.Errorf("packet %d %s %s: %w", p.Sequence, t.Name, op, e)
		}
		n++
	}
	if e = rows.Err(); e != nil {
		return e
	}
	if e = writer.Flush(); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "UPDATE mirror_state SET replication_sequence=?,timestamp=? WHERE id=1", p.Sequence, p.Timestamp); e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return e
	}
	log.Printf("applied packet %d (%d projected changes)", p.Sequence, n)
	return nil
}

func ApplyFile(ctx context.Context, db *sql.DB, path string) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	var r io.Reader = f
	if strings.HasSuffix(path, ".bz2") {
		r = bzip2.NewReader(f)
	}
	p, e := ReadPacket(ctx, r)
	if e != nil {
		return e
	}
	defer p.Close()
	return ApplyPacket(ctx, db, p)
}

func Sync(ctx context.Context, db *sql.DB, base, token string, client *http.Client) error {
	return syncPackets(ctx, func(ctx context.Context) (MirrorState, error) {
		return State(ctx, db)
	}, func(ctx context.Context, p *Packet) error {
		return ApplyPacket(ctx, db, p)
	}, base, token, client)
}

// Download and stage packets while serving reads. Only apply requires a writer.
func syncPackets(ctx context.Context, stateOf func(context.Context) (MirrorState, error), apply func(context.Context, *Packet) error, base, token string, client *http.Client) error {
	if token == "" {
		return errors.New("METABRAINZ_ACCESS_TOKEN is not set")
	}
	parsed, e := url.Parse(base)
	if e != nil || parsed.Scheme == "" || parsed.Host == "" {
		return errors.New("invalid replication base URL")
	}
	for {
		state, e := stateOf(ctx)
		if e != nil {
			return e
		}
		next := state.Sequence + 1
		u := *parsed
		u.Path = strings.TrimRight(u.Path, "/") + fmt.Sprintf("/replication-%d-v2.tar.bz2", next)
		q := u.Query()
		q.Set("token", token)
		u.RawQuery = q.Encode()
		var resp *http.Response
		for attempt := 0; attempt < 6; attempt++ {
			req, e := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
			if e != nil {
				return errors.New("cannot construct replication request")
			}
			req.Header.Set("User-Agent", "lightweight-mb/0.1 (https://github.com/nrs-org/lightweight-mb)")
			resp, e = client.Do(req)
			if e == nil && resp.StatusCode != 429 && resp.StatusCode < 500 {
				break
			}
			if resp != nil {
				resp.Body.Close()
			}
			if attempt == 5 {
				if e != nil {
					return fmt.Errorf("packet %d download failed", next)
				}
				return fmt.Errorf("packet %d HTTP %d", next, resp.StatusCode)
			}
			delay := time.Second * time.Duration(1<<attempt)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		if resp.StatusCode == 404 {
			resp.Body.Close()
			log.Printf("caught up at packet %d", state.Sequence)
			return nil
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			return fmt.Errorf("packet %d HTTP %d", next, resp.StatusCode)
		}
		p, e := ReadPacket(ctx, bzip2.NewReader(resp.Body))
		resp.Body.Close()
		if e != nil {
			return fmt.Errorf("read packet %d: %w", next, e)
		}
		if p.Sequence != next {
			p.Close()
			return fmt.Errorf("downloaded packet sequence %d, expected %d", p.Sequence, next)
		}
		e = apply(ctx, p)
		p.Close()
		if e != nil {
			return e
		}
	}
}
