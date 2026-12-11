package catalog

// Packed storage keeps indexed keys in ordinary SQLite tables and moves the
// remaining fields into compressed blocks. Views preserve the source schema
// used by the API. All block changes participate in the packet's SQLite tx.
import (
	"bytes"
	"compress/zlib"
	"container/list"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"sort"
	"strings"

	sqlite3 "github.com/mattn/go-sqlite3"
)

const PackedFormatVersion = 2
const DriverName = "sqlite3-lightweight-mb"
const blockRows int64 = 1024
const maxBlockBytes = 16 << 20
const readCacheBytes = 2 << 20
const writeCacheBytes = 8 << 20

type packedLayout struct {
	t             Table
	id            int64
	meta, payload []string
}

func layout(t Table) (packedLayout, bool) {
	var id int64
	var meta []string
	switch t.Name {
	case "recording":
		id, meta = 1, []string{"id", "gid", "artist_credit"}
	case "track":
		id, meta = 2, []string{"id", "medium", "position", "recording"}
	case "url":
		id, meta = 3, []string{"id", "gid"}
	default:
		return packedLayout{}, false
	}
	l := packedLayout{t: t, id: id, meta: meta}
	for _, c := range t.Columns {
		if !contains(meta, c) {
			l.payload = append(l.payload, c)
		}
	}
	return l, true
}

func contains(cols []string, c string) bool {
	for _, v := range cols {
		if v == c {
			return true
		}
	}
	return false
}

func (l packedLayout) physical() string { return "packed_" + l.t.Name }

// URLHash is only a candidate index. Every lookup also compares the complete
// URL, so a truncated-hash collision cannot return an unrelated resource.
func URLHash(s string) []byte { h := sha256.Sum256([]byte(s)); return h[:8] }

func init() {
	sql.Register(DriverName, &sqlite3.SQLiteDriver{ConnectHook: func(c *sqlite3.SQLiteConn) error {
		cache := &blockCache{limit: readCacheBytes, items: map[blockCacheKey]*list.Element{}, order: list.New()}
		return c.RegisterFunc("lmb_field", func(blob []byte, tableID, rowID, col int64) (any, error) {
			b, e := cache.read(blob, tableID, rowID/blockRows)
			if e != nil {
				return nil, e
			}
			row, ok := b.rows[rowID]
			if !ok || col < 0 || col >= int64(len(row)) {
				return nil, fmt.Errorf("packed field missing: table=%d row=%d column=%d", tableID, rowID, col)
			}
			return row[col], nil
		}, true)
	}})
}

func StorageFormat(ctx context.Context, q Queryer) (int, error) {
	var v int
	e := q.QueryRowContext(ctx, "SELECT format_version FROM mirror_state WHERE id=1").Scan(&v)
	return v, e
}

func CreateStorage(ctx context.Context, db *sql.DB, storage string) error {
	if storage == "plain" || storage == "zstd" {
		return Create(ctx, db)
	}
	if storage != "packed" {
		return fmt.Errorf("unknown storage %q", storage)
	}
	if _, e := db.ExecContext(ctx, `CREATE TABLE mirror_state(id INTEGER PRIMARY KEY CHECK(id=1),format_version INTEGER NOT NULL,schema_sequence INTEGER NOT NULL,replication_sequence INTEGER NOT NULL,timestamp TEXT NOT NULL,ready INTEGER NOT NULL);
CREATE TABLE packed_blocks(table_id INTEGER NOT NULL,block_id INTEGER NOT NULL,data BLOB NOT NULL,PRIMARY KEY(table_id,block_id)) WITHOUT ROWID`); e != nil {
		return e
	}
	for _, t := range Tables {
		l, ok := layout(t)
		if !ok {
			if e := createTable(ctx, db, t); e != nil {
				return e
			}
			continue
		}
		defs := []string{}
		for _, def := range strings.Split(t.Definition, ",") {
			col := strings.Fields(strings.TrimSpace(def))[0]
			if contains(l.meta, col) {
				if col == "id" {
					def = "id INTEGER PRIMARY KEY CHECK(id>=0)"
				}
				defs = append(defs, def)
			}
		}
		if t.Name == "url" {
			defs = append(defs, "url_hash BLOB NOT NULL")
		}
		if _, e := db.ExecContext(ctx, "CREATE TABLE "+Quote(l.physical())+"("+strings.Join(defs, ",")+")"); e != nil {
			return e
		}
		cols := []string{}
		for _, col := range t.Columns {
			if contains(l.meta, col) {
				cols = append(cols, "r."+Quote(col))
				continue
			}
			for i, c := range l.payload {
				if c == col {
					cols = append(cols, fmt.Sprintf("lmb_field(b.data,%d,r.id,%d) AS %s", l.id, i, Quote(col)))
				}
			}
		}
		if _, e := db.ExecContext(ctx, fmt.Sprintf("CREATE VIEW %s AS SELECT %s FROM %s r JOIN packed_blocks b ON b.table_id=%d AND b.block_id=r.id/%d", Quote(t.Name), strings.Join(cols, ","), Quote(l.physical()), l.id, blockRows)); e != nil {
			return e
		}
	}
	return nil
}

type block struct {
	rows map[int64][]any
	size int
}
type blockCacheKey struct {
	digest       [32]byte
	table, block int64
}
type cachedBlock struct {
	key   blockCacheKey
	value *block
}
type blockCache struct {
	limit, used int
	items       map[blockCacheKey]*list.Element
	order       *list.List
}

func (c *blockCache) read(blob []byte, tableID, blockID int64) (*block, error) {
	k := blockCacheKey{sha256.Sum256(blob), tableID, blockID}
	if entry := c.items[k]; entry != nil {
		c.order.MoveToFront(entry)
		return entry.Value.(cachedBlock).value, nil
	}
	b, e := decodeBlock(blob, tableID, blockID)
	if e != nil {
		return nil, e
	}
	if b.size > c.limit {
		return b, nil
	}
	for c.used+b.size > c.limit {
		entry := c.order.Back()
		old := entry.Value.(cachedBlock)
		delete(c.items, old.key)
		c.used -= old.value.size
		c.order.Remove(entry)
	}
	c.items[k] = c.order.PushFront(cachedBlock{k, b})
	c.used += b.size
	return b, nil
}

func tableByLayoutID(id int64) (packedLayout, error) {
	for _, t := range Tables {
		if l, ok := layout(t); ok && l.id == id {
			return l, nil
		}
	}
	return packedLayout{}, fmt.Errorf("unknown packed table %d", id)
}

// The binary format is versioned inside each zlib stream and bounds both the
// decoded byte count and record count. zlib verifies the stream checksum.
func encodeBlock(b *block, tableID, blockID int64) ([]byte, error) {
	l, e := tableByLayoutID(tableID)
	if e != nil {
		return nil, e
	}
	var raw bytes.Buffer
	raw.WriteString("LMB2")
	put := func(v uint64) { var x [10]byte; n := binary.PutUvarint(x[:], v); raw.Write(x[:n]) }
	ids := make([]int64, 0, len(b.rows))
	for id := range b.rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	put(uint64(len(ids)))
	for _, id := range ids {
		if id < 0 || id/blockRows != blockID || len(b.rows[id]) != len(l.payload) {
			return nil, fmt.Errorf("invalid packed row %d", id)
		}
		put(uint64(id % blockRows))
		for _, v := range b.rows[id] {
			switch x := v.(type) {
			case nil:
				raw.WriteByte(0)
			case int64:
				raw.WriteByte(1)
				var n [10]byte
				size := binary.PutVarint(n[:], x)
				raw.Write(n[:size])
			case string:
				raw.WriteByte(2)
				put(uint64(len(x)))
				raw.WriteString(x)
			default:
				return nil, fmt.Errorf("unsupported packed value %T", v)
			}
		}
		if raw.Len() > maxBlockBytes {
			return nil, fmt.Errorf("packed block exceeds %d bytes", maxBlockBytes)
		}
	}
	var out bytes.Buffer
	w, e := zlib.NewWriterLevel(&out, 6)
	if e != nil {
		return nil, e
	}
	if _, e = w.Write(raw.Bytes()); e != nil {
		return nil, e
	}
	if e = w.Close(); e != nil {
		return nil, e
	}
	return out.Bytes(), nil
}

func decodeBlock(blob []byte, tableID, blockID int64) (*block, error) {
	l, e := tableByLayoutID(tableID)
	if e != nil {
		return nil, e
	}
	z, e := zlib.NewReader(bytes.NewReader(blob))
	if e != nil {
		return nil, fmt.Errorf("decode packed block: %w", e)
	}
	defer z.Close()
	raw, e := io.ReadAll(io.LimitReader(z, maxBlockBytes+1))
	if e != nil {
		return nil, e
	}
	if len(raw) > maxBlockBytes {
		return nil, fmt.Errorf("oversized packed block")
	}
	r := bytes.NewReader(raw)
	magic := make([]byte, 4)
	if _, e = io.ReadFull(r, magic); e != nil || string(magic) != "LMB2" {
		return nil, fmt.Errorf("invalid packed block header")
	}
	count, e := binary.ReadUvarint(r)
	if e != nil || count > uint64(blockRows) {
		return nil, fmt.Errorf("invalid packed row count")
	}
	b := &block{rows: map[int64][]any{}, size: 2 * len(raw)}
	for i := uint64(0); i < count; i++ {
		offset, e := binary.ReadUvarint(r)
		if e != nil || offset >= uint64(blockRows) {
			return nil, fmt.Errorf("invalid packed row offset")
		}
		id := blockID*blockRows + int64(offset)
		if _, exists := b.rows[id]; exists {
			return nil, fmt.Errorf("duplicate packed row")
		}
		values := make([]any, len(l.payload))
		b.size += 64 + len(values)*32
		for j := range values {
			tag, e := r.ReadByte()
			if e != nil {
				return nil, e
			}
			switch tag {
			case 0:
			case 1:
				n, e := binary.ReadVarint(r)
				if e != nil {
					return nil, e
				}
				values[j] = n
			case 2:
				n, e := binary.ReadUvarint(r)
				if e != nil || n > uint64(r.Len()) {
					return nil, fmt.Errorf("invalid packed string length")
				}
				s := make([]byte, int(n))
				if _, e = io.ReadFull(r, s); e != nil {
					return nil, e
				}
				values[j] = string(s)
			default:
				return nil, fmt.Errorf("invalid packed scalar type")
			}
		}
		b.rows[id] = values
	}
	if r.Len() != 0 {
		return nil, fmt.Errorf("trailing packed block data")
	}
	return b, nil
}

type writeKey struct{ table, block int64 }
type writeBlock struct {
	key   writeKey
	value *block
}

// RowWriter is transaction-scoped. Its bounded write cache is flushed before
// committing; it is never shared with readers or reused after rollback.
type RowWriter struct {
	ctx    context.Context
	tx     *sql.Tx
	format int
	used   int
	blocks map[writeKey]*list.Element
	order  *list.List
}

func NewRowWriter(ctx context.Context, tx *sql.Tx) (*RowWriter, error) {
	v, e := StorageFormat(ctx, tx)
	if e != nil {
		return nil, e
	}
	if v != FormatVersion && v != PackedFormatVersion {
		return nil, fmt.Errorf("unsupported storage format %d", v)
	}
	return &RowWriter{ctx: ctx, tx: tx, format: v, blocks: map[writeKey]*list.Element{}, order: list.New()}, nil
}

func (w *RowWriter) load(l packedLayout, id int64) (*block, error) {
	if id < 0 {
		return nil, fmt.Errorf("negative source ID")
	}
	k := writeKey{l.id, id / blockRows}
	if v := w.blocks[k]; v != nil {
		w.order.MoveToFront(v)
		return v.Value.(writeBlock).value, nil
	}
	for len(w.blocks) >= 32 || w.used >= writeCacheBytes {
		if e := w.flushLast(); e != nil {
			return nil, e
		}
	}
	var blob []byte
	e := w.tx.QueryRowContext(w.ctx, "SELECT data FROM packed_blocks WHERE table_id=? AND block_id=?", k.table, k.block).Scan(&blob)
	b := &block{rows: map[int64][]any{}}
	if e == nil {
		b, e = decodeBlock(blob, k.table, k.block)
	} else if e == sql.ErrNoRows {
		e = nil
	}
	if e != nil {
		return nil, e
	}
	w.blocks[k] = w.order.PushFront(writeBlock{k, b})
	w.used += b.size
	return b, nil
}

func (w *RowWriter) flushLast() error {
	v := w.order.Back()
	if v == nil {
		return nil
	}
	entry := v.Value.(writeBlock)
	var e error
	if len(entry.value.rows) == 0 {
		_, e = w.tx.ExecContext(w.ctx, "DELETE FROM packed_blocks WHERE table_id=? AND block_id=?", entry.key.table, entry.key.block)
	} else {
		var blob []byte
		blob, e = encodeBlock(entry.value, entry.key.table, entry.key.block)
		if e == nil {
			_, e = w.tx.ExecContext(w.ctx, "INSERT INTO packed_blocks VALUES(?,?,?) ON CONFLICT(table_id,block_id) DO UPDATE SET data=excluded.data", entry.key.table, entry.key.block, blob)
		}
	}
	if e != nil {
		return e
	}
	delete(w.blocks, entry.key)
	w.used -= entry.value.size
	w.order.Remove(v)
	return nil
}

func (w *RowWriter) Flush() error {
	for w.order.Len() > 0 {
		if e := w.flushLast(); e != nil {
			return e
		}
	}
	return nil
}

func payloadSize(vs []any) int {
	n := 64 + 32*len(vs)
	for _, v := range vs {
		if s, ok := v.(string); ok {
			n += 2 * len(s)
		}
	}
	return n
}

func (w *RowWriter) Insert(t Table, values []any) error {
	l, packed := layout(t)
	if w.format != PackedFormatVersion || !packed {
		_, e := w.tx.ExecContext(w.ctx, t.InsertSQL(), values...)
		return e
	}
	row := map[string]any{}
	for i, c := range t.Columns {
		row[c] = values[i]
	}
	return w.insert(l, row)
}

func (w *RowWriter) insert(l packedLayout, row map[string]any) error {
	id, ok := row["id"].(int64)
	if !ok {
		return fmt.Errorf("invalid packed source ID")
	}
	b, e := w.load(l, id)
	if e != nil {
		return e
	}
	if _, exists := b.rows[id]; exists {
		return fmt.Errorf("duplicate packed source ID %d", id)
	}
	for _, def := range strings.Split(l.t.Definition, ",") {
		c := strings.Fields(strings.TrimSpace(def))[0]
		if strings.Contains(def, "NOT NULL") && row[c] == nil {
			return fmt.Errorf("null required column %s", c)
		}
	}
	cols := append([]string{}, l.meta...)
	args := []any{}
	for _, c := range cols {
		args = append(args, row[c])
	}
	if l.t.Name == "url" {
		s, ok := row["url"].(string)
		if !ok {
			return fmt.Errorf("invalid URL")
		}
		cols = append(cols, "url_hash")
		args = append(args, URLHash(s))
	}
	if _, e = w.tx.ExecContext(w.ctx, "INSERT INTO "+Quote(l.physical())+"("+quoted(cols)+") VALUES("+strings.TrimSuffix(strings.Repeat("?,", len(cols)), ",")+")", args...); e != nil {
		return e
	}
	vs := []any{}
	for _, c := range l.payload {
		vs = append(vs, row[c])
	}
	size := payloadSize(vs)
	if b.size+size > 2*maxBlockBytes {
		return fmt.Errorf("packed block exceeds memory budget")
	}
	b.rows[id] = vs
	b.size += size
	w.used += size
	return nil
}

func (w *RowWriter) current(l packedLayout, id int64) (map[string]any, *block, error) {
	vals := make([]any, len(l.meta))
	ptrs := make([]any, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if e := w.tx.QueryRowContext(w.ctx, "SELECT "+quoted(l.meta)+" FROM "+Quote(l.physical())+" WHERE id=?", id).Scan(ptrs...); e != nil {
		return nil, nil, e
	}
	b, e := w.load(l, id)
	if e != nil {
		return nil, nil, e
	}
	vs, ok := b.rows[id]
	if !ok {
		return nil, nil, fmt.Errorf("packed row missing: %d", id)
	}
	row := map[string]any{}
	for i, c := range l.meta {
		row[c] = vals[i]
	}
	for i, c := range l.payload {
		row[c] = vs[i]
	}
	return row, b, nil
}

func (w *RowWriter) Mutation(t Table, op string, old, new RawRow) error {
	l, packed := layout(t)
	if w.format != PackedFormatVersion || !packed {
		return mutationPlain(w.ctx, w.tx, t, op, old, new)
	}
	if op == "i" {
		vs, e := t.Values(new, t.Columns)
		if e != nil {
			return e
		}
		return w.Insert(t, vs)
	}
	if op != "u" && op != "d" {
		return fmt.Errorf("unknown operation %q", op)
	}
	keys, e := t.Values(old, t.Keys)
	if e != nil {
		return e
	}
	id, ok := keys[0].(int64)
	if !ok {
		return fmt.Errorf("invalid packed source ID")
	}
	row, b, e := w.current(l, id)
	if e != nil {
		return fmt.Errorf("source row missing: %w", e)
	}
	if _, e = w.tx.ExecContext(w.ctx, "DELETE FROM "+Quote(l.physical())+" WHERE id=?", id); e != nil {
		return e
	}
	size := payloadSize(b.rows[id])
	delete(b.rows, id)
	b.size -= size
	w.used -= size
	if op == "d" {
		return nil
	}
	for _, c := range t.Columns {
		if raw, ok := new[c]; ok {
			v, e := Value(c, raw)
			if e != nil {
				return e
			}
			row[c] = v
		}
	}
	return w.insert(l, row)
}
