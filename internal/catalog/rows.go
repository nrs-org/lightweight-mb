package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
)

type RawRow map[string]json.RawMessage

func DecodeRow(raw []byte) (RawRow, error) {
	var r RawRow
	e := json.Unmarshal(raw, &r)
	if e == nil && r == nil {
		e = fmt.Errorf("row is null")
	}
	return r, e
}
func Value(col string, raw json.RawMessage) (any, error) {
	if raw == nil {
		return nil, fmt.Errorf("missing column %s", col)
	}
	if string(raw) == "null" {
		return nil, nil
	}
	if col == "gid" {
		var s string
		if e := json.Unmarshal(raw, &s); e != nil {
			return nil, e
		}
		return ParseMBID(s)
	}
	var v any
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	if e := d.Decode(&v); e != nil {
		return nil, e
	}
	switch x := v.(type) {
	case json.Number:
		return x.Int64()
	case string:
		return x, nil
	case bool:
		if x {
			return int64(1), nil
		}
		return int64(0), nil
	default:
		return nil, fmt.Errorf("unsupported value for %s", col)
	}
}
func (t Table) InsertSQL() string {
	return "INSERT INTO " + Quote(t.Name) + "(" + quoted(t.Columns) + ") VALUES(" + strings.TrimSuffix(strings.Repeat("?,", len(t.Columns)), ",") + ")"
}
func (t Table) KeyWhere() string {
	p := []string{}
	for _, k := range t.Keys {
		p = append(p, Quote(k)+"=?")
	}
	return strings.Join(p, " AND ")
}
func (t Table) Values(r RawRow, cols []string) ([]any, error) {
	vs := []any{}
	for _, c := range cols {
		v, e := Value(c, r[c])
		if e != nil {
			return nil, e
		}
		for _, key := range t.Keys {
			if c == key && v == nil {
				return nil, fmt.Errorf("null source key %s", c)
			}
		}
		vs = append(vs, v)
	}
	return vs, nil
}

// Mutation uses the source key and only the changed projected columns. In
// particular it must not replace a row with NULLs when new_json is sparse.
func Mutation(ctx context.Context, tx *sql.Tx, t Table, op string, old, new RawRow) error {
	w, e := NewRowWriter(ctx, tx)
	if e != nil {
		return e
	}
	if e = w.Mutation(t, op, old, new); e != nil {
		return e
	}
	return w.Flush()
}

func mutationPlain(ctx context.Context, tx *sql.Tx, t Table, op string, old, new RawRow) error {
	switch op {
	case "i":
		vs, e := t.Values(new, t.Columns)
		if e != nil {
			return e
		}
		_, e = tx.ExecContext(ctx, t.InsertSQL(), vs...)
		return e
	case "d":
		vs, e := t.Values(old, t.Keys)
		if e != nil {
			return e
		}
		r, e := tx.ExecContext(ctx, "DELETE FROM "+Quote(t.Name)+" WHERE "+t.KeyWhere(), vs...)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e == nil && n != 1 {
			e = fmt.Errorf("delete matched %d rows", n)
		}
		return e
	case "u":
		keys, e := t.Values(old, t.Keys)
		if e != nil {
			return e
		}
		var found int
		if e = tx.QueryRowContext(ctx, "SELECT 1 FROM "+Quote(t.Name)+" WHERE "+t.KeyWhere(), keys...).Scan(&found); e != nil {
			return fmt.Errorf("update source row missing: %w", e)
		}
		assignments := []string{}
		args := []any{}
		for _, c := range t.Columns {
			if raw, ok := new[c]; ok {
				v, e := Value(c, raw)
				if e != nil {
					return e
				}
				for _, key := range t.Keys {
					if c == key && v == nil {
						return fmt.Errorf("null updated source key %s", c)
					}
				}
				assignments = append(assignments, Quote(c)+"=?")
				args = append(args, v)
			}
		}
		if len(assignments) == 0 {
			return nil
		}
		args = append(args, keys...)
		_, e = tx.ExecContext(ctx, "UPDATE "+Quote(t.Name)+" SET "+strings.Join(assignments, ",")+" WHERE "+t.KeyWhere(), args...)
		return e
	default:
		return fmt.Errorf("unknown operation %q", op)
	}
}
