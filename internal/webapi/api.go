package webapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
)

type Object map[string]any
type API struct {
	DB   *sql.DB
	Pool *catalog.ReadPool
}
type session struct {
	ctx context.Context
	q   catalog.Queryer
}

var entityTables = map[string]string{"artist": "artist", "recording": "recording", "release": "release", "release-group": "release_group", "work": "work", "url": "url"}
var includes = map[string]string{
	"artist":        "aliases recording-rels url-rels",
	"recording":     "artist-credits artist-rels url-rels recording-rels work-rels releases media isrcs",
	"release":       "recordings artist-credits url-rels",
	"release-group": "artists artist-credits releases url-rels",
	"work":          "artist-rels recording-rels work-rels",
	"url":           "artist-rels recording-rels release-rels release-group-rels",
	"isrc":          "",
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	fail := func(status int, message string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(Object{"error": message})
	}
	if r.Method != "GET" {
		w.Header().Set("Allow", "GET")
		fail(405, "Only GET is supported")
		return
	}
	db := a.DB
	release := func() {}
	if a.Pool != nil {
		var e error
		db, release, e = a.Pool.Acquire(r.Context())
		if e != nil {
			fail(503, "Database unavailable")
			return
		}
		defer release()
	}
	if r.URL.Path == "/healthz" {
		s, e := catalog.State(r.Context(), db)
		if e != nil {
			fail(503, "Database unavailable")
			return
		}
		release()
		_ = json.NewEncoder(w).Encode(s)
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 3 || len(parts) > 4 || parts[0] != "ws" || parts[1] != "2" {
		fail(404, "Resource not found")
		return
	}
	kind := parts[2]
	allowed, ok := includes[kind]
	if !ok {
		fail(404, "Unsupported resource")
		return
	}
	values := r.URL.Query()
	for key, vs := range values {
		if len(vs) != 1 {
			fail(400, "Duplicate query parameter")
			return
		}
		switch key {
		case "fmt", "inc", "artist", "work", "limit", "offset", "resource":
		default:
			fail(400, "Unsupported query parameter: "+key)
			return
		}
	}
	if f := values.Get("fmt"); f != "" && f != "json" {
		fail(400, "Only fmt=json is supported")
		return
	}
	inc := map[string]bool{}
	for _, name := range strings.FieldsFunc(values.Get("inc"), func(r rune) bool { return r == '+' || r == ' ' }) {
		if !strings.Contains(" "+allowed+" ", " "+name+" ") {
			fail(400, "Unsupported inc parameter: "+name)
			return
		}
		inc[name] = true
	}
	lookup := len(parts) == 4
	id := ""
	if lookup {
		id = parts[3]
	}
	resourceLookup := !lookup && kind == "url" && values.Has("resource")
	artistBrowse := !lookup && !resourceLookup && (kind == "recording" || kind == "release" || kind == "release-group") && values.Get("artist") != ""
	workBrowse := !lookup && !resourceLookup && kind == "recording" && values.Get("work") != ""
	if artistBrowse && workBrowse {
		fail(400, "Provide only one browse key")
		return
	}
	browse := artistBrowse || workBrowse
	if !lookup && !resourceLookup && !browse {
		fail(400, "Provide an MBID or a supported browse key")
		return
	}
	for _, key := range []string{"artist", "work", "limit", "offset", "resource"} {
		if !values.Has(key) {
			continue
		}
		applicable := (key == "artist" && artistBrowse) ||
			(key == "work" && workBrowse) ||
			((key == "limit" || key == "offset") && browse) ||
			(key == "resource" && resourceLookup)
		if !applicable {
			fail(400, "Query parameter does not apply: "+key)
			return
		}
	}
	tx, e := db.BeginTx(r.Context(), &sql.TxOptions{ReadOnly: true})
	if e != nil {
		fail(503, "Database unavailable")
		return
	}
	defer tx.Rollback()
	s := session{r.Context(), tx}
	var result Object
	if browse {
		limit, offset := 25, 0
		limit, e = parseNumber(values.Get("limit"), limit, 1, 100)
		if e == nil {
			offset, e = parseNumber(values.Get("offset"), offset, 0, 1<<31-1)
		}
		if e != nil {
			fail(400, e.Error())
			return
		}
		if workBrowse {
			gid, err := catalog.ParseMBID(values.Get("work"))
			if err != nil {
				fail(400, err.Error())
				return
			}
			work, err := s.byGID("work", gid)
			if err != nil {
				e = err
			} else {
				result, e = s.browseWorkRecordings(integer(work, "id"), limit, offset, inc)
			}
		} else {
			gid, err := catalog.ParseMBID(values.Get("artist"))
			if err != nil {
				fail(400, err.Error())
				return
			}
			artist, err := s.byGID("artist", gid)
			if err != nil {
				e = err
			} else {
				result, e = s.browse(kind, integer(artist, "id"), limit, offset, inc)
			}
		}
	} else if kind == "isrc" {
		if !validISRC(id) {
			fail(400, "Invalid ISRC")
			return
		}
		result, e = s.isrc(strings.ToUpper(id))
	} else {
		var row Object
		if resourceLookup {
			format, err := catalog.StorageFormat(s.ctx, s.q)
			if err != nil {
				e = err
			} else if format == catalog.PackedFormatVersion {
				resource := values.Get("resource")
				row, e = s.one("url", "id IN (SELECT id FROM packed_url WHERE url_hash=?) AND url=? ORDER BY id LIMIT 1", catalog.URLHash(resource), resource)
			} else {
				row, e = s.one("url", "url=? ORDER BY id LIMIT 1", values.Get("resource"))
			}
		} else {
			var gid []byte
			gid, e = catalog.ParseMBID(id)
			if e != nil {
				fail(400, e.Error())
				return
			}
			row, e = s.byGID(entityTables[kind], gid)
			if e == nil && catalog.MBID(row["gid"]) != strings.ToLower(id) {
				location := "/ws/2/" + kind + "/" + catalog.MBID(row["gid"])
				if r.URL.RawQuery != "" {
					location += "?" + r.URL.RawQuery
				}
				w.Header().Set("Location", location)
				w.WriteHeader(301)
				return
			}
		}
		if e == nil {
			result, e = s.entity(kind, row, inc)
		}
	}
	if errors.Is(e, sql.ErrNoRows) {
		fail(404, "Not Found")
		return
	}
	if e != nil {
		log.Printf("API %s: %v", r.URL.Path, e)
		fail(500, "Database query failed")
		return
	}
	if e = tx.Commit(); e != nil {
		fail(503, "Database unavailable")
		return
	}
	release()
	_ = json.NewEncoder(w).Encode(result)
}

func parseNumber(s string, def, min, max int) (int, error) {
	if s == "" {
		return def, nil
	}
	v, e := strconv.Atoi(s)
	if e != nil || v < min || v > max {
		return 0, fmt.Errorf("Invalid pagination parameter")
	}
	return v, nil
}
func validISRC(s string) bool {
	if len(s) != 12 {
		return false
	}
	for i, c := range strings.ToUpper(s) {
		if i < 2 {
			if c < 'A' || c > 'Z' {
				return false
			}
		} else if i < 5 {
			if !(c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
				return false
			}
		} else if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
func integer(o Object, key string) int64 { v, _ := o[key].(int64); return v }
func text(o Object, key string) string   { v, _ := o[key].(string); return v }

func (s session) all(query string, args ...any) ([]Object, error) {
	rows, e := s.q.QueryContext(s.ctx, query, args...)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	cols, e := rows.Columns()
	if e != nil {
		return nil, e
	}
	out := []Object{}
	for rows.Next() {
		values := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if e = rows.Scan(ptrs...); e != nil {
			return nil, e
		}
		o := Object{}
		for i, c := range cols {
			o[c] = values[i]
		}
		out = append(out, o)
	}
	return out, rows.Err()
}
func (s session) one(table, where string, args ...any) (Object, error) {
	out, e := s.all("SELECT * FROM "+catalog.Quote(table)+" WHERE "+where, args...)
	if e != nil {
		return nil, e
	}
	if len(out) == 0 {
		return nil, sql.ErrNoRows
	}
	return out[0], nil
}
func (s session) byID(table string, id int64) (Object, error) { return s.one(table, "id=?", id) }
func (s session) byGID(table string, gid []byte) (Object, error) {
	row, e := s.one(table, "gid=?", gid)
	if e == nil || !errors.Is(e, sql.ErrNoRows) {
		return row, e
	}
	redirect, e := s.one(table+"_gid_redirect", "gid=?", gid)
	if e != nil {
		return nil, e
	}
	return s.byID(table, integer(redirect, "new_id"))
}
func (s session) lookupName(table string, id any) (any, error) {
	if id == nil {
		return nil, nil
	}
	row, e := s.one(table, "id=?", id)
	if e != nil {
		return nil, e
	}
	return row["name"], nil
}
func dateString(year, month, day any) string {
	if year == nil {
		return ""
	}
	s := fmt.Sprintf("%04d", year)
	if month == nil {
		return s
	}
	s += fmt.Sprintf("-%02d", month)
	if day == nil {
		return s
	}
	return s + fmt.Sprintf("-%02d", day)
}

func dateOrNil(year, month, day any) any {
	s := dateString(year, month, day)
	if s == "" {
		return nil
	}
	return s
}

func (s session) workLanguages(id int64) ([]string, any, error) {
	rows, e := s.all(`SELECT coalesce(l.iso_code_3,l.iso_code_2t) AS code FROM work_language w JOIN language l ON l.id=w.language WHERE w.work=? ORDER BY code`, id)
	if e != nil {
		return nil, nil, e
	}
	langs := []string{}
	for _, r := range rows {
		code := strings.TrimSpace(text(r, "code"))
		if code != "" {
			langs = append(langs, code)
		}
	}
	var single any
	if len(langs) == 1 {
		single = langs[0]
	} else if len(langs) > 1 {
		single = "mul"
	}
	return langs, single, nil
}

func (s session) coverArtArchive(id int64) (Object, error) {
	var presence string
	e := s.q.QueryRowContext(s.ctx, "SELECT cover_art_presence FROM release_meta WHERE id=?", id).Scan(&presence)
	if errors.Is(e, sql.ErrNoRows) {
		presence = "absent"
	} else if e != nil {
		return nil, e
	}
	if presence != "present" {
		return Object{
			"artwork":  false,
			"back":     false,
			"count":    0,
			"darkened": presence == "darkened",
			"front":    false,
		}, nil
	}
	var count, front, back int64
	e = s.q.QueryRowContext(s.ctx, `SELECT count(*),
		coalesce(max(EXISTS(SELECT 1 FROM cover_art_type t WHERE t.id=c.id AND t.type_id=1)),0),
		coalesce(max(EXISTS(SELECT 1 FROM cover_art_type t WHERE t.id=c.id AND t.type_id=2)),0)
		FROM cover_art c WHERE c.release=?`, id).Scan(&count, &front, &back)
	if e != nil {
		return nil, e
	}
	return Object{
		"artwork":  true,
		"back":     back != 0,
		"count":    count,
		"darkened": false,
		"front":    front != 0,
	}, nil
}

const datesSQL = `SELECT release,date_year,date_month,date_day,country FROM release_country UNION ALL SELECT release,date_year,date_month,date_day,NULL AS country FROM release_unknown_country`

func (s session) releaseDate(id int64) (string, any, error) {
	rows, e := s.all(`SELECT d.*,i.code FROM (`+datesSQL+`) d LEFT JOIN iso_3166_1 i ON i.area=d.country WHERE d.release=? ORDER BY coalesce(date_year,9999),coalesce(date_month,99),coalesce(date_day,99),coalesce(i.code,'ZZZ') LIMIT 1`, id)
	if e != nil {
		return "", nil, e
	}
	if len(rows) == 0 {
		return "", nil, nil
	}
	r := rows[0]
	return dateString(r["date_year"], r["date_month"], r["date_day"]), r["code"], nil
}
func (s session) groupDate(id int64) (string, error) {
	rows, e := s.all(`SELECT date_year,date_month,date_day FROM (
SELECT d.date_year,d.date_month,d.date_day FROM release r JOIN release_country d ON d.release=r.id WHERE r.release_group=? AND d.date_year IS NOT NULL
UNION ALL SELECT d.date_year,d.date_month,d.date_day FROM release r JOIN release_unknown_country d ON d.release=r.id WHERE r.release_group=? AND d.date_year IS NOT NULL
) ORDER BY date_year,coalesce(date_month,99),coalesce(date_day,99) LIMIT 1`, id, id)
	if e != nil {
		return "", e
	}
	if len(rows) == 0 {
		return "", nil
	}
	r := rows[0]
	return dateString(r["date_year"], r["date_month"], r["date_day"]), nil
}

func (s session) recordingDate(id int64) (string, error) {
	// Apply the recording filter inside each UNION branch. Joining an unfiltered
	// dates union makes SQLite build a temporary index over every release date.
	rows, e := s.all(`SELECT date_year,date_month,date_day FROM (
SELECT d.date_year,d.date_month,d.date_day FROM track t JOIN medium m ON m.id=t.medium JOIN release_country d ON d.release=m.release WHERE t.recording=? AND d.date_year IS NOT NULL
UNION ALL SELECT d.date_year,d.date_month,d.date_day FROM track t JOIN medium m ON m.id=t.medium JOIN release_unknown_country d ON d.release=m.release WHERE t.recording=? AND d.date_year IS NOT NULL
) ORDER BY date_year,coalesce(date_month,99),coalesce(date_day,99) LIMIT 1`, id, id)
	if e != nil {
		return "", e
	}
	if len(rows) == 0 {
		return "", nil
	}
	r := rows[0]
	return dateString(r["date_year"], r["date_month"], r["date_day"]), nil
}

func (s session) basic(kind string, row Object) (Object, error) {
	out := Object{"id": catalog.MBID(row["gid"])}
	if kind == "artist" {
		out["name"] = row["name"]
	} else if kind == "url" {
		out["resource"] = row["url"]
	} else {
		out["title"] = row["name"]
	}
	if kind != "url" {
		out["disambiguation"] = row["comment"]
		if row["comment"] == nil {
			out["disambiguation"] = ""
		}
	}
	switch kind {
	case "recording":
		out["length"] = row["length"]
		out["video"] = integer(row, "video") != 0
	case "release":
		date, country, e := s.releaseDate(integer(row, "id"))
		if e != nil {
			return nil, e
		}
		if date != "" {
			out["date"] = date
		}
		out["country"] = country
		status, e := s.lookupName("release_status", row["status"])
		if e != nil {
			return nil, e
		}
		out["status"] = status
	case "release-group":
		typ, e := s.lookupName("release_group_primary_type", row["type"])
		if e != nil {
			return nil, e
		}
		out["primary-type"] = typ
		types, e := s.all(`SELECT t.name FROM release_group_secondary_type_join j JOIN release_group_secondary_type t ON t.id=j.secondary_type WHERE j.release_group=? ORDER BY t.child_order,t.id`, integer(row, "id"))
		if e != nil {
			return nil, e
		}
		names := []string{}
		for _, r := range types {
			names = append(names, text(r, "name"))
		}
		out["secondary-types"] = names
		date, e := s.groupDate(integer(row, "id"))
		if e != nil {
			return nil, e
		}
		if date != "" {
			out["first-release-date"] = date
		}
	case "work":
		langs, single, e := s.workLanguages(integer(row, "id"))
		if e != nil {
			return nil, e
		}
		out["languages"] = langs
		out["language"] = single
	}
	return out, nil
}

func (s session) credits(id int64) ([]Object, error) {
	rows, e := s.all(`SELECT n.name,n.join_phrase,a.gid,a.name AS artist_name FROM artist_credit_name n JOIN artist a ON a.id=n.artist WHERE n.artist_credit=? ORDER BY n.position`, id)
	if e != nil {
		return nil, e
	}
	out := []Object{}
	for _, r := range rows {
		out = append(out, Object{"name": r["name"], "joinphrase": r["join_phrase"], "artist": Object{"id": catalog.MBID(r["gid"]), "name": r["artist_name"]}})
	}
	return out, nil
}

func (s session) entity(kind string, row Object, inc map[string]bool) (Object, error) {
	out, e := s.basic(kind, row)
	if e != nil {
		return nil, e
	}
	id := integer(row, "id")
	if kind == "recording" {
		date, e := s.recordingDate(id)
		if e != nil {
			return nil, e
		}
		if date != "" {
			out["first-release-date"] = date
		}
	}
	if kind == "release" {
		out["cover-art-archive"], e = s.coverArtArchive(id)
		if e != nil {
			return nil, e
		}
	}
	if inc["artist-credits"] || (kind == "release-group" && inc["artists"]) {
		out["artist-credit"], e = s.credits(integer(row, "artist_credit"))
		if e != nil {
			return nil, e
		}
	}
	if kind == "artist" && inc["aliases"] {
		rows, e := s.all("SELECT name,primary_for_locale FROM artist_alias WHERE artist=? ORDER BY id", id)
		if e != nil {
			return nil, e
		}
		aliases := []Object{}
		for _, r := range rows {
			aliases = append(aliases, Object{"name": r["name"], "primary": integer(r, "primary_for_locale") != 0})
		}
		out["aliases"] = aliases
	}
	if kind == "recording" && inc["isrcs"] {
		rows, e := s.all("SELECT DISTINCT isrc FROM isrc WHERE recording=? ORDER BY isrc", id)
		if e != nil {
			return nil, e
		}
		isrcs := []any{}
		for _, r := range rows {
			isrcs = append(isrcs, r["isrc"])
		}
		out["isrcs"] = isrcs
	}
	if kind == "release" && inc["recordings"] {
		out["media"], e = s.media(id, true, inc["artist-credits"], 0)
		if e != nil {
			return nil, e
		}
	}
	if (kind == "release-group" || kind == "recording") && inc["releases"] {
		var rows []Object
		if kind == "release-group" {
			rows, e = s.all("SELECT * FROM release WHERE release_group=? ORDER BY id LIMIT 25", id)
		} else {
			rows, e = s.all("SELECT DISTINCT r.* FROM track t JOIN medium m ON m.id=t.medium JOIN release r ON r.id=m.release WHERE t.recording=? ORDER BY r.id LIMIT 25", id)
		}
		if e != nil {
			return nil, e
		}
		releases := []Object{}
		for _, r := range rows {
			v, e := s.basic("release", r)
			if e != nil {
				return nil, e
			}
			if kind == "recording" && inc["media"] {
				v["media"], e = s.media(integer(r, "id"), false, inc["artist-credits"], id)
				if e != nil {
					return nil, e
				}
			}
			releases = append(releases, v)
		}
		out["releases"] = releases
	}
	rels, e := s.relations(kind, id, inc)
	if e != nil {
		return nil, e
	}
	if len(rels) > 0 || hasRelationships(inc) {
		out["relations"] = rels
	}
	return out, nil
}

func hasRelationships(inc map[string]bool) bool {
	for name := range inc {
		if strings.HasSuffix(name, "-rels") {
			return true
		}
	}
	return false
}
func (s session) media(id int64, recordings, credits bool, onlyRecording int64) ([]Object, error) {
	query := "SELECT * FROM medium WHERE release=?"
	args := []any{id}
	if onlyRecording != 0 {
		query += " AND id IN (SELECT medium FROM track WHERE recording=?)"
		args = append(args, onlyRecording)
	}
	rows, e := s.all(query+" ORDER BY position,id", args...)
	if e != nil {
		return nil, e
	}
	out := []Object{}
	for _, m := range rows {
		query := "SELECT * FROM track WHERE medium=?"
		args := []any{integer(m, "id")}
		if onlyRecording != 0 {
			query += " AND recording=?"
			args = append(args, onlyRecording)
		}
		tracks, e := s.all(query+" ORDER BY position,id", args...)
		if e != nil {
			return nil, e
		}
		ts := []Object{}
		data := []Object{}
		var pregap Object
		for _, t := range tracks {
			v := Object{"position": t["position"], "title": t["name"], "length": t["length"]}
			if credits {
				v["artist-credit"], e = s.credits(integer(t, "artist_credit"))
				if e != nil {
					return nil, e
				}
			}
			if recordings {
				rec, e := s.byID("recording", integer(t, "recording"))
				if e != nil {
					return nil, e
				}
				v["recording"], e = s.basic("recording", rec)
				if e != nil {
					return nil, e
				}
				if credits {
					c, e := s.credits(integer(rec, "artist_credit"))
					if e != nil {
						return nil, e
					}
					v["recording"].(Object)["artist-credit"] = c
				}
			}
			if integer(t, "position") == 0 {
				pregap = v
			} else if integer(t, "is_data_track") != 0 {
				data = append(data, v)
			} else {
				ts = append(ts, v)
			}
		}
		v := Object{"position": m["position"], "track-count": m["track_count"], "tracks": ts}
		if pregap != nil {
			v["pregap"] = pregap
		}
		if len(data) > 0 {
			v["data-tracks"] = data
		}
		out = append(out, v)
	}
	return out, nil
}

type edge struct{ table, left, right string }

var edges = []edge{{"l_artist_recording", "artist", "recording"}, {"l_artist_work", "artist", "work"}, {"l_artist_url", "artist", "url"}, {"l_recording_url", "recording", "url"}, {"l_release_url", "release", "url"}, {"l_release_group_url", "release-group", "url"}, {"l_recording_work", "recording", "work"}, {"l_recording_recording", "recording", "recording"}, {"l_work_work", "work", "work"}}

func (s session) relations(kind string, id int64, inc map[string]bool) ([]Object, error) {
	out := []Object{}
	for _, edge := range edges {
		for side := 0; side < 2; side++ {
			own, target, column, other, direction := edge.left, edge.right, "entity0", "entity1", "forward"
			if side == 1 {
				own, target, column, other, direction = edge.right, edge.left, "entity1", "entity0", "backward"
			}
			if own != kind || !inc[target+"-rels"] {
				continue
			}
			rows, e := s.all(`SELECT r.`+other+` AS target,r.link,r.entity0_credit,r.entity1_credit,l.begin_date_year,l.begin_date_month,l.begin_date_day,l.end_date_year,l.end_date_month,l.end_date_day,l.ended,t.gid AS type_gid,t.name FROM `+edge.table+` r JOIN link l ON l.id=r.link JOIN link_type t ON t.id=l.link_type WHERE r.`+column+`=? ORDER BY r.id`, id)
			if e != nil {
				return nil, e
			}
			for _, r := range rows {
				// Other relationship kinds are not consumed by the app; all source rows
				// remain available so link-type changes can be replicated correctly.
				name := text(r, "name")
				if edge.table == "l_recording_recording" && name != "remix" {
					continue
				}
				if edge.table == "l_recording_work" && name != "performance" {
					continue
				}
				targetRow, e := s.byID(entityTables[target], integer(r, "target"))
				if e != nil {
					return nil, e
				}
				var v Object
				if kind == "url" {
					v = Object{"id": catalog.MBID(targetRow["gid"])}
				} else {
					v, e = s.basic(target, targetRow)
				}
				if e != nil {
					return nil, e
				}
				attrs, e := s.all(`SELECT t.gid,t.name,v.text_value,c.credited_as FROM link_attribute a JOIN link_attribute_type t ON t.id=a.attribute_type LEFT JOIN link_attribute_text_value v ON v.link=a.link AND v.attribute_type=a.attribute_type LEFT JOIN link_attribute_credit c ON c.link=a.link AND c.attribute_type=a.attribute_type WHERE a.link=? ORDER BY t.id`, integer(r, "link"))
				if e != nil {
					return nil, e
				}
				names := []string{}
				attrIDs := map[string]string{}
				attrValues := map[string]string{}
				attrCredits := map[string]string{}
				for _, a := range attrs {
					aname := text(a, "name")
					names = append(names, aname)
					attrIDs[aname] = catalog.MBID(a["gid"])
					if tv := text(a, "text_value"); tv != "" {
						attrValues[aname] = tv
					}
					if cr := text(a, "credited_as"); cr != "" {
						attrCredits[aname] = cr
					}
				}
				sourceCredit, targetCredit := text(r, "entity0_credit"), text(r, "entity1_credit")
				if side == 1 {
					sourceCredit, targetCredit = targetCredit, sourceCredit
				}
				relObj := Object{
					"type":             name,
					"type-id":          catalog.MBID(r["type_gid"]),
					"target-type":      target,
					"direction":        direction,
					"begin":            dateOrNil(r["begin_date_year"], r["begin_date_month"], r["begin_date_day"]),
					"end":              dateOrNil(r["end_date_year"], r["end_date_month"], r["end_date_day"]),
					"ended":            integer(r, "ended") != 0,
					"attributes":       names,
					"attribute-ids":    attrIDs,
					"attribute-values": attrValues,
					"source-credit":    sourceCredit,
					"target-credit":    targetCredit,
					target:             v,
				}
				if len(attrCredits) > 0 {
					relObj["attribute-credits"] = attrCredits
				}
				out = append(out, relObj)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if text(a, "target-type") != text(b, "target-type") {
			return text(a, "target-type") < text(b, "target-type")
		}
		if text(a, "type") != text(b, "type") {
			return text(a, "type") < text(b, "type")
		}
		ta := a[text(a, "target-type")].(Object)
		tb := b[text(b, "target-type")].(Object)
		return text(ta, "id") < text(tb, "id")
	})
	return out, nil
}

func (s session) browseWorkRecordings(work int64, limit, offset int, inc map[string]bool) (Object, error) {
	where := "id IN (SELECT entity0 FROM l_recording_work WHERE entity1=?)"
	var count int
	if e := s.q.QueryRowContext(s.ctx, "SELECT count(*) FROM recording WHERE "+where, work).Scan(&count); e != nil {
		return nil, e
	}
	rows, e := s.all("SELECT * FROM recording WHERE "+where+" ORDER BY name COLLATE NOCASE,id LIMIT ? OFFSET ?", work, limit, offset)
	if e != nil {
		return nil, e
	}
	items := []Object{}
	for _, r := range rows {
		v, e := s.entity("recording", r, inc)
		if e != nil {
			return nil, e
		}
		items = append(items, v)
	}
	return Object{"recording-count": count, "recording-offset": offset, "recordings": items}, nil
}

func (s session) browse(kind string, artist int64, limit, offset int, inc map[string]bool) (Object, error) {
	table := entityTables[kind]
	where := "artist_credit IN (SELECT artist_credit FROM artist_credit_name WHERE artist=?)"
	var count int
	if e := s.q.QueryRowContext(s.ctx, "SELECT count(*) FROM "+table+" WHERE "+where, artist).Scan(&count); e != nil {
		return nil, e
	}
	rows, e := s.all("SELECT * FROM "+table+" WHERE "+where+" ORDER BY name COLLATE NOCASE,id LIMIT ? OFFSET ?", artist, limit, offset)
	if e != nil {
		return nil, e
	}
	items := []Object{}
	for _, r := range rows {
		v, e := s.entity(kind, r, inc)
		if e != nil {
			return nil, e
		}
		items = append(items, v)
	}
	return Object{kind + "-count": count, kind + "-offset": offset, kind + "s": items}, nil
}
func (s session) isrc(code string) (Object, error) {
	rows, e := s.all("SELECT DISTINCT r.* FROM isrc i JOIN recording r ON r.id=i.recording WHERE i.isrc=? ORDER BY r.id", code)
	if e != nil {
		return nil, e
	}
	if len(rows) == 0 {
		return nil, sql.ErrNoRows
	}
	items := []Object{}
	for _, r := range rows {
		v, e := s.basic("recording", r)
		if e != nil {
			return nil, e
		}
		items = append(items, v)
	}
	return Object{"isrc": code, "recordings": items}, nil
}
