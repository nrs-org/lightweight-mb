package catalog

import (
	"archive/tar"
	"bufio"
	"compress/bzip2"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"
)

type DumpOptions struct {
	Storage                string
	Limit                  int
	MaxBytes, ReserveBytes int64
}

var dumpMetadataNames = []string{"SCHEMA_SEQUENCE", "REPLICATION_SEQUENCE", "TIMESTAMP"}
var errDumpMetadataReady = fmt.Errorf("dump metadata ready")

// ImportDump streams official PostgreSQL COPY dumps into the same projection
// as a live export. Nothing is extracted or restored into PostgreSQL.
func ImportDump(ctx context.Context, input, destination string, options DumpOptions) error {
	return ImportDumps(ctx, []string{input}, destination, options)
}

// ImportDumps streams one or more official PostgreSQL COPY archives or
// extracted dump directories (e.g. mbdump.tar.bz2, mbdump-derived.tar.bz2,
// and mbdump-cover-art-archive.tar.bz2) from the same replication snapshot.
func ImportDumps(ctx context.Context, inputs []string, destination string, options DumpOptions) error {
	if len(inputs) == 0 {
		return fmt.Errorf("at least one dump archive or directory is required")
	}
	if options.Limit < 0 {
		return fmt.Errorf("negative dump limit")
	}
	if options.Storage != "" && options.Storage != "plain" && options.Storage != "packed" && options.Storage != "zstd" {
		return fmt.Errorf("invalid storage layout %q", options.Storage)
	}
	if options.MaxBytes < 0 || (options.MaxBytes != 0 && options.MaxBytes < 4096) {
		return fmt.Errorf("max-bytes must be zero or at least 4096")
	}
	if _, e := os.Stat(destination); e == nil {
		return fmt.Errorf("destination already exists: %s", destination)
	} else if !os.IsNotExist(e) {
		return e
	}
	ctx, stop, diskFailure, e := WatchFreeSpace(ctx, destination, options.ReserveBytes)
	if e != nil {
		return e
	}
	defer stop()
	metadataList := make([]map[string]string, len(inputs))
	var expectedSequence int64
	var state *MirrorState
	for i, input := range inputs {
		metadata := map[string]string{}
		// Official archives put metadata first. Reopening after this small preflight
		// also supports archives with metadata at the end, without buffering rows.
		e = walkDump(ctx, input, func(name string, r io.Reader) error {
			if !isDumpMetadata(name) {
				return nil
			}
			if _, exists := metadata[name]; exists {
				return fmt.Errorf("duplicate dump metadata %s", name)
			}
			value, e := readDumpMetadata(r)
			if e != nil {
				return fmt.Errorf("%s: %w", name, e)
			}
			metadata[name] = value
			if name == "SCHEMA_SEQUENCE" && value != strconv.Itoa(SchemaSequence) {
				return fmt.Errorf("unsupported dump schema %q; expected %d", value, SchemaSequence)
			}
			if len(metadata) == len(dumpMetadataNames) {
				return errDumpMetadataReady
			}
			return nil
		})
		if e != nil && e != errDumpMetadataReady {
			return e
		}
		for _, name := range dumpMetadataNames {
			if metadata[name] == "" {
				return fmt.Errorf("missing/empty dump %s; a replication-ready dump is required", name)
			}
		}
		sequence, e := strconv.ParseInt(metadata["REPLICATION_SEQUENCE"], 10, 64)
		if e != nil || sequence < 0 {
			return fmt.Errorf("invalid dump REPLICATION_SEQUENCE %q", metadata["REPLICATION_SEQUENCE"])
		}
		if i == 0 {
			expectedSequence = sequence
			state = &MirrorState{Schema: SchemaSequence, Sequence: sequence, Timestamp: strings.TrimPrefix(metadata["TIMESTAMP"], "This snapshot was taken at ")}
		} else if sequence != expectedSequence {
			return fmt.Errorf("mismatched dump REPLICATION_SEQUENCE in %s: got %d, expected %d", input, sequence, expectedSequence)
		}
		metadataList[i] = metadata
	}
	layouts, e := dumpLayouts()
	if e != nil {
		return e
	}
	storage := options.Storage
	if storage == "" {
		storage = "plain"
	}
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	entries := make(chan snapshotEntry)
	done := make(chan error, 1)
	emit := func(v snapshotEntry) error {
		select {
		case entries <- v:
			return nil
		case <-workerCtx.Done():
			return workerCtx.Err()
		}
	}
	go func() {
		e := emit(snapshotEntry{State: state})
		if e == nil {
			e = streamDumps(workerCtx, inputs, metadataList, layouts, options.Limit, emit)
		}
		done <- e
		close(entries)
	}()
	var sourceError error
	sourceFinished := false
	next := func() (snapshotEntry, error) {
		select {
		case v, ok := <-entries:
			if ok {
				return v, nil
			}
			sourceError = <-done
			sourceFinished = true
			if sourceError != nil {
				return snapshotEntry{}, sourceError
			}
			return snapshotEntry{}, io.EOF
		case <-workerCtx.Done():
			return snapshotEntry{}, workerCtx.Err()
		}
	}
	e = importSnapshotEntries(workerCtx, next, destination, options.Limit == 0, storage, options.MaxBytes, nil)
	cancel()
	// A failing destination must also stop an archive reader blocked on emit.
	if !sourceFinished {
		<-done
	}
	if failure := diskFailure(); failure != nil {
		return failure
	}
	return e
}

func isDumpMetadata(name string) bool {
	for _, n := range dumpMetadataNames {
		if name == n {
			return true
		}
	}
	return false
}

func readDumpMetadata(r io.Reader) (string, error) {
	b, e := io.ReadAll(io.LimitReader(r, 4097))
	if e != nil {
		return "", e
	}
	if len(b) > 4096 || !utf8.Valid(b) {
		return "", fmt.Errorf("oversized or invalid metadata")
	}
	return strings.TrimSpace(string(b)), nil
}

type dumpLayout struct {
	table     Table
	width     int
	positions []int
	types     []string
	keys      []bool
}

func dumpTableKey(entryName string) (string, bool) {
	if !strings.HasPrefix(entryName, "mbdump/") {
		return "", false
	}
	name := strings.TrimPrefix(entryName, "mbdump/")
	if !strings.Contains(name, ".") {
		name = "musicbrainz." + name
	}
	if _, ok := dumpColumns31[name]; !ok {
		return "", false
	}
	return name, true
}

func dumpLayouts() (map[string]dumpLayout, error) {
	result := map[string]dumpLayout{}
	for _, t := range Tables {
		qname := t.QualifiedName()
		columns, ok := dumpColumns31[qname]
		if !ok {
			return nil, fmt.Errorf("no dump column mapping for %s", qname)
		}
		full := strings.Split(columns, ",")
		layout := dumpLayout{table: t, width: len(full)}
		definitions := strings.Split(t.Definition, ",")
		for i, col := range t.Columns {
			position := -1
			for j, c := range full {
				if c == col {
					position = j
					break
				}
			}
			if position < 0 {
				return nil, fmt.Errorf("no dump column mapping for %s.%s", qname, col)
			}
			layout.positions = append(layout.positions, position)
			layout.types = append(layout.types, strings.Fields(definitions[i])[1])
			key := false
			for _, k := range t.Keys {
				if k == col {
					key = true
				}
			}
			layout.keys = append(layout.keys, key)
		}
		result[qname] = layout
	}
	return result, nil
}

func (l dumpLayout) values(line string) ([]any, error) {
	fields := strings.Split(line, "\t")
	if len(fields) != l.width {
		return nil, fmt.Errorf("expected %d COPY columns, got %d", l.width, len(fields))
	}
	values := make([]any, len(l.positions))
	for i, pos := range l.positions {
		col := l.table.Columns[i]
		if fields[pos] == `\N` {
			if l.keys[i] {
				return nil, fmt.Errorf("null source key %s", col)
			}
			continue
		}
		value, e := copyText(fields[pos])
		if e != nil {
			return nil, fmt.Errorf("%s: %w", col, e)
		}
		switch l.types[i] {
		case "INTEGER":
			if col == "video" || col == "is_data_track" || col == "primary_for_locale" || col == "ended" {
				switch value {
				case "t":
					values[i] = int64(1)
				case "f":
					values[i] = int64(0)
				default:
					return nil, fmt.Errorf("%s: invalid COPY boolean %q", col, value)
				}
			} else {
				values[i], e = strconv.ParseInt(value, 10, 64)
			}
		case "BLOB":
			values[i], e = ParseMBID(value)
		case "TEXT":
			if !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
				return nil, fmt.Errorf("%s: invalid COPY text", col)
			}
			values[i] = value
		default:
			return nil, fmt.Errorf("unsupported projected dump type %s", l.types[i])
		}
		if e != nil {
			return nil, fmt.Errorf("%s: %w", col, e)
		}
	}
	return values, nil
}

func streamDumps(ctx context.Context, inputs []string, metadataList []map[string]string, layouts map[string]dumpLayout, limit int, emit func(snapshotEntry) error) error {
	seen := map[string]bool{}
	for i, input := range inputs {
		metadata := metadataList[i]
		seenMetadata := map[string]bool{}
		e := walkDump(ctx, input, func(name string, r io.Reader) error {
			if isDumpMetadata(name) {
				if seenMetadata[name] {
					return fmt.Errorf("duplicate dump metadata %s", name)
				}
				seenMetadata[name] = true
				value, e := readDumpMetadata(r)
				if e != nil {
					return e
				}
				if value != metadata[name] {
					return fmt.Errorf("dump metadata changed: %s", name)
				}
				return nil
			}
			table, ok := dumpTableKey(name)
			if !ok {
				return nil
			}
			layout, ok := layouts[table]
			if !ok {
				return nil
			}
			if seen[table] {
				return fmt.Errorf("duplicate dump table %s", table)
			}
			seen[table] = true
			scanner := bufio.NewScanner(r)
			scanner.Buffer(make([]byte, 65536), 16<<20)
			row := 0
			for (limit == 0 || row < limit) && scanner.Scan() {
				row++
				values, e := layout.values(scanner.Text())
				if e != nil {
					return fmt.Errorf("dump %s row %d: %w", table, row, e)
				}
				if e = emit(snapshotEntry{Table: table, Values: values}); e != nil {
					return e
				}
			}
			if e := scanner.Err(); e != nil {
				return fmt.Errorf("dump %s row %d: %w", table, row+1, e)
			}
			return ctx.Err()
		})
		if e != nil {
			return e
		}
		for _, name := range dumpMetadataNames {
			if !seenMetadata[name] {
				return fmt.Errorf("missing dump metadata %s", name)
			}
		}
	}
	for _, t := range Tables {
		if !seen[t.QualifiedName()] {
			return fmt.Errorf("missing required dump table %s (an empty file is allowed)", t.QualifiedName())
		}
	}
	return emit(snapshotEntry{Complete: true})
}

type dumpContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r dumpContextReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.r.Read(p)
}

// Only regular metadata/table entries are read, never extracted to paths from
// an archive. Unused tables are discarded as the compressed stream advances.
func walkDump(ctx context.Context, input string, visit func(string, io.Reader) error) error {
	info, e := os.Stat(input)
	if e != nil {
		return e
	}
	if info.IsDir() {
		for _, name := range dumpMetadataNames {
			if e = visitDumpFile(ctx, filepath.Join(input, name), name, visit); e != nil {
				return e
			}
		}
		tablesDir := filepath.Join(input, "mbdump")
		if _, e = os.Stat(tablesDir); os.IsNotExist(e) {
			tablesDir = input
		} else if e != nil {
			return e
		}
		for _, t := range Tables {
			file := filepath.Join(tablesDir, t.DumpFileName())
			if _, e := os.Lstat(file); os.IsNotExist(e) {
				if t.Schema != "musicbrainz" {
					alt := filepath.Join(tablesDir, t.Name)
					if _, e2 := os.Lstat(alt); e2 == nil {
						file = alt
					} else {
						continue
					}
				} else {
					continue
				}
			}
			if e = visitDumpFile(ctx, file, "mbdump/"+t.QualifiedName(), visit); e != nil {
				return e
			}
		}
		return nil
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("dump input must be a regular archive or directory")
	}
	f, e := os.Open(input)
	if e != nil {
		return e
	}
	defer f.Close()
	buffer := bufio.NewReader(f)
	magic, _ := buffer.Peek(3)
	var decoded io.Reader = buffer
	if len(magic) >= 3 && string(magic) == "BZh" {
		decoded = bzip2.NewReader(buffer)
	} else if len(magic) >= 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		gz, e := gzip.NewReader(buffer)
		if e != nil {
			return e
		}
		defer gz.Close()
		decoded = gz
	} else if len(magic) >= 3 && magic[0] == 0xfd && string(magic[1:]) == "7z" {
		return fmt.Errorf("xz archives are unsupported; use the .tar.bz2 dumps or an extracted dump directory")
	}
	reader := dumpContextReader{ctx, decoded}
	archive := tar.NewReader(reader)
	for {
		header, e := archive.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return fmt.Errorf("read dump archive: %w", e)
		}
		name := strings.TrimPrefix(header.Name, "./")
		if path.IsAbs(name) || path.Clean(name) != name {
			continue
		}
		_, interesting := dumpTableKey(name)
		interesting = interesting || isDumpMetadata(name)
		if !interesting {
			continue
		}
		if header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeRegA {
			return fmt.Errorf("dump entry %s is not a regular file", name)
		}
		if e = visit(name, archive); e != nil {
			return e
		}
	}
	// Consume the compression trailer too: tar EOF alone can hide a damaged CRC.
	if _, e = io.Copy(io.Discard, reader); e != nil {
		return fmt.Errorf("dump compression checksum: %w", e)
	}
	return nil
}

func visitDumpFile(ctx context.Context, file, name string, visit func(string, io.Reader) error) error {
	info, e := os.Lstat(file)
	if e != nil {
		return fmt.Errorf("dump %s: %w", name, e)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("dump entry %s is not a regular file", name)
	}
	f, e := os.Open(file)
	if e != nil {
		return e
	}
	defer f.Close()
	return visit(name, dumpContextReader{ctx, f})
}
