package catalog

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	sqlite3 "github.com/mattn/go-sqlite3"
)

var compressionOnce sync.Once
var compressionError error

// Compression is optional. Register it before opening a VFS URI, using the
// bundled SQLite API (not a second linked SQLite library).
func loadCompression() error {
	compressionOnce.Do(func() {
		path := os.Getenv("LMB_ZSTD_EXTENSION")
		if path == "" {
			exe, e := os.Executable()
			if e != nil {
				compressionError = e
				return
			}
			path = filepath.Join(filepath.Dir(exe), "lmb_zstd.so")
		}
		path, compressionError = filepath.Abs(path)
		if compressionError != nil {
			return
		}
		db, e := sql.Open(DriverName, ":memory:")
		if e != nil {
			compressionError = e
			return
		}
		defer db.Close()
		conn, e := db.Conn(context.Background())
		if e != nil {
			compressionError = e
			return
		}
		defer conn.Close()
		compressionError = conn.Raw(func(c any) error {
			return c.(*sqlite3.SQLiteConn).LoadExtension(path, "sqlite3_lmbzstd_init")
		})
	})
	if compressionError != nil {
		return fmt.Errorf("load compressed storage (build bin/lmb_zstd.so or set LMB_ZSTD_EXTENSION): %w", compressionError)
	}
	return nil
}

// The outer SQLite application_id identifies Zstandard storage without opening
// a second database connection, which would conflict with an active writer.
func IsCompressed(path string) (bool, error) {
	f, e := os.Open(path)
	if e != nil {
		return false, e
	}
	defer f.Close()
	var h [72]byte
	_, e = io.ReadFull(f, h[:])
	if e == io.EOF || e == io.ErrUnexpectedEOF {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	return string(h[:16]) == "SQLite format 3\x00" && binary.BigEndian.Uint32(h[68:72]) == 0x7a737464, nil
}

func compressionURI(path string, create, write bool, maxBytes int64) (string, error) {
	if e := loadCompression(); e != nil {
		return "", e
	}
	abs, e := filepath.Abs(path)
	if e != nil {
		return "", e
	}
	u := url.URL{Scheme: "file", Path: abs}
	q := url.Values{}
	q.Set("vfs", "lmb_zstd")
	q.Set("level", "19")
	if write {
		if level := os.Getenv("LMB_ZSTD_LEVEL"); level != "" {
			n, e := strconv.Atoi(level)
			if e != nil || n < 1 || n > 19 {
				return "", fmt.Errorf("LMB_ZSTD_LEVEL must be an integer from 1 to 19")
			}
			q.Set("level", level)
		}
	}
	q.Set("threads", "2")
	// The duplicate interior-page covering indexes are intended for remote
	// HTTP database access. Our server reads a local file; omit those copies.
	q.Set("web_nodbi", "1")
	q.Set("outer_page_size", "2048")
	q.Set("outer_cache_size", "-8192")
	if write {
		q.Set("_cache_size", "-65536")
	} else {
		q.Set("_cache_size", "-16384")
	}
	q.Set("_busy_timeout", "10000")
	if create {
		q.Set("mode", "rwc")
	} else if write {
		q.Set("mode", "rw")
	} else {
		q.Set("mode", "ro")
		q.Set("_query_only", "true")
	}
	if maxBytes > 0 {
		q.Set("outer_max_bytes", fmt.Sprint(maxBytes))
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// NewStorageDatabase creates/open a bootstrap or test database. Normal serving
// uses Open, which also validates the published replication state.
func NewStorageDatabase(path, storage string, maxBytes int64) (*sql.DB, error) {
	var dsn string
	if storage == "zstd" {
		var e error
		dsn, e = compressionURI(path, true, true, maxBytes)
		if e != nil {
			return nil, e
		}
	} else {
		abs, e := filepath.Abs(path)
		if e != nil {
			return nil, e
		}
		u := url.URL{Scheme: "file", Path: abs, RawQuery: "_cache_size=-65536&_txlock=immediate"}
		dsn = u.String()
	}
	db, e := sql.Open(DriverName, dsn)
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if storage == "zstd" {
		if _, e = db.Exec("PRAGMA page_size=65536; PRAGMA journal_mode=MEMORY; PRAGMA synchronous=FULL; PRAGMA secure_delete=FAST"); e != nil {
			db.Close()
			return nil, e
		}
	}
	return db, nil
}

func configureCompressedRuntime(ctx context.Context, db *sql.DB, write bool) error {
	if !write {
		return nil
	}
	// Zero obsolete cell contents on pages already being written. Otherwise
	// stale bytes survive splits/updates and inflate compressed page storage.
	// FAST avoids extra I/O to scrub wholly freed pages.
	_, e := db.ExecContext(ctx, "PRAGMA journal_mode=MEMORY; PRAGMA synchronous=FULL; PRAGMA secure_delete=FAST")
	return e
}

// WatchFreeSpace is a Linux disk reserve guard for long exports, including
// temporary index files and changes from other processes. Cancellation also
// interrupts the PostgreSQL reader and SQLite index construction.
func WatchFreeSpace(ctx context.Context, path string, reserve int64) (context.Context, func(), func() error, error) {
	if reserve < 0 {
		return nil, nil, nil, fmt.Errorf("negative free-space reserve")
	}
	child, cancel := context.WithCancel(ctx)
	if reserve == 0 {
		return child, cancel, func() error { return nil }, nil
	}
	dirs := []string{filepath.Dir(path), os.TempDir()}
	check := func() error {
		for _, dir := range dirs {
			var st syscall.Statfs_t
			if e := syscall.Statfs(dir, &st); e != nil {
				return e
			}
			available := st.Bavail * uint64(st.Bsize)
			if available < uint64(reserve) {
				return fmt.Errorf("disk reserve reached at %s: available=%d reserve=%d", dir, available, reserve)
			}
		}
		return nil
	}
	if e := check(); e != nil {
		cancel()
		return nil, nil, nil, e
	}
	var mu sync.Mutex
	var failure error
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-child.Done():
				return
			case <-ticker.C:
				if e := check(); e != nil {
					mu.Lock()
					failure = e
					mu.Unlock()
					cancel()
					return
				}
			}
		}
	}()
	return child, cancel, func() error { mu.Lock(); defer mu.Unlock(); return failure }, nil
}
