package main

import (
	"compress/bzip2"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
	"github.com/nrs-org/lightweight-mb/internal/webapi"
)

func main() {
	log.SetFlags(log.LstdFlags)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if e := run(ctx, os.Args[1:]); e != nil {
		log.Print(e)
		os.Exit(1)
	}
}
func usage() {
	fmt.Fprintln(os.Stderr, "Usage: lightweight-mb <export|import-dump|serve|sync|apply|inspect|packet-info|export-sql> [options]")
}
func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("missing command")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	path := fs.String("db", "data/musicbrainz.db", "SQLite database path")
	switch args[0] {
	case "import-dump":
		storage := fs.String("storage", "plain", "storage layout: plain, packed, or zstd")
		limit := fs.Int("limit", 0, "diagnostic rows per table; a limited import cannot serve or replicate")
		reserve := fs.Int64("reserve-bytes", 2<<30, "abort import when filesystem free space falls below this reserve")
		maxBytes := fs.Int64("max-bytes", 0, "maximum SQLite main-file bytes during import; zero is unlimited")
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if fs.NArg() < 1 {
			return fmt.Errorf("import-dump requires dump archive(s) (mbdump.tar.bz2, mbdump-derived.tar.bz2, mbdump-cover-art-archive.tar.bz2) or an extracted dump directory")
		}
		return catalog.ImportDumps(ctx, fs.Args(), *path, catalog.DumpOptions{Storage: *storage, Limit: *limit, MaxBytes: *maxBytes, ReserveBytes: *reserve})
	case "packet-info":
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if fs.NArg() != 1 {
			return fmt.Errorf("packet-info requires a packet path")
		}
		f, e := os.Open(fs.Arg(0))
		if e != nil {
			return e
		}
		defer f.Close()
		var r io.Reader = f
		if strings.HasSuffix(fs.Arg(0), ".bz2") {
			r = bzip2.NewReader(f)
		}
		p, e := catalog.ReadPacket(ctx, r)
		if e != nil {
			return e
		}
		defer p.Close()
		info, e := p.Info(ctx)
		if e != nil {
			return e
		}
		return json.NewEncoder(os.Stdout).Encode(info)
	case "export", "export-sql":
		container := fs.String("docker-container", "musicbrainz-docker-db-1", "PostgreSQL container; empty uses local psql")
		database := fs.String("postgres-db", "musicbrainz_db", "PostgreSQL database name")
		user := fs.String("postgres-user", "musicbrainz", "PostgreSQL user")
		reserve := fs.Int64("reserve-bytes", 2<<30, "abort export when filesystem free space falls below this reserve")
		maxBytes := fs.Int64("max-bytes", 0, "maximum SQLite main-file bytes during export; zero is unlimited")
		storage := fs.String("storage", "plain", "storage layout: plain, packed, or zstd")
		limit := fs.Int("limit", 0, "diagnostic rows per table; a limited export cannot serve or replicate")
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if *maxBytes < 0 || (*maxBytes != 0 && *maxBytes < 4096) {
			return fmt.Errorf("max-bytes must be zero or at least 4096")
		}
		if *reserve < 0 {
			return fmt.Errorf("negative free-space reserve")
		}
		if *storage != "plain" && *storage != "packed" && *storage != "zstd" {
			return fmt.Errorf("invalid storage layout")
		}
		if fs.NArg() != 0 || *limit < 0 {
			return fmt.Errorf("unexpected arguments or negative limit")
		}
		if args[0] == "export-sql" {
			fmt.Print(catalog.SnapshotSQLStorage(*limit, *storage))
			return nil
		}
		return catalog.Bootstrap(ctx, catalog.Source{Container: *container, Database: *database, User: *user, Limit: *limit, Storage: *storage, MaxBytes: *maxBytes, ReserveBytes: *reserve}, *path)
	case "serve":
		syncInterval := fs.Duration("sync-interval", 0, "run replication in this server process; zero disables it")
		base := fs.String("base-url", "https://metabrainz.org/api/musicbrainz", "replication endpoint")
		addr := fs.String("listen", "127.0.0.1:5001", "HTTP listen address")
		pool := fs.Int("connections", 8, "read connections (each has a 16 MiB SQLite page cache)")
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if fs.NArg() != 0 || *pool < 1 || *pool > 64 || *syncInterval < 0 {
			return fmt.Errorf("invalid arguments/connections")
		}
		token := os.Getenv("METABRAINZ_ACCESS_TOKEN")
		if *syncInterval > 0 && token == "" {
			return fmt.Errorf("METABRAINZ_ACCESS_TOKEN is required for --sync-interval")
		}
		compressed, e := catalog.IsCompressed(*path)
		if e != nil {
			return e
		}
		api := &webapi.API{}
		var syncNow func(context.Context, string, string, *http.Client) error
		if compressed {
			readers, e := catalog.OpenReadPool(ctx, *path, *pool)
			if e != nil {
				return e
			}
			defer readers.Close()
			api.Pool, syncNow = readers, readers.Sync
			log.Printf("compressed storage: %d read connections; replication drains readers while applying each packet", *pool)
		} else {
			db, e := catalog.OpenContext(ctx, *path, *syncInterval > 0, *pool)
			if e != nil {
				return e
			}
			defer db.Close()
			api.DB = db
			syncNow = func(ctx context.Context, base, token string, client *http.Client) error {
				return catalog.Sync(ctx, db, base, token, client)
			}
		}
		if *syncInterval > 0 {
			workerCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					if e := syncNow(workerCtx, strings.TrimRight(*base, "/"), token, replicationClient()); e != nil && workerCtx.Err() == nil {
						log.Printf("replication: %v", e)
					}
					timer := time.NewTimer(*syncInterval)
					select {
					case <-workerCtx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
			}()
			defer func() { cancel(); <-done }()
		}
		server := &http.Server{Addr: *addr, Handler: api, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 2 * time.Minute, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16384}
		server.BaseContext = func(net.Listener) context.Context { return ctx }
		defer server.Close()
		go func() {
			<-ctx.Done()
			c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = server.Shutdown(c)
		}()
		log.Printf("serving %s from %s", *addr, *path)
		e = server.ListenAndServe()
		if e == http.ErrServerClosed {
			return nil
		}
		return e
	case "sync", "apply":
		base := fs.String("base-url", "https://metabrainz.org/api/musicbrainz", "replication endpoint")
		interval := fs.Duration("interval", 0, "sync polling interval; zero catches up once")
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if *interval < 0 {
			return fmt.Errorf("negative interval")
		}
		if args[0] == "apply" && fs.NArg() != 1 {
			return fmt.Errorf("apply requires a .tar or .tar.bz2 packet")
		}
		if args[0] == "sync" && fs.NArg() != 0 {
			return fmt.Errorf("unexpected arguments")
		}
		db, e := catalog.Open(*path, true, 1)
		if e != nil {
			return e
		}
		defer db.Close()
		if args[0] == "apply" {
			return catalog.ApplyFile(ctx, db, fs.Arg(0))
		}
		client := replicationClient()
		for {
			if e = catalog.Sync(ctx, db, strings.TrimRight(*base, "/"), os.Getenv("METABRAINZ_ACCESS_TOKEN"), client); e != nil {
				return e
			}
			if *interval == 0 {
				return nil
			}
			timer := time.NewTimer(*interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
	case "inspect":
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if fs.NArg() != 0 {
			return fmt.Errorf("unexpected arguments")
		}
		db, e := catalog.Open(*path, false, 1)
		if e != nil {
			return e
		}
		defer db.Close()
		state, e := catalog.State(ctx, db)
		if e != nil {
			return e
		}
		var pages, size int64
		if e = db.QueryRow("PRAGMA page_count").Scan(&pages); e != nil {
			return e
		}
		if e = db.QueryRow("PRAGMA page_size").Scan(&size); e != nil {
			return e
		}
		format, e := catalog.StorageFormat(ctx, db)
		if e != nil {
			return e
		}
		info, e := os.Stat(*path)
		if e != nil {
			return e
		}
		compressed, e := catalog.IsCompressed(*path)
		if e != nil {
			return e
		}
		storage := "plain"
		if format == catalog.PackedFormatVersion {
			storage = "packed"
		}
		if compressed {
			storage = "zstd"
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"state": state, "storage_format": format, "storage": storage, "database_bytes": info.Size(), "logical_bytes": pages * size, "path": filepath.Clean(*path), "projected_tables": len(catalog.Tables)})
	default:
		usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func replicationClient() *http.Client {
	return &http.Client{Timeout: 3 * time.Minute, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) > 5 {
			return fmt.Errorf("too many redirects")
		}
		if req.URL.Host != via[0].URL.Host || req.URL.Scheme != via[0].URL.Scheme {
			return fmt.Errorf("cross-origin replication redirect refused")
		}
		return nil
	}}
}
