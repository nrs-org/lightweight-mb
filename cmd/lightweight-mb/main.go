package main

import (
	"compress/bzip2"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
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
	fmt.Fprintln(os.Stderr, "Usage: lightweight-mb <export|serve|sync|apply|inspect|packet-info|export-sql> [options]")
}
func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("missing command")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	path := fs.String("db", "data/musicbrainz.db", "SQLite database path")
	switch args[0] {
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
		limit := fs.Int("limit", 0, "diagnostic rows per table; a limited export cannot serve or replicate")
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if fs.NArg() != 0 || *limit < 0 {
			return fmt.Errorf("unexpected arguments or negative limit")
		}
		if args[0] == "export-sql" {
			fmt.Print(catalog.SnapshotSQL(*limit))
			return nil
		}
		return catalog.Bootstrap(ctx, catalog.Source{Container: *container, Database: *database, User: *user, Limit: *limit}, *path)
	case "serve":
		addr := fs.String("listen", "127.0.0.1:5001", "HTTP listen address")
		pool := fs.Int("connections", 8, "read connections (each has a 16 MiB SQLite page cache)")
		if e := fs.Parse(args[1:]); e != nil {
			return e
		}
		if fs.NArg() != 0 || *pool < 1 || *pool > 64 {
			return fmt.Errorf("invalid arguments/connections")
		}
		db, e := catalog.Open(*path, false, *pool)
		if e != nil {
			return e
		}
		defer db.Close()
		server := &http.Server{Addr: *addr, Handler: &webapi.API{DB: db}, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 2 * time.Minute, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16384}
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
		client := &http.Client{Timeout: 3 * time.Minute, CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 5 {
				return fmt.Errorf("too many redirects")
			}
			if req.URL.Host != via[0].URL.Host || req.URL.Scheme != via[0].URL.Scheme {
				return fmt.Errorf("cross-origin replication redirect refused")
			}
			return nil
		}}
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
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"state": state, "database_bytes": pages * size, "projected_tables": len(catalog.Tables)})
	default:
		usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}
