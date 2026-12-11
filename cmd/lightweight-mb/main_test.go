package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
	"github.com/nrs-org/lightweight-mb/internal/testutil"
)

func TestServeCompressedPoolWithReplication(t *testing.T) {
	if os.Getenv("LMB_ZSTD_EXTENSION") == "" {
		t.Skip("build the optional compression extension")
	}
	t.Setenv("METABRAINZ_ACCESS_TOKEN", "cli-test-token")
	db := testutil.DatabaseStorage(t, true, "zstd")
	var seq int
	var name, path string
	if e := db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); e != nil {
		t.Fatal(e)
	}
	path = strings.TrimSuffix(path, "-inner")
	if e := db.Close(); e != nil {
		t.Fatal(e)
	}
	var archive bytes.Buffer
	w := tar.NewWriter(&archive)
	for _, entry := range [][2]string{
		{"REPLICATION_SEQUENCE", "101\n"}, {"SCHEMA_SEQUENCE", "31\n"}, {"TIMESTAMP", "after\n"},
		{"mbdump/pending_data", "1\tmusicbrainz.recording\tu\t1\t{\"id\":10}\t{\"name\":\"CLI replicated\"}\n"},
	} {
		if e := w.WriteHeader(&tar.Header{Name: entry[0], Mode: 0600, Size: int64(len(entry[1]))}); e != nil {
			t.Fatal(e)
		}
		if _, e := w.Write([]byte(entry[1])); e != nil {
			t.Fatal(e)
		}
	}
	if e := w.Close(); e != nil {
		t.Fatal(e)
	}
	cmd := exec.Command("bzip2", "-c")
	cmd.Stdin = &archive
	packet, e := cmd.Output()
	if e != nil {
		t.Fatal(e)
	}
	started, proceed := make(chan struct{}), make(chan struct{})
	feed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "cli-test-token" {
			t.Error("missing replication token")
		}
		if !strings.Contains(r.URL.Path, "replication-101-") {
			w.WriteHeader(404)
			return
		}
		close(started)
		select {
		case <-proceed:
		case <-r.Context().Done():
			return
		}
		w.Write(packet)
	}))
	defer feed.Close()
	defer close(proceed)
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	addr := listener.Addr().String()
	listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"serve", "--db", path, "--connections", "2", "--listen", addr, "--sync-interval", "1h", "--base-url", feed.URL})
	}()
	defer func() {
		cancel()
		select {
		case e := <-done:
			if e != nil {
				t.Errorf("serve shutdown: %v", e)
			}
		case <-time.After(3 * time.Second):
			t.Error("serve did not stop")
		}
	}()
	client := &http.Client{Timeout: time.Second}
	state := func() (catalog.MirrorState, bool) {
		var s catalog.MirrorState
		resp, e := client.Get("http://" + addr + "/healthz")
		if e != nil {
			return s, false
		}
		defer resp.Body.Close()
		e = json.NewDecoder(resp.Body).Decode(&s)
		return s, e == nil && resp.StatusCode == 200
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("replication did not start")
	}
	for {
		if s, ok := state(); ok {
			if s.Sequence != 100 {
				t.Fatalf("pre-apply state: %+v", s)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("reads unavailable during packet download")
		case <-time.After(10 * time.Millisecond):
		}
	}
	proceed <- struct{}{}
	for {
		if s, ok := state(); ok && s.Sequence == 101 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("packet not applied by integrated server")
		case <-time.After(10 * time.Millisecond):
		}
	}
	resp, e := client.Get("http://" + addr + "/ws/2/recording/00000000-0000-4000-8000-000000000010?fmt=json")
	if e != nil {
		t.Fatal(e)
	}
	body, e := io.ReadAll(resp.Body)
	resp.Body.Close()
	if e != nil || resp.StatusCode != 200 || !bytes.Contains(body, []byte(`"title":"CLI replicated"`)) {
		t.Fatalf("updated API response: %d %s %v", resp.StatusCode, body, e)
	}
}
