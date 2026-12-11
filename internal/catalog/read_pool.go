package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// ReadPool owns a read-only pool and request leases. Compressed writers require
// every reader connection to close, including idle ones; WithWriter handles
// that transition and restores readers after success, rollback, or cancellation.
// Callers must finish all database work before releasing their lease.
type ReadPool struct {
	path        string
	connections int
	maintenance chan struct{}
	mu          sync.Mutex
	db          *sql.DB
	active      int
	paused      bool
	closed      bool
	readError   error
	changed     chan struct{}
}

func OpenReadPool(ctx context.Context, path string, connections int) (*ReadPool, error) {
	db, e := OpenContext(ctx, path, false, connections)
	if e != nil {
		return nil, e
	}
	p := &ReadPool{path: path, connections: connections, db: db, changed: make(chan struct{}), maintenance: make(chan struct{}, 1)}
	p.maintenance <- struct{}{}
	return p, nil
}

// notify requires mu. Every waiter rechecks its condition after waking.
func (p *ReadPool) notify() {
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *ReadPool) Acquire(ctx context.Context) (*sql.DB, func(), error) {
	for {
		if e := ctx.Err(); e != nil {
			return nil, nil, e
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, nil, sql.ErrConnDone
		}
		if !p.paused {
			if p.db == nil {
				e := p.readError
				p.mu.Unlock()
				return nil, nil, fmt.Errorf("read pool unavailable: %w", e)
			}
			p.active++
			db := p.db
			p.mu.Unlock()
			var once sync.Once
			return db, func() {
				once.Do(func() {
					p.mu.Lock()
					p.active--
					if p.active == 0 {
						p.notify()
					}
					p.mu.Unlock()
				})
			}, nil
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-changed:
		}
	}
}

func (p *ReadPool) State(ctx context.Context) (MirrorState, error) {
	db, release, e := p.Acquire(ctx)
	if e != nil {
		return MirrorState{}, e
	}
	defer release()
	return State(ctx, db)
}

func (p *ReadPool) lockMaintenance(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.maintenance:
		return nil
	}
}

// restore requires the maintenance token and no active leases. Opening readers
// uses an independent timeout so a cancelled writer cannot leave serving paused.
func (p *ReadPool) restore() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, e := OpenContext(ctx, p.path, false, p.connections)
	p.mu.Lock()
	p.db, p.readError, p.paused = db, e, false
	p.notify()
	p.mu.Unlock()
	if e != nil {
		return fmt.Errorf("reopen readers: %w", e)
	}
	return nil
}

// WithWriter blocks new leases, drains requests, closes every reader, runs fn
// with one writer, closes that writer, and reopens the read pool. fn must finish
// its transactions and connections before returning. Waiting clients may cancel.
func (p *ReadPool) WithWriter(ctx context.Context, fn func(*sql.DB) error) (err error) {
	if e := p.lockMaintenance(ctx); e != nil {
		return e
	}
	defer func() { p.maintenance <- struct{}{} }()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return sql.ErrConnDone
	}
	p.paused = true
	p.notify()
	for p.active > 0 {
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		p.mu.Lock()
		if e := ctx.Err(); e != nil {
			p.paused = false
			p.notify()
			p.mu.Unlock()
			return e
		}
	}
	if e := ctx.Err(); e != nil {
		p.paused = false
		p.notify()
		p.mu.Unlock()
		return e
	}
	readers := p.db
	p.db = nil
	p.mu.Unlock()

	var writer *sql.DB
	defer func() {
		if writer != nil {
			err = errors.Join(err, writer.Close())
		}
		err = errors.Join(err, p.restore())
	}()
	if readers != nil {
		if e := readers.Close(); e != nil {
			return fmt.Errorf("close readers: %w", e)
		}
	}
	writer, err = OpenContext(ctx, p.path, true, 1)
	if err != nil {
		return err
	}
	return fn(writer)
}

// Recover retries a failed reader reopen on the next sync poll. Acquire returns
// an unavailable error rather than leaving HTTP requests waiting indefinitely.
func (p *ReadPool) Recover(ctx context.Context) error {
	if e := p.lockMaintenance(ctx); e != nil {
		return e
	}
	defer func() { p.maintenance <- struct{}{} }()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return sql.ErrConnDone
	}
	if p.db != nil {
		p.mu.Unlock()
		return nil
	}
	p.paused = true
	p.mu.Unlock()
	return p.restore()
}

func (p *ReadPool) ApplyPacket(ctx context.Context, packet *Packet) error {
	return p.WithWriter(ctx, func(db *sql.DB) error { return ApplyPacket(ctx, db, packet) })
}

func (p *ReadPool) Sync(ctx context.Context, base, token string, client *http.Client) error {
	if e := p.Recover(ctx); e != nil {
		return e
	}
	return syncPackets(ctx, p.State, p.ApplyPacket, base, token, client)
}

func (p *ReadPool) Close() error {
	<-p.maintenance
	defer func() { p.maintenance <- struct{}{} }()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	p.notify()
	for p.active > 0 {
		changed := p.changed
		p.mu.Unlock()
		<-changed
		p.mu.Lock()
	}
	db := p.db
	p.db = nil
	p.mu.Unlock()
	if db != nil {
		return db.Close()
	}
	return nil
}
