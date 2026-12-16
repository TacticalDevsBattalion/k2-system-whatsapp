// Package store keeps everything the gateway must not lose across restarts in Postgres:
//
//   - the WhatsApp session itself (whatsmeow's own whatsmeow_* tables, see Container);
//   - wa_messages: inbound and sent messages for a week — what a reply quotes, what an edit or a
//     deletion is reported against, and what a recipient's retry receipt is answered from;
//   - wa_outbox: every event owed to RabbitMQ, written in the same transaction that records the
//     message, before WhatsApp gets its ack — so a crash, a broker outage or a redeploy can delay
//     an event but never drop it;
//   - wa_idempotency: the callers' idempotency keys.
//
// The tables live in whatever schema the role's search_path points at (wa_reader in production).
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver for whatsmeow
)

type Store struct {
	Pool *pgxpool.Pool
	// SQL is a database/sql handle on the same database, for whatsmeow's sqlstore.
	SQL *sql.DB
	dsn string
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres sql: %w", err)
	}
	db.SetMaxOpenConns(4)
	return &Store{Pool: pool, SQL: db, dsn: dsn}, nil
}

func (s *Store) Close() {
	_ = s.SQL.Close()
	s.Pool.Close()
}

// migrations are applied in order, each once, recorded in wa_schema_version.
var migrations = []string{
	`create table if not exists wa_messages (
		chat_id   text        not null,
		id        text        not null,
		sender    text        not null default '',
		from_me   boolean     not null default false,
		ts        timestamptz not null,
		type      text        not null default '',
		body      text,
		has_media boolean     not null default false,
		raw       bytea,
		primary key (chat_id, id)
	);
	create index if not exists wa_messages_id on wa_messages (id);
	create index if not exists wa_messages_ts on wa_messages (ts);

	create table if not exists wa_outbox (
		seq             bigserial   primary key,
		amqp_message_id text        not null unique,
		chat_id         text        not null,
		event           text        not null,
		payload         jsonb       not null,
		created_at      timestamptz not null default now(),
		published_at    timestamptz,
		-- confirmed by the broker but routed to no queue (no binding for the chat): not lost
		-- silently — counted in /health and logged
		unrouted        boolean     not null default false
	);
	create index if not exists wa_outbox_pending on wa_outbox (seq) where published_at is null;

	-- whatsmeow has no getChats(): the chat list is built from history sync and live traffic.
	create table if not exists wa_chats (
		chat_id      text        primary key,
		name         text,
		last_ts      timestamptz,
		archived     boolean,
		unread_count integer
	);

	create table if not exists wa_idempotency (
		key           text        primary key,
		chat_id       text,
		sent_messages integer,
		message_id    text,
		claimed_at    timestamptz not null default now(),
		completed_at  timestamptz
	);`,
}

// Migrate applies pending migrations in one transaction under a transaction-level advisory lock,
// so replicas starting together neither race nor apply a migration twice.
func (s *Store) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock($1)`, lockKey("migrations")); err != nil {
			return fmt.Errorf("migration lock: %w", err)
		}
		if _, err := tx.Exec(ctx, `create table if not exists wa_schema_version (version integer primary key)`); err != nil {
			return fmt.Errorf("schema version table: %w", err)
		}
		var current int
		if err := tx.QueryRow(ctx, `select coalesce(max(version), 0) from wa_schema_version`).Scan(&current); err != nil {
			return err
		}
		for i := current; i < len(migrations); i++ {
			if _, err := tx.Exec(ctx, migrations[i]); err != nil {
				return fmt.Errorf("migration %d: %w", i+1, err)
			}
			if _, err := tx.Exec(ctx, `insert into wa_schema_version (version) values ($1)`, i+1); err != nil {
				return err
			}
		}
		return nil
	})
}

// OwnerLock is a session advisory lock held on a dedicated connection. While it is held this
// process is the only one allowed to connect the WhatsApp session; WhatsApp itself replaces one
// of two connections on the same device ("stream replaced"), and two would fight for ever.
type OwnerLock struct {
	mu   sync.Mutex // a pgx.Conn is not safe for concurrent use: watch and Release share it
	conn *pgx.Conn
	lost chan struct{}
	// cause is written by watch before it closes lost.
	cause error
	// handover is closed when a preferred replica has been standing by long enough: this
	// (non-preferred) owner should stop and let it take the session. Never closed when the
	// preference is off or this replica is preferred.
	handover     chan struct{}
	handoverOnce sync.Once
	yield        *yieldCheck // nil: never hands over
}

// Handover is closed when a preferred replica is standing by and this owner should hand the session
// over (stop, release the lock). Only a non-preferred owner ever sees it closed.
func (l *OwnerLock) Handover() <-chan struct{} { return l.handover }

// OwnerPreference makes the session settle on preferred replicas (those next to the database):
// a non-preferred replica takes the lock only when no preferred one stands by (or after Grace),
// and a non-preferred owner hands the session over once a preferred one has stood by for
// HandoverAfter. Zero value: off, every replica is equal (as before).
type OwnerPreference struct {
	Enabled   bool
	Preferred bool
	// Grace: how long a non-preferred replica defers to a standing-by preferred one before it
	// takes a free lock anyway (the preferred one cannot start the session).
	Grace time.Duration
	// HandoverAfter: how long a preferred replica must stand by before a non-preferred owner
	// hands over (a short blip of a starting pod does not move the session).
	HandoverAfter time.Duration
	// HandoverCooldown: after a non-preferred replica took the lock because Grace ran out, it does
	// not hand over again for this long (no flapping while the preferred one keeps failing).
	HandoverCooldown time.Duration
}

// Lost is closed when the lock's connection dies or the lock is found gone; the holder must stop
// using the session at once.
func (l *OwnerLock) Lost() <-chan struct{} { return l.lost }

// Cause says why the lock was lost; only meaningful once Lost is closed.
func (l *OwnerLock) Cause() error {
	select {
	case <-l.lost:
		return l.cause
	default:
		return nil
	}
}

const (
	lockConnectTimeout = 10 * time.Second
	lockQueryTimeout   = 5 * time.Second
)

// AcquireOwnerLock blocks until the lock for clientID is free or ctx ends. onWait is called once
// if the lock is busy, so the caller can say why it is not starting.
func (s *Store) AcquireOwnerLock(ctx context.Context, clientID string, onWait func()) (*OwnerLock, error) {
	return s.AcquireOwnerLockWith(ctx, clientID, onWait, OwnerPreference{})
}

// AcquireOwnerLockWith is AcquireOwnerLock with a node preference (see OwnerPreference).
func (s *Store) AcquireOwnerLockWith(ctx context.Context, clientID string, onWait func(), pref OwnerPreference) (*OwnerLock, error) {
	// Each round trip is bounded: while Postgres is away (a primary restart) the caller retries,
	// and an unreachable address must fail in seconds, not after the kernel's SYN retries.
	cctx, cancel := context.WithTimeout(ctx, lockConnectTimeout)
	defer cancel()
	conn, err := pgx.Connect(cctx, s.dsn)
	if err != nil {
		return nil, fmt.Errorf("lock connection: %w", err)
	}
	// If this pod's node drops off the network, Postgres must notice the dead connection and free
	// the lock in seconds, not after the kernel's two-hour keepalive default.
	if _, err := conn.Exec(cctx, `set tcp_keepalives_idle = 10; set tcp_keepalives_interval = 5; set tcp_keepalives_count = 3`); err != nil {
		_ = conn.Close(context.Background())
		return nil, fmt.Errorf("lock keepalives: %w", err)
	}
	key := lockKey(clientID)
	waitKey := standbyKey(clientID)
	fail := func(what string, err error) (*OwnerLock, error) {
		_ = conn.Close(context.Background())
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	// A preferred replica marks itself as standing by (a second advisory lock on the same
	// connection) so that non-preferred replicas defer to it and a non-preferred owner hands over.
	marked := false
	if pref.Enabled && pref.Preferred {
		qctx, qcancel := context.WithTimeout(ctx, lockQueryTimeout)
		err := conn.QueryRow(qctx, `select pg_try_advisory_lock($1)`, waitKey).Scan(&marked)
		qcancel()
		if err != nil {
			return fail("standby mark", err)
		}
	}
	waited := false
	var deferSince time.Time // non-preferred: since when a preferred replica stands by
	graceTaken := false
	for {
		try := true
		if pref.Enabled && !pref.Preferred {
			held, err := otherHolds(ctx, conn, waitKey)
			if err != nil {
				return fail("standby check", err)
			}
			switch {
			case !held:
				deferSince = time.Time{}
			case deferSince.IsZero():
				deferSince = time.Now()
				try = false
			case time.Since(deferSince) < pref.Grace:
				try = false
			default:
				graceTaken = true
			}
		}
		var ok bool
		if try {
			qctx, qcancel := context.WithTimeout(ctx, lockQueryTimeout)
			err := conn.QueryRow(qctx, `select pg_try_advisory_lock($1)`, key).Scan(&ok)
			qcancel()
			if err != nil {
				return fail("advisory lock", err)
			}
		}
		if ok {
			break
		}
		if !waited && onWait != nil {
			onWait()
			waited = true
		}
		select {
		case <-ctx.Done():
			_ = conn.Close(context.Background())
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if marked {
		// Owner now: the standby mark has done its job.
		qctx, qcancel := context.WithTimeout(ctx, lockQueryTimeout)
		_, err := conn.Exec(qctx, `select pg_advisory_unlock($1)`, waitKey)
		qcancel()
		if err != nil {
			return fail("standby unmark", err)
		}
	}
	l := &OwnerLock{conn: conn, lost: make(chan struct{}), handover: make(chan struct{})}
	if pref.Enabled && !pref.Preferred {
		l.yield = &yieldCheck{key: waitKey, after: pref.HandoverAfter}
		if graceTaken {
			l.yield.notBefore = time.Now().Add(pref.HandoverCooldown)
		}
	}
	go l.watch()
	return l, nil
}

// yieldCheck is a non-preferred owner's watch for a preferred replica standing by.
type yieldCheck struct {
	key       int64
	after     time.Duration
	notBefore time.Time // no handover before this (cooldown after a grace takeover)
	since     time.Time // the preferred replica has stood by since
}

// otherHolds reports whether another backend holds advisory lock key (bigint form).
func otherHolds(ctx context.Context, conn *pgx.Conn, key int64) (bool, error) {
	qctx, cancel := context.WithTimeout(ctx, lockQueryTimeout)
	defer cancel()
	hi, lo := splitKey(key)
	var held bool
	err := conn.QueryRow(qctx, `select exists(select 1 from pg_locks where locktype = 'advisory' and granted
		and objsubid = 1 and classid = $1::bigint::oid and objid = $2::bigint::oid and pid <> pg_backend_pid())`,
		hi, lo).Scan(&held)
	return held, err
}

// splitKey is how pg_locks shows a bigint advisory key: classid = high 32 bits, objid = low 32.
func splitKey(key int64) (hi, lo int64) {
	u := uint64(key)
	return int64(u >> 32), int64(u & 0xffffffff)
}

// watch checks that the lock is still held by this very backend: a dead
// connection, or a DSN that goes through a pooler which hands out another backend, both show here.
func (l *OwnerLock) watch() {
	defer close(l.lost)
	// Every second: once the server drops this backend (or the network is cut) a standby can take
	// the lock at once, so the overlap is bounded by this interval plus the query timeout.
	for {
		time.Sleep(time.Second)
		l.mu.Lock()
		if l.conn.IsClosed() {
			l.mu.Unlock()
			l.cause = errors.New("lock connection closed")
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		var held bool
		err := l.conn.QueryRow(ctx, `select exists(select 1 from pg_locks where locktype = 'advisory'
			and pid = pg_backend_pid() and granted)`).Scan(&held)
		cancel()
		l.mu.Unlock()
		if err != nil {
			l.cause = fmt.Errorf("lock check: %w", err)
			return
		}
		if !held {
			l.cause = errors.New("advisory lock no longer held by this backend")
			return
		}
		if l.yield != nil {
			l.checkYield()
		}
	}
}

// checkYield closes handover once a preferred replica has stood by for yield.after.
func (l *OwnerLock) checkYield() {
	y := l.yield
	if time.Now().Before(y.notBefore) {
		return
	}
	l.mu.Lock()
	held, err := otherHolds(context.Background(), l.conn, y.key)
	l.mu.Unlock()
	switch {
	case err != nil || !held:
		y.since = time.Time{} // a failed check is not a reason to move the session
	case y.since.IsZero():
		y.since = time.Now()
	case time.Since(y.since) >= y.after:
		l.handoverOnce.Do(func() { close(l.handover) })
	}
}

func (l *OwnerLock) Release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.conn.Close(context.Background())
}

// LockKey is the advisory lock key of clientID's owner lock (exported for tests and diagnostics).
func LockKey(clientID string) int64 { return lockKey(clientID) }

// StandbyKey is the advisory key a preferred standby holds while it waits (exported for tests).
func StandbyKey(clientID string) int64 { return standbyKey(clientID) }

func standbyKey(clientID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("k2-wa-reader/" + clientID + "/preferred-standby"))
	return int64(h.Sum64())
}

func lockKey(clientID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("k2-wa-reader/" + clientID))
	return int64(h.Sum64())
}

// ErrNotFound is returned when a looked-up row does not exist.
var ErrNotFound = errors.New("not found")
