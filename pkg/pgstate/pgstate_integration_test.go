//go:build integration

package pgstate

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schema = `
DROP TABLE IF EXISTS task_notes, tasks, outbox_events CASCADE;
CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL, done BOOLEAN NOT NULL, version INTEGER NOT NULL);
CREATE TABLE outbox_events (
    id BIGSERIAL PRIMARY KEY, topic TEXT NOT NULL, ordering_key TEXT, payload JSONB NOT NULL,
    trace_headers JSONB, status TEXT NOT NULL DEFAULT 'pending'
);`

func store(t *testing.T, opts ...Option) (*Store[string, *task], *pgxpool.Pool) {
	t.Helper()
	dsn := os.Getenv("PGSTATE_TEST_DSN")
	if dsn == "" {
		t.Skip("PGSTATE_TEST_DSN not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	s, err := New[string, *task](pool, taskMapping, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s, pool
}

func count(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestTheRowAndItsEventsAreWrittenTogether(t *testing.T) {
	s, pool := store(t)
	ctx := context.Background()
	a := newTask("t1", "write")
	if err := s.Save(ctx, a); err != nil {
		t.Fatal(err)
	}
	if len(a.Uncommitted()) != 0 {
		t.Fatal("the events stay uncommitted after a save")
	}
	var topic, key, eventType string
	if err := pool.QueryRow(ctx, `SELECT topic, ordering_key, payload->>'event_type' FROM outbox_events`).Scan(&topic, &key, &eventType); err != nil {
		t.Fatal(err)
	}
	if topic != "integration.task.created" || eventType != "task.created" || key == "" {
		t.Fatalf("outbox row = %s %s %s", topic, key, eventType)
	}

	loaded, err := s.Load(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.title != "write" || loaded.Version() != 1 {
		t.Fatalf("loaded %q at version %d", loaded.title, loaded.Version())
	}
	if err := loaded.finish(); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, loaded); err != nil {
		t.Fatal(err)
	}
	if v := count(t, pool, `SELECT version FROM tasks WHERE id = 't1'`); v != 2 {
		t.Fatalf("version = %d", v)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox_events`); n != 2 {
		t.Fatalf("outbox rows = %d", n)
	}
}

func TestTwoWritersOfOneRowConflict(t *testing.T) {
	s, pool := store(t)
	ctx := context.Background()
	if err := s.Save(ctx, newTask("t1", "write")); err != nil {
		t.Fatal(err)
	}
	first, _ := s.Load(ctx, "t1")
	second, _ := s.Load(ctx, "t1")
	_ = first.finish()
	_ = second.finish()
	if err := s.Save(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(ctx, second); !errors.Is(err, ErrConflict) {
		t.Fatalf("second writer: %v", err)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox_events`); n != 2 {
		t.Fatalf("the conflicting save left %d outbox rows, want 2", n)
	}
	if err := s.Save(ctx, newTask("t1", "again")); !errors.Is(err, ErrConflict) {
		t.Fatalf("creating an existing row: %v", err)
	}
}

func TestAFailedChildRowRollsBackEverything(t *testing.T) {
	m := taskMapping
	m.SaveRows = func(ctx context.Context, tx pgx.Tx, a *task) error {
		_, err := tx.Exec(ctx, `INSERT INTO missing_table VALUES (1)`)
		return err
	}
	_, pool := store(t)
	s, err := New[string, *task](pool, m)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(context.Background(), newTask("t1", "write")); err == nil {
		t.Fatal("the save succeeded")
	}
	if n := count(t, pool, `SELECT (SELECT count(*) FROM tasks) + (SELECT count(*) FROM outbox_events)`); n != 0 {
		t.Fatalf("%d rows survived the rollback", n)
	}
}

func TestAMissingRowIsNotFound(t *testing.T) {
	s, _ := store(t)
	if _, err := s.Load(context.Background(), "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
}

func TestHeadersTravelWithTheEvent(t *testing.T) {
	s, pool := store(t, WithHeaders(func(context.Context) map[string]string {
		return map[string]string{"traceparent": "00-abc-def-01"}
	}))
	if err := s.Save(context.Background(), newTask("t1", "write")); err != nil {
		t.Fatal(err)
	}
	var tp string
	if err := pool.QueryRow(context.Background(), `SELECT trace_headers->>'traceparent' FROM outbox_events`).Scan(&tp); err != nil {
		t.Fatal(err)
	}
	if tp != "00-abc-def-01" {
		t.Fatalf("traceparent = %q", tp)
	}
}
