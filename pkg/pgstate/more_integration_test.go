//go:build integration

package pgstate

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/lalternativefabrique/eventkit/pkg/ddd"
)

type taskErased struct{}

func (taskErased) EventKind() string { return "task.erased" }

func (t *task) erase() error { return ddd.Raise(t, &t.BaseAggregateRoot, taskErased{}, t.Apply) }

func TestDeletingWritesTheErasureAndChecksTheVersion(t *testing.T) {
	s, pool := store(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE task_notes (task_id TEXT NOT NULL REFERENCES tasks(id), body TEXT)`); err != nil {
		t.Fatal(err)
	}
	m := taskMapping
	m.DeleteRows = func(ctx context.Context, tx pgx.Tx, a *task) error {
		_, err := tx.Exec(ctx, `DELETE FROM task_notes WHERE task_id = $1`, a.ID())
		return err
	}
	s, _ = New[string, *task](pool, m)
	if err := s.Save(ctx, newTask("t1", "write")); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO task_notes VALUES ('t1', 'a note')`); err != nil {
		t.Fatal(err)
	}

	stale, _ := s.Load(ctx, "t1")
	fresh, _ := s.Load(ctx, "t1")
	_ = fresh.finish()
	if err := s.Save(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	_ = stale.erase()
	if err := s.Delete(ctx, stale); !errors.Is(err, ErrConflict) {
		t.Fatalf("deleting a stale task: %v", err)
	}

	current, _ := s.Load(ctx, "t1")
	_ = current.erase()
	if err := s.Delete(ctx, current); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(ctx, "t1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after delete: %v", err)
	}
	if n := count(t, pool, `SELECT count(*) FROM task_notes`); n != 0 {
		t.Fatalf("%d child rows survived", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox_events WHERE topic = 'integration.task.erased'`); n != 1 {
		t.Fatalf("erasure events = %d", n)
	}
	if err := s.Delete(ctx, newTask("t2", "never saved")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleting a task never saved: %v", err)
	}
}

type note struct {
	ddd.BaseAggregateRoot[noteID]
	owner, body string
	createdAt   time.Time
}

type noteID struct{ Tenant, ID string }

type noteWritten struct{ Owner, Body string }

func (noteWritten) EventKind() string { return "note.written" }

func (n *note) Apply(env ddd.EventEnvelope[noteID]) error {
	p := env.Payload.(noteWritten)
	n.owner, n.body = p.Owner, p.Body
	return nil
}

func (n *note) write(owner, body string) error {
	return ddd.Raise(n, &n.BaseAggregateRoot, noteWritten{Owner: owner, Body: body}, n.Apply)
}

func TestACompositeKeyKeepsImmutableColumnsAndReadsDefaults(t *testing.T) {
	_, pool := store(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `
		DROP TABLE IF EXISTS notes;
		CREATE TABLE notes (
			tenant_id TEXT NOT NULL, id TEXT NOT NULL, owner TEXT NOT NULL, body TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), version INTEGER NOT NULL,
			PRIMARY KEY (tenant_id, id));`); err != nil {
		t.Fatal(err)
	}
	s, err := New[noteID, *note](pool, Mapping[noteID, *note]{
		Table:     "notes",
		Columns:   []string{"owner", "body"},
		Immutable: []string{"owner"},
		ReadOnly:  []string{"created_at"},
		Values:    func(n *note) []any { return []any{n.owner, n.body} },
		Scan: func(id noteID, scan func(dest ...any) error) (*note, error) {
			n := &note{}
			n.Init(id, "note", nil)
			return n, scan(&n.owner, &n.body, &n.createdAt)
		},
	}, WithKey([]string{"tenant_id", "id"}, func(id noteID) []any { return []any{id.Tenant, id.ID} }))
	if err != nil {
		t.Fatal(err)
	}

	for _, tenant := range []string{"a", "b"} {
		n := &note{}
		n.Init(noteID{tenant, "n1"}, "note", nil)
		_ = n.write("ada-"+tenant, "first")
		if err := s.Save(ctx, n); err != nil {
			t.Fatalf("tenant %s: %v", tenant, err)
		}
	}
	n, err := s.Load(ctx, noteID{"a", "n1"})
	if err != nil {
		t.Fatal(err)
	}
	if n.createdAt.IsZero() || time.Since(n.createdAt) > time.Minute {
		t.Fatalf("created_at default not read back: %v", n.createdAt)
	}
	_ = n.write("someone-else", "second")
	if err := s.Save(ctx, n); err != nil {
		t.Fatal(err)
	}
	again, _ := s.Load(ctx, noteID{"a", "n1"})
	if again.owner != "ada-a" || again.body != "second" {
		t.Fatalf("owner %q body %q: the immutable owner was overwritten or the body was not", again.owner, again.body)
	}
	other, _ := s.Load(ctx, noteID{"b", "n1"})
	if other.body != "first" || !strings.HasSuffix(other.owner, "-b") {
		t.Fatalf("the other tenant's note changed: %+v", other)
	}
}
