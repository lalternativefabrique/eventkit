package pgstate

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

type noDB struct{}

func (noDB) Begin(context.Context) (pgx.Tx, error)            { return nil, nil }
func (noDB) QueryRow(context.Context, string, ...any) pgx.Row { return nil }

func defaults() options {
	return options{keyColumns: []string{"id"}, keyValues: func(id any) []any { return []any{id} },
		versionColumn: "version", outboxTable: "outbox_events"}
}

func TestQueriesCheckTheLoadedVersion(t *testing.T) {
	q := buildQueries("app.tasks", []string{"title", "done"}, nil, nil, defaults())
	expect(t, q.load, `SELECT "title", "done", "version" FROM "app"."tasks" WHERE "id" = $1`)
	expect(t, q.insert, `INSERT INTO "app"."tasks" ("id", "title", "done", "version") VALUES ($1, $2, $3, $4)`)
	expect(t, q.update, `UPDATE "app"."tasks" SET "title" = $3, "done" = $4, "version" = $5 WHERE "id" = $1 AND "version" = $2`)
	expect(t, q.delete, `DELETE FROM "app"."tasks" WHERE "id" = $1 AND "version" = $2`)
	expect(t, q.outbox, `INSERT INTO "outbox_events" (topic, ordering_key, payload) VALUES ($1, $2, $3)`)
}

func TestACompositeKeyImmutableAndReadOnlyColumnsShapeTheQueries(t *testing.T) {
	o := defaults()
	o.keyColumns = []string{"tenant_id", "id"}
	o.headers = func(context.Context) map[string]string { return nil }
	q := buildQueries("notes", []string{"owner", "body"}, []string{"owner"}, []string{"created_at"}, o)
	expect(t, q.load, `SELECT "owner", "body", "created_at", "version" FROM "notes" WHERE "tenant_id" = $1 AND "id" = $2`)
	expect(t, q.insert, `INSERT INTO "notes" ("tenant_id", "id", "owner", "body", "version") VALUES ($1, $2, $3, $4, $5)`)
	expect(t, q.update, `UPDATE "notes" SET "body" = $4, "version" = $5 WHERE "tenant_id" = $1 AND "id" = $2 AND "version" = $3`)
	expect(t, q.delete, `DELETE FROM "notes" WHERE "tenant_id" = $1 AND "id" = $2 AND "version" = $3`)
	expect(t, q.outbox, `INSERT INTO "outbox_events" (topic, ordering_key, payload, trace_headers) VALUES ($1, $2, $3, $4)`)
}

func expect(t *testing.T, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("\n got %s\nwant %s", got, want)
	}
}

func TestAMappingThatOverlapsTheStoresColumnsIsRefused(t *testing.T) {
	for name, m := range map[string]Mapping[string, *task]{
		"version in Columns":       {Table: "t", Columns: []string{"title", "version"}},
		"id in ReadOnly":           {Table: "t", Columns: []string{"title"}, ReadOnly: []string{"id"}},
		"immutable not in Columns": {Table: "t", Columns: []string{"title"}, Immutable: []string{"owner"}},
		"written and read-only":    {Table: "t", Columns: []string{"title"}, ReadOnly: []string{"title"}},
		"no columns":               {Table: "t"},
	} {
		m.Values, m.Scan = taskMapping.Values, taskMapping.Scan
		if _, err := New[string, *task](noDB{}, m); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestAnAggregateThatRaisedNothingIsNotWritten(t *testing.T) {
	s, err := New[string, *task](noDB{}, taskMapping)
	if err != nil {
		t.Fatal(err)
	}
	a := newTask("t1", "write")
	a.MarkCommitted()
	if err := s.Save(context.Background(), a); err != nil {
		t.Fatalf("saving an unchanged aggregate: %v", err)
	}
}
