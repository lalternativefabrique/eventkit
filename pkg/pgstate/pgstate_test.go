package pgstate

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

type noDB struct{}

func (noDB) Begin(context.Context) (pgx.Tx, error)            { return nil, nil }
func (noDB) QueryRow(context.Context, string, ...any) pgx.Row { return nil }

func TestQueriesCheckTheLoadedVersion(t *testing.T) {
	sel, ins, upd, out := queries("app.tasks", []string{"title", "done"}, options{
		idColumn: "id", versionColumn: "version", outboxTable: "outbox_events",
	})
	_, _, _, withHeaders := queries("t", []string{"c"}, options{idColumn: "id", versionColumn: "version", outboxTable: "outbox_events", headers: func(context.Context) map[string]string { return nil }})
	for got, want := range map[string]string{
		sel:         `SELECT "title", "done", "version" FROM "app"."tasks" WHERE "id" = $1`,
		ins:         `INSERT INTO "app"."tasks" ("id", "title", "done", "version") VALUES ($1, $2, $3, $4)`,
		upd:         `UPDATE "app"."tasks" SET "title" = $3, "done" = $4, "version" = $5 WHERE "id" = $1 AND "version" = $2`,
		out:         `INSERT INTO "outbox_events" (topic, ordering_key, payload) VALUES ($1, $2, $3)`,
		withHeaders: `INSERT INTO "outbox_events" (topic, ordering_key, payload, trace_headers) VALUES ($1, $2, $3, $4)`,
	} {
		if got != want {
			t.Errorf("\n got %s\nwant %s", got, want)
		}
	}
}

func TestAMappingMustNotWriteTheIDNorTheVersion(t *testing.T) {
	m := taskMapping
	m.Columns = []string{"title", "version"}
	if _, err := New[string, *task](noDB{}, m); err == nil {
		t.Fatal("a mapping that writes the version column was accepted")
	}
	if _, err := New[string, *task](noDB{}, Mapping[string, *task]{Table: "tasks"}); err == nil {
		t.Fatal("a mapping without columns was accepted")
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
