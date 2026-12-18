// Package pgstate stores an eventkit aggregate as one Postgres row, its state
// plus a version column, and writes the events the aggregate raised to the
// outbox table in the same transaction. The row is the truth; the events only
// announce the change to other contexts, through the relay of pkg/outbox/pgx.
//
// Every change to the aggregate goes through ddd.Raise: Save derives the
// version it loaded from Version() minus the uncommitted events, and an
// aggregate that raised nothing has nothing to save.
package pgstate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/lalternativefabrique/eventkit/pkg/cqrs"
	"github.com/lalternativefabrique/eventkit/pkg/ddd"
)

var (
	ErrConflict = cqrs.ErrConcurrencyConflict
	ErrNotFound = cqrs.ErrNotFound
)

// Aggregate is an eventkit aggregate whose version can be restored from a
// row; embedding ddd.BaseAggregateRoot provides everything.
type Aggregate[ID comparable] interface {
	ddd.AggregateRoot[ID]
	RestoreVersion(version int)
}

// DB is satisfied by *pgxpool.Pool and *pgx.Conn.
type DB interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Mapping says how an aggregate maps to its table. Columns excludes the id
// and version columns, which the Store writes itself.
type Mapping[ID comparable, A Aggregate[ID]] struct {
	Table   string
	Columns []string
	// Values returns the aggregate's state in Columns order.
	Values func(a A) []any
	// Scan rebuilds an aggregate: it calls scan exactly once with one
	// destination per column, in Columns order, and raises nothing.
	Scan func(id ID, scan func(dest ...any) error) (A, error)
	// SaveRows, when set, writes the rows the aggregate owns beyond its own,
	// inside the transaction, after the version check passed.
	SaveRows func(ctx context.Context, tx pgx.Tx, a A) error
}

type options struct {
	idColumn      string
	versionColumn string
	outboxTable   string
	topic         func(eventType string) string
	headers       func(ctx context.Context) map[string]string
}

type Option func(*options)

// WithIDColumn names the primary key column. Default: id.
func WithIDColumn(name string) Option { return func(o *options) { o.idColumn = name } }

// WithVersionColumn names the version column. Default: version.
func WithVersionColumn(name string) Option { return func(o *options) { o.versionColumn = name } }

// WithOutboxTable names the outbox table. Default: outbox_events, the table of pkg/outbox/pgx.
func WithOutboxTable(name string) Option { return func(o *options) { o.outboxTable = name } }

// WithTopic maps an event type to its subject. Default: integration.<event type>.
func WithTopic(f func(eventType string) string) Option { return func(o *options) { o.topic = f } }

// WithHeaders stores headers with each event, typically the trace context of ctx.
func WithHeaders(f func(ctx context.Context) map[string]string) Option {
	return func(o *options) { o.headers = f }
}

// Store loads and saves one aggregate type.
type Store[ID comparable, A Aggregate[ID]] struct {
	db      DB
	m       Mapping[ID, A]
	o       options
	selectQ string
	insertQ string
	updateQ string
	outboxQ string
}

func New[ID comparable, A Aggregate[ID]](db DB, m Mapping[ID, A], opts ...Option) (*Store[ID, A], error) {
	o := options{
		idColumn:      "id",
		versionColumn: "version",
		outboxTable:   "outbox_events",
		topic:         func(t string) string { return "integration." + t },
	}
	for _, opt := range opts {
		opt(&o)
	}
	switch {
	case db == nil:
		return nil, errors.New("pgstate: no database")
	case m.Table == "" || len(m.Columns) == 0 || m.Values == nil || m.Scan == nil:
		return nil, errors.New("pgstate: a mapping needs Table, Columns, Values and Scan")
	case slices.Contains(m.Columns, o.idColumn) || slices.Contains(m.Columns, o.versionColumn):
		return nil, fmt.Errorf("pgstate: Columns must not hold %q nor %q, the store writes them", o.idColumn, o.versionColumn)
	}
	s := &Store[ID, A]{db: db, m: m, o: o}
	s.selectQ, s.insertQ, s.updateQ, s.outboxQ = queries(m.Table, m.Columns, o)
	return s, nil
}

// Load reads the aggregate's row. A missing row is ErrNotFound.
func (s *Store[ID, A]) Load(ctx context.Context, id ID) (A, error) {
	var version int
	row := s.db.QueryRow(ctx, s.selectQ, id)
	a, err := s.m.Scan(id, func(dest ...any) error {
		return row.Scan(append(dest, &version)...)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		var zero A
		return zero, fmt.Errorf("%s %v: %w", s.m.Table, id, ErrNotFound)
	}
	if err != nil {
		var zero A
		return zero, err
	}
	a.RestoreVersion(version)
	return a, nil
}

// Save writes the aggregate and its events in one transaction, then marks
// them committed. A row changed since it was loaded is ErrConflict.
func (s *Store[ID, A]) Save(ctx context.Context, a A) error {
	if len(a.Uncommitted()) == 0 {
		return nil
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := s.SaveTx(ctx, tx, a); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	a.MarkCommitted()
	return nil
}

// SaveTx writes the aggregate and its events in the caller's transaction.
// The caller commits, then calls a.MarkCommitted().
func (s *Store[ID, A]) SaveTx(ctx context.Context, tx pgx.Tx, a A) error {
	events := a.Uncommitted()
	if len(events) == 0 {
		return nil
	}
	values := s.m.Values(a)
	if len(values) != len(s.m.Columns) {
		return fmt.Errorf("pgstate: %s Values returned %d values for %d columns", s.m.Table, len(values), len(s.m.Columns))
	}
	loaded := a.Version() - len(events)
	if loaded == 0 {
		args := append(append([]any{a.ID()}, values...), a.Version())
		if _, err := tx.Exec(ctx, s.insertQ, args...); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return fmt.Errorf("%s %v already exists: %w", s.m.Table, a.ID(), ErrConflict)
			}
			return err
		}
	} else {
		args := append(append([]any{a.ID(), loaded}, values...), a.Version())
		tag, err := tx.Exec(ctx, s.updateQ, args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%s %v changed since version %d: %w", s.m.Table, a.ID(), loaded, ErrConflict)
		}
	}
	if s.m.SaveRows != nil {
		if err := s.m.SaveRows(ctx, tx, a); err != nil {
			return err
		}
	}
	args := func(topic, key string, payload []byte) []any { return []any{topic, key, payload} }
	if s.o.headers != nil {
		var headers any
		if h := s.o.headers(ctx); len(h) > 0 {
			headers = h
		}
		args = func(topic, key string, payload []byte) []any { return []any{topic, key, payload, headers} }
	}
	for _, env := range events {
		payload, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("pgstate: encode %s: %w", env.EventType, err)
		}
		if _, err := tx.Exec(ctx, s.outboxQ, args(s.o.topic(env.EventType), env.EventID, payload)...); err != nil {
			return err
		}
	}
	return nil
}

func queries(table string, columns []string, o options) (selectQ, insertQ, updateQ, outboxQ string) {
	t := identifier(table)
	id, version := identifier(o.idColumn), identifier(o.versionColumn)
	cols := make([]string, len(columns))
	for i, c := range columns {
		cols[i] = identifier(c)
	}

	selectQ = fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s = $1", strings.Join(cols, ", "), version, t, id)

	placeholders := make([]string, len(cols)+2)
	for i := range placeholders {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	insertQ = fmt.Sprintf("INSERT INTO %s (%s, %s, %s) VALUES (%s)",
		t, id, strings.Join(cols, ", "), version, strings.Join(placeholders, ", "))

	sets := make([]string, len(cols)+1)
	for i, c := range cols {
		sets[i] = fmt.Sprintf("%s = $%d", c, i+3)
	}
	sets[len(cols)] = fmt.Sprintf("%s = $%d", version, len(cols)+3)
	updateQ = fmt.Sprintf("UPDATE %s SET %s WHERE %s = $1 AND %s = $2", t, strings.Join(sets, ", "), id, version)

	if o.headers != nil {
		outboxQ = fmt.Sprintf("INSERT INTO %s (topic, ordering_key, payload, trace_headers) VALUES ($1, $2, $3, $4)", identifier(o.outboxTable))
	} else {
		outboxQ = fmt.Sprintf("INSERT INTO %s (topic, ordering_key, payload) VALUES ($1, $2, $3)", identifier(o.outboxTable))
	}
	return selectQ, insertQ, updateQ, outboxQ
}

func identifier(name string) string {
	return pgx.Identifier(strings.Split(name, ".")).Sanitize()
}
