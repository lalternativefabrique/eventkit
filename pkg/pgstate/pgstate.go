// Package pgstate stores an eventkit aggregate as one Postgres row, its state
// plus a version column, and writes the events the aggregate raised to the
// outbox table in the same transaction. The row is the truth; the events only
// announce the change to other contexts, through the relay of pkg/outbox/pgx.
//
// Every change to the aggregate goes through ddd.Raise: the Store derives the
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

// Mapping says how an aggregate maps to its table. The key and version
// columns are the Store's own and appear in none of the lists.
type Mapping[ID comparable, A Aggregate[ID]] struct {
	Table string
	// Columns are written when the row is created and on every change.
	Columns []string
	// Immutable names the Columns written only when the row is created.
	Immutable []string
	// ReadOnly columns are filled by the database (defaults, triggers) and
	// only read back.
	ReadOnly []string
	// Values returns the aggregate's state in Columns order.
	Values func(a A) []any
	// Scan rebuilds an aggregate without raising anything: it calls scan
	// exactly once with one destination per column, Columns then ReadOnly.
	Scan func(id ID, scan func(dest ...any) error) (A, error)
	// SaveRows, when set, writes the rows the aggregate owns beyond its own,
	// inside the transaction, once the version check passed.
	SaveRows func(ctx context.Context, tx pgx.Tx, a A) error
	// DeleteRows, when set, removes those rows inside the transaction,
	// before the aggregate's own row.
	DeleteRows func(ctx context.Context, tx pgx.Tx, a A) error
}

type options struct {
	keyColumns    []string
	keyValues     func(id any) []any
	versionColumn string
	outboxTable   string
	topic         func(eventType string) string
	headers       func(ctx context.Context) map[string]string
}

type Option func(*options)

// WithIDColumn names the primary key column. Default: id.
func WithIDColumn(name string) Option {
	return func(o *options) { o.keyColumns = []string{name} }
}

// WithKey maps the aggregate's ID onto a composite primary key: values
// returns one value per column, in columns order.
func WithKey[ID comparable](columns []string, values func(id ID) []any) Option {
	return func(o *options) {
		o.keyColumns = columns
		o.keyValues = func(id any) []any { return values(id.(ID)) }
	}
}

// WithVersionColumn names the version column. Default: version.
func WithVersionColumn(name string) Option { return func(o *options) { o.versionColumn = name } }

// WithOutboxTable names the outbox table. Default: outbox_events, the table of pkg/outbox/pgx.
func WithOutboxTable(name string) Option { return func(o *options) { o.outboxTable = name } }

// WithTopic maps an event type to its subject. Default: integration.<event type>.
func WithTopic(f func(eventType string) string) Option { return func(o *options) { o.topic = f } }

// WithHeaders stores headers with each event in a trace_headers column,
// typically the trace context of ctx. Without it the column is not written.
func WithHeaders(f func(ctx context.Context) map[string]string) Option {
	return func(o *options) { o.headers = f }
}

// Store loads, saves and deletes one aggregate type.
type Store[ID comparable, A Aggregate[ID]] struct {
	db      DB
	m       Mapping[ID, A]
	o       options
	mutable []int
	q       queries
}

func New[ID comparable, A Aggregate[ID]](db DB, m Mapping[ID, A], opts ...Option) (*Store[ID, A], error) {
	o := options{
		keyColumns:    []string{"id"},
		keyValues:     func(id any) []any { return []any{id} },
		versionColumn: "version",
		outboxTable:   "outbox_events",
		topic:         func(t string) string { return "integration." + t },
	}
	for _, opt := range opts {
		opt(&o)
	}
	if db == nil {
		return nil, errors.New("pgstate: no database")
	}
	if err := validate(m.Table, m.Columns, m.Immutable, m.ReadOnly, o); err != nil {
		return nil, err
	}
	if m.Values == nil || m.Scan == nil {
		return nil, errors.New("pgstate: a mapping needs Values and Scan")
	}
	s := &Store[ID, A]{db: db, m: m, o: o}
	for i, c := range m.Columns {
		if !slices.Contains(m.Immutable, c) {
			s.mutable = append(s.mutable, i)
		}
	}
	s.q = buildQueries(m.Table, m.Columns, m.Immutable, m.ReadOnly, o)
	return s, nil
}

func validate(table string, columns, immutable, readOnly []string, o options) error {
	if table == "" || len(columns) == 0 {
		return errors.New("pgstate: a mapping needs a Table and Columns")
	}
	if len(o.keyColumns) == 0 || o.keyValues == nil {
		return errors.New("pgstate: a key needs columns and values")
	}
	own := append([]string{o.versionColumn}, o.keyColumns...)
	for _, c := range append(slices.Clone(columns), readOnly...) {
		if slices.Contains(own, c) {
			return fmt.Errorf("pgstate: %q is the store's own column: leave it out of Columns and ReadOnly", c)
		}
	}
	for _, c := range immutable {
		if !slices.Contains(columns, c) {
			return fmt.Errorf("pgstate: Immutable names %q, which is not in Columns", c)
		}
	}
	for _, c := range readOnly {
		if slices.Contains(columns, c) {
			return fmt.Errorf("pgstate: %q is both written (Columns) and ReadOnly", c)
		}
	}
	return nil
}

func (s *Store[ID, A]) key(id ID) ([]any, error) {
	k := s.o.keyValues(id)
	if len(k) != len(s.o.keyColumns) {
		return nil, fmt.Errorf("pgstate: %s key gave %d values for %d columns", s.m.Table, len(k), len(s.o.keyColumns))
	}
	return k, nil
}

// Load reads the aggregate's row. A missing row is ErrNotFound.
func (s *Store[ID, A]) Load(ctx context.Context, id ID) (A, error) {
	var zero A
	key, err := s.key(id)
	if err != nil {
		return zero, err
	}
	var version int
	row := s.db.QueryRow(ctx, s.q.load, key...)
	a, err := s.m.Scan(id, func(dest ...any) error {
		return row.Scan(append(dest, &version)...)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return zero, fmt.Errorf("%s %v: %w", s.m.Table, id, ErrNotFound)
	}
	if err != nil {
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
	return s.inTx(ctx, a, s.SaveTx)
}

// Delete removes the aggregate's row and writes the events it raised, such
// as its erasure, in one transaction. A row changed since it was loaded is
// ErrConflict.
func (s *Store[ID, A]) Delete(ctx context.Context, a A) error {
	return s.inTx(ctx, a, s.DeleteTx)
}

func (s *Store[ID, A]) inTx(ctx context.Context, a A, write func(context.Context, pgx.Tx, A) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := write(ctx, tx, a); err != nil {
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
	key, err := s.key(a.ID())
	if err != nil {
		return err
	}
	values := s.m.Values(a)
	if len(values) != len(s.m.Columns) {
		return fmt.Errorf("pgstate: %s Values returned %d values for %d columns", s.m.Table, len(values), len(s.m.Columns))
	}
	loaded := a.Version() - len(events)
	if loaded == 0 {
		args := append(append(key, values...), a.Version())
		if _, err := tx.Exec(ctx, s.q.insert, args...); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return fmt.Errorf("%s %v already exists: %w", s.m.Table, a.ID(), ErrConflict)
			}
			return err
		}
	} else {
		args := append(key, loaded)
		for _, i := range s.mutable {
			args = append(args, values[i])
		}
		tag, err := tx.Exec(ctx, s.q.update, append(args, a.Version())...)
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
	return s.writeEvents(ctx, tx, events)
}

// DeleteTx removes the aggregate and writes its events in the caller's
// transaction. The caller commits, then calls a.MarkCommitted().
func (s *Store[ID, A]) DeleteTx(ctx context.Context, tx pgx.Tx, a A) error {
	events := a.Uncommitted()
	loaded := a.Version() - len(events)
	if loaded == 0 {
		return fmt.Errorf("%s %v was never saved: %w", s.m.Table, a.ID(), ErrNotFound)
	}
	key, err := s.key(a.ID())
	if err != nil {
		return err
	}
	if s.m.DeleteRows != nil {
		if err := s.m.DeleteRows(ctx, tx, a); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, s.q.delete, append(key, loaded)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s %v changed or vanished since version %d: %w", s.m.Table, a.ID(), loaded, ErrConflict)
	}
	return s.writeEvents(ctx, tx, events)
}

func (s *Store[ID, A]) writeEvents(ctx context.Context, tx pgx.Tx, events []ddd.EventEnvelope[ID]) error {
	var headers any
	if s.o.headers != nil {
		if h := s.o.headers(ctx); len(h) > 0 {
			headers = h
		}
	}
	for _, env := range events {
		payload, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("pgstate: encode %s: %w", env.EventType, err)
		}
		args := []any{s.o.topic(env.EventType), env.EventID, payload}
		if s.o.headers != nil {
			args = append(args, headers)
		}
		if _, err := tx.Exec(ctx, s.q.outbox, args...); err != nil {
			return err
		}
	}
	return nil
}

type queries struct {
	load, insert, update, delete, outbox string
}

func buildQueries(table string, columns, immutable, readOnly []string, o options) queries {
	t, version := identifier(table), identifier(o.versionColumn)
	n := len(o.keyColumns)

	keys := make([]string, n)
	where := make([]string, n)
	for i, k := range o.keyColumns {
		keys[i] = identifier(k)
		where[i] = fmt.Sprintf("%s = $%d", keys[i], i+1)
	}
	byKey := strings.Join(where, " AND ")
	byKeyAndVersion := fmt.Sprintf("%s AND %s = $%d", byKey, version, n+1)

	read := identifiers(append(slices.Clone(columns), readOnly...))
	written := identifiers(columns)

	var q queries
	q.load = fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s", strings.Join(read, ", "), version, t, byKey)

	inserted := append(append(slices.Clone(keys), written...), version)
	q.insert = fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", t, strings.Join(inserted, ", "), placeholders(1, len(inserted)))

	var sets []string
	for _, c := range columns {
		if !slices.Contains(immutable, c) {
			sets = append(sets, fmt.Sprintf("%s = $%d", identifier(c), n+2+len(sets)))
		}
	}
	sets = append(sets, fmt.Sprintf("%s = $%d", version, n+2+len(sets)))
	q.update = fmt.Sprintf("UPDATE %s SET %s WHERE %s", t, strings.Join(sets, ", "), byKeyAndVersion)

	q.delete = fmt.Sprintf("DELETE FROM %s WHERE %s", t, byKeyAndVersion)

	if o.headers != nil {
		q.outbox = fmt.Sprintf("INSERT INTO %s (topic, ordering_key, payload, trace_headers) VALUES ($1, $2, $3, $4)", identifier(o.outboxTable))
	} else {
		q.outbox = fmt.Sprintf("INSERT INTO %s (topic, ordering_key, payload) VALUES ($1, $2, $3)", identifier(o.outboxTable))
	}
	return q
}

func placeholders(from, count int) string {
	p := make([]string, count)
	for i := range p {
		p[i] = fmt.Sprintf("$%d", from+i)
	}
	return strings.Join(p, ", ")
}

func identifiers(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = identifier(n)
	}
	return out
}

func identifier(name string) string {
	return pgx.Identifier(strings.Split(name, ".")).Sanitize()
}
