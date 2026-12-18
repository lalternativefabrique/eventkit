//go:build integration

package pgstate

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/lalternativefabrique/eventkit/pkg/ddd"
)

const typesSchema = `
DROP TABLE IF EXISTS profiles;
DROP TYPE IF EXISTS mood;
CREATE TYPE mood AS ENUM ('happy', 'sad');
CREATE TABLE profiles (
    id         UUID PRIMARY KEY,
    name       TEXT NOT NULL,
    bio        TEXT,
    tags       TEXT[] NOT NULL,
    settings   JSONB NOT NULL,
    extra      JSONB,
    raw        JSONB NOT NULL,
    score      NUMERIC(12,4) NOT NULL,
    amount     BIGINT NOT NULL,
    ratio      DOUBLE PRECISION NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    deleted_at TIMESTAMPTZ,
    day        DATE NOT NULL,
    avatar     BYTEA,
    mood       mood NOT NULL,
    owner      UUID NOT NULL,
    parent     UUID,
    active     BOOLEAN NOT NULL,
    version    INTEGER NOT NULL
);`

type settings struct {
	Theme string   `json:"theme"`
	Langs []string `json:"langs"`
}

type profileState struct {
	Name      string
	Bio       *string
	Tags      []string
	Settings  settings
	Extra     map[string]any
	Raw       json.RawMessage
	Score     float64
	Amount    int64
	Ratio     float64
	CreatedAt time.Time
	DeletedAt *time.Time
	Day       time.Time
	Avatar    []byte
	Mood      string
	Owner     uuid.UUID
	Parent    *uuid.UUID
	Active    bool
}

type profileChanged struct{ State profileState }

func (profileChanged) EventKind() string { return "profile.changed" }

type profile struct {
	ddd.BaseAggregateRoot[uuid.UUID]
	s profileState
}

func (p *profile) Apply(env ddd.EventEnvelope[uuid.UUID]) error {
	p.s = env.Payload.(profileChanged).State
	return nil
}

func (p *profile) change(s profileState) error {
	return ddd.Raise(p, &p.BaseAggregateRoot, profileChanged{State: s}, p.Apply)
}

var profileMapping = Mapping[uuid.UUID, *profile]{
	Table: "profiles",
	Columns: []string{"name", "bio", "tags", "settings", "extra", "raw", "score", "amount", "ratio",
		"created_at", "deleted_at", "day", "avatar", "mood", "owner", "parent", "active"},
	Values: func(p *profile) []any {
		s := p.s
		return []any{s.Name, s.Bio, s.Tags, s.Settings, s.Extra, s.Raw, s.Score, s.Amount, s.Ratio,
			s.CreatedAt, s.DeletedAt, s.Day, s.Avatar, s.Mood, s.Owner, s.Parent, s.Active}
	},
	Scan: func(id uuid.UUID, scan func(dest ...any) error) (*profile, error) {
		p := &profile{}
		p.Init(id, "profile", nil)
		s := &p.s
		return p, scan(&s.Name, &s.Bio, &s.Tags, &s.Settings, &s.Extra, &s.Raw, &s.Score, &s.Amount, &s.Ratio,
			&s.CreatedAt, &s.DeletedAt, &s.Day, &s.Avatar, &s.Mood, &s.Owner, &s.Parent, &s.Active)
	},
}

func TestEveryCommonTypeRoundTrips(t *testing.T) {
	_, pool := store(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, typesSchema); err != nil {
		t.Fatal(err)
	}
	s, err := New[uuid.UUID, *profile](pool, profileMapping)
	if err != nil {
		t.Fatal(err)
	}

	bio, parent := "hello", uuid.New()
	deleted := time.Date(2026, 12, 18, 9, 30, 0, 123000, time.UTC)
	full := profileState{
		Name: "Ada", Bio: &bio, Tags: []string{"go", "sql", "é ü"},
		Settings: settings{Theme: "dark", Langs: []string{"fr", "en"}},
		Extra:    map[string]any{"n": float64(3), "nested": map[string]any{"ok": true}, "list": []any{"a", float64(1)}},
		Raw:      json.RawMessage(`{"a": [1, 2, {"b": null}]}`),
		Score:    1234.5678, Amount: 9007199254740993, Ratio: 0.1,
		CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC), DeletedAt: &deleted,
		Day: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC), Avatar: []byte{0, 1, 2, 255},
		Mood: "happy", Owner: uuid.New(), Parent: &parent, Active: true,
	}
	empty := profileState{
		Name: "", Tags: []string{}, Raw: json.RawMessage(`[]`),
		CreatedAt: full.CreatedAt, Day: full.Day, Mood: "sad", Owner: full.Owner,
	}

	id := uuid.New()
	p := &profile{}
	p.Init(id, "profile", nil)
	for i, want := range []profileState{full, empty, full} {
		if err := p.change(want); err != nil {
			t.Fatal(err)
		}
		if err := s.Save(ctx, p); err != nil {
			t.Fatalf("save %d: %v", i, err)
		}
		got, err := s.Load(ctx, id)
		if err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
		if got.Version() != i+1 {
			t.Fatalf("version = %d, want %d", got.Version(), i+1)
		}
		var gotRaw, wantRaw any
		_ = json.Unmarshal(got.s.Raw, &gotRaw)
		_ = json.Unmarshal(want.Raw, &wantRaw)
		if !reflect.DeepEqual(gotRaw, wantRaw) {
			t.Errorf("round %d: raw json %s, want %s", i, got.s.Raw, want.Raw)
		}
		got.s.Raw, want.Raw = nil, nil
		if !got.s.CreatedAt.Equal(want.CreatedAt) {
			t.Errorf("round %d: created_at %v, want %v", i, got.s.CreatedAt, want.CreatedAt)
		}
		got.s.CreatedAt = want.CreatedAt
		if (got.s.DeletedAt == nil) != (want.DeletedAt == nil) || (got.s.DeletedAt != nil && !got.s.DeletedAt.Equal(*want.DeletedAt)) {
			t.Errorf("round %d: deleted_at %v, want %v", i, got.s.DeletedAt, want.DeletedAt)
		}
		got.s.DeletedAt = want.DeletedAt
		if !reflect.DeepEqual(got.s, want) {
			t.Errorf("round %d:\n got %+v\nwant %+v", i, got.s, want)
		}
		p = got
	}
}

func TestANilSliceIsSQLNull(t *testing.T) {
	_, pool := store(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, typesSchema); err != nil {
		t.Fatal(err)
	}
	s, _ := New[uuid.UUID, *profile](pool, profileMapping)
	p := &profile{}
	p.Init(uuid.New(), "profile", nil)
	_ = p.change(profileState{Raw: json.RawMessage(`{}`), Mood: "sad", Day: time.Now(), CreatedAt: time.Now()})
	if err := s.Save(ctx, p); err == nil {
		t.Fatal("a nil []string saved into TEXT[] NOT NULL: pgx should send NULL")
	}
}
