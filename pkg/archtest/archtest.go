// Package archtest checks that a Go core follows the eventkit architecture:
// bounded contexts of aggregates, cqrs handlers and an outbox. It parses
// source files without type-checking, so it runs in about the time it takes
// to read them; the compile-time assertions it requires let the compiler check
// the types.
//
//	func TestArchitecture(t *testing.T) {
//	    archtest.Verify(t, archtest.Config{Skip: []string{"pkg", "middleware"}})
//	}
package archtest

import (
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
)

// Rule names one architecture rule.
type Rule string

const (
	Layout       Rule = "layout"
	Layers       Rule = "layers"
	CrossContext Rule = "cross-context"
	NATS         Rule = "nats"
	Handler      Rule = "handler"
	Dispatch     Rule = "dispatch"
	Aggregate    Rule = "aggregate"
	Repository   Rule = "repository"
	Outbox       Rule = "outbox"
	Behaviour    Rule = "behaviour"
	Scenario     Rule = "scenario"
)

// Rules lists every rule, in the order failures are reported.
var Rules = []Rule{Layout, Layers, CrossContext, NATS, Handler, Dispatch, Aggregate, Repository, Outbox, Behaviour, Scenario}

var hints = map[Rule]string{
	Layout: "a context holds domain/ (aggregate, invariants, Repository interface), application/<use_case>/ " +
		"(one command or query each) and infrastructure/ (Postgres repository, adapters), " +
		"plus api.go, dto.go and bootstrap.go at its root; nothing else",
	Layers: "domain/ imports no driver, no HTTP and no other layer; application/ imports no driver, no HTTP " +
		"and never infrastructure/; api.go never touches SQL nor infrastructure/; move the code to the layer that owns it",
	CrossContext: "reach another context only through its application/<use_case> commands and queries " +
		"(cqrs.Execute, cqrs.Ask) or its integration events; never its domain/, infrastructure/ or root package",
	NATS: "never publish nor subscribe on NATS yourself: enqueue events through eventkit/pkg/outbox in the " +
		"transaction that saves the aggregate, and consume them with eventkit/pkg/consumer under " +
		"application/event-handlers/; only bootstrap.go and event handlers import nats",
	Handler: "each application/<use_case>/ proves its handler at compile time with " +
		"`var _ cqrs.TypedCommandHandler[Command, Result] = (*Handler)(nil)` " +
		"(or `cqrs.TypedQueryHandler[Query, Result]`); each event handler package with " +
		"`var _ consumer.EventHandler = (*Handler)(nil)`",
	Dispatch: "api.go binds the request, calls cqrs.Execute or cqrs.Ask and maps the result to a DTO; " +
		"it never calls a handler's Handle itself",
	Aggregate: "domain/ declares the aggregate as a struct embedding eventkit's ddd.BaseAggregateRoot and proves it with " +
		"`var _ ddd.AggregateRoot[uuid.UUID] = (*<Name>)(nil)`",
	Repository: "infrastructure/ implements the domain's Repository on eventkit's pkg/pgstate (a pgstate.Store over the " +
		"aggregate's table: version check and outbox in one transaction) and proves it with " +
		"`var _ domain.Repository = (*Repository)(nil)`",
	Outbox: "the aggregate's Uncommitted() events reach the outbox in the transaction that saves the state: " +
		"pgstate.Store does it; a repository not on pgstate enqueues them through eventkit/pkg/outbox",
	Behaviour: "the context is specified by Gherkin scenarios in a .feature file (application/<context>.feature) " +
		"run by godog from a <context>_feature_test.go, through the routes, cqrs, the handler, the aggregate " +
		"and an in-memory repository",
	Scenario: "each application handler (command, query or event) has at least one Gherkin scenario of its own, " +
		"tagged with its folder's name on the line above it (`@create_task`), run from the route or the event " +
		"down to an in-memory repository",
}

// Config describes the core to check. The zero value checks the current
// directory, which is where `go test` runs a test.
type Config struct {
	// Dir is the core's root, whose sub-folders are its bounded contexts.
	Dir string
	// Module is Dir's import path; read from the nearest go.mod when empty.
	Module string
	// Skip names the sub-folders of Dir that are not bounded contexts.
	// pkg, internal, cmd and folders holding no Go file are never contexts.
	Skip []string
	// ExtraFolders names folders every context may hold besides its layers.
	ExtraFolders []string
	// NoAggregate names the contexts that orchestrate others and own no table.
	NoAggregate []string
	// Legacy maps a context to the rules it still breaks. An entry that the
	// context no longer breaks fails, so the list only shrinks.
	Legacy map[string][]Rule
	// OutboxPackages are the import paths that count as the outbox.
	// Defaults to eventkit's pkg/outbox; the RepositoryPackages count too.
	OutboxPackages []string
	// RepositoryPackages are the import paths a repository must build on.
	// Defaults to eventkit's pkg/pgstate.
	RepositoryPackages []string
	// Only restricts the check to these contexts. The ARCHTEST_ONLY
	// environment variable, comma-separated, overrides it.
	Only []string
}

// Violation is one place where a context breaks a rule.
type Violation struct {
	Context string
	Rule    Rule
	Detail  string
}

func (v Violation) String() string {
	return fmt.Sprintf("%s [%s] %s", v.Context, v.Rule, v.Detail)
}

// Verify fails t once per context that breaks a rule outside its Legacy
// entry, and once per Legacy entry the context no longer breaks.
func Verify(t testing.TB, cfg Config) {
	t.Helper()
	if only := os.Getenv("ARCHTEST_ONLY"); only != "" {
		cfg.Only = strings.Split(only, ",")
	}
	failures, err := run(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range failures {
		t.Error(f)
	}
	if len(failures) > 0 {
		t.Log("Fix the code. Never add a context to Legacy, Skip or NoAggregate to make this test pass.")
	}
}

// Check returns every violation in the core, Legacy entries included.
func Check(cfg Config) ([]Violation, error) {
	c, err := load(cfg)
	if err != nil {
		return nil, err
	}
	return c.violations()
}

func run(cfg Config) ([]string, error) {
	c, err := load(cfg)
	if err != nil {
		return nil, err
	}
	found, err := c.violations()
	if err != nil {
		return nil, err
	}
	failures := judge(cfg, c.contexts, c.checked, found)
	for _, name := range c.missingSkips {
		failures = append(failures, fmt.Sprintf("Skip names %s, which is not a folder here: delete the entry", name))
	}
	return failures, nil
}

func judge(cfg Config, contexts, checked []string, found []Violation) []string {
	var failures []string
	for _, list := range []struct {
		field string
		names []string
	}{{"NoAggregate", cfg.NoAggregate}, {"Legacy", keys(cfg.Legacy)}} {
		for _, name := range list.names {
			if !slices.Contains(contexts, name) {
				failures = append(failures, fmt.Sprintf("%s names %s, which is not a context here: delete the entry", list.field, name))
			}
		}
	}
	for ctx, rules := range cfg.Legacy {
		for _, r := range rules {
			if _, ok := hints[r]; !ok {
				failures = append(failures, fmt.Sprintf("Legacy[%q] names an unknown rule %q", ctx, r))
			}
		}
	}

	byRule := map[string]map[Rule][]string{}
	for _, v := range found {
		if byRule[v.Context] == nil {
			byRule[v.Context] = map[Rule][]string{}
		}
		byRule[v.Context][v.Rule] = append(byRule[v.Context][v.Rule], v.Detail)
	}
	for _, ctx := range checked {
		for _, r := range Rules {
			details := byRule[ctx][r]
			legacy := slices.Contains(cfg.Legacy[ctx], r)
			switch {
			case legacy && len(details) == 0:
				failures = append(failures, fmt.Sprintf("%s follows %q now: delete it from Legacy[%q]", ctx, r, ctx))
			case !legacy && len(details) > 0:
				failures = append(failures, fmt.Sprintf("%s breaks %q:\n    - %s\n  fix: %s", ctx, r, strings.Join(details, "\n    - "), hints[r]))
			}
		}
	}
	return failures
}

func keys(m map[string][]Rule) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
