package archtest

import (
	"slices"
	"strings"
	"testing"
)

var fixture = Config{Dir: "testdata/core", Skip: []string{"tooling"}, NoAggregate: []string{"relay"}}

func rulesBroken(t *testing.T, cfg Config) map[string][]Rule {
	t.Helper()
	found, err := Check(cfg)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]Rule{}
	for _, v := range found {
		if !slices.Contains(out[v.Context], v.Rule) {
			out[v.Context] = append(out[v.Context], v.Rule)
		}
	}
	return out
}

func TestAContextBuiltOnEventkitPasses(t *testing.T) {
	broken := rulesBroken(t, fixture)
	if len(broken["good"]) > 0 {
		found, _ := Check(fixture)
		t.Fatalf("good breaks %v: %v", broken["good"], found)
	}
}

func TestEveryRuleCatchesItsShortcut(t *testing.T) {
	broken := rulesBroken(t, fixture)
	for _, r := range Rules {
		if !slices.Contains(broken["bad"], r) {
			t.Errorf("bad should break %q", r)
		}
	}
}

func TestAnOrchestratorNeedsNoAggregateNorOutbox(t *testing.T) {
	if broken := rulesBroken(t, fixture)["relay"]; len(broken) > 0 {
		t.Fatalf("relay breaks %v", broken)
	}
}

func TestFoldersWithoutGoAndSkippedOnesAreNotContexts(t *testing.T) {
	c, err := load(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"bad", "good", "handrolled", "relay"}; !slices.Equal(c.contexts, want) {
		t.Fatalf("contexts = %v, want %v", c.contexts, want)
	}
}

func TestTheModuleComesFromGoMod(t *testing.T) {
	got, err := resolveModule("testdata/core/good")
	if err != nil {
		t.Fatal(err)
	}
	if got != "example.com/core/good" {
		t.Fatalf("module = %s", got)
	}
}

func TestLegacyOnlyShrinks(t *testing.T) {
	cfg := fixture
	cfg.Legacy = map[string][]Rule{"bad": Rules, "handrolled": {Repository}}
	failures, err := run(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(failures) > 0 {
		t.Fatalf("a context listed for every rule it breaks should pass: %v", failures)
	}

	cfg.Legacy = map[string][]Rule{"bad": Rules, "handrolled": {Repository}, "good": {Outbox}}
	failures, _ = run(cfg)
	if len(failures) != 1 || !strings.Contains(failures[0], `delete it from Legacy["good"]`) {
		t.Fatalf("a legacy entry the context no longer breaks should fail: %v", failures)
	}
}

func TestStaleConfigEntriesFail(t *testing.T) {
	cfg := fixture
	cfg.Only = []string{"good"}
	cfg.Legacy = map[string][]Rule{"gone": {Layout}, "good": {"made-up"}}
	cfg.NoAggregate = append(cfg.NoAggregate, "vanished")
	cfg.Skip = append(cfg.Skip, "nowhere")
	failures, _ := run(cfg)
	for _, want := range []string{"names gone", "unknown rule", "names vanished", "Skip names nowhere"} {
		if !slices.ContainsFunc(failures, func(f string) bool { return strings.Contains(f, want) }) {
			t.Errorf("no failure mentions %q: %v", want, failures)
		}
	}
}

func TestOnlyChecksTheNamedContexts(t *testing.T) {
	cfg := fixture
	cfg.Only = []string{"good"}
	failures, err := run(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(failures) > 0 {
		t.Fatalf("bad was checked although Only names good: %v", failures)
	}
}

func TestAFailureTellsHowToFix(t *testing.T) {
	cfg := fixture
	cfg.Only = []string{"bad"}
	failures, _ := run(cfg)
	if !slices.ContainsFunc(failures, func(f string) bool {
		return strings.Contains(f, "var _ cqrs.TypedCommandHandler[Command, Result] = (*Handler)(nil)")
	}) {
		t.Fatalf("no failure gives the assertion to write: %v", failures)
	}
}

func TestAHandWrittenRepositoryBreaksOnlyTheRepositoryRule(t *testing.T) {
	broken := rulesBroken(t, fixture)["handrolled"]
	if !slices.Equal(broken, []Rule{Repository}) {
		found, _ := Check(Config{Dir: fixture.Dir, Skip: fixture.Skip, NoAggregate: fixture.NoAggregate, Only: []string{"handrolled"}})
		t.Fatalf("handrolled breaks %v, want only repository: %v", broken, found)
	}
}
