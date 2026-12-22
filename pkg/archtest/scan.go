package archtest

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const eventkit = "github.com/lalternativefabrique/eventkit/pkg/"

var (
	driverImports = []string{"github.com/jackc/pgx", "database/sql"}
	httpImports   = []string{"github.com/labstack/echo", "net/http"}
	natsCalls     = map[string]bool{
		"Publish": true, "PublishMsg": true, "PublishAsync": true, "PublishMsgAsync": true,
		"Subscribe": true, "SubscribeSync": true, "QueueSubscribe": true, "QueueSubscribeSync": true,
		"ChanSubscribe": true, "PullSubscribe": true, "Consume": true, "Fetch": true, "Messages": true,
		"CreateConsumer": true, "CreateOrUpdateConsumer": true, "AddConsumer": true,
	}
	majorVersion     = regexp.MustCompile(`^v[0-9]+$`)
	conventionalDirs = []string{"pkg", "internal", "cmd"}
	scenarioLine     = regexp.MustCompile(`(?m)^\s*Scenario( Outline)?:`)
)

type assertion struct{ pkg, name string }

type file struct {
	rel        string
	dir        string
	layer      string
	eventsSide bool
	imports    map[string]string
	paths      []string
	asserts    []assertion
	calls      []string
	embeds     []assertion
}

type core struct {
	cfg          Config
	dir          string
	module       string
	contexts     []string
	checked      []string
	missingSkips []string
}

func load(cfg Config) (*core, error) {
	dir := cfg.Dir
	if dir == "" {
		dir = "."
	}
	module := cfg.Module
	if module == "" {
		var err error
		if module, err = resolveModule(dir); err != nil {
			return nil, err
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	c := &core{cfg: cfg, dir: dir, module: module}
	for _, name := range cfg.Skip {
		if info, err := os.Stat(filepath.Join(dir, name)); err != nil || !info.IsDir() {
			c.missingSkips = append(c.missingSkips, name)
		}
	}
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || ignoredDir(name) || slices.Contains(conventionalDirs, name) || slices.Contains(cfg.Skip, name) || !holdsGo(filepath.Join(dir, name)) {
			continue
		}
		c.contexts = append(c.contexts, name)
		if len(cfg.Only) == 0 || slices.Contains(cfg.Only, name) {
			c.checked = append(c.checked, name)
		}
	}
	return c, nil
}

func (c *core) violations() ([]Violation, error) {
	var out []Violation
	for _, ctx := range c.checked {
		files, err := c.parse(ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, c.checkContext(ctx, files)...)
		out = append(out, checkBehaviour(ctx, filepath.Join(c.dir, ctx))...)
		out = append(out, checkScenarios(ctx, filepath.Join(c.dir, ctx), files)...)
	}
	return out, nil
}

func (c *core) parse(ctx string) ([]*file, error) {
	root := filepath.Join(c.dir, ctx)
	var files []*file
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != root && ignoredDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		f, err := parseFile(p, filepath.ToSlash(rel))
		if err != nil {
			return err
		}
		files = append(files, f)
		return nil
	})
	return files, err
}

func parseFile(p, rel string) (*file, error) {
	src, err := parser.ParseFile(token.NewFileSet(), p, nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("archtest: %w", err)
	}
	f := &file{rel: rel, dir: path.Dir(rel), imports: map[string]string{}}
	parts := strings.Split(rel, "/")
	switch {
	case len(parts) == 1 && rel == "bootstrap.go":
		f.layer = "bootstrap"
	case len(parts) == 1:
		f.layer = "api"
	default:
		f.layer = parts[0]
	}
	f.eventsSide = len(parts) > 2 && parts[0] == "application" && isEventHandlers(parts[1])
	for _, imp := range src.Imports {
		p, _ := strconv.Unquote(imp.Path.Value)
		f.paths = append(f.paths, p)
		name := defaultName(p)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		f.imports[name] = p
	}
	for _, decl := range src.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gen.Specs {
			switch s := spec.(type) {
			case *ast.ValueSpec:
				if gen.Tok == token.VAR && len(s.Names) == 1 && s.Names[0].Name == "_" && s.Type != nil {
					if a, ok := f.qualified(s.Type); ok {
						f.asserts = append(f.asserts, a)
					}
				}
			case *ast.TypeSpec:
				st, ok := s.Type.(*ast.StructType)
				if !ok {
					continue
				}
				for _, field := range st.Fields.List {
					if len(field.Names) > 0 {
						continue
					}
					t := field.Type
					if star, ok := t.(*ast.StarExpr); ok {
						t = star.X
					}
					if a, ok := f.qualified(t); ok {
						f.embeds = append(f.embeds, a)
					}
				}
			}
		}
	}
	ast.Inspect(src, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				f.calls = append(f.calls, sel.Sel.Name)
			}
		}
		return true
	})
	return f, nil
}

func (f *file) qualified(e ast.Expr) (assertion, bool) {
	switch t := e.(type) {
	case *ast.IndexExpr:
		e = t.X
	case *ast.IndexListExpr:
		e = t.X
	}
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return assertion{}, false
	}
	x, ok := sel.X.(*ast.Ident)
	if !ok {
		return assertion{}, false
	}
	p, ok := f.imports[x.Name]
	if !ok {
		return assertion{}, false
	}
	return assertion{pkg: p, name: sel.Sel.Name}, true
}

func (f *file) importsAny(prefixes ...string) []string {
	var hit []string
	for _, p := range f.paths {
		for _, prefix := range prefixes {
			if p == prefix || strings.HasPrefix(p, prefix+"/") {
				hit = append(hit, p)
				break
			}
		}
	}
	return hit
}

func (f *file) asserted(pkg string, names ...string) bool {
	for _, a := range f.asserts {
		if a.pkg == pkg && slices.Contains(names, a.name) {
			return true
		}
	}
	return false
}

func (c *core) checkContext(ctx string, files []*file) []Violation {
	var out []Violation
	add := func(r Rule, format string, args ...any) {
		out = append(out, Violation{Context: ctx, Rule: r, Detail: fmt.Sprintf(format, args...)})
	}
	own := c.module + "/" + ctx
	owns := !slices.Contains(c.cfg.NoAggregate, ctx)
	root := filepath.Join(c.dir, ctx)

	layers := []string{"application"}
	if owns {
		layers = []string{"domain", "application", "infrastructure"}
	}
	for _, l := range layers {
		if info, err := os.Stat(filepath.Join(root, l)); err != nil || !info.IsDir() {
			add(Layout, "no %s/ folder", l)
		}
	}
	allowed := append([]string{"domain", "application", "infrastructure"}, c.cfg.ExtraFolders...)
	if entries, err := os.ReadDir(root); err == nil {
		for _, e := range entries {
			if e.IsDir() && !ignoredDir(e.Name()) && !slices.Contains(allowed, e.Name()) {
				add(Layout, "unexpected folder %s/", e.Name())
			}
		}
	}

	forbidden := map[string][]string{
		"domain":         concat(driverImports, httpImports, []string{own + "/application", own + "/infrastructure"}),
		"application":    concat(driverImports, httpImports, []string{own + "/infrastructure"}),
		"api":            concat(driverImports, []string{own + "/infrastructure"}),
		"infrastructure": {"github.com/labstack/echo"},
	}
	for _, f := range files {
		for _, p := range f.importsAny(forbidden[f.layer]...) {
			add(Layers, "%s imports %s", f.rel, p)
		}
		for _, p := range f.paths {
			other, rest, ok := c.otherContext(ctx, p)
			if !ok {
				continue
			}
			if f.layer == "domain" || !strings.HasPrefix(rest, "application") {
				add(CrossContext, "%s imports %s, owned by %s", f.rel, p, other)
			}
		}
		natsImports := f.importsAny("github.com/nats-io")
		if len(natsImports) > 0 {
			if f.layer != "bootstrap" && !f.eventsSide {
				add(NATS, "%s imports %s", f.rel, natsImports[0])
			}
			for _, call := range f.calls {
				if natsCalls[call] {
					add(NATS, "%s calls %s", f.rel, call)
				}
			}
		}
	}

	checkHandlers(files, add)

	var api []*file
	for _, f := range files {
		if f.layer == "api" {
			api = append(api, f)
		}
	}
	httpEntry := false
	for _, f := range api {
		httpEntry = httpEntry || len(f.importsAny(httpImports...)) > 0
	}
	if httpEntry {
		dispatches := false
		for _, f := range api {
			dispatches = dispatches || len(f.importsAny(eventkit+"cqrs")) > 0
			if slices.Contains(f.calls, "Handle") {
				add(Dispatch, "%s calls Handle directly", f.rel)
			}
		}
		if !dispatches {
			add(Dispatch, "no file at the context root imports eventkit/pkg/cqrs")
		}
	}

	if !owns {
		return out
	}
	aggregate, embeds, repo, store, outbox := false, false, false, false, false
	repoPkgs := c.cfg.RepositoryPackages
	if len(repoPkgs) == 0 {
		repoPkgs = []string{eventkit + "pgstate"}
	}
	outboxPkgs := c.cfg.OutboxPackages
	if len(outboxPkgs) == 0 {
		outboxPkgs = []string{eventkit + "outbox"}
	}
	outboxPkgs = append(slices.Clone(outboxPkgs), repoPkgs...)
	for _, f := range files {
		switch f.layer {
		case "domain":
			aggregate = aggregate || f.asserted(eventkit+"ddd", "AggregateRoot")
			for _, e := range f.embeds {
				embeds = embeds || (e.pkg == eventkit+"ddd" && e.name == "BaseAggregateRoot")
			}
		case "infrastructure":
			for _, a := range f.asserts {
				repo = repo || a.pkg == own+"/domain"
			}
			store = store || len(f.importsAny(repoPkgs...)) > 0
			outbox = outbox || len(f.importsAny(outboxPkgs...)) > 0
		}
	}
	if !embeds {
		add(Aggregate, "no struct in domain/ embeds ddd.BaseAggregateRoot")
	}
	if !aggregate {
		add(Aggregate, "no `var _ ddd.AggregateRoot[...] = (*X)(nil)` in domain/")
	}
	if !repo {
		add(Repository, "no `var _ domain.<Interface> = (*X)(nil)` in infrastructure/")
	}
	if !store {
		add(Repository, "no file in infrastructure/ imports %s", strings.Join(repoPkgs, " or "))
	}
	if !outbox {
		add(Outbox, "no file in infrastructure/ imports %s", strings.Join(outboxPkgs, " or "))
	}
	return out
}

func checkHandlers(files []*file, add func(Rule, string, ...any)) {
	byDir := map[string][]*file{}
	for _, f := range files {
		if f.layer == "application" {
			byDir[f.dir] = append(byDir[f.dir], f)
		}
	}
	for _, f := range byDir["application"] {
		add(Handler, "%s sits outside a use case folder", f.rel)
	}
	useCases := 0
	dirs := make([]string, 0, len(byDir))
	for d := range byDir {
		dirs = append(dirs, d)
	}
	slices.Sort(dirs)
	for _, d := range dirs {
		parts := strings.Split(d, "/")
		if len(parts) < 2 {
			continue
		}
		events := isEventHandlers(parts[1])
		if !events && len(parts) > 2 {
			continue
		}
		if !events {
			useCases++
		}
		proven := false
		for _, f := range byDir[d] {
			if events {
				proven = proven || f.asserted(eventkit+"consumer", "EventHandler")
			} else {
				proven = proven || f.asserted(eventkit+"cqrs", "TypedCommandHandler", "TypedQueryHandler")
			}
		}
		switch {
		case !proven && events:
			add(Handler, "%s/ has no `var _ consumer.EventHandler = (*X)(nil)`", d)
		case !proven:
			add(Handler, "%s/ has no `var _ cqrs.TypedCommandHandler[...]` nor `cqrs.TypedQueryHandler[...]`", d)
		}
	}
	if useCases == 0 {
		add(Handler, "application/ has no use case folder")
	}
}

func (c *core) otherContext(ctx, p string) (other, rest string, ok bool) {
	tail, found := strings.CutPrefix(p, c.module+"/")
	if !found {
		return "", "", false
	}
	other, rest, _ = strings.Cut(tail, "/")
	if other == ctx || !slices.Contains(c.contexts, other) {
		return "", "", false
	}
	return other, rest, true
}

// handlerNames maps each application handler's name to where it lives: its
// folder's name, or its file's when event handlers share one folder.
func handlerNames(files []*file) map[string]string {
	out := map[string]string{}
	for _, f := range files {
		parts := strings.Split(f.dir, "/")
		if f.layer != "application" || len(parts) < 2 {
			continue
		}
		switch events := isEventHandlers(parts[1]); {
		case events && len(parts) == 2:
			if f.asserted(eventkit+"consumer", "EventHandler") {
				out[strings.TrimSuffix(path.Base(f.rel), ".go")] = f.rel
			}
		case events && len(parts) == 3, !events && len(parts) == 2:
			out[path.Base(f.dir)] = f.dir + "/"
		}
	}
	return out
}

func checkScenarios(ctx, root string, files []*file) []Violation {
	tags := map[string]bool{}
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if p != root && ignoredDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(p, ".feature") {
			if data, err := os.ReadFile(p); err == nil {
				scenarioTags(string(data), tags)
			}
		}
		return nil
	})
	var out []Violation
	handlers := handlerNames(files)
	for _, name := range slices.Sorted(maps.Keys(handlers)) {
		if !tags[name] {
			out = append(out, Violation{Context: ctx, Rule: Scenario, Detail: fmt.Sprintf("no scenario is tagged @%s for %s", name, handlers[name])})
		}
	}
	return out
}

// scenarioTags collects the tags written on scenarios. A tag on the feature
// covers every handler at once, so it proves none of them.
func scenarioTags(feature string, into map[string]bool) {
	var pending []string
	docString := ""
	for _, line := range strings.Split(feature, "\n") {
		line = strings.TrimSpace(line)
		if docString != "" {
			if strings.HasPrefix(line, docString) {
				docString = ""
			}
			continue
		}
		switch {
		case strings.HasPrefix(line, `"""`), strings.HasPrefix(line, "```"):
			docString = line[:3]
			pending = nil
		case line == "", strings.HasPrefix(line, "#"):
		case strings.HasPrefix(line, "@"):
			for _, field := range strings.Fields(line) {
				if strings.HasPrefix(field, "#") {
					break
				}
				pending = append(pending, strings.TrimPrefix(field, "@"))
			}
		case scenarioLine.MatchString(line):
			for _, tag := range pending {
				into[tag] = true
			}
			pending = nil
		default:
			pending = nil
		}
	}
}

func isEventHandlers(name string) bool {
	return name == "event-handlers" || name == "event_handlers" || name == "eventhandlers"
}

func ignoredDir(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" || name == "vendor" || name == "node_modules"
}

func holdsGo(dir string) bool {
	found := errors.New("found")
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() && p != dir && ignoredDir(d.Name()) {
			return filepath.SkipDir
		}
		if !d.IsDir() && strings.HasSuffix(p, ".go") && !strings.HasSuffix(p, "_test.go") {
			return found
		}
		return nil
	})
	return err == found
}

func defaultName(p string) string {
	parts := strings.Split(p, "/")
	name := parts[len(parts)-1]
	if majorVersion.MatchString(name) && len(parts) > 1 {
		name = parts[len(parts)-2]
	}
	name = strings.TrimSuffix(name, ".go")
	return strings.TrimPrefix(name, "go-")
}

func resolveModule(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	for d := abs; ; d = filepath.Dir(d) {
		data, err := os.ReadFile(filepath.Join(d, "go.mod"))
		if err == nil {
			mod := modulePath(data)
			if mod == "" {
				return "", fmt.Errorf("archtest: no module line in %s", filepath.Join(d, "go.mod"))
			}
			rel, _ := filepath.Rel(d, abs)
			if rel == "." {
				return mod, nil
			}
			return mod + "/" + filepath.ToSlash(rel), nil
		}
		if filepath.Dir(d) == d {
			return "", fmt.Errorf("archtest: no go.mod above %s", abs)
		}
	}
}

func modulePath(data []byte) string {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "module" {
			return strings.Trim(fields[1], `"`)
		}
	}
	return ""
}

func concat(lists ...[]string) []string {
	var out []string
	for _, l := range lists {
		out = append(out, l...)
	}
	return out
}

func checkBehaviour(ctx, root string) []Violation {
	scenarios, runner := false, false
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if p != root && ignoredDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		switch {
		case strings.HasSuffix(p, ".feature") && !scenarios:
			data, err := os.ReadFile(p)
			scenarios = err == nil && scenarioLine.Match(data)
		case strings.HasSuffix(p, "_test.go") && !runner:
			f, err := parser.ParseFile(token.NewFileSet(), p, nil, parser.ImportsOnly)
			if err != nil {
				return nil
			}
			for _, imp := range f.Imports {
				path, _ := strconv.Unquote(imp.Path.Value)
				runner = runner || path == "github.com/cucumber/godog" || strings.HasPrefix(path, "github.com/cucumber/godog/")
			}
		}
		return nil
	})
	var out []Violation
	if !scenarios {
		out = append(out, Violation{Context: ctx, Rule: Behaviour, Detail: "no .feature file holds a Scenario"})
	}
	if !runner {
		out = append(out, Violation{Context: ctx, Rule: Behaviour, Detail: "no _test.go imports github.com/cucumber/godog"})
	}
	return out
}
