package pgstate

import (
	"github.com/lalternativefabrique/eventkit/pkg/ddd"
)

type taskCreated struct{ Title string }

func (taskCreated) EventKind() string { return "task.created" }

type taskDone struct{}

func (taskDone) EventKind() string { return "task.done" }

type task struct {
	ddd.BaseAggregateRoot[string]
	title string
	done  bool
}

func newTask(id, title string) *task {
	t := &task{}
	t.Init(id, "task", nil)
	_ = ddd.Raise(t, &t.BaseAggregateRoot, taskCreated{Title: title}, t.Apply)
	return t
}

func (t *task) finish() error {
	return ddd.Raise(t, &t.BaseAggregateRoot, taskDone{}, t.Apply)
}

func (t *task) Apply(env ddd.EventEnvelope[string]) error {
	switch p := env.Payload.(type) {
	case taskCreated:
		t.title = p.Title
	case taskDone:
		t.done = true
	}
	return nil
}

var taskMapping = Mapping[string, *task]{
	Table:   "tasks",
	Columns: []string{"title", "done"},
	Values:  func(t *task) []any { return []any{t.title, t.done} },
	Scan: func(id string, scan func(dest ...any) error) (*task, error) {
		t := &task{}
		t.Init(id, "task", nil)
		return t, scan(&t.title, &t.done)
	},
}
