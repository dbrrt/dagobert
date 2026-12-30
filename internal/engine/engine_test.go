package engine

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbrrt/dagobert/internal/workflow"
)

type fakeExecutor func(context.Context, Request) (string, error)

func (fakeExecutor) Validate(with map[string]any) error {
	if with["invalid"] == true {
		return errors.New("invalid config")
	}
	return nil
}

func (f fakeExecutor) Execute(ctx context.Context, r Request) (string, error) { return f(ctx, r) }

func newEngine(concurrency int, f fakeExecutor) *Engine {
	return &Engine{
		Executors:   map[string]Executor{"fake": f},
		Concurrency: concurrency,
		Logger:      slog.New(slog.DiscardHandler),
	}
}

func node(id string, deps ...string) workflow.Node {
	return workflow.Node{ID: id, Type: "fake", DependsOn: deps}
}

func statuses(results []Result) map[string]Status {
	m := make(map[string]Status)
	for _, r := range results {
		m[r.NodeID] = r.Status
	}
	return m
}

func TestRunPassesOutputsDownstream(t *testing.T) {
	eng := newEngine(2, func(_ context.Context, r Request) (string, error) {
		if r.NodeID == "d" {
			return r.Inputs["b"] + "+" + r.Inputs["c"], nil
		}
		return r.NodeID, nil
	})
	results, err := eng.Run(context.Background(), &workflow.Workflow{Name: "diamond", Nodes: []workflow.Node{
		node("a"), node("b", "a"), node("c", "a"), node("d", "b", "c"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got := results[3].Output; got != "b+c" {
		t.Fatalf("d output = %q, want b+c", got)
	}
}

func TestRunFailureSkipsOnlyDownstream(t *testing.T) {
	eng := newEngine(2, func(_ context.Context, r Request) (string, error) {
		if r.NodeID == "bad" {
			return "", errors.New("boom")
		}
		return "", nil
	})
	results, err := eng.Run(context.Background(), &workflow.Workflow{Name: "x", Nodes: []workflow.Node{
		node("bad"), node("child", "bad"), node("grandchild", "child"), node("other"), node("other-child", "other"),
	}})
	if err == nil {
		t.Fatal("expected an error")
	}
	got := statuses(results)
	want := map[string]Status{"bad": Failed, "child": Skipped, "grandchild": Skipped, "other": Succeeded, "other-child": Succeeded}
	for id, status := range want {
		if got[id] != status {
			t.Errorf("%s = %s, want %s", id, got[id], status)
		}
	}
}

func TestRunRespectsConcurrencyLimit(t *testing.T) {
	var active, peak atomic.Int32
	eng := newEngine(2, func(context.Context, Request) (string, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		time.Sleep(10 * time.Millisecond)
		return "", nil
	})
	_, err := eng.Run(context.Background(), &workflow.Workflow{Name: "x", Nodes: []workflow.Node{
		node("a"), node("b"), node("c"), node("d"), node("e"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got := peak.Load(); got != 2 {
		t.Fatalf("peak concurrency = %d, want 2", got)
	}
}

func TestRunCancellationSkipsPendingNodes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eng := newEngine(1, func(ctx context.Context, _ Request) (string, error) {
		cancel()
		<-ctx.Done()
		return "", ctx.Err()
	})
	results, err := eng.Run(ctx, &workflow.Workflow{Name: "x", Nodes: []workflow.Node{node("a"), node("b")}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if got := statuses(results); got["a"] != Failed || got["b"] != Skipped {
		t.Fatalf("unexpected statuses: %v", got)
	}
}

func TestRunRejectsInvalidWorkflowBeforeExecuting(t *testing.T) {
	eng := newEngine(1, func(context.Context, Request) (string, error) {
		t.Error("executor must not run")
		return "", nil
	})
	tests := map[string]struct {
		bad  workflow.Node
		want string
	}{
		"unknown type":   {workflow.Node{ID: "b", Type: "nope"}, "unknown type"},
		"invalid config": {workflow.Node{ID: "b", Type: "fake", With: map[string]any{"invalid": true}}, "invalid config"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := eng.Run(context.Background(), &workflow.Workflow{Name: "x", Nodes: []workflow.Node{node("a"), tc.bad}})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}
