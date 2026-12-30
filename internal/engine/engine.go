// Package engine schedules workflow nodes in dependency order.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/dbrrt/dagobert/internal/dag"
	"github.com/dbrrt/dagobert/internal/workflow"
)

// Request is what an executor receives for one node.
type Request struct {
	NodeID string
	With   map[string]any
	// Inputs maps each direct dependency's ID to its output.
	Inputs map[string]string
}

// Executor runs one node type. It is the extension point for new node types.
// Implementations must be safe for concurrent use and honour cancellation.
type Executor interface {
	// Validate checks a node's configuration without side effects.
	Validate(with map[string]any) error
	Execute(ctx context.Context, req Request) (string, error)
}

// Status is the final state of a node.
type Status string

const (
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	// Skipped nodes never started: a dependency did not succeed, or the run was cancelled.
	Skipped Status = "skipped"
)

// Result is the outcome of one node.
type Result struct {
	NodeID string `json:"node"`
	Status Status `json:"status"`
	Output string `json:"output,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Engine runs workflows using a fixed set of executors.
type Engine struct {
	Executors   map[string]Executor
	Concurrency int
	Logger      *slog.Logger
}

// Validate checks the graph and every node's configuration without running anything.
func (e *Engine) Validate(wf *workflow.Workflow) (*dag.Graph, error) {
	graph, err := wf.Graph()
	if err != nil {
		return nil, err
	}
	for _, n := range wf.Nodes {
		executor, ok := e.Executors[n.Type]
		if !ok {
			return nil, fmt.Errorf("node %q has unknown type %q", n.ID, n.Type)
		}
		if err := executor.Validate(n.With); err != nil {
			return nil, fmt.Errorf("node %q: %w", n.ID, err)
		}
	}
	return graph, nil
}

// Run executes wf. A failure skips everything downstream of the failed node
// while independent branches continue. Results are in topological order and
// are nil only if the workflow is invalid; the error is non-nil unless every
// node succeeded.
func (e *Engine) Run(ctx context.Context, wf *workflow.Workflow) ([]Result, error) {
	if e.Concurrency < 1 {
		return nil, fmt.Errorf("concurrency must be at least 1, got %d", e.Concurrency)
	}
	graph, err := e.Validate(wf)
	if err != nil {
		return nil, err
	}

	nodes := make(map[string]workflow.Node, len(wf.Nodes))
	waiting := make(map[string]int, len(wf.Nodes))
	var ready []string
	for _, n := range wf.Nodes {
		nodes[n.ID] = n
		waiting[n.ID] = len(n.DependsOn)
		if len(n.DependsOn) == 0 {
			ready = append(ready, n.ID)
		}
	}

	// All state is owned by this goroutine; node goroutines only send on done.
	results := make(map[string]Result, len(wf.Nodes))
	done := make(chan Result)
	running := 0
	for {
		for len(ready) > 0 && running < e.Concurrency && ctx.Err() == nil {
			node := nodes[ready[0]]
			ready = ready[1:]
			inputs := make(map[string]string, len(node.DependsOn))
			for _, dep := range node.DependsOn {
				inputs[dep] = results[dep].Output
			}
			running++
			go func() { done <- e.execute(ctx, node, inputs) }()
		}
		if running == 0 {
			break
		}
		result := <-done
		running--
		results[result.NodeID] = result
		if result.Status != Succeeded {
			continue
		}
		for _, id := range graph.Dependents(result.NodeID) {
			if waiting[id]--; waiting[id] == 0 {
				ready = append(ready, id)
			}
		}
	}

	ordered := make([]Result, 0, len(wf.Nodes))
	failed, skipped := 0, 0
	for _, id := range graph.Order() {
		result, ran := results[id]
		if !ran {
			result = Result{NodeID: id, Status: Skipped}
			skipped++
		} else if result.Status == Failed {
			failed++
		}
		ordered = append(ordered, result)
	}
	if failed+skipped > 0 {
		err = fmt.Errorf("workflow %q did not complete: %d failed, %d skipped", wf.Name, failed, skipped)
		return ordered, errors.Join(err, ctx.Err())
	}
	return ordered, nil
}

func (e *Engine) execute(ctx context.Context, node workflow.Node, inputs map[string]string) Result {
	log := e.Logger.With("node", node.ID, "type", node.Type)
	log.Info("node started")
	start := time.Now()

	output, err := e.Executors[node.Type].Execute(ctx, Request{NodeID: node.ID, With: node.With, Inputs: inputs})
	if err != nil {
		log.Error("node failed", "duration", time.Since(start), "error", err)
		return Result{NodeID: node.ID, Status: Failed, Output: output, Error: err.Error()}
	}
	log.Info("node succeeded", "duration", time.Since(start))
	return Result{NodeID: node.ID, Status: Succeeded, Output: output}
}
