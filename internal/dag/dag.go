// Package dag models a validated directed acyclic graph. It knows nothing
// about workflows, executors or I/O.
package dag

import (
	"fmt"
	"slices"
	"strings"
)

// Node is a vertex and the IDs it depends on.
type Node struct {
	ID        string
	DependsOn []string
}

// Graph is an immutable, validated DAG. Build one with New.
type Graph struct {
	order      []string
	deps       map[string][]string
	dependents map[string][]string
}

// New rejects empty or duplicate IDs, unknown or repeated dependencies, and cycles.
func New(nodes []Node) (*Graph, error) {
	g := &Graph{
		deps:       make(map[string][]string, len(nodes)),
		dependents: make(map[string][]string, len(nodes)),
	}
	for _, n := range nodes {
		if n.ID == "" {
			return nil, fmt.Errorf("node with empty id")
		}
		if _, exists := g.deps[n.ID]; exists {
			return nil, fmt.Errorf("duplicate node %q", n.ID)
		}
		g.deps[n.ID] = slices.Clone(n.DependsOn)
	}
	for _, n := range nodes {
		seen := make(map[string]bool, len(n.DependsOn))
		for _, dep := range n.DependsOn {
			if _, exists := g.deps[dep]; !exists {
				return nil, fmt.Errorf("node %q depends on unknown node %q", n.ID, dep)
			}
			if seen[dep] {
				return nil, fmt.Errorf("node %q lists dependency %q more than once", n.ID, dep)
			}
			seen[dep] = true
			g.dependents[dep] = append(g.dependents[dep], n.ID)
		}
	}

	// Kahn's algorithm: whatever cannot be ordered is on or behind a cycle.
	remaining := make(map[string]int, len(nodes))
	for _, n := range nodes {
		remaining[n.ID] = len(n.DependsOn)
		if len(n.DependsOn) == 0 {
			g.order = append(g.order, n.ID)
		}
	}
	for i := 0; i < len(g.order); i++ {
		for _, id := range g.dependents[g.order[i]] {
			if remaining[id]--; remaining[id] == 0 {
				g.order = append(g.order, id)
			}
		}
	}
	if len(g.order) != len(nodes) {
		var stuck []string
		for _, n := range nodes {
			if remaining[n.ID] > 0 {
				stuck = append(stuck, n.ID)
			}
		}
		return nil, fmt.Errorf("cycle detected; cannot order nodes: %s", strings.Join(stuck, ", "))
	}
	return g, nil
}

// Order returns the node IDs in a deterministic topological order.
func (g *Graph) Order() []string { return slices.Clone(g.order) }

// Dependencies returns the direct upstream nodes of id.
func (g *Graph) Dependencies(id string) []string { return slices.Clone(g.deps[id]) }

// Dependents returns the direct downstream nodes of id.
func (g *Graph) Dependents(id string) []string { return slices.Clone(g.dependents[id]) }
