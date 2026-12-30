// Package workflow defines the declarative workflow format.
package workflow

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"go.yaml.in/yaml/v3"

	"github.com/dbrrt/dagobert/internal/dag"
)

// Workflow is a named set of nodes forming a DAG.
type Workflow struct {
	Name  string `yaml:"name"`
	Nodes []Node `yaml:"nodes"`
}

// Node is one unit of work. Type selects the executor, which interprets With.
type Node struct {
	ID        string         `yaml:"id"`
	Type      string         `yaml:"type"`
	DependsOn []string       `yaml:"depends_on"`
	With      map[string]any `yaml:"with"`
}

// Load reads and parses the workflow at path.
func Load(path string) (*Workflow, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	wf, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return wf, nil
}

// Parse decodes a single YAML workflow. Unknown fields are errors so that
// typos such as "depend_on" cannot silently change the graph.
func Parse(data []byte) (*Workflow, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)

	var wf Workflow
	if err := dec.Decode(&wf); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("workflow is empty")
		}
		return nil, err
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("expected exactly one YAML document")
	}
	if wf.Name == "" {
		return nil, errors.New("workflow has no name")
	}
	if len(wf.Nodes) == 0 {
		return nil, errors.New("workflow has no nodes")
	}
	return &wf, nil
}

// Graph builds the validated dependency graph.
func (w *Workflow) Graph() (*dag.Graph, error) {
	nodes := make([]dag.Node, len(w.Nodes))
	for i, n := range w.Nodes {
		nodes[i] = dag.Node{ID: n.ID, DependsOn: n.DependsOn}
	}
	return dag.New(nodes)
}
