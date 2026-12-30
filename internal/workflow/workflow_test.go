package workflow

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	wf, err := Parse([]byte("name: demo\nnodes:\n  - {id: a, type: shell, with: {command: 'true'}}\n  - {id: b, type: shell, depends_on: [a]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if wf.Name != "demo" || len(wf.Nodes) != 2 || wf.Nodes[0].With["command"] != "true" || wf.Nodes[1].DependsOn[0] != "a" {
		t.Fatalf("unexpected workflow: %+v", wf)
	}
}

func TestParseRejectsInvalidDocuments(t *testing.T) {
	tests := map[string]struct{ in, want string }{
		"empty":         {"", "empty"},
		"no name":       {"nodes: [{id: a, type: shell}]", "no name"},
		"no nodes":      {"name: x", "no nodes"},
		"unknown field": {"name: x\nnodes: [{id: a, type: shell, depend_on: [b]}]", "depend_on"},
		"two documents": {"name: x\nnodes: [{id: a, type: shell}]\n---\nname: y", "exactly one"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.in)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}
