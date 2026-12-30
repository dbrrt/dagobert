package dag

import (
	"slices"
	"strings"
	"testing"
)

func TestNewOrdersDependenciesFirst(t *testing.T) {
	g, err := New([]Node{
		{ID: "d", DependsOn: []string{"b", "c"}},
		{ID: "b", DependsOn: []string{"a"}},
		{ID: "c", DependsOn: []string{"a"}},
		{ID: "a"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := g.Order(), []string{"a", "b", "c", "d"}; !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestNewRejectsInvalidGraphs(t *testing.T) {
	tests := map[string]struct {
		nodes []Node
		want  string
	}{
		"empty id":             {[]Node{{}}, "empty id"},
		"duplicate id":         {[]Node{{ID: "a"}, {ID: "a"}}, "duplicate node"},
		"unknown dependency":   {[]Node{{ID: "a", DependsOn: []string{"x"}}}, "unknown node"},
		"duplicate dependency": {[]Node{{ID: "a"}, {ID: "b", DependsOn: []string{"a", "a"}}}, "more than once"},
		"self dependency":      {[]Node{{ID: "a", DependsOn: []string{"a"}}}, "cycle"},
		"cycle":                {[]Node{{ID: "a", DependsOn: []string{"b"}}, {ID: "b", DependsOn: []string{"a"}}}, "cycle"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := New(tc.nodes); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}
