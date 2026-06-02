package runner

import (
	"strings"
	"testing"

	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
)

func TestTopologicalSort(t *testing.T) {
	steps := []pipeline.StepNode{
		{ID: "build.checkout"},
		{ID: "build.build", DependsOn: []string{"build.checkout"}},
		{ID: "build.test", DependsOn: []string{"build.build"}},
		{ID: "lint.lint"},
	}

	dag, err := BuildDAG(steps)
	if err != nil {
		t.Fatalf("BuildDAG() error = %v", err)
	}

	ordered, err := dag.TopologicalSort()
	if err != nil {
		t.Fatalf("TopologicalSort() error = %v", err)
	}

	position := map[string]int{}
	for index, step := range ordered {
		position[step.ID] = index
	}
	if position["build.checkout"] > position["build.build"] {
		t.Fatalf("checkout must run before build")
	}
	if position["build.build"] > position["build.test"] {
		t.Fatalf("build must run before test")
	}
}

func TestCycleDetection(t *testing.T) {
	_, err := BuildDAG([]pipeline.StepNode{
		{ID: "a", DependsOn: []string{"b"}},
		{ID: "b", DependsOn: []string{"a"}},
	})
	if err == nil {
		t.Fatalf("expected cycle error")
	}
	if !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle error, got %v", err)
	}
}
