package runner

import (
	"fmt"
	"sort"
	"strings"

	"github.com/venkatayedupati/cicd-engine/internal/pipeline"
)

type DAG struct {
	Nodes    map[string]pipeline.StepNode
	Children map[string][]string
	InDegree map[string]int
}

func BuildDAG(steps []pipeline.StepNode) (*DAG, error) {
	dag := &DAG{
		Nodes:    make(map[string]pipeline.StepNode, len(steps)),
		Children: make(map[string][]string, len(steps)),
		InDegree: make(map[string]int, len(steps)),
	}

	for _, step := range steps {
		if step.ID == "" {
			return nil, fmt.Errorf("step id cannot be empty")
		}
		if _, exists := dag.Nodes[step.ID]; exists {
			return nil, fmt.Errorf("duplicate step id %q", step.ID)
		}
		dag.Nodes[step.ID] = step
		dag.InDegree[step.ID] = 0
	}

	for _, step := range steps {
		for _, dep := range step.DependsOn {
			if _, exists := dag.Nodes[dep]; !exists {
				return nil, fmt.Errorf("step %q depends on unknown step %q", step.ID, dep)
			}
			dag.Children[dep] = append(dag.Children[dep], step.ID)
			dag.InDegree[step.ID]++
		}
	}

	for id := range dag.Children {
		sort.Strings(dag.Children[id])
	}
	if _, err := dag.TopologicalSort(); err != nil {
		return nil, err
	}
	return dag, nil
}

func (d *DAG) TopologicalSort() ([]pipeline.StepNode, error) {
	inDegree := make(map[string]int, len(d.InDegree))
	ready := make([]string, 0)
	for id, degree := range d.InDegree {
		inDegree[id] = degree
		if degree == 0 {
			ready = append(ready, id)
		}
	}
	sort.Strings(ready)

	ordered := make([]pipeline.StepNode, 0, len(d.Nodes))
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		ordered = append(ordered, d.Nodes[id])

		for _, child := range d.Children[id] {
			inDegree[child]--
			if inDegree[child] == 0 {
				ready = append(ready, child)
				sort.Strings(ready)
			}
		}
	}

	if len(ordered) != len(d.Nodes) {
		blocked := make([]string, 0)
		for id, degree := range inDegree {
			if degree > 0 {
				blocked = append(blocked, id)
			}
		}
		sort.Strings(blocked)
		return nil, fmt.Errorf("pipeline graph contains a cycle involving: %s", strings.Join(blocked, ", "))
	}
	return ordered, nil
}

func (d *DAG) Batches() ([][]pipeline.StepNode, error) {
	inDegree := make(map[string]int, len(d.InDegree))
	current := make([]string, 0)
	for id, degree := range d.InDegree {
		inDegree[id] = degree
		if degree == 0 {
			current = append(current, id)
		}
	}
	sort.Strings(current)

	batches := make([][]pipeline.StepNode, 0)
	visited := 0
	for len(current) > 0 {
		batchIDs := append([]string(nil), current...)
		current = current[:0]

		batch := make([]pipeline.StepNode, 0, len(batchIDs))
		for _, id := range batchIDs {
			visited++
			batch = append(batch, d.Nodes[id])
			for _, child := range d.Children[id] {
				inDegree[child]--
				if inDegree[child] == 0 {
					current = append(current, child)
				}
			}
		}
		sort.Strings(current)
		batches = append(batches, batch)
	}

	if visited != len(d.Nodes) {
		return nil, fmt.Errorf("pipeline graph contains a cycle")
	}
	return batches, nil
}
