package pipeline

import (
	"bytes"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

type Definition struct {
	Name     string            `json:"name" yaml:"name"`
	Triggers []string          `json:"triggers" yaml:"triggers"`
	Env      map[string]string `json:"env" yaml:"env"`
	Jobs     map[string]Job    `json:"jobs" yaml:"jobs"`
}

type Job struct {
	RunsOn string `json:"runsOn" yaml:"runs-on"`
	Steps  []Step `json:"steps" yaml:"steps"`
}

type Step struct {
	ID        string            `json:"id" yaml:"id"`
	Name      string            `json:"name" yaml:"name"`
	Image     string            `json:"image" yaml:"image"`
	Run       string            `json:"run" yaml:"run"`
	DependsOn []string          `json:"dependsOn" yaml:"depends_on"`
	Env       map[string]string `json:"env" yaml:"env"`
	Timeout   string            `json:"timeout" yaml:"timeout"`
}

type StepNode struct {
	ID        string            `json:"id"`
	LocalID   string            `json:"localId"`
	JobID     string            `json:"jobId"`
	Name      string            `json:"name"`
	Image     string            `json:"image"`
	Run       string            `json:"run"`
	Env       map[string]string `json:"env"`
	DependsOn []string          `json:"dependsOn"`
	Timeout   string            `json:"timeout"`
}

func Parse(r io.Reader) (*Definition, error) {
	body, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	return ParseBytes(body)
}

func ParseBytes(body []byte) (*Definition, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(body))
	decoder.KnownFields(true)

	var def Definition
	if err := decoder.Decode(&def); err != nil {
		return nil, fmt.Errorf("parse pipeline YAML: %w", err)
	}
	if strings.TrimSpace(def.Name) == "" {
		return nil, fmt.Errorf("pipeline name is required")
	}
	if len(def.Jobs) == 0 {
		return nil, fmt.Errorf("pipeline must define at least one job")
	}
	if def.Env == nil {
		def.Env = map[string]string{}
	}
	return &def, nil
}

func (d Definition) FlattenSteps() ([]StepNode, error) {
	if len(d.Jobs) == 0 {
		return nil, fmt.Errorf("pipeline must define at least one job")
	}

	jobIDs := make([]string, 0, len(d.Jobs))
	for jobID := range d.Jobs {
		jobIDs = append(jobIDs, jobID)
	}
	sort.Strings(jobIDs)

	nodes := make([]StepNode, 0)
	allIDs := map[string]struct{}{}
	localIDsByJob := map[string]map[string]string{}

	for _, jobID := range jobIDs {
		job := d.Jobs[jobID]
		if strings.TrimSpace(jobID) == "" {
			return nil, fmt.Errorf("job id cannot be empty")
		}
		if len(job.Steps) == 0 {
			return nil, fmt.Errorf("job %q must define at least one step", jobID)
		}

		localIDsByJob[jobID] = map[string]string{}
		for index, step := range job.Steps {
			localID := strings.TrimSpace(step.ID)
			if localID == "" {
				localID = slugify(step.Name)
			}
			if localID == "" {
				localID = fmt.Sprintf("step-%d", index+1)
			}
			if _, exists := localIDsByJob[jobID][localID]; exists {
				return nil, fmt.Errorf("job %q has duplicate step id %q", jobID, localID)
			}

			fullID := fmt.Sprintf("%s.%s", jobID, localID)
			if _, exists := allIDs[fullID]; exists {
				return nil, fmt.Errorf("duplicate step id %q", fullID)
			}
			if strings.TrimSpace(step.Image) == "" {
				return nil, fmt.Errorf("step %q must define image", fullID)
			}
			if strings.TrimSpace(step.Run) == "" {
				return nil, fmt.Errorf("step %q must define run command", fullID)
			}

			allIDs[fullID] = struct{}{}
			localIDsByJob[jobID][localID] = fullID
			name := strings.TrimSpace(step.Name)
			if name == "" {
				name = localID
			}

			env := mergeEnv(d.Env, step.Env)
			nodes = append(nodes, StepNode{
				ID:      fullID,
				LocalID: localID,
				JobID:   jobID,
				Name:    name,
				Image:   strings.TrimSpace(step.Image),
				Run:     step.Run,
				Env:     env,
				Timeout: step.Timeout,
			})
		}
	}

	byID := make(map[string]*StepNode, len(nodes))
	for i := range nodes {
		byID[nodes[i].ID] = &nodes[i]
	}

	for _, jobID := range jobIDs {
		job := d.Jobs[jobID]
		for index, step := range job.Steps {
			fullID := nodesForJob(nodes, jobID)[index].ID
			node := byID[fullID]
			deps := make([]string, 0, len(step.DependsOn))
			for _, rawDep := range step.DependsOn {
				depID, err := resolveDependency(jobID, rawDep, allIDs, localIDsByJob)
				if err != nil {
					return nil, fmt.Errorf("step %q dependency %q: %w", fullID, rawDep, err)
				}
				deps = append(deps, depID)
			}
			sort.Strings(deps)
			node.DependsOn = deps
		}
	}

	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].ID < nodes[j].ID
	})
	return nodes, nil
}

func resolveDependency(jobID, raw string, allIDs map[string]struct{}, local map[string]map[string]string) (string, error) {
	dep := strings.TrimSpace(raw)
	if dep == "" {
		return "", fmt.Errorf("dependency id cannot be empty")
	}
	if strings.Contains(dep, ".") {
		if _, exists := allIDs[dep]; !exists {
			return "", fmt.Errorf("unknown step")
		}
		return dep, nil
	}
	if fullID, exists := local[jobID][dep]; exists {
		return fullID, nil
	}
	return "", fmt.Errorf("unknown step in job %q", jobID)
}

func nodesForJob(nodes []StepNode, jobID string) []StepNode {
	result := make([]StepNode, 0)
	for _, node := range nodes {
		if node.JobID == jobID {
			result = append(result, node)
		}
	}
	return result
}

func mergeEnv(base, override map[string]string) map[string]string {
	env := make(map[string]string, len(base)+len(override))
	for key, value := range base {
		env[key] = value
	}
	for key, value := range override {
		env[key] = value
	}
	return env
}

var slugPattern = regexp.MustCompile(`[^a-z0-9]+`)

func slugify(value string) string {
	slug := strings.ToLower(strings.TrimSpace(value))
	slug = slugPattern.ReplaceAllString(slug, "-")
	slug = strings.Trim(slug, "-")
	return slug
}
