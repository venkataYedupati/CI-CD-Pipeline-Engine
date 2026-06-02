package pipeline

import (
	"strings"
	"testing"
)

func TestParseAndFlattenSteps(t *testing.T) {
	def, err := Parse(strings.NewReader(`
name: build-and-test
env:
  GO_VERSION: "1.22"
jobs:
  build:
    runs-on: ubuntu-22.04
    steps:
      - name: Checkout
        image: alpine/git
        run: git clone $REPO_URL .
      - name: Build
        image: golang:1.22
        run: go build ./...
        depends_on: [checkout]
  lint:
    steps:
      - name: Lint
        image: golangci/golangci-lint
        run: golangci-lint run
        depends_on: []
`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	steps, err := def.FlattenSteps()
	if err != nil {
		t.Fatalf("FlattenSteps() error = %v", err)
	}
	if len(steps) != 3 {
		t.Fatalf("expected 3 steps, got %d", len(steps))
	}

	var build StepNode
	for _, step := range steps {
		if step.ID == "build.build" {
			build = step
			break
		}
	}
	if len(build.DependsOn) != 1 || build.DependsOn[0] != "build.checkout" {
		t.Fatalf("expected build to depend on checkout, got %#v", build.DependsOn)
	}
	if build.Env["GO_VERSION"] != "1.22" {
		t.Fatalf("expected pipeline env to be inherited")
	}
}

func TestUnknownDependency(t *testing.T) {
	def, err := Parse(strings.NewReader(`
name: bad
jobs:
  build:
    steps:
      - name: Build
        image: golang:1.22
        run: go build ./...
        depends_on: [missing]
`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	_, err = def.FlattenSteps()
	if err == nil {
		t.Fatalf("expected unknown dependency error")
	}
}
