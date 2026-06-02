import { useEffect, useMemo, useState } from "react";
import { Play, RefreshCcw, Upload } from "lucide-react";
import {
  cancelRun,
  createPipeline,
  getRun,
  listPipelines,
  listRuns,
  triggerRun
} from "./api";
import PipelineList from "./components/PipelineList";
import RunDetail from "./components/RunDetail";
import type { Pipeline, Run } from "./types";

const SAMPLE_YAML = `name: build-and-test
triggers:
  - push
env:
  GO_VERSION: "1.22"
jobs:
  build:
    runs-on: ubuntu-22.04
    steps:
      - name: Checkout
        image: alpine:3.20
        run: echo "checkout workspace"
      - name: Build
        image: golang:1.22
        run: go version && echo "go build ./..."
        depends_on: [checkout]
      - name: Test
        image: golang:1.22
        run: echo "go test ./..."
        depends_on: [build]
  lint:
    steps:
      - name: Lint
        image: alpine:3.20
        run: echo "golangci-lint run"
        depends_on: []`;

export default function App() {
  const [pipelines, setPipelines] = useState<Pipeline[]>([]);
  const [runs, setRuns] = useState<Run[]>([]);
  const [selectedRunId, setSelectedRunId] = useState<string>("");
  const [selectedPipelineId, setSelectedPipelineId] = useState<string>("");
  const [yaml, setYaml] = useState(SAMPLE_YAML);
  const [error, setError] = useState("");

  const selectedRun = useMemo(
    () => runs.find((run) => run.id === selectedRunId) ?? runs[0],
    [runs, selectedRunId]
  );

  async function refresh() {
    setError("");
    const [nextPipelines, nextRuns] = await Promise.all([listPipelines(), listRuns()]);
    setPipelines(nextPipelines);
    setRuns(nextRuns);
    if (!selectedPipelineId && nextPipelines[0]) {
      setSelectedPipelineId(nextPipelines[0].id);
    }
    if (!selectedRunId && nextRuns[0]) {
      setSelectedRunId(nextRuns[0].id);
    }
  }

  useEffect(() => {
    refresh().catch((err) => setError(err.message));
    const interval = window.setInterval(() => {
      listRuns()
        .then((nextRuns) => {
          setRuns(nextRuns);
          if (selectedRunId) {
            return getRun(selectedRunId).then((run) => {
              setRuns((current) => current.map((item) => (item.id === run.id ? run : item)));
            });
          }
          return undefined;
        })
        .catch(() => undefined);
    }, 2000);
    return () => window.clearInterval(interval);
  }, [selectedRunId]);

  async function handleCreatePipeline() {
    try {
      setError("");
      const pipeline = await createPipeline(yaml);
      setPipelines((current) => [pipeline, ...current]);
      setSelectedPipelineId(pipeline.id);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Unable to create pipeline");
    }
  }

  async function handleRunPipeline(pipelineId = selectedPipelineId) {
    try {
      setError("");
      const response = await triggerRun(pipelineId);
      setRuns((current) => [response.run, ...current]);
      setSelectedRunId(response.run.id);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Unable to trigger run");
    }
  }

  async function handleCancelRun(runId: string) {
    await cancelRun(runId);
    const run = await getRun(runId);
    setRuns((current) => current.map((item) => (item.id === run.id ? run : item)));
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <div>
          <p className="eyebrow">Pipeline Engine</p>
          <h1>CI/CD runs</h1>
        </div>
        <div className="toolbar">
          <button className="icon-button" type="button" onClick={() => refresh().catch((err) => setError(err.message))} aria-label="Refresh">
            <RefreshCcw size={17} />
          </button>
          <button className="primary-button" type="button" onClick={() => handleRunPipeline()} disabled={!selectedPipelineId}>
            <Play size={17} />
            Run
          </button>
        </div>
      </header>

      {error && <div className="error-banner">{error}</div>}

      <main className="workspace">
        <aside className="sidebar">
          <section className="panel">
            <div className="panel-heading">
              <h2>Pipelines</h2>
              <button className="icon-button small" type="button" onClick={handleCreatePipeline} aria-label="Create pipeline">
                <Upload size={15} />
              </button>
            </div>
            <textarea value={yaml} onChange={(event) => setYaml(event.target.value)} spellCheck={false} />
          </section>

          <PipelineList
            pipelines={pipelines}
            runs={runs}
            selectedPipelineId={selectedPipelineId}
            selectedRunId={selectedRun?.id ?? ""}
            onSelectPipeline={setSelectedPipelineId}
            onSelectRun={setSelectedRunId}
            onRun={handleRunPipeline}
          />
        </aside>

        <RunDetail run={selectedRun} onCancel={handleCancelRun} />
      </main>
    </div>
  );
}
