import { Play } from "lucide-react";
import type { Pipeline, Run } from "../types";

type Props = {
  pipelines: Pipeline[];
  runs: Run[];
  selectedPipelineId: string;
  selectedRunId: string;
  onSelectPipeline: (id: string) => void;
  onSelectRun: (id: string) => void;
  onRun: (id: string) => void;
};

export default function PipelineList({
  pipelines,
  runs,
  selectedPipelineId,
  selectedRunId,
  onSelectPipeline,
  onSelectRun,
  onRun
}: Props) {
  return (
    <section className="panel list-panel">
      <div className="panel-heading">
        <h2>Run history</h2>
      </div>
      <div className="pipeline-list">
        {pipelines.map((pipeline) => {
          const lastRun = runs.find((run) => run.pipelineId === pipeline.id);
          return (
            <article
              key={pipeline.id}
              className={pipeline.id === selectedPipelineId ? "pipeline-row active" : "pipeline-row"}
              onClick={() => {
                onSelectPipeline(pipeline.id);
                if (lastRun) {
                  onSelectRun(lastRun.id);
                }
              }}
            >
              <div>
                <h3>{pipeline.name}</h3>
                <p>{lastRun ? `${lastRun.status} | ${formatTime(lastRun.createdAt)}` : "no runs"}</p>
              </div>
              <button
                className="icon-button small"
                type="button"
                onClick={(event) => {
                  event.stopPropagation();
                  onRun(pipeline.id);
                }}
                aria-label={`Run ${pipeline.name}`}
              >
                <Play size={14} />
              </button>
            </article>
          );
        })}
      </div>

      <div className="run-list">
        {runs.map((run) => (
          <button
            key={run.id}
            type="button"
            className={run.id === selectedRunId ? "run-row active" : "run-row"}
            onClick={() => onSelectRun(run.id)}
          >
            <span className={`status-dot ${run.status}`} />
            <span>{run.id}</span>
            <strong>{run.status}</strong>
          </button>
        ))}
      </div>
    </section>
  );
}

function formatTime(value: string) {
  return new Intl.DateTimeFormat(undefined, {
    hour: "2-digit",
    minute: "2-digit",
    month: "short",
    day: "numeric"
  }).format(new Date(value));
}
