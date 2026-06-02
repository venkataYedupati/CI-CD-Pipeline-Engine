import { Ban } from "lucide-react";
import PipelineDAG from "./PipelineDAG";
import LogViewer from "./LogViewer";
import type { Run } from "../types";

type Props = {
  run?: Run;
  onCancel: (runId: string) => void;
};

export default function RunDetail({ run, onCancel }: Props) {
  if (!run) {
    return (
      <section className="detail-empty">
        <h2>No run selected</h2>
      </section>
    );
  }

  return (
    <section className="detail">
      <div className="detail-header">
        <div>
          <p className="eyebrow">{run.trigger}</p>
          <h2>{run.id}</h2>
          <p>
            <span className={`status-pill ${run.status}`}>{run.status}</span>
            {run.startedAt ? ` started ${formatTime(run.startedAt)}` : " queued"}
          </p>
        </div>
        <button className="danger-button" type="button" onClick={() => onCancel(run.id)} disabled={["success", "failed", "cancelled"].includes(run.status)}>
          <Ban size={16} />
          Cancel
        </button>
      </div>

      <PipelineDAG steps={run.steps} />

      <div className="timeline-grid">
        {run.steps.map((step) => (
          <article key={step.stepId} className="step-row">
            <span className={`status-dot ${step.status}`} />
            <div>
              <h3>{step.name}</h3>
              <p>{step.jobId} | {step.image}</p>
            </div>
            <strong>{step.exitCode === undefined ? step.status : `exit ${step.exitCode}`}</strong>
          </article>
        ))}
      </div>

      <LogViewer runId={run.id} steps={run.steps} />
    </section>
  );
}

function formatTime(value: string) {
  return new Intl.DateTimeFormat(undefined, {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit"
  }).format(new Date(value));
}
