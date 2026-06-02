import ReactFlow, { Background, Controls, Edge, Node } from "reactflow";
import type { StepRun } from "../types";

type Props = {
  steps: StepRun[];
};

export default function PipelineDAG({ steps }: Props) {
  const jobs = Array.from(new Set(steps.map((step) => step.jobId))).sort();
  const nodes: Node[] = steps.map((step) => {
    const jobIndex = jobs.indexOf(step.jobId);
    const stepIndex = steps.filter((item) => item.jobId === step.jobId).findIndex((item) => item.stepId === step.stepId);
    return {
      id: step.stepId,
      position: { x: stepIndex * 220, y: jobIndex * 150 },
      data: { label: <StepNode step={step} /> },
      className: `dag-node ${step.status}`,
      draggable: false
    };
  });

  const edges: Edge[] = steps.flatMap((step) =>
    (step.dependsOn ?? []).map((dep) => ({
      id: `${dep}->${step.stepId}`,
      source: dep,
      target: step.stepId,
      animated: step.status === "running"
    }))
  );

  return (
    <div className="dag-frame">
      <ReactFlow nodes={nodes} edges={edges} fitView minZoom={0.45} maxZoom={1.6} nodesDraggable={false}>
        <Background gap={18} size={1} />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}

function StepNode({ step }: { step: StepRun }) {
  return (
    <div className="dag-copy">
      <span className={`status-dot ${step.status}`} />
      <strong>{step.name}</strong>
      <small>{step.image}</small>
    </div>
  );
}
