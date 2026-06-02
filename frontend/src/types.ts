export type Pipeline = {
  id: string;
  name: string;
  sourceYaml?: string;
  createdAt: string;
};

export type StepRun = {
  runId: string;
  stepId: string;
  localId: string;
  jobId: string;
  name: string;
  image: string;
  command: string;
  dependsOn: string[];
  status: string;
  error?: string;
  exitCode?: number;
  startedAt?: string;
  finishedAt?: string;
};

export type Run = {
  id: string;
  pipelineId: string;
  status: string;
  trigger: string;
  error?: string;
  createdAt: string;
  startedAt?: string;
  finishedAt?: string;
  steps: StepRun[];
};

export type LogEvent = {
  runId: string;
  stepId: string;
  stream: string;
  line: string;
  timestamp: string;
};
