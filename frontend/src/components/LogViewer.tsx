import { useEffect, useMemo, useRef, useState } from "react";
import Convert from "ansi-to-html";
import { logSocketURL } from "../api";
import type { LogEvent, StepRun } from "../types";

type Props = {
  runId: string;
  steps: StepRun[];
};

const converter = new Convert({
  fg: "#d7dde5",
  bg: "#0e1116",
  newline: false,
  escapeXML: true
});

export default function LogViewer({ runId, steps }: Props) {
  const [events, setEvents] = useState<LogEvent[]>([]);
  const [stepFilter, setStepFilter] = useState("all");
  const [query, setQuery] = useState("");
  const endRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    setEvents([]);
    const socket = new WebSocket(logSocketURL(runId));
    socket.onmessage = (message) => {
      const event = JSON.parse(message.data) as LogEvent;
      setEvents((current) => [...current.slice(-1200), event]);
    };
    return () => socket.close();
  }, [runId]);

  useEffect(() => {
    endRef.current?.scrollIntoView({ block: "end" });
  }, [events.length]);

  const visibleEvents = useMemo(() => {
    return events.filter((event) => {
      const stepMatches = stepFilter === "all" || event.stepId === stepFilter;
      const queryMatches = query === "" || event.line.toLowerCase().includes(query.toLowerCase());
      return stepMatches && queryMatches;
    });
  }, [events, query, stepFilter]);

  return (
    <section className="logs-panel">
      <div className="logs-toolbar">
        <h2>Logs</h2>
        <select value={stepFilter} onChange={(event) => setStepFilter(event.target.value)}>
          <option value="all">All steps</option>
          {steps.map((step) => (
            <option key={step.stepId} value={step.stepId}>{step.name}</option>
          ))}
        </select>
        <input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Filter" />
      </div>

      <div className="log-console">
        {visibleEvents.map((event, index) => (
          <div key={`${event.timestamp}-${index}`} className={`log-line ${event.stream}`}>
            <span>{event.stepId}</span>
            <code dangerouslySetInnerHTML={{ __html: converter.toHtml(event.line) }} />
          </div>
        ))}
        <div ref={endRef} />
      </div>
    </section>
  );
}
