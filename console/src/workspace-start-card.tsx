import type { ReactNode } from "react";
import type { WorkspaceStart } from "./workspace-start.ts";

const actions: Record<WorkspaceStart["kind"], { label: string; description: string }> = {
  recovery: { label: "Review recovery status", description: "Review the engine state and any pending reconciliation before sending writes." },
  "create-table": { label: "Create your first table", description: "Start with the rows you want to report on. Choose a column that uniquely identifies each row." },
  "draft-report": { label: "Draft your first report", description: "Choose a source table and validate the SQL before saving your report." },
  "sample-query": { label: "Open the revenue query", description: "Use the sample query to total orders by customer segment. Validate it, enable writes in this tab, and register the view." },
  "sample-load": { label: "Open the sample batches", description: "The report is empty. In a fresh sample, choose S0. Load sample rows, then preview and submit the batch." },
  "sample-correct": { label: "Review the sample correction", description: "Choose S1. Correct order 102 in the batch composer. Preview the change before submitting it." },
  "sample-result": { label: "Open the corrected report", description: "The report groups orders by customer segment." },
  "sample-report": { label: "Open the sample report", description: "Inspect the saved SQL and the latest available result in Workspace." },
};

export function WorkspaceStartCard({ step, onOpen, children }: { step: WorkspaceStart; onOpen: () => void; children?: ReactNode }) {
  const action = actions[step.kind];
  const sample = step.kind.startsWith("sample-");
  return <section className="panel workspace-start-card">
    <h2>{sample ? "Revenue sample" : "Next step"}</h2>
    {step.kind === "sample-correct" && <p>Retail totals <strong>20,000 cents</strong> at commit {step.commit}.</p>}
    {step.kind === "sample-result" && <p>Retail totals <strong>21,500 cents</strong> at commit {step.commit}.</p>}
    <p>{action.description}</p>
    <button type="button" className="primary" onClick={onOpen}>{action.label}</button>
    {sample && children}
  </section>;
}
