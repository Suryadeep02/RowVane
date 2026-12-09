import { useLayoutEffect, useRef, useState } from "react";
import { ApiFailure } from "./client.ts";
import type { Cut, LocalClient, ReapplicationInspection, ReviewedReapplication, Status } from "./client.ts";
import { writerMessage } from "./workspace-writes.tsx";

function outcomeText(inspection: ReapplicationInspection): string {
  switch (inspection.state) {
    case "not_submitted": return "Awaiting a replacement submission.";
    case "superseded": return "A later submission or slot generation superseded the retained receipt.";
    case "delivery_retained": {
      const { delivery } = inspection;
      if (delivery.receipt?.outcome === "committed") {
        return `Replacement committed at ${delivery.receipt.commit}.${delivery.state === "acknowledged" ? " Receipt acknowledged." : ""}`;
      }
      if (delivery.receipt?.outcome === "rejected") return `Engine rejected the replacement. ${writerMessage(new ApiFailure(delivery.receipt.code))}`;
      return delivery.state === "assigned" ? "Assigned to the engine. Waiting for its receipt." : "Accepted by the gateway. Waiting for the engine receipt.";
    }
  }
}

export function ReviewOutcomes({ client, session, cut, reviews }: {
  client: LocalClient;
  session: Status;
  cut: Cut;
  reviews: ReviewedReapplication[];
}) {
  const [selected, setSelected] = useState("");
  const [outcome, setOutcome] = useState<ReapplicationInspection>();
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const active = useRef<AbortController | undefined>(undefined);
  const latest = useRef(cut);
  latest.current = cut;
  const choice = reviews.find((review) => String(review.review) === selected);

  useLayoutEffect(() => {
    setOutcome(undefined);
    setError("");
    setLoading(false);
    return () => {
      active.current?.abort();
      active.current = undefined;
    };
  }, [client, session.instance_id, session.run_id, session.authority_epoch,
    choice?.review, choice?.submission_id, choice?.new_request_sha256, choice?.submitted]);

  async function inspect() {
    if (!choice || active.current) return;
    const read = new AbortController();
    active.current = read;
    setOutcome(undefined);
    setError("");
    setLoading(true);
    try {
      const verified = await client.inspectGatewayReapplication(choice,
        { ...latest.current, authority_epoch: session.authority_epoch }, read.signal);
      if (active.current === read) {
        if (BigInt(verified.published_commit) < BigInt(latest.current.published_commit)) {
          throw new ApiFailure("STALE_PREVIEW");
        }
        setOutcome(verified);
      }
    } catch (problem) {
      if (active.current === read) setError(writerMessage(problem));
    } finally {
      if (active.current === read) {
        active.current = undefined;
        setLoading(false);
      }
    }
  }

  return <details className="panel source-details">
    <summary>Review outcomes</summary>
    <div className="editor-actions">
      <label className="typed-field">Review number
        <select value={choice ? selected : ""} onChange={(event) => setSelected(event.target.value)}>
          <option value="">Choose a review</option>
          {reviews.map((review) => <option key={review.review} value={review.review}>Review {review.review}</option>)}
        </select>
      </label>
      <button type="button" disabled={!choice || loading} onClick={() => void inspect()}>Inspect outcome</button>
    </div>
    {choice && <p className="result-instance">Reviewed submission <code>{choice.submission_id}</code></p>}
    {loading && <p role="status">Reading the review outcome…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {outcome && <div role="status">
      <p>{outcomeText(outcome)}</p>
      <p>Checked commit {outcome.published_commit}</p>
      {outcome.replacement && <dl className="metrics">
        <div><dt>Replacement submission</dt><dd><code>{outcome.replacement.submission_id}</code></dd></div>
        <div><dt>Client slot</dt><dd>{outcome.replacement.slot} · Generation {outcome.replacement.generation}</dd></div>
        <div><dt>Submission sequence</dt><dd>{outcome.replacement.sequence}</dd></div>
      </dl>}
    </div>}
  </details>;
}
