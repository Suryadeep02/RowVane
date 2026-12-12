import { useEffect, useRef, useState } from "react";
import { checkpointMillis, checkpointTimes } from "./checkpoint-profile.ts";
import type { CheckpointObservation, LocalClient, Status } from "./client.ts";

export function CheckpointProfilePanel({ client, status }: { client: LocalClient; status: Status }) {
  const [result, setResult] = useState<CheckpointObservation>();
  const [loading, setLoading] = useState(false);
  const [failed, setFailed] = useState(false);
  const active = useRef<AbortController | null>(null);
  useEffect(() => () => active.current?.abort(), []);

  async function inspect() {
    active.current?.abort();
    const attempt = new AbortController();
    active.current = attempt;
    setLoading(true);
    setFailed(false);
    setResult(undefined);
    try {
      const observation = await client.checkpointProfile(status, attempt.signal);
      if (!attempt.signal.aborted) setResult(observation);
    } catch {
      if (!attempt.signal.aborted) setFailed(true);
    } finally {
      if (!attempt.signal.aborted) setLoading(false);
    }
  }

  const profile = result?.profile;
  return <section className="panel editor">
    <h2>Checkpoint profile</h2>
    <p>Read where the writer spent time in the latest completed checkpoint of this run.</p>
    <button type="button" disabled={loading} onClick={() => void inspect()}>Read checkpoint profile</button>
    {loading && <p role="status">Reading checkpoint profile…</p>}
    {failed && <p className="error" role="alert">The checkpoint profile could not be read for this connection. Refresh the workspace and try again.</p>}
    {result?.profile === null && <p role="status">No completed checkpoint was recorded in this run through commit {result.published_commit}.</p>}
    {result && profile && <>
      <p role="status">{profile.trigger === "manual" ? "Manual" : "Automatic"} checkpoint at commit {profile.cut}, WAL generation {profile.generation}. Read at published commit {result.published_commit}.</p>
      {profile.generation !== result.checkpoint.generation && <p>The current checkpoint is at commit {result.checkpoint.cut}, WAL generation {result.checkpoint.generation}. The timings below are for the last successful checkpoint.</p>}
      <p>{profile.already_current ? "The checkpoint was already current." :
        profile.phases.candidate?.verification === "digest" ? "The writer verified the candidate digest." :
        "The writer reconstructed the candidate and verified it against the live state."}</p>
      <dl className="metrics">
        {checkpointTimes.map(({ label, nanos }) => {
          const value = nanos(profile);
          return value === null ? null : <div key={label}><dt>{label}</dt><dd>{checkpointMillis(value)}</dd></div>;
        })}
      </dl>
      <p>The total covers storage work on the writer. It excludes the time a client spent waiting for the writer.</p>
    </>}
  </section>;
}
