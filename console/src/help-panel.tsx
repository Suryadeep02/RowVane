import { useRef, useState } from "react";
import type { ChangeEvent, FormEvent } from "react";
import { findHelp, helpTopics, readHelpMatch } from "./help-topics.ts";
import type { HelpTopic } from "./help-topics.ts";

const docs = "https://github.com/Suryadeep02/RowVane/blob/main/";
const commonTopics = [
  { id: "start", label: "Getting started" },
  { id: "spreadsheet", label: "CSV and spreadsheets" },
  { id: "postgres", label: "Hosted PostgreSQL" },
  { id: "ai", label: "AI-assisted analysis" },
];

export function HelpPanel({ open }: { open: (destination: string) => void }) {
  const [question, setQuestion] = useState("");
  const [matches, setMatches] = useState<HelpTopic[]>();
  const [selected, setSelected] = useState<HelpTopic>();
  const [error, setError] = useState("");
  const revision = useRef(0);
  const resultHeading = useRef<HTMLHeadingElement>(null);

  function choose(topic: HelpTopic | undefined) {
    revision.current += 1;
    setError("");
    setSelected(topic);
    if (topic) requestAnimationFrame(() => resultHeading.current?.focus());
  }

  function ask(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const answers = findHelp(question);
    setMatches(answers);
    choose(answers[0]);
  }

  async function openMatch(event: ChangeEvent<HTMLInputElement>) {
    const input = event.currentTarget;
    const file = input.files?.item(0);
    input.value = "";
    if (!file) return;
    choose(undefined);
    setMatches(undefined);
    const request = revision.current;
    try {
      const match = await readHelpMatch(file);
      if (revision.current === request) {
        setMatches(match ? [match] : []);
        choose(match);
      }
    } catch (problem) {
      if (revision.current === request) setError(problem instanceof Error ? problem.message : "Could not read the help match.");
    }
  }

  return <section className="panel editor help-panel">
    <h2>Ask RowVane</h2>
    <p>Find an answer in the included guide. Your question stays in this browser.</p>
    <form className="help-form" onSubmit={ask}>
      <label htmlFor="rowvane-question">What are you trying to do?</label>
      <div className="editor-actions">
        <input id="rowvane-question" value={question} onChange={(event) => setQuestion(event.target.value)}
          placeholder="For example, how do I connect PostgreSQL?" maxLength={300} autoComplete="off" />
        <button type="submit" className="primary" disabled={!question.trim()}>Ask</button>
      </div>
    </form>
    {!selected && !matches && <section className="help-suggestions" aria-labelledby="help-topics-heading">
      <h3 id="help-topics-heading">Popular topics</h3>
      <div className="help-topic-grid">
        {commonTopics.map(({ id, label }) => {
          const topic = helpTopics.find((entry) => entry.id === id);
          return topic && <button key={id} type="button" onClick={() => choose(topic)}>{label}</button>;
        })}
      </div>
    </section>}
    {matches?.length === 0 && <p role="status">No close match. Try a term such as CSV, PostgreSQL, watermark, or restore.</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {selected && <article className="help-answer" aria-labelledby="help-answer-title">
      <h3 id="help-answer-title" ref={resultHeading} tabIndex={-1}>{selected.question}</h3>
      <p>{selected.answer}</p>
      <ol>{selected.steps.map((step) => <li key={step}>{step}</li>)}</ol>
      <div className="editor-actions">
        <button type="button" onClick={() => open(selected.destination)}>{selected.action}</button>
        <a href={docs + selected.reference.path} target="_blank" rel="noreferrer">{selected.reference.label}</a>
      </div>
    </article>}
    {matches && matches.length > 1 && <div className="help-related">
      <p>Related questions</p>
      <ul>{matches.filter((topic) => topic.id !== selected?.id).map((topic) => <li key={topic.id}>
        <button type="button" onClick={() => choose(topic)}>{topic.question}</button>
      </li>)}</ul>
    </div>}
    <details>
      <summary>Browse common questions</summary>
      <ul className="help-questions">{helpTopics.map((topic) => <li key={topic.id}>
        <button type="button" onClick={() => { setMatches(undefined); choose(topic); }}>{topic.question}</button>
      </li>)}</ul>
    </details>
    <details>
      <summary>Open an AI help match</summary>
      <p>Use the optional help helper to find the closest included topic for a longer question.</p>
      <label htmlFor="rowvane-help-match">AI help match file</label>
      <input id="rowvane-help-match" type="file" accept=".json,application/json" onChange={(event) => void openMatch(event)} />
    </details>
  </section>;
}
