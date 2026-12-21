import { useId, useState } from "react";
import { validInt64, validText } from "./client.ts";
import type { TableKey } from "./client.ts";

function textKey(input: string, json: boolean): string | undefined {
  if (!json) return validText(input) ? input : undefined;
  try {
    const value: unknown = JSON.parse(input);
    return typeof value === "string" && validText(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

export function ExactKeyForm({ type, pending, action, onEdit, onKey, onAfter, label = "Exact primary key" }: {
  type: TableKey["type"];
  pending: boolean;
  action: string;
  label?: string;
  onEdit: () => void;
  onKey: (key: TableKey) => void;
  onAfter?: (key: TableKey) => void;
}) {
  const inputId = useId();
  const [input, setInput] = useState("");
  const [json, setJson] = useState(false);
  const value = type === "int64" ? (validInt64(input) ? input : undefined) : textKey(input, json);

  function edit(value: string) {
    onEdit();
    setInput(value);
  }

  return <form className="source-key-form" onSubmit={(event) => {
    event.preventDefault();
    if (!pending && value !== undefined) onKey({ type, value });
  }}>
    <div className="typed-field">
      <label htmlFor={inputId}>{label}</label>
      {type === "text"
        ? <textarea id={inputId} autoComplete="off" spellCheck={false} rows={2}
            value={input} onChange={(event) => edit(event.target.value)} />
        : <input id={inputId} autoComplete="off" spellCheck={false} type="text"
            value={input} onChange={(event) => edit(event.target.value)} />}
    </div>
    {type === "text" && <label className="editor-actions">
      <input type="checkbox" checked={json} onChange={(event) => {
        setJson(event.target.checked);
        edit("");
      }} />
      Enter a JSON string
    </label>}
    <div className="editor-actions">
      <button type="submit" disabled={pending || value === undefined}>{action}</button>
      {onAfter && <button type="button" disabled={pending || value === undefined}
        onClick={() => value !== undefined && onAfter({ type, value })}>Browse after key</button>}
      {value === undefined && input !== "" && <span>{type === "int64"
        ? "Enter an exact signed 64-bit integer."
        : json ? "Enter a quoted JSON string with up to 16 KiB of UTF-8 text."
        : "A text key can use up to 16 KiB of UTF-8."}</span>}
    </div>
  </form>;
}
