import topics from "../../examples/help-topics.json" with { type: "json" };

export const helpTopics = topics;
export type HelpTopic = (typeof helpTopics)[number];
const ignored = new Set(["a", "an", "and", "are", "be", "can", "do", "does", "for", "how", "i", "in", "is",
  "it", "my", "of", "or", "rowvane", "should", "the", "to", "use", "what", "when", "where", "why", "with", "your"]);
const introductoryQuestions = new Set(["what is rowvane", "what does rowvane do", "how does rowvane work"]);

function words(text: string): string[] {
  return text.toLowerCase().normalize("NFKD").replace(/\p{Mark}/gu, "").match(/[a-z0-9]+/g) ?? [];
}

export function findHelp(question: string): HelpTopic[] {
  const tokens = words(question.slice(0, 300));
  if (introductoryQuestions.has(tokens.join(" "))) return helpTopics.filter((topic) => topic.id === "start");
  const query = new Set(tokens.filter((word) => !ignored.has(word)));
  return helpTopics.map((topic) => {
    const score = topic.terms.reduce((points, phrase) => {
      const terms = words(phrase).filter((word) => !ignored.has(word));
      if (terms.length && terms.every((term) => query.has(term))) return points + 2 + terms.length;
      return points;
    }, 0);
    return { topic, score };
  }).filter(({ score }) => score > 0).sort((left, right) => right.score - left.score)
    .slice(0, 3).map(({ topic }) => topic);
}

export async function readHelpMatch(file: Pick<File, "size" | "arrayBuffer">): Promise<HelpTopic | undefined> {
  if (file.size < 1 || file.size > 1_024) throw new Error("The help match file exceeds the allowed size or is empty.");
  try {
    const bytes = await file.arrayBuffer();
    if (bytes.byteLength !== file.size) throw new Error();
    const item = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
    if (!item || item.format !== "rowvane-help-match-v1" || Object.keys(item).length !== 2) throw new Error();
    if (item.topic_id === null) return;
    const found = helpTopics.find((topic) => topic.id === item.topic_id);
    if (!found) throw new Error();
    return found;
  } catch {
    throw new Error("Choose a valid RowVane AI help match.");
  }
}
