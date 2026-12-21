export const pages = ["Overview", "Workspace", "Sources", "Trace", "Recovery lab", "Evidence", "Help"] as const;
export type Page = (typeof pages)[number];

const groups: { name: string; items: Page[] }[] = [
  { name: "Data workspace", items: ["Overview", "Workspace", "Sources"] },
  { name: "Operations", items: ["Trace", "Recovery lab", "Evidence"] },
  { name: "Support", items: ["Help"] },
];

export const pageDescriptions: Record<Page, string> = {
  Overview: "See workspace activity, current status and the next step.",
  Workspace: "Explore tables, build SQL reports and check live results.",
  Sources: "Inspect connected feeds, delivery progress and report readiness.",
  Trace: "Follow committed changes and inspect recorded activity.",
  "Recovery lab": "Review recovery status and evidence before resuming writes.",
  Evidence: "Review local reports, comparisons, audits and capacity experiments.",
  Help: "Find practical answers about setup, integrations and everyday operations.",
};

export function Brand() {
  return <span className="brand"><span className="brand-mark" aria-hidden="true"><i /><i /><i /></span>RowVane</span>;
}

export function WorkspaceNavigation({ page, open }: { page: Page; open: (page: Page) => void }) {
  return <nav className="workspace-nav" aria-label="Workspace">
    {groups.map((group) => <div className="nav-group" key={group.name} role="group" aria-label={group.name}>
      <p className="nav-group-label" aria-hidden="true">{group.name}</p>
      {group.items.map((item) => (
        <button key={item} type="button" aria-current={page === item ? "page" : undefined} onClick={() => open(item)}>
          {item}
        </button>
      ))}
    </div>)}
  </nav>;
}

export type SectionLink = { label: string; id: string };

export function SectionLinks({ links }: { links: SectionLink[] }) {
  if (links.length === 0) return null;
  return <nav className="section-links" aria-label="On this page">
    <span aria-hidden="true">On this page</span>
    {links.map(({ id, label }) => <a key={id} href={"#" + id} onClick={(event) => {
      const target = document.getElementById(id);
      if (!target) return;
      event.preventDefault();
      if (target instanceof HTMLDetailsElement) {
        target.open = true;
        target.querySelector("summary")?.focus({ preventScroll: true });
      } else {
        target.focus({ preventScroll: true });
      }
      target.scrollIntoView({ block: "start" });
    }}>{label}</a>)}
  </nav>;
}
