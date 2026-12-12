export type CheckpointProfile = {
  cut: string;
  generation: string;
  trigger: "manual" | "automatic";
  already_current: boolean;
  elapsed_nanos: string;
  phases: {
    prepare_nanos: string;
    pending_retirement_nanos: string | null;
    retained_verify_nanos: string | null;
    candidate: { write_nanos: string | null; verify_nanos: string; verification: "digest" | "reconstructed" } | null;
    publish_nanos: string | null;
    retire_nanos: string | null;
  };
};

const MAX_U64 = (1n << 64n) - 1n;

function decimal(value: unknown): value is string {
  return typeof value === "string" && /^(0|[1-9][0-9]{0,19})$/.test(value) && BigInt(value) <= MAX_U64;
}

function fields(value: unknown, ...keys: string[]): Record<string, unknown> | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value) ||
      Object.keys(value).length !== keys.length || !keys.every((key) => Object.hasOwn(value, key))) return;
  return value as Record<string, unknown>;
}

export function parseCheckpointProfile(value: unknown): CheckpointProfile | undefined {
  const profile = fields(value, "cut", "generation", "trigger", "already_current", "elapsed_nanos", "phases");
  if (!profile || !decimal(profile.cut) || !decimal(profile.generation) || profile.generation === "0" ||
      (profile.trigger !== "manual" && profile.trigger !== "automatic") || typeof profile.already_current !== "boolean" ||
      !decimal(profile.elapsed_nanos)) return;

  const phases = fields(profile.phases, "prepare_nanos", "pending_retirement_nanos", "retained_verify_nanos",
    "candidate", "publish_nanos", "retire_nanos");
  if (!phases || !decimal(phases.prepare_nanos)) return;
  const optional = [phases.pending_retirement_nanos, phases.retained_verify_nanos, phases.publish_nanos, phases.retire_nanos];
  let elapsed = BigInt(phases.prepare_nanos);
  for (const phase of optional) {
    if (phase === null) continue;
    if (!decimal(phase)) return;
    elapsed += BigInt(phase);
  }
  if (profile.already_current) {
    if (phases.candidate !== null || phases.publish_nanos !== null) return;
  } else {
    const candidate = fields(phases.candidate, "write_nanos", "verify_nanos", "verification");
    if (!candidate || phases.publish_nanos === null || phases.retained_verify_nanos === null || !decimal(candidate.verify_nanos) ||
        (candidate.write_nanos !== null && !decimal(candidate.write_nanos)) ||
        (candidate.verification !== "digest" && candidate.verification !== "reconstructed")) return;
    elapsed += BigInt(candidate.verify_nanos) + BigInt(candidate.write_nanos ?? "0");
  }
  if (elapsed <= BigInt(profile.elapsed_nanos)) return profile as CheckpointProfile;
}

export const checkpointTimes: { label: string; nanos: (profile: CheckpointProfile) => string | null }[] = [
  { label: "Writer storage time", nanos: (profile) => profile.elapsed_nanos },
  { label: "Preparation", nanos: (profile) => profile.phases.prepare_nanos },
  { label: "Finish pending retirement", nanos: (profile) => profile.phases.pending_retirement_nanos },
  { label: "Verify retained generation", nanos: (profile) => profile.phases.retained_verify_nanos },
  { label: "Write candidate", nanos: (profile) => profile.phases.candidate?.write_nanos ?? null },
  { label: "Verify candidate", nanos: (profile) => profile.phases.candidate?.verify_nanos ?? null },
  { label: "Synchronize and publish", nanos: (profile) => profile.phases.publish_nanos },
  { label: "Retire old files", nanos: (profile) => profile.phases.retire_nanos },
];

const formatMillis = new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 });

export function checkpointMillis(nanos: string | null): string {
  if (nanos === null) return "—";
  const duration = Number(nanos) / 1_000_000;
  return duration > 0 && duration < 0.001 ? "<0.001 ms" : `${formatMillis.format(duration)} ms`;
}
