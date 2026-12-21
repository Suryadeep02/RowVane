import { validInt64 } from "./client.ts";

export function utcMicroseconds(value: string): string | undefined {
  if (validInt64(value)) return value;
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,6}))?Z$/.exec(value);
  if (!match || match[0] !== value) return undefined;
  const fraction = (match[2] ?? "").padEnd(6, "0");
  const stamp = `${match[1]}.${fraction.slice(0, 3)}Z`;
  const millis = Date.parse(stamp);
  // Date.parse can normalize an invalid calendar date. Require an exact round trip.
  if (!Number.isSafeInteger(millis) || new Date(millis).toISOString() !== stamp) return undefined;
  return (BigInt(millis) * 1000n + BigInt(fraction.slice(3))).toString();
}

export function utcTimestamp(value: string): string | undefined {
  if (!validInt64(value)) return undefined;
  const micros = BigInt(value);
  const remainder = (micros % 1000n + 1000n) % 1000n;
  const millis = (micros - remainder) / 1000n;
  if (millis < -62167219200000n || millis >= 253402300800000n) return undefined;
  return new Date(Number(millis)).toISOString().slice(0, -1) + remainder.toString().padStart(3, "0") + "Z";
}

export function utcInputHint(value: string): string {
  const micros = utcMicroseconds(value);
  if (micros !== undefined) {
    if (value !== micros) return `UTC microseconds ${micros}`;
    return utcTimestamp(micros) ?? "Exact UTC microseconds (outside the calendar display range).";
  }
  return "Enter UTC microseconds or a UTC date like 2026-01-01T12:00:00Z (up to six fractional digits).";
}
