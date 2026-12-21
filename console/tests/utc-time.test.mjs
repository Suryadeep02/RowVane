import assert from "node:assert/strict";
import test from "node:test";
import { utcMicroseconds, utcTimestamp } from "../src/utc-time.ts";

test("UTC input preserves exact signed microseconds across seconds and leap days", () => {
  for (const [date, micros, displayed] of [
    ["1970-01-01T00:00:00Z", "0", "1970-01-01T00:00:00.000000Z"],
    ["1969-12-31T23:59:59.999999Z", "-1", "1969-12-31T23:59:59.999999Z"],
    ["1969-12-31T23:59:59.000001Z", "-999999", "1969-12-31T23:59:59.000001Z"],
    ["2000-02-29T00:00:00.12Z", "951782400120000", "2000-02-29T00:00:00.120000Z"],
    ["0000-01-01T00:00:00Z", "-62167219200000000", "0000-01-01T00:00:00.000000Z"],
    ["9999-12-31T23:59:59.999999Z", "253402300799999999", "9999-12-31T23:59:59.999999Z"],
  ]) {
    assert.equal(utcMicroseconds(date), micros);
    assert.equal(utcMicroseconds(micros), micros);
    assert.equal(utcTimestamp(micros), displayed);
    assert.equal(utcMicroseconds(displayed), micros);
  }
});

test("invalid dates, local times, alternate spellings and excess precision are refused", () => {
  for (const value of ["", "-0", "01", "1e3", " 1", "1\n", "9223372036854775808",
    "-9223372036854775809", "1900-02-29T00:00:00Z", "2024-02-30T00:00:00Z",
    "2024-01-01T24:00:00Z", "2024-01-01T00:00:60Z", "2024-01-01T00:00:00",
    "2024-01-01T00:00:00+00:00", "2024-01-01T00:00:00.1234567Z", "2024-01-01T00:00:00Z\n"]) {
    assert.equal(utcMicroseconds(value), undefined, value);
  }
});

test("the full integer range remains available beyond four-digit years", () => {
  for (const value of ["-9223372036854775808", "9223372036854775807", "253402300800000000", "-62167219200000001"]) {
    assert.equal(utcMicroseconds(value), value);
    assert.equal(utcTimestamp(value), undefined);
  }
});
