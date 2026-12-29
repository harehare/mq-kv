import { expect, test } from "vitest";
import { decode, encode } from "./share";

test("a script comes back as it was", () => {
  const script = 'SET k "値 ✓"\nGET k\n';
  expect(decode(`#s=${encode(script)}`)).toBe(script);
  expect(decode("#other")).toBeNull();
});
