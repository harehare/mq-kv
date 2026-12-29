import { describe as suite, expect, test } from "vitest";
import { candidates, context, quote, usage } from "./complete";
import { parse, readCatalog } from "./syntax";

const catalog = readCatalog([
  "SET", "key value [EX seconds | KEEPTTL]", "Sets the string.",
  "GET", "key", "Tells the string.",
  "XGROUP CREATE", "key group id", "Creates a group.",
]);

const offered = (text: string, keys: string[] = []) => {
  const found = context(catalog, text, text.length)!;
  return candidates(
    catalog,
    found,
    keys.map((name) => ({ name, type: "string" })),
  ).map((c) => c.insert);
};

suite("parse", () => {
  const types = (text: string) =>
    parse(catalog, text)
      .parts.filter((p) => p.type !== "space")
      .map((p) => [p.type, text.slice(p.start, p.end)]);

  test("colours by the place of a word", () => {
    expect(types('set k "a b" EX 10')).toEqual([
      ["command", "set"],
      ["key", "k"],
      ["string", '"a b"'],
      ["keyword", "EX"],
      ["number", "10"],
    ]);
  });

  test("keeps a quote open over lines, where # is no comment", () => {
    expect(types('# c "\nGET "a\n# b"\nNOPE')).toEqual([
      ["comment", '# c "'],
      ["command", "GET"],
      ["string", '"a\n# b"'],
      ["unknown", "NOPE"],
    ]);
  });

  test("covers the whole text", () => {
    const text = "  GET\t'x\\' y' \n\n#z\nSE";
    const { parts } = parse(catalog, text);
    expect(parts.map((p) => text.slice(p.start, p.end)).join("")).toBe(text);
  });
});

suite("candidates", () => {
  test("offers commands, subcommands, keys and options", () => {
    expect(offered("g")).toEqual(["get"]);
    expect(offered("XGROUP ")).toEqual(["CREATE"]);
    expect(offered("GET ", ["a b"])).toEqual(['"a b"']);
    expect(offered("SET k v K")).toEqual(["KEEPTTL"]);
  });

  test("offers nothing in a comment", () => {
    expect(context(catalog, "# ge", 4)).toBeNull();
  });

  test("tells the usage of the command at the caret", () => {
    expect(usage(catalog, "GET a\nxgroup create k", 22)?.usage).toBe("XGROUP CREATE key group id");
    expect(usage(catalog, "", 0)).toBeNull();
  });

  test("quotes a name that needs it", () => {
    expect(quote("a")).toBe("a");
    expect(quote('a "b"')).toBe('"a \\"b\\""');
  });
});
