// Splits commands into parts to colour, by the same rules that run them: quotes
// may span lines, and a line that begins with `#` is a comment.

export interface About {
  /** The arguments, as the documentation writes them. */
  syntax: string;
  summary: string;
  /** The words among them that are sent as they are. */
  options: ReadonlySet<string>;
}

export interface Entry extends About {
  subs: Map<string, About>;
}

export type Catalog = ReadonlyMap<string, Entry>;

export type PartType =
  | "space"
  | "comment"
  | "command"
  | "unknown"
  | "keyword"
  | "string"
  | "number"
  | "key"
  | "plain";

export interface Part {
  type: PartType;
  start: number;
  end: number;
}

export interface Word {
  start: number;
  end: number;
  text: string;
  quoted: boolean;
}

export interface Line {
  words: Word[];
  end: number;
}

const optionsIn = (syntax: string) => syntax.match(/(?<![\w.-])[A-Z][A-Z0-9_-]+(?![\w-])/g) ?? [];

const about = (syntax = "", summary = ""): About => ({
  syntax,
  summary,
  options: new Set(optionsIn(syntax)),
});

/** Reads name, arguments and summary in turn, as the module lists them. */
export function readCatalog(flat: readonly string[]): Catalog {
  const catalog = new Map<string, Entry>();
  for (let i = 0; i + 2 < flat.length; i += 3) {
    const [name, syntax, summary] = flat.slice(i, i + 3) as [string, string, string];
    const [command, sub] = name.split(" ") as [string, string?];
    const entry = catalog.get(command) ?? { ...about(), subs: new Map<string, About>() };
    catalog.set(command, entry);
    if (sub) entry.subs.set(sub, about(syntax, summary));
    else Object.assign(entry, about(syntax, summary));
  }
  return catalog;
}

/** The entry that describes `words`, and how many of them name it. */
export function describe(catalog: Catalog, words: readonly Word[]) {
  const entry = catalog.get(words[0]?.text.toUpperCase() ?? "");
  if (!entry) return null;
  const sub = entry.subs.get(words[1]?.text.toUpperCase() ?? "");
  return sub ? { ...sub, named: 2 } : { ...entry, named: 1 };
}

function kind(catalog: Catalog, words: readonly Word[]): PartType {
  const index = words.length - 1;
  const text = words[index]!.text;
  const upper = text.toUpperCase();
  if (index === 0) {
    // One that is still being typed is not wrong yet.
    const begun = [...catalog.keys()].some((name) => name.startsWith(upper));
    return catalog.size && !begun ? "unknown" : "command";
  }
  const found = describe(catalog, words);
  if (!found) return "plain";
  if (index < found.named) return "command";
  const takesKey = /^\[?key\b/.test(found.syntax);
  // The first argument is nearly always the key, whatever it is called.
  if (found.options.has(upper) && (index > found.named || !takesKey)) return "keyword";
  if (/^-?(\d+(\.\d+)?|inf)$/i.test(text)) return "number";
  if (index === found.named && takesKey) return "key";
  return "plain";
}

const isSpace = (c: string | undefined) => c === " " || c === "\t" || c === "\r" || c === "\n";
const isQuote = (c: string | undefined) => c === '"' || c === "'";

/** The parts of `text`, which together are all of it, and its commands. */
export function parse(catalog: Catalog, text: string): { parts: Part[]; lines: Line[] } {
  const parts: Part[] = [];
  const lines: Line[] = [];
  let words: Word[] = [];
  let at = 0;

  const close = (end: number) => {
    if (words.length) lines.push({ words, end });
    words = [];
  };

  while (at < text.length) {
    const start = at;
    const c = text[at];

    if (isSpace(c)) {
      if (c === "\n") close(at);
      at++;
      parts.push({ type: "space", start, end: at });
      continue;
    }
    if (c === "#" && !words.length) {
      while (at < text.length && text[at] !== "\n") at++;
      parts.push({ type: "comment", start, end: at });
      continue;
    }

    // A word, which may have quoted stretches in it.
    const stretches: { quoted: boolean; start: number; end: number }[] = [];
    while (at < text.length && !isSpace(text[at])) {
      const from = at;
      const quote = isQuote(text[at]) ? text[at] : null;
      if (quote) {
        at++;
        while (at < text.length && text[at] !== quote) at += text[at] === "\\" ? 2 : 1;
        at = Math.min(at + 1, text.length);
      } else {
        while (at < text.length && !isSpace(text[at]) && !isQuote(text[at])) at++;
      }
      stretches.push({ quoted: quote !== null, start: from, end: at });
    }
    words.push({
      start,
      end: at,
      text: text.slice(start, at),
      quoted: stretches.some((s) => s.quoted),
    });

    const type = kind(catalog, words);
    for (const s of stretches) parts.push({ type: s.quoted ? "string" : type, start: s.start, end: s.end });
  }
  close(at);
  return { parts, lines };
}
