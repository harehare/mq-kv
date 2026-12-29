// What to offer while a command is typed.

import { describe, parse, type About, type Catalog, type Word } from "./syntax";

export interface Key {
  type: string;
  name: string;
}

export interface Candidate {
  label: string;
  insert: string;
  detail: string;
}

/** The command the caret is in, and the word being typed there. */
export interface Context {
  words: Word[];
  typing: Word;
}

export const quote = (name: string) =>
  /^[^\s"'\\]+$/.test(name) ? name : `"${name.replace(/["\\]/g, "\\$&")}"`;

/** `null` where the caret is in a comment. */
export function context(catalog: Catalog, text: string, caret: number): Context | null {
  // Only what is before the caret matters, so an open quote is seen as open.
  const before = text.slice(0, caret);
  const { lines, parts } = parse(catalog, before);
  if (parts.at(-1)?.type === "comment") return null;
  const last = lines.at(-1);
  const words = last && !before.slice(last.end).includes("\n") ? [...last.words] : [];
  const typing =
    words.at(-1)?.end === caret ? words.pop()! : { start: caret, end: caret, text: "", quoted: false };
  return { words, typing };
}

/** What may come next, beginning as the word being typed does. */
export function candidates(catalog: Catalog, { words, typing }: Context, keys: readonly Key[]): Candidate[] {
  const typed = typing.text;
  const upper = typed.toUpperCase();
  // In the case that is being typed.
  const cased = (name: string) => (typed && typed === typed.toLowerCase() ? name.toLowerCase() : name);
  const named = (map: ReadonlyMap<string, About>) =>
    [...map]
      .filter(([name]) => name.startsWith(upper))
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([name, about]) => ({ label: name, insert: cased(name), detail: about.summary }));

  if (!words.length) return named(catalog);
  const command = catalog.get(words[0]!.text.toUpperCase());
  if (!command) return [];
  if (words.length === 1 && command.subs.size) return named(command.subs);

  const found = describe(catalog, words)!;
  const atKey = words.length === found.named && /^\[?key\b/.test(found.syntax);
  const keyed = keys
    .filter(({ name }) => name.startsWith(typed))
    .map(({ name, type }) => ({ label: name, insert: quote(name), detail: type }));
  // Options only once something is typed, as they are not wanted everywhere.
  const options = typed
    ? [...found.options]
        .filter((name) => name.startsWith(upper))
        .map((name) => ({ label: name, insert: cased(name), detail: "option" }))
    : [];
  return atKey ? [...keyed, ...options] : [...options, ...keyed];
}

/** The usage of the command at the caret, for the line that tells it. */
export function usage(catalog: Catalog, text: string, caret: number) {
  const found = context(catalog, text, caret);
  if (!found) return null;
  const words = found.typing.text ? [...found.words, found.typing] : found.words;
  const about = describe(catalog, words);
  if (!about) return null;
  const name = words.slice(0, about.named).map((w) => w.text.toUpperCase());
  return { usage: [...name, about.syntax].join(" "), summary: about.summary };
}

export type Usage = NonNullable<ReturnType<typeof usage>>;
