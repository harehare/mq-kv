// Splits commands into coloured parts, by the same rules that run them: quotes
// may span lines, and a line that begins with `#` is a comment.

/** Name → { syntax, summary, options, subs }. Filled once the module is loaded. */
export const catalog = new Map();

const blank = () => ({ syntax: "", summary: "", options: new Set(), subs: new Map() });
const optionsIn = (syntax) => syntax.match(/(?<![\w.-])[A-Z][A-Z0-9_-]+(?![\w-])/g) ?? [];

export function load(flat) {
  for (let i = 0; i < flat.length; i += 3) {
    const [name, syntax, summary] = flat.slice(i, i + 3);
    const [command, sub] = name.split(" ");
    if (!catalog.has(command)) catalog.set(command, blank());
    const entry = catalog.get(command);
    const about = { syntax, summary, options: new Set(optionsIn(syntax)) };
    if (sub) entry.subs.set(sub, about);
    else Object.assign(entry, about);
  }
}

const isSpace = (c) => c === " " || c === "\t" || c === "\r" || c === "\n";

/**
 * The parts of `text`, which together are all of it, and the commands in it,
 * each a list of words.
 */
export function parse(text) {
  const parts = [];
  const commands = [];
  let words = [];
  let at = 0;

  const push = (type, start, end) => parts.push({ type, start, end });
  const close = (end) => {
    if (words.length) commands.push({ words, end });
    words = [];
  };

  while (at < text.length) {
    const start = at;
    const c = text[at];

    if (isSpace(c)) {
      if (c === "\n") close(at);
      at++;
      push("space", start, at);
      continue;
    }
    if (c === "#" && !words.length) {
      while (at < text.length && text[at] !== "\n") at++;
      push("comment", start, at);
      continue;
    }

    // A word, which may have quoted stretches in it.
    const word = { start, end: start, text: "", quoted: false, open: null };
    const stretches = [];
    while (at < text.length && !isSpace(text[at])) {
      const quote = text[at] === '"' || text[at] === "'" ? text[at] : null;
      const from = at;
      if (quote) {
        word.quoted = true;
        at++;
        while (at < text.length && text[at] !== quote) at += text[at] === "\\" ? 2 : 1;
        if (at >= text.length) word.open = quote;
        at = Math.min(at + 1, text.length);
      } else {
        while (at < text.length && !isSpace(text[at]) && text[at] !== '"' && text[at] !== "'") at++;
      }
      stretches.push({ quote, from, to: at });
    }
    word.end = at;
    word.text = text.slice(start, at);
    words.push(word);

    const type = kind(words);
    for (const s of stretches) push(s.quote ? "string" : type, s.from, s.to);
  }
  close(at);
  return { parts, commands };
}

/** The entry that describes `words`, and how many of them name it. */
export function describe(words) {
  const entry = catalog.get(words[0]?.text.toUpperCase());
  if (!entry) return null;
  const sub = entry.subs.get(words[1]?.text.toUpperCase());
  return sub ? { ...sub, named: 2 } : { ...entry, named: 1 };
}

function kind(words) {
  const index = words.length - 1;
  const { text } = words[index];
  if (index === 0) {
    // One that is still being typed is not wrong yet.
    const begun = [...catalog.keys()].some((name) => name.startsWith(text.toUpperCase()));
    return catalog.size && !begun ? "unknown" : "command";
  }
  const about = describe(words);
  if (!about) return "plain";
  if (index < about.named) return "command";
  // The first argument is nearly always the key, whatever it is called.
  if (about.options.has(text.toUpperCase()) && (index > about.named || !/^key\b/.test(about.syntax)))
    return "keyword";
  if (/^-?(\d+(\.\d+)?|inf)$/i.test(text)) return "number";
  if (index === about.named && /^key\b/.test(about.syntax)) return "key";
  return "plain";
}

/** Puts `text` into `target`, a span for each part that has a colour. */
export function paint(target, text) {
  const nodes = parse(text).parts.map(({ type, start, end }) => {
    const slice = text.slice(start, end);
    if (type === "space" || type === "plain") return document.createTextNode(slice);
    const span = document.createElement("span");
    span.className = `t-${type}`;
    span.textContent = slice;
    return span;
  });
  target.replaceChildren(...nodes);
}

/**
 * Shows `field`, a textarea or input, in colour: the same text is painted
 * behind it, and its own is made clear. Returns a function to paint again.
 */
export function highlight(field) {
  const under = document.createElement("pre");
  under.className = "under";
  under.setAttribute("aria-hidden", "true");
  const code = document.createElement("code");
  under.append(code);
  field.before(under);
  const scroll = () =>
    (code.style.transform = `translate(${-field.scrollLeft}px, ${-field.scrollTop}px)`);
  const update = () => {
    paint(code, field.value);
    // A last line with nothing on it takes its height all the same.
    code.append(" ");
    scroll();
  };
  field.addEventListener("input", update);
  field.addEventListener("scroll", scroll);
  // An input scrolls to its caret without saying so.
  field.addEventListener("keyup", scroll);
  field.addEventListener("click", scroll);
  update();
  return update;
}
