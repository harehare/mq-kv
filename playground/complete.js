// Offers command names, subcommands, options and keys while typing, and tells
// the arguments of the command the caret is in.

import { catalog, describe, parse } from "./highlight.js";

const SHOWN = 50;
const ruler = document.createElement("canvas").getContext("2d");

export const quote = (name) =>
  /^[^\s"'\\]+$/.test(name) ? name : `"${name.replace(/["\\]/g, "\\$&")}"`;

/** The command the caret is in, and the word being typed there. */
function context(text, caret) {
  // Only what is before the caret matters, so an open quote is seen as open.
  const before = text.slice(0, caret);
  const { commands, parts } = parse(before);
  const last = commands.at(-1);
  const inCommand = last && !before.slice(last.end).includes("\n");
  const words = inCommand ? [...last.words] : [];
  const tail = parts.at(-1);
  if (tail?.type === "comment") return null;
  const typing = words.at(-1)?.end === caret ? words.pop() : { start: caret, text: "", quoted: false };
  return { words, typing };
}

/** What may come next after `words`, beginning as `typed` does. */
function candidates(words, typed, keys) {
  const upper = typed.toUpperCase();
  // In the case that is being typed.
  const cased = (name) => (typed && typed === typed.toLowerCase() ? name.toLowerCase() : name);
  const named = (map) =>
    [...map]
      .filter(([name]) => name.startsWith(upper))
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([name, about]) => ({ label: name, insert: cased(name), detail: about.summary }));

  if (!words.length) return named(catalog);
  const command = catalog.get(words[0].text.toUpperCase());
  if (!command) return [];
  if (words.length === 1 && command.subs.size) return named(command.subs);

  const about = describe(words);
  const atKey = words.length === about.named && /^\[?key\b/.test(about.syntax);
  const keyed = keys()
    .filter(({ name }) => name.startsWith(typed))
    .map(({ name, type }) => ({ label: name, insert: quote(name), detail: type }));
  // Options only once something is typed, as they are not wanted everywhere.
  const options = typed
    ? [...about.options]
        .filter((name) => name.startsWith(upper))
        .map((name) => ({ label: name, insert: cased(name), detail: "option" }))
    : [];
  return atKey ? [...keyed, ...options] : [...options, ...keyed];
}

/**
 * Completes in `field`. `keys` gives the keys there are, and `hint` is where the
 * arguments of the command are told.
 */
export function complete(field, { keys, hint }) {
  const list = document.createElement("ul");
  list.className = "completions";
  list.id = `${field.id}-completions`;
  list.setAttribute("role", "listbox");
  list.hidden = true;
  document.body.append(list);
  field.setAttribute("aria-controls", list.id);
  field.setAttribute("aria-autocomplete", "list");

  let items = [];
  let chosen = 0;
  let typing;

  const close = () => {
    list.hidden = true;
    items = [];
    field.removeAttribute("aria-activedescendant");
  };

  function choose(index) {
    chosen = (index + items.length) % items.length;
    [...list.children].forEach((li, i) => li.setAttribute("aria-selected", i === chosen));
    list.children[chosen].scrollIntoView({ block: "nearest" });
    field.setAttribute("aria-activedescendant", list.children[chosen].id);
  }

  function accept() {
    const { insert } = items[chosen];
    const rest = field.value.slice(field.selectionStart);
    const space = /^\s/.test(rest) ? "" : " ";
    field.setRangeText(insert + space, typing.start, field.selectionStart, "end");
    close();
    field.dispatchEvent(new Event("input"));
  }

  function tell() {
    const found = context(field.value, field.selectionStart);
    const words = found ? [...found.words] : [];
    if (found?.typing.text) words.push(found.typing);
    const about = describe(words);
    if (!about) return hint.replaceChildren();
    const usage = document.createElement("code");
    const name = words.slice(0, about.named).map((w) => w.text.toUpperCase());
    usage.textContent = [...name, about.syntax].join(" ");
    hint.replaceChildren(usage, ` ${about.summary}`);
  }

  // Under the caret, or over it where there is no room. The font is fixed in
  // width but for wide characters, so the line up to the caret is measured.
  function place() {
    const style = getComputedStyle(field);
    ruler.font = style.font;
    const lines = field.value.slice(0, typing.start).split("\n");
    const box = field.getBoundingClientRect();
    const line = parseFloat(style.lineHeight) || 20;
    const single = field.tagName === "INPUT";
    const x = box.left + parseFloat(style.paddingLeft) + ruler.measureText(lines.at(-1)).width - field.scrollLeft;
    const top = single ? box.top : box.top + parseFloat(style.paddingTop) + (lines.length - 1) * line - field.scrollTop;
    const below = single ? box.bottom : top + line;
    list.style.left = `${Math.max(4, Math.min(x, innerWidth - list.offsetWidth - 4))}px`;
    const fits = below + list.offsetHeight < innerHeight;
    list.style.top = `${fits ? below : Math.max(4, top - list.offsetHeight)}px`;
  }

  function offer(asked) {
    const found = context(field.value, field.selectionStart);
    if (!found || found.typing.quoted || (!asked && !found.typing.text)) return close();
    typing = found.typing;
    items = candidates(found.words, typing.text, keys).slice(0, SHOWN);
    // Nothing to add to a word that is already whole.
    if (!items.length || (items.length === 1 && items[0].insert === typing.text)) return close();
    list.replaceChildren(
      ...items.map((item, i) => {
        const li = document.createElement("li");
        li.id = `${list.id}-${i}`;
        li.setAttribute("role", "option");
        const label = document.createElement("b");
        label.textContent = item.label;
        const detail = document.createElement("span");
        detail.textContent = item.detail;
        li.append(label, detail);
        // Before the field loses the focus.
        li.addEventListener("mousedown", (event) => {
          event.preventDefault();
          chosen = i;
          accept();
        });
        return li;
      }),
    );
    list.hidden = false;
    choose(0);
    place();
  }

  field.addEventListener("input", (event) => {
    // Only typing opens it, not what a program or a paste put there.
    if (event.inputType === "insertText" || event.inputType?.startsWith("delete")) offer(false);
    else close();
    tell();
  });
  field.addEventListener("keydown", (event) => {
    if (event.isComposing) return;
    if (event.ctrlKey && event.code === "Space") {
      event.preventDefault();
      return offer(true);
    }
    if (list.hidden || event.metaKey || event.ctrlKey) return;
    const whole = items[chosen].insert === typing.text;
    if (event.key === "ArrowDown") choose(chosen + 1);
    else if (event.key === "ArrowUp") choose(chosen - 1);
    else if (event.key === "Tab" && !event.shiftKey) accept();
    // Enter on a whole word does what Enter does.
    else if (event.key === "Enter" && !whole) accept();
    else if (event.key === "Escape") close();
    else {
      if (event.key === "Enter") close();
      return;
    }
    event.preventDefault();
    // So that the history of the line is not stepped through as well.
    event.stopImmediatePropagation();
  });
  field.addEventListener("keyup", (event) => {
    if (event.key.startsWith("Arrow") && list.hidden) tell();
  });
  field.addEventListener("click", () => {
    close();
    tell();
  });
  field.addEventListener("blur", close);
  field.addEventListener("scroll", close);
}
