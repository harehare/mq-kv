// A textarea or input shown in colour, which completes what is typed in it: the
// same text is painted behind the field, and the field's own is made clear.

import { useContext, useId, useLayoutEffect, useRef, useState } from "react";
import type { ChangeEvent, KeyboardEvent } from "react";
import { candidates, context, usage, type Candidate, type Key, type Usage } from "../lib/complete";
import { Completions, type Anchor } from "./Completions";
import { CatalogContext, Highlighted } from "./Highlighted";

const SHOWN = 50;
const ruler = document.createElement("canvas").getContext("2d")!;

type Field = HTMLTextAreaElement & HTMLInputElement;

interface Props {
  multiline?: boolean;
  id: string;
  label: string;
  value: string;
  placeholder?: string;
  disabled?: boolean;
  keys: readonly Key[];
  onChange(value: string): void;
  /** Told the usage of the command at the caret. */
  onUsage(usage: Usage | null): void;
  /** Keys that completion did not take. */
  onKeyDown?(event: KeyboardEvent): void;
}

interface Open {
  items: Candidate[];
  chosen: number;
  start: number;
  typed: string;
  anchor: Anchor;
}

// The font is fixed in width but for wide characters, so the line up to the
// word is measured.
function locate(field: Field, start: number): Anchor {
  const style = getComputedStyle(field);
  ruler.font = style.font;
  const lines = field.value.slice(0, start).split("\n");
  const box = field.getBoundingClientRect();
  const height = parseFloat(style.lineHeight) || 20;
  const left =
    box.left + parseFloat(style.paddingLeft) + ruler.measureText(lines.at(-1)!).width - field.scrollLeft;
  if (field.tagName === "INPUT") return { left, top: box.top, bottom: box.bottom };
  const top = box.top + parseFloat(style.paddingTop) + (lines.length - 1) * height - field.scrollTop;
  return { left, top, bottom: top + height };
}

export function CodeField({ multiline, value, keys, onChange, onUsage, onKeyDown, ...props }: Props) {
  const catalog = useContext(CatalogContext);
  const field = useRef<Field>(null);
  const painted = useRef<HTMLElement>(null);
  const caret = useRef<number | null>(null);
  const [open, setOpen] = useState<Open | null>(null);
  const list = useId();

  const scroll = () => {
    const { scrollLeft, scrollTop } = field.current!;
    painted.current!.style.transform = `translate(${-scrollLeft}px, ${-scrollTop}px)`;
  };

  useLayoutEffect(() => {
    if (caret.current !== null) {
      field.current!.setSelectionRange(caret.current, caret.current);
      caret.current = null;
    }
    scroll();
  }, [value]);

  const tell = (text: string, at: number) => onUsage(usage(catalog, text, at));

  function offer(text: string, at: number, asked: boolean) {
    const found = context(catalog, text, at);
    if (!found || found.typing.quoted || (!asked && !found.typing.text)) return setOpen(null);
    const items = candidates(catalog, found, keys).slice(0, SHOWN);
    const { start, text: typed } = found.typing;
    // Nothing to add to a word that is already whole.
    if (!items.length || (items.length === 1 && items[0]!.insert === typed)) return setOpen(null);
    setOpen({ items, chosen: 0, start, typed, anchor: locate(field.current!, start) });
  }

  function accept({ items, start }: Open, index: number) {
    const rest = value.slice(field.current!.selectionStart!);
    const insert = items[index]!.insert + (/^\s/.test(rest) ? "" : " ");
    const text = value.slice(0, start) + insert + rest;
    caret.current = start + insert.length;
    setOpen(null);
    onChange(text);
    tell(text, caret.current);
  }

  function change(event: ChangeEvent<Field>) {
    const { value: text, selectionStart } = event.target;
    const type = (event.nativeEvent as InputEvent).inputType;
    onChange(text);
    // The list is for typing, not for what a paste put there.
    if (type === "insertText" || type?.startsWith("delete")) {
      // The field has the new text before React does.
      offer(text, selectionStart!, false);
    } else setOpen(null);
    tell(text, selectionStart!);
  }

  function keyDown(event: KeyboardEvent<Field>) {
    if (event.nativeEvent.isComposing) return;
    if (event.ctrlKey && event.code === "Space") {
      event.preventDefault();
      return offer(value, event.currentTarget.selectionStart!, true);
    }
    if (!open || event.metaKey || event.ctrlKey) return onKeyDown?.(event);
    const step = { ArrowDown: 1, ArrowUp: -1 }[event.key];
    if (step) {
      setOpen({ ...open, chosen: (open.chosen + step + open.items.length) % open.items.length });
    } else if (event.key === "Tab" && !event.shiftKey) accept(open, open.chosen);
    // Enter on a whole word does what Enter does.
    else if (event.key === "Enter" && open.items[open.chosen]!.insert !== open.typed) accept(open, open.chosen);
    else if (event.key === "Escape") setOpen(null);
    else {
      if (event.key === "Enter") setOpen(null);
      return onKeyDown?.(event);
    }
    event.preventDefault();
  }

  const Tag = (multiline ? "textarea" : "input") as "textarea";

  return (
    <div className="editor">
      <pre className="under" aria-hidden="true">
        {/* A last line with nothing on it takes its height all the same. */}
        <code ref={painted}>
          <Highlighted text={value} />{" "}
        </code>
      </pre>
      <Tag
        {...props}
        ref={field}
        value={value}
        aria-label={props.label}
        aria-autocomplete="list"
        aria-controls={open ? list : undefined}
        aria-activedescendant={open ? `${list}-${open.chosen}` : undefined}
        autoComplete="off"
        autoCapitalize="off"
        spellCheck={false}
        onChange={change as never}
        onKeyDown={keyDown as never}
        onKeyUp={(event) => {
          // An input scrolls to its caret without saying so.
          scroll();
          if (event.key.startsWith("Arrow") && !open) tell(value, event.currentTarget.selectionStart);
        }}
        onClick={(event) => {
          scroll();
          setOpen(null);
          tell(value, event.currentTarget.selectionStart);
        }}
        onBlur={() => setOpen(null)}
        onScroll={() => {
          scroll();
          setOpen(null);
        }}
      />
      {open && <Completions id={list} {...open} onPick={(i) => accept(open, i)} />}
    </div>
  );
}
