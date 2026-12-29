import { useLayoutEffect, useRef } from "react";
import { createPortal } from "react-dom";
import type { Candidate } from "../lib/complete";

/** Where the word being typed is on the screen. */
export interface Anchor {
  left: number;
  top: number;
  bottom: number;
}

interface Props {
  id: string;
  items: readonly Candidate[];
  chosen: number;
  anchor: Anchor;
  onPick(index: number): void;
}

export function Completions({ id, items, chosen, anchor, onPick }: Props) {
  const list = useRef<HTMLUListElement>(null);

  // Under the word, or over it where there is no room.
  useLayoutEffect(() => {
    const { style, offsetWidth, offsetHeight, children } = list.current!;
    style.left = `${Math.max(4, Math.min(anchor.left, innerWidth - offsetWidth - 4))}px`;
    const fits = anchor.bottom + offsetHeight < innerHeight;
    style.top = `${fits ? anchor.bottom : Math.max(4, anchor.top - offsetHeight)}px`;
    children[chosen]?.scrollIntoView({ block: "nearest" });
  });

  return createPortal(
    <ul ref={list} id={id} className="completions" role="listbox">
      {items.map((item, i) => (
        <li
          key={`${item.label} ${item.detail}`}
          id={`${id}-${i}`}
          role="option"
          aria-selected={i === chosen}
          // Before the field loses the focus.
          onMouseDown={(event) => {
            event.preventDefault();
            onPick(i);
          }}
        >
          <b>{item.label}</b>
          <span>{item.detail}</span>
        </li>
      ))}
    </ul>,
    document.body,
  );
}
