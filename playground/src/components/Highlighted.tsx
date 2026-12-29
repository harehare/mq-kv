import { createContext, useContext, useMemo } from "react";
import { parse, type Catalog } from "../lib/syntax";

/** Empty until the module is loaded. */
export const CatalogContext = createContext<Catalog>(new Map());

export function Highlighted({ text }: { text: string }) {
  const catalog = useContext(CatalogContext);
  const parts = useMemo(() => parse(catalog, text).parts, [catalog, text]);
  return parts.map(({ type, start, end }) =>
    type === "space" || type === "plain" ? (
      text.slice(start, end)
    ) : (
      <span key={start} className={`t-${type}`}>
        {text.slice(start, end)}
      </span>
    ),
  );
}
