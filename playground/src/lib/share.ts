// A script travels in the part of the address that is not sent to a server.

export function encode(script: string): string {
  const bytes = new TextEncoder().encode(script);
  return btoa(Array.from(bytes, (b) => String.fromCharCode(b)).join(""))
    .replaceAll("+", "-")
    .replaceAll("/", "_")
    .replaceAll("=", "");
}

/** The script in `hash`, if it is one of these. */
export function decode(hash: string): string | null {
  const match = hash.match(/^#s=([\w-]+)$/);
  if (!match) return null;
  try {
    const text = atob(match[1]!.replaceAll("-", "+").replaceAll("_", "/"));
    return new TextDecoder().decode(Uint8Array.from(text, (c) => c.charCodeAt(0)));
  } catch {
    return null;
  }
}
