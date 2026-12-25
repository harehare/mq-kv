/// Matches the class at the start of `pattern`, which follows a `[`. Returns
/// whether `c` is in it and how much of the pattern it took, `]` included.
/// An unclosed class runs to the end of the pattern.
fn class(pattern: &[u8], c: u8) -> (bool, usize) {
    let negated = pattern.first() == Some(&b'^');
    let mut at = usize::from(negated);
    let mut found = false;

    while let Some(&first) = pattern.get(at) {
        match (first, pattern.get(at + 1), pattern.get(at + 2)) {
            (b']', ..) => return (found != negated, at + 1),
            (b'\\', Some(&literal), _) => {
                found |= literal == c;
                at += 2;
            }
            (from, Some(b'-'), Some(&to)) if to != b']' => {
                found |= (from.min(to)..=from.max(to)).contains(&c);
                at += 3;
            }
            _ => {
                found |= first == c;
                at += 1;
            }
        }
    }

    (found != negated, at)
}

/// Matches `*`, `?`, `[a-z]`, `[^a]` and `\` escapes.
pub fn matches(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0, 0);
    // Where to resume after the last `*`.
    let mut star: Option<(usize, usize)> = None;

    while t < text.len() {
        match pattern.get(p) {
            Some(b'*') => {
                star = Some((p + 1, t));
                p += 1;
                continue;
            }
            Some(b'?') => {
                p += 1;
                t += 1;
                continue;
            }
            Some(b'[') => {
                let (found, width) = class(&pattern[p + 1..], text[t]);

                if found {
                    p += 1 + width;
                    t += 1;
                    continue;
                }
            }
            Some(&c) => {
                let (literal, width) = match (c, pattern.get(p + 1)) {
                    (b'\\', Some(&next)) => (next, 2),
                    _ => (c, 1),
                };

                if literal == text[t] {
                    p += width;
                    t += 1;
                    continue;
                }
            }
            None => {}
        }

        let Some((after, from)) = star else {
            return false;
        };

        p = after;
        t = from + 1;
        star = Some((after, t));
    }

    pattern[p..].iter().all(|&c| c == b'*')
}

#[cfg(test)]
mod tests {
    use super::matches;

    #[test]
    fn patterns() {
        for (p, t) in [
            ("*", ""),
            ("a*c", "abbbc"),
            ("a?c", "abc"),
            ("*ab", "aab"),
            (r"a\*", "a*"),
            ("h[ae]llo", "hello"),
            ("h[^e]llo", "hallo"),
            ("k[0-9]*", "k42"),
            ("k[9-0]", "k4"),
            (r"a[\]]", "a]"),
            ("a[b-]", "a-"),
            ("a[bc", "ac"),
        ] {
            assert!(matches(p.as_bytes(), t.as_bytes()), "{p} {t}");
        }

        for (p, t) in [
            ("", "a"),
            ("a?", "a"),
            ("a*c", "abd"),
            (r"a\*", "ab"),
            ("h[ae]llo", "hillo"),
            ("h[^e]llo", "hello"),
            ("k[0-9]", "kx"),
            ("a[]", "a"),
        ] {
            assert!(!matches(p.as_bytes(), t.as_bytes()), "{p} {t}");
        }
    }
}
