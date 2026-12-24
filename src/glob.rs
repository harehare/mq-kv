/// Matches `*`, `?` and `\` escapes. Character classes are not supported.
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
        ] {
            assert!(matches(p.as_bytes(), t.as_bytes()), "{p} {t}");
        }

        for (p, t) in [("", "a"), ("a?", "a"), ("a*c", "abd"), (r"a\*", "ab")] {
            assert!(!matches(p.as_bytes(), t.as_bytes()), "{p} {t}");
        }
    }
}
