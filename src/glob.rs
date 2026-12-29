use memchr::memmem;

/// Starts tried together by `find`.
const WINDOW: usize = 4096;

/// Reads the class at the start of `pattern`, which follows a `[`, handing `each`
/// the ranges in it. Returns whether it is negated and how much of the pattern it
/// took, `]` included. An unclosed class runs to the end of the pattern.
fn class(pattern: &[u8], mut each: impl FnMut(u8, u8)) -> (bool, usize) {
    let negated = pattern.first() == Some(&b'^');
    let mut at = usize::from(negated);

    while let Some(&first) = pattern.get(at) {
        match (first, pattern.get(at + 1), pattern.get(at + 2)) {
            (b']', ..) => return (negated, at + 1),
            (b'\\', Some(&literal), _) => {
                each(literal, literal);
                at += 2;
            }
            (from, Some(b'-'), Some(&to)) if to != b']' => {
                each(from.min(to), from.max(to));
                at += 3;
            }
            _ => {
                each(first, first);
                at += 1;
            }
        }
    }

    (negated, at)
}

/// Matches `*`, `?`, `[a-z]`, `[^a]` and `\` escapes.
pub fn matches(pattern: &[u8], text: &[u8]) -> bool {
    // Far more than most need, and in proportion to what was sent.
    matches_within(pattern, text, 4096 + 16 * (pattern.len() + text.len()))
}

/// Tries what a `*` may stand for one after another, which is quick unless much
/// of the pattern fits in many places. After `steps` it leaves the rest to
/// `matches_rest`.
fn matches_within(pattern: &[u8], text: &[u8], steps: usize) -> bool {
    let (mut p, mut t) = (0, 0);
    let mut taken = 0;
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
                let mut found = false;
                let (negated, width) = class(&pattern[p + 1..], |from, to| {
                    found |= (from..=to).contains(&text[t]);
                });
                taken += width;

                if found != negated {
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

        taken += t - from + 1;

        if taken > steps {
            return matches_rest(&pattern[after..], &text[from + 1..]);
        }

        p = after;
        t = from + 1;
        star = Some((after, t));
    }

    pattern[p..].iter().all(|&c| c == b'*')
}

/// What matches one byte.
enum Token<'a> {
    Any,
    Byte(u8),
    /// From after its `[`.
    Class(&'a [u8]),
}

/// The tokens of a pattern up to its next `*` or its end.
struct Tokens<'a>(&'a [u8]);

impl<'a> Iterator for Tokens<'a> {
    type Item = Token<'a>;

    fn next(&mut self) -> Option<Token<'a>> {
        let (token, width) = match *self.0 {
            [] | [b'*', ..] => return None,
            [b'?', ..] => (Token::Any, 1),
            [b'[', ref rest @ ..] => (Token::Class(rest), 1 + class(rest, |_, _| {}).1),
            [b'\\', literal, ..] => (Token::Byte(literal), 2),
            [literal, ..] => (Token::Byte(literal), 1),
        };
        self.0 = &self.0[width..];
        Some(token)
    }
}

/// Matches what follows a `*`. Each part between two of them is looked for once,
/// as the first place it fits leaves the most for the rest.
fn matches_rest(mut pattern: &[u8], mut text: &[u8]) -> bool {
    loop {
        let mut tokens = Tokens(pattern);
        let length = tokens.by_ref().count();
        let part = &pattern[..pattern.len() - tokens.0.len()];

        if length > text.len() {
            return false;
        }

        let Some((_, rest)) = tokens.0.split_first() else {
            // The last part belongs at the end.
            return find(part, length, &text[text.len() - length..]).is_some();
        };

        let Some(at) = find(part, length, text) else {
            return false;
        };

        text = &text[at + length..];
        pattern = rest;
    }
}

/// Where `part`, of `length` tokens and at most as long as `text`, first fits.
fn find(part: &[u8], length: usize, text: &[u8]) -> Option<usize> {
    let bytes = Tokens(part).map(|token| match token {
        Token::Byte(byte) => Some(byte),
        _ => None,
    });

    if let Some(bytes) = bytes.collect::<Option<Vec<u8>>>() {
        return memmem::find(text, &bytes);
    }

    let starts = text.len() - length + 1;

    // Each token is held against the bytes it meets from many starts at once,
    // which the compiler turns into vector instructions.
    (0..starts).step_by(WINDOW).find_map(|from| {
        let mut fits = [true; WINDOW];
        let fits = &mut fits[..WINDOW.min(starts - from)];

        for (i, token) in Tokens(part).enumerate() {
            let met = &text[from + i..][..fits.len()];
            let mut any = false;

            match token {
                Token::Any => continue,
                Token::Byte(byte) => {
                    for (fits, &c) in fits.iter_mut().zip(met) {
                        *fits &= c == byte;
                        any |= *fits;
                    }
                }
                Token::Class(rest) => {
                    let mut members = [false; 256];
                    let (negated, _) = class(rest, |from, to| {
                        members[from.into()..=to.into()].fill(true);
                    });

                    for (fits, &c) in fits.iter_mut().zip(met) {
                        *fits &= members[usize::from(c)] != negated;
                        any |= *fits;
                    }
                }
            }

            if !any {
                return None;
            }
        }

        fits.iter().position(|&fits| fits).map(|at| from + at)
    })
}

#[cfg(test)]
mod tests {
    use super::{matches, matches_within};
    use crate::eviction::Rng;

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

    #[test]
    fn both_ways_agree() {
        let mut rng = Rng::seeded(1);
        let mut found = 0;

        for _ in 0..200_000 {
            let mut draw = |from: &[u8], most: u64| -> Vec<u8> {
                let length = rng.draw() % most;
                (0..length)
                    .map(|_| from[(rng.draw() % from.len() as u64) as usize])
                    .collect()
            };
            let pattern = draw(b"**??[]^-\\aaabbc", 12);
            let text = draw(b"aaabbbc]-*", 14);
            let expected = matches_within(&pattern, &text, usize::MAX);
            found += u32::from(expected);

            assert_eq!(
                matches_within(&pattern, &text, 0),
                expected,
                "{} {}",
                pattern.escape_ascii(),
                text.escape_ascii()
            );
        }

        assert!(found > 5_000, "only {found} matched");
    }

    #[test]
    fn parts_are_found_past_the_first_window() {
        for at in [0, 1, 4095, 4096, 4097, 9000] {
            let text = [&b"a".repeat(at)[..], b"xaaz", &b"a".repeat(at)].concat();

            for pattern in ["*x??z*", "*[xy]aa[^a]*", "*xaaz*"] {
                assert!(matches_within(pattern.as_bytes(), &text, 0), "{at}");
            }

            assert!(!matches_within(b"*x?[^a]z*", &text, 0), "{at}");
        }
    }

    #[test]
    fn a_long_pattern_takes_no_time_by_the_square() {
        let pattern = [b"*", &b"a".repeat(100_000)[..], b"b"].concat();
        let begun = crate::time::Instant::now();
        assert!(!matches(&pattern, &b"a".repeat(400_000)));
        assert!(begun.elapsed().as_secs() < 5);
    }
}
