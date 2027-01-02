//! A memory: short notes, searched by words and ranked by how much they matter.

use crate::time::UnixMillis;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap};

/// Past this, the least valuable note is forgotten.
pub const MAX_ENTRIES: usize = 10_000;
/// Longest note accepted, in bytes.
pub const MAX_TEXT: usize = 16 * 1024;
/// Idle time after which a note's recency counts half.
const HALF_LIFE_DAYS: f64 = 30.0;
const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;

/// The id of a note, so that it is not taken for a time or a count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NoteId(pub u64);

impl std::fmt::Display for NoteId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// One remembered note.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    /// What was noted.
    pub text: String,
    /// Labels to filter by.
    pub tags: Vec<String>,
    /// 1 to 10.
    pub importance: u8,
    /// Times are ms since the epoch.
    pub created: u64,
    /// When it was last used, in ms.
    pub used: u64,
    /// Times it has been recalled.
    pub hits: u32,
    /// `None` means never.
    pub expires: Option<UnixMillis>,
}

impl Entry {
    /// Whether it has not expired at `now`.
    pub fn is_live(&self, now: u64) -> bool {
        self.expires.is_none_or(|at| !at.is_due(now))
    }

    /// What the note is worth, apart from any query.
    pub fn weight(&self, now: u64) -> f64 {
        let idle_days = now.saturating_sub(self.used) as f64 / 86_400_000.0;
        let recency = 0.5f64.powf(idle_days / HALF_LIFE_DAYS);
        let use_bonus = 1.0 + 0.1 * f64::from(self.hits).ln_1p();
        f64::from(self.importance) * (0.5 + 0.5 * recency) * use_bonus
    }
}

fn is_cjk(c: char) -> bool {
    matches!(c, '\u{3040}'..='\u{30ff}' | '\u{3400}'..='\u{9fff}' | '\u{ac00}'..='\u{d7af}' | '\u{f900}'..='\u{faff}')
}

/// Splits into lowercase words. CJK runs have no spaces, so they become
/// bigrams, plus single characters when `unigrams` or the run is one long.
fn terms(text: &str, unigrams: bool) -> Vec<String> {
    let mut out = Vec::new();
    let mut word = String::new();
    let mut run: Vec<char> = Vec::new();

    for c in text.chars().chain([' ']) {
        if is_cjk(c) {
            if !word.is_empty() {
                out.push(std::mem::take(&mut word));
            }

            run.push(c);
            continue;
        }

        if unigrams || run.len() == 1 {
            out.extend(run.iter().map(char::to_string));
        }

        out.extend(run.windows(2).map(|w| w.iter().collect::<String>()));
        run.clear();

        if c.is_alphanumeric() {
            word.extend(c.to_lowercase());
        } else if !word.is_empty() {
            out.push(std::mem::take(&mut word));
        }
    }

    out
}

/// A rough token count: four ASCII characters or one other character each.
pub fn tokens(text: &str) -> usize {
    let ascii = text.bytes().filter(u8::is_ascii).count();
    let other = text.chars().filter(|c| !c.is_ascii()).count();
    ascii.div_ceil(4) + other
}

/// A note that was found. The best is the greatest, and of equals the newest.
struct Ranked<'a> {
    score: f64,
    id: NoteId,
    entry: &'a Entry,
}

impl Ord for Ranked<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        let by_score = self.score.total_cmp(&other.score);
        by_score.then(self.id.cmp(&other.id))
    }
}

impl PartialOrd for Ranked<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Ranked<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Ranked<'_> {}

/// The notes under one key, with a search index.
#[derive(Clone, Default)]
pub struct Memory {
    entries: BTreeMap<NoteId, Entry>,
    /// term -> id -> occurrences.
    index: HashMap<String, HashMap<NoteId, u32>>,
    lengths: HashMap<NoteId, usize>,
    total_length: usize,
    next_id: NoteId,
    /// No note expires before this. `None` if none does.
    soonest: Option<UnixMillis>,
}

impl Memory {
    /// Number of notes.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether there are no notes.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The id the next note gets.
    pub fn next_id(&self) -> NoteId {
        self.next_id.max(NoteId(1))
    }

    /// Ids are never handed out twice, so a stale id cannot name a new note.
    pub fn reserve_ids(&mut self, next_id: NoteId) {
        self.next_id = self.next_id.max(next_id);
    }

    /// Every note with its id.
    pub fn entries(&self) -> impl Iterator<Item = (NoteId, &Entry)> {
        self.entries.iter().map(|(&id, e)| (id, e))
    }

    /// The note with `id`.
    pub fn get(&self, id: NoteId) -> Option<&Entry> {
        self.entries.get(&id)
    }

    /// Adds or replaces the note with `id`.
    pub fn insert(&mut self, id: NoteId, entry: Entry) {
        self.remove(id);
        let terms = terms(&entry.text, true);
        self.total_length += terms.len();
        self.lengths.insert(id, terms.len());

        self.soonest = self.soonest.into_iter().chain(entry.expires).min();

        for term in terms {
            *self.index.entry(term).or_default().entry(id).or_insert(0) += 1;
        }

        self.entries.insert(id, entry);
        self.reserve_ids(NoteId(id.0.saturating_add(1)));
    }

    /// Forgets a note; false if there was none.
    pub fn remove(&mut self, id: NoteId) -> bool {
        let Some(entry) = self.entries.remove(&id) else {
            return false;
        };

        for term in terms(&entry.text, true) {
            if let Some(ids) = self.index.get_mut(&term) {
                ids.remove(&id);

                if ids.is_empty() {
                    self.index.remove(&term);
                }
            }
        }

        self.total_length -= self.lengths.remove(&id).unwrap_or(0);
        true
    }

    /// Records that a note was recalled at `at`.
    pub fn touch(&mut self, id: NoteId, at: u64) {
        if let Some(entry) = self.entries.get_mut(&id) {
            entry.used = at;
            entry.hits = entry.hits.saturating_add(1);
        }
    }

    /// Forgets the notes expired at `now`.
    pub fn purge(&mut self, now: u64) {
        if self.soonest.is_none_or(|at| !at.is_due(now)) {
            return;
        }

        let dead: Vec<NoteId> = self
            .entries()
            .filter(|(_, e)| !e.is_live(now))
            .map(|(id, _)| id)
            .collect();
        for id in dead {
            self.remove(id);
        }

        self.soonest = self.entries.values().filter_map(|e| e.expires).min();
    }

    /// The note to forget first, other than `keep`.
    pub fn weakest(&self, now: u64, keep: NoteId) -> Option<NoteId> {
        self.entries()
            .filter(|&(id, _)| id != keep)
            .min_by(|a, b| a.1.weight(now).total_cmp(&b.1.weight(now)))
            .map(|(id, _)| id)
    }

    /// Live notes, best first. An empty query ranks all of them by weight;
    /// otherwise a note must hold at least half of the query's terms.
    ///
    /// They are put in order as they are taken: few of them are.
    pub fn search(&self, query: &str, now: u64) -> impl Iterator<Item = (NoteId, &Entry)> {
        let mut wanted = terms(query, false);
        wanted.sort_unstable();
        wanted.dedup();

        let mut ranked: Vec<Ranked> = if query.trim().is_empty() {
            self.entries()
                .map(|(id, entry)| Ranked {
                    score: entry.weight(now),
                    id,
                    entry,
                })
                .collect()
        } else {
            let count = self.len() as f64;
            let average = self.total_length as f64 / count.max(1.0);
            let mut scores: HashMap<NoteId, (f64, usize)> = HashMap::new();

            for term in &wanted {
                let Some(ids) = self.index.get(term) else {
                    continue;
                };

                let df = ids.len() as f64;
                let idf = (1.0 + (count - df + 0.5) / (df + 0.5)).ln();

                for (&id, &tf) in ids {
                    let tf = f64::from(tf);
                    let length = self.lengths.get(&id).copied().unwrap_or(0) as f64;
                    let norm = BM25_K1 * (1.0 - BM25_B + BM25_B * length / average);
                    let score = scores.entry(id).or_default();
                    score.0 += idf * tf * (BM25_K1 + 1.0) / (tf + norm);
                    score.1 += 1;
                }
            }

            scores
                .into_iter()
                .filter(|&(_, (_, matched))| matched * 2 >= wanted.len())
                .filter_map(|(id, (score, _))| {
                    let entry = self.entries.get(&id)?;
                    Some(Ranked {
                        score: score * entry.weight(now),
                        id,
                        entry,
                    })
                })
                .collect()
        };

        ranked.retain(|r| r.entry.is_live(now));
        let mut ranked = BinaryHeap::from(ranked);
        std::iter::from_fn(move || ranked.pop().map(|r| (r.id, r.entry)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_words_and_cjk_runs() {
        assert_eq!(
            terms("Fix WAL, コミット", false),
            ["fix", "wal", "コミ", "ミッ", "ット"]
        );
        assert_eq!(terms("木", false), ["木"]);
        assert_eq!(terms("設計", true), ["設", "計", "設計"]);
    }

    #[test]
    fn counts_tokens_roughly() {
        assert_eq!(tokens("abcdefgh"), 2);
        assert_eq!(tokens("記憶ab"), 3);
    }
}
