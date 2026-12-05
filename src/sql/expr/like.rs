use std::borrow::Cow;
use std::ops::Range;

/// A precompiled SQL `LIKE` or `ILIKE` pattern.
#[derive(Debug, Clone)]
pub enum CompiledLike {
    Exact(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    ExactAsciiCi(String),
    PrefixAsciiCi(String),
    SuffixAsciiCi(String),
    ContainsAsciiCi(String),
    General {
        pattern_chars: Vec<char>,
        case_insensitive: bool,
    },
    #[doc(hidden)]
    Prepared(PreparedLike),
}

#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct PreparedLike {
    pattern: PreparedPattern,
    case_insensitive: bool,
}

#[derive(Debug, Clone)]
enum PreparedPattern {
    Literal(LiteralKind, String, Vec<usize>),
    Wildcards(Wildcards),
}

impl CompiledLike {
    pub(crate) fn compile(pattern: &str, case_insensitive: bool) -> Self {
        let pattern = lowercase_if_needed(pattern, case_insensitive);
        let pattern = if let Some((kind, literal)) = LiteralKind::parse(&pattern) {
            let mut failure = Vec::new();
            kind.prepare(literal, case_insensitive, &mut failure);
            PreparedPattern::Literal(kind, literal.to_owned(), failure)
        } else {
            let mut wildcards = Wildcards::default();
            wildcards.prepare(&pattern, case_insensitive);
            PreparedPattern::Wildcards(wildcards)
        };
        Self::Prepared(PreparedLike {
            pattern,
            case_insensitive,
        })
    }

    pub(crate) fn matches(&self, text: &str, scratch: &mut LikeMatcher) -> bool {
        match self {
            Self::Prepared(prepared) => match &prepared.pattern {
                PreparedPattern::Literal(kind, literal, failure) => {
                    kind.matches(text, literal, prepared.case_insensitive, failure)
                }
                PreparedPattern::Wildcards(wildcards) => {
                    wildcards.matches(text, prepared.case_insensitive)
                }
            },
            Self::Exact(lit) => LiteralKind::Exact.matches(text, lit, false, &[]),
            Self::Prefix(lit) => LiteralKind::Prefix.matches(text, lit, false, &[]),
            Self::Suffix(lit) => LiteralKind::Suffix.matches(text, lit, false, &[]),
            Self::Contains(lit) => LiteralKind::Contains.matches(text, lit, false, &[]),
            Self::ExactAsciiCi(lit) => LiteralKind::Exact.matches(text, lit, true, &[]),
            Self::PrefixAsciiCi(lit) => LiteralKind::Prefix.matches(text, lit, true, &[]),
            Self::SuffixAsciiCi(lit) => LiteralKind::Suffix.matches(text, lit, true, &[]),
            Self::ContainsAsciiCi(lit) => {
                LiteralKind::Contains.prepare(lit, true, &mut scratch.failure);
                LiteralKind::Contains.matches(text, lit, true, &scratch.failure)
            }
            Self::General {
                pattern_chars,
                case_insensitive,
            } => {
                // The caller supplies already-lowercased pattern characters for ILIKE.
                scratch
                    .wildcards
                    .prepare_chars(pattern_chars.iter().copied(), *case_insensitive);
                scratch.wildcards.matches(text, *case_insensitive)
            }
        }
    }
}

/// Reuse preparation buffers for a pattern column. These hold pattern data only.
#[derive(Default)]
pub(crate) struct LikeMatcher {
    failure: Vec<usize>,
    wildcards: Wildcards,
}

impl LikeMatcher {
    pub(crate) fn matches(&mut self, text: &str, pattern: &str, case_insensitive: bool) -> bool {
        let pattern = lowercase_if_needed(pattern, case_insensitive);
        if let Some((kind, literal)) = LiteralKind::parse(&pattern) {
            kind.prepare(literal, case_insensitive, &mut self.failure);
            kind.matches(text, literal, case_insensitive, &self.failure)
        } else {
            self.wildcards.prepare(&pattern, case_insensitive);
            self.wildcards.matches(text, case_insensitive)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LiteralKind {
    Exact,
    Prefix,
    Suffix,
    Contains,
}

impl LiteralKind {
    fn parse(pattern: &str) -> Option<(Self, &str)> {
        let literal = pattern.trim_matches('%');
        if literal.contains(['%', '_', '\\']) {
            return None;
        }
        let kind = match (pattern.starts_with('%'), pattern.ends_with('%')) {
            (false, false) => Self::Exact,
            (false, true) => Self::Prefix,
            (true, false) => Self::Suffix,
            (true, true) => Self::Contains,
        };
        Some((kind, literal))
    }

    fn prepare(self, literal: &str, case_insensitive: bool, failure: &mut Vec<usize>) {
        if self == Self::Contains && case_insensitive && literal.is_ascii() && !literal.is_empty() {
            failure.clear();
            build_failure_table(literal.as_bytes(), failure, true);
        }
    }

    fn window(self, bytes: &[u8], width: usize) -> Option<&[u8]> {
        match self {
            Self::Exact => Some(bytes),
            Self::Prefix => bytes.get(..width),
            Self::Suffix => bytes.get(bytes.len().checked_sub(width)?..),
            Self::Contains => None,
        }
    }

    fn matches(self, text: &str, literal: &str, case_insensitive: bool, failure: &[usize]) -> bool {
        if case_insensitive {
            // An ASCII prefix/suffix of the right byte width can be tested locally.
            // If that portion has a non-ASCII byte, lowercasing may change its width.
            if self != Self::Contains {
                if let Some(candidate) = self.window(text.as_bytes(), literal.len())
                    && candidate.is_ascii()
                {
                    return candidate.eq_ignore_ascii_case(literal.as_bytes());
                }
                let text = lowercase_if_needed(text, true);
                return self
                    .window(text.as_bytes(), literal.len())
                    .is_some_and(|candidate| candidate.eq_ignore_ascii_case(literal.as_bytes()));
            }
            if literal.is_empty() {
                return true;
            }
            let text = lowercase_if_needed(text, true);
            if literal.is_ascii() {
                return find_match(text.as_bytes(), literal.as_bytes(), failure, true, Some)
                    .is_some();
            }
            return text.contains(literal);
        }
        match self {
            Self::Exact => text == literal,
            Self::Prefix => text.starts_with(literal),
            Self::Suffix => text.ends_with(literal),
            Self::Contains => text.contains(literal),
        }
    }
}

fn lowercase_if_needed(s: &str, case_insensitive: bool) -> Cow<'_, str> {
    if case_insensitive && !s.is_ascii() {
        // Full string lowercase preserves expansions and context-sensitive final sigma.
        Cow::Owned(s.to_lowercase())
    } else {
        Cow::Borrowed(s)
    }
}

#[derive(Debug, Clone, Default)]
struct Wildcards {
    literals: String,
    parts: Vec<Part>,
    segments: Vec<Segment>,
    failure: Vec<usize>,
    has_percent: bool,
    anchored_start: bool,
    anchored_end: bool,
}

#[derive(Debug, Clone)]
enum Part {
    Literal(Range<usize>),
    Any(usize),
}

#[derive(Debug, Clone)]
struct Segment {
    parts: Range<usize>,
    anchor: Option<(usize, Range<usize>)>,
}

impl Wildcards {
    fn prepare(&mut self, pattern: &str, case_insensitive: bool) {
        self.prepare_chars(pattern.chars(), case_insensitive);
    }

    fn prepare_chars(&mut self, mut pattern: impl Iterator<Item = char>, case_insensitive: bool) {
        self.literals.clear();
        self.parts.clear();
        self.segments.clear();
        self.failure.clear();
        self.has_percent = false;
        self.anchored_start = true;

        let mut start = 0;
        while let Some(c) = pattern.next() {
            match c {
                '%' => {
                    if !self.has_percent && self.parts.is_empty() {
                        self.anchored_start = false;
                    }
                    self.has_percent = true;
                    self.push_segment(&mut start);
                }
                '_' => match self
                    .parts
                    .get_mut(start..)
                    .and_then(|parts| parts.last_mut())
                {
                    Some(Part::Any(count)) => *count += 1,
                    _ => self.parts.push(Part::Any(1)),
                },
                c => {
                    let literal_start = self.literals.len();
                    self.literals.push(if c == '\\' {
                        pattern.next().unwrap_or('\\')
                    } else {
                        c
                    });
                    match self
                        .parts
                        .get_mut(start..)
                        .and_then(|parts| parts.last_mut())
                    {
                        Some(Part::Literal(range)) => range.end = self.literals.len(),
                        _ => self
                            .parts
                            .push(Part::Literal(literal_start..self.literals.len())),
                    }
                }
            }
        }
        self.anchored_end = self.has_percent && start < self.parts.len();
        self.push_segment(&mut start);

        let middle_start = usize::from(self.anchored_start && !self.segments.is_empty());
        let middle_end = self.segments.len() - usize::from(self.anchored_end);
        for segment in &mut self.segments[middle_start..middle_end] {
            let anchor = segment
                .parts
                .clone()
                .filter_map(|index| match &self.parts[index] {
                    Part::Literal(range) => Some((index, range)),
                    Part::Any(_) => None,
                });
            if let Some((index, range)) = anchor.max_by_key(|(_, range)| range.len()) {
                let start = self.failure.len();
                build_failure_table(
                    &self.literals.as_bytes()[range.clone()],
                    &mut self.failure,
                    case_insensitive,
                );
                segment.anchor = Some((index, start..self.failure.len()));
            }
        }
    }

    fn push_segment(&mut self, start: &mut usize) {
        let end = self.parts.len();
        if *start < end {
            self.segments.push(Segment {
                parts: *start..end,
                anchor: None,
            });
        }
        *start = end;
    }

    fn matches(&self, text: &str, case_insensitive: bool) -> bool {
        let lowered = lowercase_if_needed(text, case_insensitive);
        let mut text = lowered.as_ref();
        let mut segments = self.segments.iter();
        if self.anchored_start
            && let Some(prefix) = segments.next()
        {
            let Some(rest) = self.strip(text, prefix.parts.clone(), false, case_insensitive) else {
                return false;
            };
            text = rest;
        }
        if !self.has_percent {
            return text.is_empty();
        }
        if self.anchored_end
            && let Some(suffix) = segments.next_back()
        {
            let Some(rest) = self.strip(text, suffix.parts.clone().rev(), true, case_insensitive)
            else {
                return false;
            };
            text = rest;
        }
        // Percent-separated segments have fixed code point widths. Each earliest
        // match leaves the largest suffix for the remaining segments.
        for segment in segments {
            let rest = if let Some((index, failure)) = &segment.anchor {
                let Part::Literal(range) = &self.parts[*index] else {
                    unreachable!("segment anchor must be a literal");
                };
                let literal = &self.literals.as_bytes()[range.clone()];
                find_match(
                    text.as_bytes(),
                    literal,
                    &self.failure[failure.clone()],
                    case_insensitive,
                    |hit| {
                        // A valid UTF-8 literal occurrence starts and ends at code point boundaries.
                        self.strip(
                            &text[..hit.start],
                            (segment.parts.start..*index).rev(),
                            true,
                            case_insensitive,
                        )?;
                        self.strip(
                            &text[hit.end..],
                            *index + 1..segment.parts.end,
                            false,
                            case_insensitive,
                        )
                    },
                )
            } else {
                self.strip(text, segment.parts.clone(), false, case_insensitive)
            };
            let Some(rest) = rest else {
                return false;
            };
            text = rest;
        }
        true
    }

    fn strip<'a>(
        &self,
        mut text: &'a str,
        indices: impl Iterator<Item = usize>,
        from_end: bool,
        ascii_ci: bool,
    ) -> Option<&'a str> {
        for index in indices {
            match &self.parts[index] {
                Part::Any(count) => {
                    if from_end {
                        let (start, _) = text.char_indices().rev().nth(count - 1)?;
                        text = &text[..start];
                    } else {
                        let (start, last) = text.char_indices().nth(count - 1)?;
                        text = &text[start + last.len_utf8()..];
                    }
                }
                Part::Literal(range) => {
                    let literal = &self.literals[range.clone()];
                    let (head, tail) = if from_end {
                        let (rest, candidate) =
                            text.split_at_checked(text.len().checked_sub(literal.len())?)?;
                        (candidate, rest)
                    } else {
                        text.split_at_checked(literal.len())?
                    };
                    if !(if ascii_ci {
                        head.eq_ignore_ascii_case(literal)
                    } else {
                        head == literal
                    }) {
                        return None;
                    }
                    text = tail;
                }
            }
        }
        Some(text)
    }
}

// Knuth–Morris–Pratt prefix lengths for one literal. Each table starts at zero
// even when several tables share the same allocation.
fn build_failure_table(literal: &[u8], table: &mut Vec<usize>, ascii_ci: bool) {
    let start = table.len();
    table.push(0);
    let mut matched = 0;
    for &byte in &literal[1..] {
        while matched > 0 && !bytes_equal(literal[matched], byte, ascii_ci) {
            matched = table[start + matched - 1];
        }
        matched += usize::from(bytes_equal(literal[matched], byte, ascii_ci));
        table.push(matched);
    }
}

// Literal searching is linear in the scanned bytes. For a segment with `_`,
// validation may examine the remaining parts at each hit, giving an O(n * m)
// worst case for text length n and pattern length m. Text is always borrowed
// except when non-ASCII ILIKE input needs full Unicode lowercase.
fn find_match<T>(
    text: &[u8],
    literal: &[u8],
    failure: &[usize],
    ascii_ci: bool,
    mut accept: impl FnMut(Range<usize>) -> Option<T>,
) -> Option<T> {
    let mut matched = 0;
    for (i, &byte) in text.iter().enumerate() {
        while matched > 0 && !bytes_equal(literal[matched], byte, ascii_ci) {
            matched = failure[matched - 1];
        }
        matched += usize::from(bytes_equal(literal[matched], byte, ascii_ci));
        if matched == literal.len() {
            let end = i + 1;
            if let Some(result) = accept(end - matched..end) {
                return Some(result);
            }
            matched = failure[matched - 1];
        }
    }
    None
}

fn bytes_equal(a: u8, b: u8, ascii_ci: bool) -> bool {
    if ascii_ci {
        a.eq_ignore_ascii_case(&b)
    } else {
        a == b
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Independent exhaustive branch exploration is bounded to short test inputs.
    fn reference_match(text: &[char], pattern: &[char]) -> bool {
        match pattern {
            [] => text.is_empty(),
            ['%', rest @ ..] => (0..=text.len()).any(|start| reference_match(&text[start..], rest)),
            ['_', rest @ ..] => text
                .split_first()
                .is_some_and(|(_, tail)| reference_match(tail, rest)),
            ['\\', literal, rest @ ..] | [literal, rest @ ..] => text
                .split_first()
                .is_some_and(|(first, tail)| first == literal && reference_match(tail, rest)),
        }
    }

    fn strings(alphabet: &[char], max_len: usize) -> Vec<String> {
        let mut strings = vec![String::new()];
        let mut level = vec![String::new()];
        for _ in 0..max_len {
            level = level
                .iter()
                .flat_map(|prefix| {
                    alphabet.iter().map(|&ch| {
                        let mut text = prefix.clone();
                        text.push(ch);
                        text
                    })
                })
                .collect();
            strings.extend(level.iter().cloned());
        }
        strings
    }

    #[test]
    fn prepared_and_runtime_patterns_match_short_pattern_reference() {
        let texts = strings(&['a', 'A', 'é', '%', '_', '\\'], 3);
        let patterns = strings(&['a', 'A', 'É', '%', '_', '\\'], 4);
        let chars = |s: &str, ci| -> Vec<char> {
            if ci {
                s.to_lowercase().chars().collect()
            } else {
                s.chars().collect()
            }
        };
        let mut matcher = LikeMatcher::default();
        for ci in [false, true] {
            let text_chars: Vec<_> = texts.iter().map(|text| chars(text, ci)).collect();
            for pattern in &patterns {
                let pattern_chars = chars(pattern, ci);
                let prepared = CompiledLike::compile(pattern, ci);
                for (text, text_chars) in texts.iter().zip(&text_chars) {
                    let expected = reference_match(text_chars, &pattern_chars);
                    assert_eq!(
                        matcher.matches(text, pattern, ci),
                        expected,
                        "LIKE {text:?} {pattern:?}, ci={ci}"
                    );
                    assert_eq!(
                        prepared.matches(text, &mut matcher),
                        expected,
                        "prepared LIKE {text:?} {pattern:?}, ci={ci}"
                    );
                }
            }
        }
    }
}
