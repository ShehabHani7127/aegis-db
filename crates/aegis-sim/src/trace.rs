//! The record of a run, which proves that two runs were the same.

use std::fmt::{self, Write as _};

use aegis_env::{Time, hash64};

/// What to do with the trace of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tracing {
    /// Compute only the hash.
    Hash,
    /// Keep the text, including the notes of the programs.
    Keep,
    /// Print the text line by line as things happen, so it is there even after a panic.
    Print,
}

/// Everything that happened in a run, as text.
///
/// Each event has a line with the time and the event, followed by indented lines with its
/// effects. Every message and every change of a disk is included with a hash of its contents.
/// So two runs with the same trace did the same things.
#[derive(Clone, Debug)]
pub struct Trace {
    tracing: Tracing,
    text: String,
    line: String,
    hash: u64,
    lines: u64,
}

impl Trace {
    pub(crate) fn new(tracing: Tracing) -> Self {
        Self {
            tracing,
            text: String::new(),
            line: String::new(),
            hash: 0,
            lines: 0,
        }
    }

    /// The complete text, if it was kept.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// A hash of the text without the notes. It is always available and does not depend on
    /// what is done with the text.
    #[must_use]
    pub fn hash(&self) -> u64 {
        self.hash
    }

    /// The number of lines, not counting notes.
    #[must_use]
    pub fn lines(&self) -> u64 {
        self.lines
    }

    /// Whether anybody is going to read notes.
    pub(crate) fn wants_notes(&self) -> bool {
        self.tracing != Tracing::Hash
    }

    pub(crate) fn event(&mut self, now: Time, what: fmt::Arguments<'_>) {
        self.add(format_args!("{now} {what}"));
    }

    pub(crate) fn effect(&mut self, what: fmt::Arguments<'_>) {
        self.add(format_args!("    {what}"));
    }

    pub(crate) fn note(&mut self, text: &str) {
        self.line.clear();
        let _ = writeln!(self.line, "    # {text}");
        self.output();
    }

    fn add(&mut self, what: fmt::Arguments<'_>) {
        self.line.clear();
        let _ = writeln!(self.line, "{what}");
        self.lines += 1;
        // The previous hash is part of the input, so the order of the lines matters.
        self.hash = hash64(
            &[self.hash, hash64(self.line.as_bytes())]
                .map(u64::to_le_bytes)
                .concat(),
        );
        self.output();
    }

    fn output(&mut self) {
        match self.tracing {
            Tracing::Hash => {}
            Tracing::Keep => self.text.push_str(&self.line),
            Tracing::Print => print!("{}", self.line),
        }
    }
}

/// Finds the first line in which two texts differ, and returns its number and both versions.
///
/// To track down a hidden input that makes a program behave differently each time, compare the
/// traces of two runs with the same seed.
#[must_use]
pub fn first_difference<'a>(a: &'a str, b: &'a str) -> Option<(usize, &'a str, &'a str)> {
    let (mut a, mut b) = (a.lines(), b.lines());
    for number in 1.. {
        match (a.next(), b.next()) {
            (None, None) => break,
            (a, b) if a != b => return Some((number, a.unwrap_or("(end)"), b.unwrap_or("(end)"))),
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trace(tracing: Tracing, events: &[&str]) -> Trace {
        let mut trace = Trace::new(tracing);
        for event in events {
            trace.event(Time::from_micros(1), format_args!("{event}"));
            trace.note("a note");
        }
        trace
    }

    #[test]
    fn the_hash_does_not_depend_on_whether_the_text_is_kept() {
        let (kept, hashed) = (
            trace(Tracing::Keep, &["a", "b"]),
            trace(Tracing::Hash, &["a", "b"]),
        );
        assert_eq!(kept.hash(), hashed.hash());
        assert_eq!((kept.lines(), hashed.lines()), (2, 2));
        assert_eq!(hashed.text(), "");
        let text = "0.000001 a\n    # a note\n0.000001 b\n    # a note\n";
        assert_eq!(kept.text(), text);
    }

    #[test]
    fn the_hash_depends_on_every_line_and_on_their_order() {
        let hash = |events: &[&str]| trace(Tracing::Hash, events).hash();
        assert_ne!(hash(&["a", "b"]), hash(&["b", "a"]));
        assert_ne!(hash(&["a", "b"]), hash(&["a"]));
        assert_ne!(hash(&["a", "b"]), hash(&["a", "c"]));
    }

    #[test]
    fn the_first_difference_is_found() {
        assert_eq!(first_difference("a\nb\n", "a\nb\n"), None);
        assert_eq!(first_difference("a\nb\nc", "a\nx\ny"), Some((2, "b", "x")));
        assert_eq!(first_difference("a", "a\nb"), Some((2, "(end)", "b")));
    }
}
