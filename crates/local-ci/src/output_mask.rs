//! Masking a command's output as it arrives, in pieces of any size.
//!
//! Two kinds of values are replaced by [`MASK`]:
//! - fixed values given at construction (the GitHub token), and
//! - values the command registers with the GitHub Actions workflow command
//!   `::add-mask::<value>`, from the line after the command on, as on GitHub.
//!
//! Rules:
//! - A command is a line that starts with `::add-mask::` after any spaces and
//!   tabs (the name is matched without regard to case). The line ends at LF;
//!   a CR before the LF belongs to the line ending, not to the value.
//! - The value is unescaped as GitHub does (`%25` is `%`, `%0D` CR, `%0A` LF)
//!   and trimmed. The trimmed unescaped value is registered and, when it
//!   differs, the trimmed raw form too. Any non-empty value is registered (the
//!   command says so explicitly); an empty one registers nothing.
//! - The command line never leaves with its value: it is written as
//!   `::add-mask::***` and its own line ending. While the start of a line can
//!   still become a command it is held; a command whose line grows past the
//!   line limit is written as `::add-mask::***` at once, what it held so far is
//!   registered, and the rest of that line is dropped.
//! - Every occurrence of every value is replaced; occurrences that overlap or
//!   touch become one [`MASK`]. An occurrence cut by the boundary between two
//!   pieces is still found: the last `longest value - 1` bytes are held until
//!   more arrive (a chain of overlapping occurrences longer than the held-bytes
//!   limit is released early, masked as one). [`OutputMasker::finish`]
//!   releases the rest.
//! - Any split of the input gives the same output as the input in one piece.
//!   Text printed before a value was registered and already released is not
//!   masked later (as on GitHub); bytes still held when it is registered are.

use memchr::memmem::Finder;

/// What a value is replaced with.
pub const MASK: &[u8] = b"***";

/// The workflow command, as written in lower case.
const COMMAND: &[u8] = b"::add-mask::";

/// The most bytes of one command line (or of the spaces before one) held.
pub const LINE_LIMIT: usize = 64 * 1024;

/// The most bytes held for a chain of overlapping occurrences.
pub const HELD_LIMIT: usize = 1024 * 1024;

/// Where the line being read stands.
#[derive(Clone, Debug, PartialEq)]
enum Line {
    /// At its start: the bytes held may still become a command. `matched`
    /// counts the bytes of [`COMMAND`] seen after the leading blanks.
    Start { matched: usize },
    /// A command: `prefix` bytes of `line` are the blanks and the command.
    Command { prefix: usize },
    /// Not a command: its bytes pass on up to its end.
    Pass,
    /// A command past the line limit: the rest of the line is dropped.
    Swallow,
}

/// Masks bytes arriving in pieces; see the module documentation.
#[derive(Clone)]
pub struct OutputMasker {
    patterns: Vec<Vec<u8>>,
    finders: Vec<Finder<'static>>,
    longest: usize,
    /// The values registered by `::add-mask::` (or given as registered).
    registered: Vec<Vec<u8>>,
    /// Bytes on their way out that may still hold an occurrence.
    held: Vec<u8>,
    /// The part of the current line held by the command reader.
    line: Vec<u8>,
    state: Line,
    line_limit: usize,
    held_limit: usize,
}

/// Shows counts only, never a value.
impl std::fmt::Debug for OutputMasker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutputMasker")
            .field("patterns", &self.patterns.len())
            .field("held_bytes", &(self.held.len() + self.line.len()))
            .finish_non_exhaustive()
    }
}

impl OutputMasker {
    /// A masker of the `fixed` values and of values `registered` earlier (by
    /// an earlier step of the same job); the latter are reported again by
    /// [`registered`](Self::registered). Empty values are dropped.
    pub fn new(
        fixed: impl IntoIterator<Item = Vec<u8>>,
        registered: impl IntoIterator<Item = Vec<u8>>,
    ) -> Self {
        let mut m = OutputMasker {
            patterns: Vec::new(),
            finders: Vec::new(),
            longest: 0,
            registered: Vec::new(),
            held: Vec::new(),
            line: Vec::new(),
            state: Line::Start { matched: 0 },
            line_limit: LINE_LIMIT,
            held_limit: HELD_LIMIT,
        };
        for p in fixed {
            m.add_pattern(p);
        }
        for p in registered {
            m.register(p);
        }
        m
    }

    /// The same masker with other bounds (for tests of the bounds).
    pub fn with_limits(mut self, line_limit: usize, held_limit: usize) -> Self {
        self.line_limit = line_limit;
        self.held_limit = held_limit;
        self
    }

    /// The values registered so far, in the order they were first registered.
    pub fn registered(&self) -> &[Vec<u8>] {
        &self.registered
    }

    /// Bytes held back at the moment.
    pub fn pending(&self) -> usize {
        self.held.len() + self.line.len()
    }

    fn add_pattern(&mut self, p: Vec<u8>) -> bool {
        if p.is_empty() || self.patterns.contains(&p) {
            return false;
        }
        self.longest = self.longest.max(p.len());
        self.finders.push(Finder::new(&p).into_owned());
        self.patterns.push(p);
        true
    }

    fn register(&mut self, p: Vec<u8>) {
        if !p.is_empty() && !self.registered.contains(&p) {
            self.registered.push(p.clone());
        }
        self.add_pattern(p);
    }

    /// Merged `[start, end)` runs of every occurrence in `hay`, in order.
    fn runs(&self, hay: &[u8]) -> Vec<(usize, usize)> {
        let mut all: Vec<(usize, usize)> = Vec::new();
        for (p, finder) in self.patterns.iter().zip(&self.finders) {
            // overlapping occurrences too: look again one byte further on
            let mut from = 0;
            while let Some(at) = finder.find(&hay[from..]) {
                all.push((from + at, from + at + p.len()));
                from += at + 1;
            }
        }
        all.sort_unstable();
        let mut merged: Vec<(usize, usize)> = Vec::new();
        for (s, e) in all {
            match merged.last_mut() {
                Some(last) if s <= last.1 => last.1 = last.1.max(e),
                _ => merged.push((s, e)),
            }
        }
        merged
    }

    /// `bytes` with every run replaced, appended to `out`.
    fn mask_into(&self, bytes: &[u8], runs: &[(usize, usize)], out: &mut Vec<u8>) {
        let mut at = 0;
        for &(s, e) in runs {
            out.extend_from_slice(&bytes[at..s]);
            out.extend_from_slice(MASK);
            at = e;
        }
        out.extend_from_slice(&bytes[at..]);
    }

    /// Release what of `held` no later byte can be part of an occurrence with.
    fn release(&mut self, out: &mut Vec<u8>) {
        if self.patterns.is_empty() {
            out.append(&mut self.held);
            return;
        }
        let hold = self.longest - 1;
        let runs = self.runs(&self.held);
        let mut cut = self.held.len().saturating_sub(hold);
        // an occurrence (or run of them) that reaches the cut is not complete
        for &(s, e) in &runs {
            if e >= cut {
                cut = cut.min(s);
            }
        }
        if self.held.len() - cut > self.held_limit {
            // too long a chain: release it, keeping what a later occurrence
            // could still start in
            cut = self.held.len().saturating_sub(hold);
            for &(s, e) in &runs {
                if s < cut {
                    cut = cut.max(e);
                }
            }
        }
        let done: Vec<(usize, usize)> = runs.into_iter().filter(|&(_, e)| e <= cut).collect();
        self.mask_into(&self.held[..cut], &done, out);
        self.held.drain(..cut);
    }

    /// The command line held in `line` is complete (`ending` is its line
    /// ending, or nothing at the end of the input): register its value and
    /// pass the line on without it.
    fn command(&mut self, prefix: usize, ending: &[u8], out: &mut Vec<u8>) {
        let line = std::mem::take(&mut self.line);
        let raw = line[prefix..]
            .strip_suffix(b"\r")
            .unwrap_or(&line[prefix..]);
        let ending: &[u8] = if raw.len() < line.len() - prefix && !ending.is_empty() {
            b"\r\n"
        } else {
            ending
        };
        // what was written before the command is masked with what it knew
        self.release(out);
        let value = unescape(raw).trim_ascii().to_vec();
        let raw = raw.trim_ascii().to_vec();
        self.register(value);
        self.register(raw);
        self.held.extend_from_slice(&line[..prefix]);
        self.held.extend_from_slice(MASK);
        self.held.extend_from_slice(ending);
    }

    /// Feed the next bytes; returns what can be released.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut rest = chunk;
        while !rest.is_empty() {
            match self.state {
                Line::Start { matched } => {
                    let b = rest[0];
                    rest = &rest[1..];
                    self.line.push(b);
                    if b == b'\n' {
                        self.held.append(&mut self.line);
                        self.state = Line::Start { matched: 0 };
                    } else if matched == 0 && (b == b' ' || b == b'\t') {
                        if self.line.len() > self.line_limit {
                            self.held.append(&mut self.line);
                            self.state = Line::Pass;
                        }
                    } else if b.to_ascii_lowercase() == COMMAND[matched] {
                        self.state = if matched + 1 == COMMAND.len() {
                            Line::Command {
                                prefix: self.line.len(),
                            }
                        } else {
                            Line::Start {
                                matched: matched + 1,
                            }
                        };
                    } else {
                        self.held.append(&mut self.line);
                        self.state = Line::Pass;
                    }
                }
                Line::Pass => {
                    let end = memchr::memchr(b'\n', rest).map_or(rest.len(), |i| i + 1);
                    self.held.extend_from_slice(&rest[..end]);
                    if rest[end - 1] == b'\n' {
                        self.state = Line::Start { matched: 0 };
                    }
                    rest = &rest[end..];
                }
                Line::Command { prefix } => {
                    let room = prefix + self.line_limit - self.line.len();
                    match memchr::memchr(b'\n', rest) {
                        Some(i) if i <= room => {
                            self.line.extend_from_slice(&rest[..i]);
                            rest = &rest[i + 1..];
                            self.state = Line::Start { matched: 0 };
                            self.command(prefix, b"\n", &mut out);
                        }
                        _ if rest.len() <= room => {
                            self.line.extend_from_slice(rest);
                            rest = &[];
                        }
                        _ => {
                            // past the bound: register what was held, drop
                            // the rest of the line
                            self.line.extend_from_slice(&rest[..room]);
                            rest = &rest[room..];
                            self.state = Line::Swallow;
                            self.command(prefix, b"", &mut out);
                        }
                    }
                }
                Line::Swallow => match memchr::memchr(b'\n', rest) {
                    Some(i) => {
                        self.held.push(b'\n');
                        rest = &rest[i + 1..];
                        self.state = Line::Start { matched: 0 };
                    }
                    None => rest = &[],
                },
            }
        }
        self.release(&mut out);
        out
    }

    /// The end of the input: release everything held. A command line not
    /// ended by a line break still counts as a command, so the values
    /// returned (every value registered, as [`registered`](Self::registered)
    /// would give them now) include the one it registered.
    pub fn finish(mut self) -> (Vec<u8>, Vec<Vec<u8>>) {
        let mut out = Vec::new();
        if let Line::Command { prefix } = self.state {
            self.command(prefix, b"", &mut out);
        } else {
            self.held.append(&mut self.line);
        }
        let runs = self.runs(&self.held);
        self.mask_into(&self.held, &runs, &mut out);
        (out, self.registered)
    }

    /// `text` with every value masked (for texts that do not stream, such as
    /// error messages).
    pub fn mask(&self, text: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(text.len());
        self.mask_into(text, &self.runs(text), &mut out);
        out
    }
}

/// `raw` with `%25`, `%0D` and `%0A` (either case of the hex digit) decoded,
/// in one pass, as GitHub decodes the data of a workflow command.
fn unescape(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        let code = raw.get(i + 1..i + 3).map(|c| c.to_ascii_uppercase());
        let decoded = match (raw[i], code.as_deref()) {
            (b'%', Some(b"25")) => Some(b'%'),
            (b'%', Some(b"0D")) => Some(b'\r'),
            (b'%', Some(b"0A")) => Some(b'\n'),
            _ => None,
        };
        match decoded {
            Some(c) => {
                out.push(c);
                i += 3;
            }
            None => {
                out.push(raw[i]);
                i += 1;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(fixed: &[&str]) -> OutputMasker {
        OutputMasker::new(fixed.iter().map(|s| s.as_bytes().to_vec()), [])
    }

    fn whole(mut k: OutputMasker, input: &[u8]) -> Vec<u8> {
        let mut out = k.push(input);
        out.extend(k.finish().0);
        out
    }

    fn pieces(mut k: OutputMasker, input: &[u8], cuts: &[usize]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut at = 0;
        for &c in cuts {
            out.extend(k.push(&input[at..c]));
            at = c;
        }
        out.extend(k.push(&input[at..]));
        out.extend(k.finish().0);
        out
    }

    /// Every split into two and three pieces, and byte by byte, gives the
    /// same output as the whole; returns it.
    fn same_any_split(k: &OutputMasker, input: &str) -> String {
        let input = input.as_bytes();
        let want = whole(k.clone(), input);
        for i in 0..=input.len() {
            assert_eq!(pieces(k.clone(), input, &[i]), want, "split at {i}");
            for j in i..=input.len() {
                assert_eq!(pieces(k.clone(), input, &[i, j]), want, "split {i},{j}");
            }
        }
        let bytes: Vec<usize> = (1..input.len()).collect();
        assert_eq!(pieces(k.clone(), input, &bytes), want, "byte by byte");
        String::from_utf8(want).unwrap()
    }

    #[test]
    fn fixed_values_are_masked_in_any_split() {
        let k = m(&["s3cret", "tok"]);
        let out = same_any_split(&k, "a s3cret b tok c s3cr\nets3crets3cret tokok\n");
        assert_eq!(out, "a *** b *** c s3cr\net*** ***ok\n");
    }

    #[test]
    fn nothing_to_mask_passes_unchanged() {
        let k = m(&[]);
        assert_eq!(same_any_split(&k, "plain\n  text"), "plain\n  text");
        let mut k = m(&[]);
        assert_eq!(k.push(b"abc"), b"abc");
        assert_eq!(k.pending(), 0);
    }

    #[test]
    fn overlapping_and_touching_occurrences_become_one() {
        let k = m(&["abcd", "cdef", "xy"]);
        assert_eq!(same_any_split(&k, "-abcdef-xyxy-ab"), "-***-***-ab");
    }

    #[test]
    fn a_command_registers_its_value_for_the_rest() {
        let k = m(&[]);
        let out = same_any_split(
            &k,
            "before hunter2\n::add-mask::hunter2\nafter hunter2 x\nhunter2",
        );
        assert_eq!(out, "before hunter2\n::add-mask::***\nafter *** x\n***");
    }

    #[test]
    fn leading_blanks_crlf_and_case() {
        let k = m(&[]);
        let out = same_any_split(&k, " \t::ADD-Mask::  pw1 \r\nx pw1 y\r\n");
        assert_eq!(out, " \t::ADD-Mask::***\r\nx *** y\r\n");
    }

    #[test]
    fn several_commands_and_escaped_values() {
        let k = m(&[]);
        let out = same_any_split(
            &k,
            "::add-mask::a%25b\n::add-mask::l1%0Al2%0d\n::add-mask::\n::add-mask:: \nq a%b a%25b l1\nl2\r z\n",
        );
        assert_eq!(
            out,
            "::add-mask::***\n::add-mask::***\n::add-mask::***\n::add-mask::***\nq *** *** ***\r z\n"
        );
        let mut k = m(&[]);
        k.push(b"::add-mask::a%25b\n::add-mask::\n");
        let got: Vec<&[u8]> = k.registered().iter().map(Vec::as_slice).collect();
        assert_eq!(got, [&b"a%b"[..], b"a%25b"]);
    }

    #[test]
    fn not_a_command() {
        let k = m(&[]);
        let text = "x ::add-mask::v\n::add-mas\n:add-mask::v\n::add-mask:\n::add-mask";
        assert_eq!(same_any_split(&k, text), text);
        assert_eq!(same_any_split(&k, "::add-mask::v"), "::add-mask::***");
    }

    #[test]
    fn the_raw_value_never_leaves_in_any_split() {
        let k = OutputMasker::new([b"tokenvalue".to_vec()], []);
        let text = "tok\n::add-mask::topsecret%25\nsay topsecret% and tokenvalue\n";
        let out = same_any_split(&k, text);
        assert!(!out.contains("topsecret"), "{out}");
        assert!(!out.contains("tokenvalue"), "{out}");
    }

    #[test]
    fn a_value_held_when_registered_is_masked() {
        let k = m(&["0123456789"]);
        // the value before the command is still held (9 bytes are held)
        let out = same_any_split(&k, "pw\n::add-mask::pw\n");
        assert_eq!(out, "***\n::add-mask::***\n");
    }

    #[test]
    fn a_last_command_without_a_line_break_is_returned_by_finish() {
        let mut k = m(&[]);
        assert_eq!(k.push(b"x\n::add-mask::last"), b"x\n");
        assert!(k.registered().is_empty());
        let (out, registered) = k.finish();
        assert_eq!(out, b"::add-mask::***");
        assert_eq!(registered, [b"last".to_vec()]);
    }

    #[test]
    fn registered_values_seed_a_new_masker() {
        let mut k = m(&[]);
        k.push(b"::add-mask::carry\n");
        let next = OutputMasker::new([], k.registered().to_vec());
        assert_eq!(next.registered(), k.registered());
        assert_eq!(same_any_split(&next, "a carry b"), "a *** b");
        assert_eq!(next.mask(b"carry on"), b"*** on");
        let dbg = format!("{next:?}");
        assert!(!dbg.contains("carry"), "{dbg}");
        let again = OutputMasker::new([b"carry".to_vec()], [b"carry".to_vec(), Vec::new()]);
        assert_eq!(again.registered().len(), 1);
    }

    #[test]
    fn a_command_past_the_line_limit_is_cut() {
        let k = m(&[]).with_limits(8, HELD_LIMIT);
        let out = same_any_split(&k, "::add-mask::abcdefghijkl\nabcdefgh ijkl\n");
        assert_eq!(out, "::add-mask::***\n*** ijkl\n");
        // the limit reached without a line break, at the end
        let out = same_any_split(&k, "::add-mask::abcdefghijkl");
        assert_eq!(out, "::add-mask::***");
        // exactly at the limit
        let out = same_any_split(&k, "::add-mask::abcdefgh\nabcdefgh\n");
        assert_eq!(out, "::add-mask::***\n***\n");
    }

    #[test]
    fn blanks_past_the_line_limit_are_released() {
        let mut k = m(&[]).with_limits(4, HELD_LIMIT);
        let out = k.push(b"      ::add-mask::v\n");
        assert_eq!(out, b"      ::add-mask::v\n");
        assert_eq!(k.pending(), 0);
        let out = same_any_split(&m(&[]).with_limits(4, HELD_LIMIT), "   ::add-mask::v\nv");
        assert_eq!(out, "   ::add-mask::***\n***");
        // exactly at the limit: still held
        let out = same_any_split(&m(&[]).with_limits(4, HELD_LIMIT), "    ::add-mask::v\n");
        assert_eq!(out, "    ::add-mask::***\n");
    }

    #[test]
    fn the_default_bounds() {
        assert_eq!(LINE_LIMIT, 65_536);
        assert_eq!(HELD_LIMIT, 1_048_576);
        let k = m(&[]);
        assert_eq!((k.line_limit, k.held_limit), (LINE_LIMIT, HELD_LIMIT));
    }

    #[test]
    fn debug_shows_counts_only() {
        let mut k = m(&["secret-value"]);
        k.push(b"ab\n::add");
        assert_eq!(
            format!("{k:?}"),
            "OutputMasker { patterns: 1, held_bytes: 8, .. }"
        );
    }

    #[test]
    fn an_occurrence_at_the_cut_is_held_up_to_the_held_limit() {
        // the run is 4 bytes from the cut: exactly the limit, so it is held
        let mut k = m(&["xyzw"]).with_limits(LINE_LIMIT, 4);
        assert_eq!(k.push(b"0123456789xyzw"), b"0123456789");
        assert_eq!(k.pending(), 4);
        assert_eq!(k.finish().0, b"***");
    }

    #[test]
    fn a_long_chain_is_released_at_the_held_limit() {
        let mut k = m(&["abab"]).with_limits(LINE_LIMIT, 8);
        let out = k.push("ab".repeat(20).as_bytes());
        assert_eq!(out, b"***");
        assert!(k.pending() <= 3);
        let mut rest = out;
        rest.extend(k.finish().0);
        assert!(!String::from_utf8(rest).unwrap().contains("abab"));
    }

    /// At a forced release, a shorter value that starts where the release
    /// stops stays held: a longer value it begins may still be completed by
    /// the next bytes, and releasing the short one would show the rest.
    /// (Reachable when the held limit is below `longest - 1`; otherwise such
    /// a value touches the chain that forced the release and is part of it.)
    #[test]
    fn a_forced_release_keeps_a_value_that_starts_at_the_cut() {
        let mut k = m(&["ab", "abcd"]).with_limits(LINE_LIMIT, 1);
        let first = k.push(b"xxabc");
        assert_eq!(first, b"xx");
        let mut all = first;
        all.extend(k.push(b"d"));
        all.extend(k.finish().0);
        assert_eq!(all, b"xx***");
    }

    #[test]
    fn output_lags_by_at_most_the_longest_value() {
        let mut k = m(&["0123456789"]);
        let out = k.push(b"hello world\n");
        assert_eq!(out, b"hel");
        assert_eq!(k.pending(), 9);
        // a possible command is held whole
        let mut k = m(&[]);
        assert_eq!(k.push(b"x\n::add-m"), b"x\n");
        assert_eq!(k.pending(), 7);
    }

    #[test]
    fn unescape_decodes_three_codes() {
        assert_eq!(unescape(b"%25%0a%0D%41%"), b"%\n\r%41%");
        assert_eq!(unescape(b"%2"), b"%2");
    }
}
