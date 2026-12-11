// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Masking of secret values in job logs.
//!
//! A [`Redactor`] knows the secret values injected into a job and replaces
//! them with `***` before a log line is stored or streamed. Besides the raw
//! value it matches the forms a secret usually takes when a script re-encodes
//! it: base64 (standard and URL-safe, padded or not, also as the tail of
//! `user:secret` style strings and with a trailing newline, as `echo | base64`
//! produces) and percent-encoding. Values shorter than [`MIN_SECRET_CHARS`]
//! are never masked: masking them would make logs unreadable.
//!
//! Log output arrives in chunks that need not end on line boundaries, so a
//! secret can be split across two chunks. [`RedactStream`] holds back the tail
//! of a chunk only while it is the beginning of a secret, and decides once the
//! next chunk arrives.

use std::borrow::Cow;
use std::sync::Arc;

use aho_corasick::{AhoCorasick, MatchKind};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use muli_core::job::model::Job;

/// What a masked secret is replaced with.
pub const MASK: &str = "***";

/// Values with fewer characters than this are not masked.
pub const MIN_SECRET_CHARS: usize = 4;

/// Derived (encoded) forms shorter than this are not matched, so a short
/// secret's encoding cannot mask ordinary text.
const MIN_DERIVED_LEN: usize = 8;

/// Replaces known secret values in text.
#[derive(Debug)]
pub struct Redactor {
    matcher: AhoCorasick,
    /// Every pattern, sorted: used to tell whether the end of a chunk could be
    /// the start of a secret.
    patterns: Vec<String>,
    max_len: usize,
}

impl Redactor {
    /// Build a redactor for `values`. Returns `None` when no value is long
    /// enough to mask.
    pub fn new<I, S>(values: I) -> Option<Arc<Self>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut patterns: Vec<String> = Vec::new();
        for value in values {
            add_patterns(value.as_ref(), &mut patterns);
        }
        patterns.sort();
        patterns.dedup();
        if patterns.is_empty() {
            return None;
        }
        let max_len = patterns.iter().map(String::len).max().unwrap_or(0);
        let matcher = AhoCorasick::builder()
            .match_kind(MatchKind::LeftmostLongest)
            .build(&patterns)
            .ok()?;
        Some(Arc::new(Self {
            matcher,
            patterns,
            max_len,
        }))
    }

    /// The redactor for a job: the value of every env var flagged `secret`.
    pub fn for_job(job: &Job) -> Option<Arc<Self>> {
        Self::new(
            job.spec
                .env_vars
                .iter()
                .filter(|e| e.secret)
                .map(|e| e.value.as_str()),
        )
    }

    /// Mask every secret in `text` except those that overlap its first `skip`
    /// bytes: a mask for those was already emitted (see
    /// [`RedactStream::idle_flush`]) and the bytes before `skip` are dropped.
    fn redact_after<'a>(&self, text: &'a str, skip: usize) -> Cow<'a, str> {
        if skip == 0 {
            return self.redact(text);
        }
        let mut out = String::new();
        let mut cursor = skip.min(text.len());
        for m in self.matcher.find_iter(text) {
            if m.start() < skip {
                cursor = cursor.max(m.end().min(text.len()));
                continue;
            }
            out.push_str(&text[cursor..m.start()]);
            out.push_str(MASK);
            cursor = m.end();
        }
        out.push_str(&text[cursor.max(skip.min(text.len()))..]);
        Cow::Owned(out)
    }

    /// Mask every secret in `text`.
    pub fn redact<'a>(&self, text: &'a str) -> Cow<'a, str> {
        if !self.matcher.is_match(text) {
            return Cow::Borrowed(text);
        }
        Cow::Owned(
            self.matcher
                .replace_all(text, &vec![MASK; self.patterns.len()]),
        )
    }

    /// Whether `suffix` is a proper prefix of some pattern (so more text could
    /// still complete a secret).
    fn starts_a_pattern(&self, suffix: &str) -> bool {
        let at = self.patterns.partition_point(|p| p.as_str() < suffix);
        self.patterns[at..]
            .iter()
            .take_while(|p| p.starts_with(suffix))
            .any(|p| p.len() > suffix.len())
    }

    /// A stateful redactor for one stream of chunks.
    pub fn stream(self: &Arc<Self>) -> RedactStream {
        RedactStream {
            redactor: self.clone(),
            pending: String::new(),
            masked: 0,
        }
    }
}

/// Redacts a sequence of chunks, catching secrets split across them.
#[derive(Debug)]
pub struct RedactStream {
    redactor: Arc<Redactor>,
    pending: String,
    /// Leading bytes of `pending` whose mask was already emitted by
    /// [`idle_flush`](Self::idle_flush); they are never emitted again.
    masked: usize,
}

impl RedactStream {
    /// Feed the next chunk; returns the text that is safe to emit. The end of
    /// the chunk is held back while it is the beginning of a secret.
    pub fn push(&mut self, chunk: &str) -> String {
        let mut buf = std::mem::take(&mut self.pending);
        buf.push_str(chunk);
        let masked = std::mem::take(&mut self.masked);

        // Text up to the last full match is settled, unless that match is
        // itself the start of a longer secret: then the whole candidate waits
        // for the next chunk to decide between the short and the long one.
        let settled = self.redactor.matcher.find_iter(&buf).last().map_or(0, |m| {
            if self.redactor.starts_a_pattern(&buf[m.start()..]) {
                m.start()
            } else {
                m.end()
            }
        });
        // Hold the longest suffix that could still grow into a secret.
        let window_start = buf.len().saturating_sub(self.redactor.max_len);
        let mut cut = buf.len();
        for (i, _) in buf.char_indices() {
            if i < settled.max(window_start) {
                continue;
            }
            if self.redactor.starts_a_pattern(&buf[i..]) {
                cut = i;
                break;
            }
        }
        let emit = if cut <= masked {
            // Everything before the cut was already emitted as a mask.
            String::new()
        } else {
            self.redactor.redact_after(&buf[..cut], masked).into_owned()
        };
        self.masked = masked.saturating_sub(cut);
        self.pending = buf[cut..].to_string();
        emit
    }

    /// Whether text is being held back.
    pub fn has_pending(&self) -> bool {
        self.pending.len() > self.masked
    }

    /// Nothing arrived for a while. The held text is the start of a known
    /// secret, so it is never released in clear: a mask is emitted for it and
    /// the stream remembers that it is inside a secret, so whatever follows is
    /// checked against the rest of the pattern and masked with it.
    pub fn idle_flush(&mut self) -> String {
        if self.pending.len() <= self.masked {
            return String::new();
        }
        // Already inside a masked secret: the one mask covers the new text too.
        let inside = self.masked > 0;
        self.masked = self.pending.len();
        if inside {
            String::new()
        } else {
            MASK.to_string()
        }
    }

    /// End of stream: release what is held back, which did not turn into a
    /// secret (apart from the part already masked by an idle flush).
    pub fn finish(&mut self) -> String {
        let rest = std::mem::take(&mut self.pending);
        let masked = std::mem::take(&mut self.masked);
        self.redactor.redact_after(&rest, masked).into_owned()
    }
}

fn add_patterns(value: &str, out: &mut Vec<String>) {
    // Multi-line values (keys, certificates) are printed line by line.
    let lines: Vec<&str> = value
        .lines()
        .map(|l| l.trim_end_matches('\r'))
        .filter(|l| l.chars().count() >= MIN_SECRET_CHARS)
        .collect();
    if value.chars().count() < MIN_SECRET_CHARS {
        return;
    }
    if value.contains('\n') {
        for line in &lines {
            add_forms(line, out);
        }
    }
    add_forms(value, out);
}

fn add_forms(value: &str, out: &mut Vec<String>) {
    out.push(value.to_string());
    for encoded in [percent_encode(value, true), percent_encode(value, false)] {
        if encoded != value {
            out.push(encoded);
        }
    }
    if value.contains(' ') {
        out.push(percent_encode(value, true).replace("%20", "+"));
    }
    add_base64_forms(value.as_bytes(), out);
}

/// Base64 of the value as printed by common tools: bare, with a trailing
/// newline (`echo x | base64`), and following one or two bytes of other text
/// (`user:secret`, where the secret starts mid-group).
fn add_base64_forms(value: &[u8], out: &mut Vec<String>) {
    let mut push = |s: String| {
        if s.len() >= MIN_DERIVED_LEN {
            out.push(s);
        }
    };
    for suffix in [&b""[..], b"\n", b"\r\n"] {
        let mut aligned = value.to_vec();
        aligned.extend_from_slice(suffix);
        for engine in [&STANDARD, &STANDARD_NO_PAD, &URL_SAFE, &URL_SAFE_NO_PAD] {
            push(engine.encode(&aligned));
        }
        // The secret begins 1 or 2 bytes into a base64 group; only the groups
        // made entirely of its bytes are stable.
        for shift in 1..=2usize {
            let mut shifted = vec![0u8; shift];
            shifted.extend_from_slice(&aligned);
            for engine in [&STANDARD, &STANDARD_NO_PAD, &URL_SAFE, &URL_SAFE_NO_PAD] {
                let encoded = engine.encode(&shifted);
                if encoded.len() > 4 {
                    push(encoded[4..].to_string());
                }
            }
        }
        // Whatever follows the secret is unknown, so its last partial group
        // can differ: also match the complete groups alone.
        if suffix.is_empty() {
            for shift in 0..=2usize {
                let mut shifted = vec![0u8; shift];
                shifted.extend_from_slice(value);
                let full_groups = (shifted.len() / 3) * 4;
                for engine in [&STANDARD_NO_PAD, &URL_SAFE_NO_PAD] {
                    let encoded = engine.encode(&shifted);
                    let from = if shift == 0 { 0 } else { 4 };
                    if full_groups > from {
                        push(encoded[from..full_groups].to_string());
                    }
                }
            }
        }
    }
}

fn percent_encode(value: &str, upper: bool) -> String {
    let mut out = String::with_capacity(value.len() * 3);
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else if upper {
            out.push_str(&format!("%{b:02X}"));
        } else {
            out.push_str(&format!("%{b:02x}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn redactor(values: &[&str]) -> Arc<Redactor> {
        Redactor::new(values).expect("redactor")
    }

    #[test]
    fn masks_the_raw_value() {
        let r = redactor(&["s3cr3t-token"]);
        assert_eq!(r.redact("token is s3cr3t-token ok"), "token is *** ok");
        assert_eq!(r.redact("nothing here"), "nothing here");
    }

    #[test]
    fn short_values_are_not_masked() {
        assert!(Redactor::new(["abc", "", "12"]).is_none());
        let r = redactor(&["abc", "long-enough"]);
        assert_eq!(r.redact("abc long-enough"), "abc ***");
    }

    #[test]
    fn masks_base64_forms() {
        let secret = "s3cr3t-token";
        let r = redactor(&[secret]);
        for encoded in [
            STANDARD.encode(secret),
            STANDARD_NO_PAD.encode(secret),
            URL_SAFE.encode(secret),
            STANDARD.encode(format!("{secret}\n")),
            STANDARD.encode(format!("user:{secret}")),
            STANDARD.encode(format!("x:{secret}")),
            STANDARD.encode(format!("user:{secret}\n")),
        ] {
            let line = format!("Authorization: Basic {encoded}");
            let out = r.redact(&line);
            assert!(
                !out.contains(&encoded[encoded.len().min(8)..]),
                "{line} -> {out}"
            );
            assert!(out.contains(MASK), "{line} -> {out}");
        }
    }

    #[test]
    fn masks_percent_encoded_forms() {
        let r = redactor(&["p@ss w/rd&1"]);
        for encoded in [
            "p%40ss%20w%2Frd%261",
            "p%40ss%20w%2frd%261",
            "p%40ss+w%2Frd%261",
        ] {
            let line = format!("curl 'https://h/?pw={encoded}'");
            assert_eq!(r.redact(&line), "curl 'https://h/?pw=***'", "{encoded}");
        }
    }

    #[test]
    fn multi_line_values_are_masked_line_by_line() {
        let r = redactor(&["-----BEGIN KEY-----\nabcdef123456\n-----END KEY-----"]);
        assert_eq!(r.redact("abcdef123456"), "***");
        assert_eq!(r.redact("-----BEGIN KEY-----"), "***");
    }

    #[test]
    fn longest_match_wins_over_a_shorter_overlapping_secret() {
        let r = redactor(&["abcd1234", "abcd1234-and-more"]);
        assert_eq!(r.redact("x abcd1234-and-more y"), "x *** y");
    }

    #[test]
    fn a_secret_split_across_chunks_is_masked() {
        let r = redactor(&["s3cr3t-token"]);
        let mut s = r.stream();
        let mut out = String::new();
        out.push_str(&s.push("value=s3cr3"));
        // The start of the secret is held back, not emitted.
        assert_eq!(out, "value=");
        assert!(s.has_pending());
        out.push_str(&s.push("t-token done"));
        out.push_str(&s.finish());
        assert_eq!(out, "value=*** done");
    }

    #[test]
    fn a_secret_split_across_three_chunks_is_masked() {
        let r = redactor(&["s3cr3t-token"]);
        let mut s = r.stream();
        let out = [
            s.push("a s3c"),
            s.push("r3t-"),
            s.push("token b"),
            s.finish(),
        ]
        .concat();
        assert_eq!(out, "a *** b");
    }

    #[test]
    fn a_partial_prefix_that_never_completes_is_released() {
        let r = redactor(&["s3cr3t-token"]);
        let mut s = r.stream();
        let mut out = s.push("see s3cr");
        assert_eq!(out, "see ");
        out.push_str(&s.push("ets are fine\n"));
        out.push_str(&s.finish());
        assert_eq!(out, "see s3crets are fine\n");
        // And an unfinished prefix is released at the end of the stream.
        let mut s = r.stream();
        let mut out = s.push("tail s3c");
        out.push_str(&s.finish());
        assert_eq!(out, "tail s3c");
    }

    #[test]
    fn chunks_without_secrets_pass_through_unchanged() {
        let r = redactor(&["s3cr3t-token"]);
        let mut s = r.stream();
        assert_eq!(s.push("hello\n"), "hello\n");
        assert!(!s.has_pending());
        assert_eq!(s.push("world\n"), "world\n");
    }

    #[test]
    fn a_secret_split_by_an_idle_gap_is_masked_whole() {
        let r = redactor(&["s3cr3t-token"]);
        let mut s = r.stream();
        let mut out = s.push("value=s3cr3");
        assert_eq!(out, "value=");
        // The held start of a known secret is never released in clear.
        let flushed = s.idle_flush();
        assert_eq!(flushed, "***");
        assert!(!s.has_pending());
        out.push_str(&flushed);
        out.push_str(&s.push("t-token done"));
        out.push_str(&s.finish());
        assert_eq!(out, "value=*** done");
        assert!(!out.contains("s3cr3t"));
        assert!(!out.contains("t-token"));
    }

    #[test]
    fn an_idle_gap_in_the_middle_of_a_longer_wait_keeps_masking() {
        let r = redactor(&["s3cr3t-token"]);
        let mut s = r.stream();
        let mut out = s.push("a s3c");
        out.push_str(&s.idle_flush());
        out.push_str(&s.idle_flush());
        out.push_str(&s.push("r3t-"));
        out.push_str(&s.idle_flush());
        out.push_str(&s.push("token b"));
        out.push_str(&s.finish());
        assert_eq!(out, "a *** b");
        // Never completing: the masked prefix stays masked, the rest follows.
        let mut s = r.stream();
        let mut out = s.push("x s3c");
        out.push_str(&s.idle_flush());
        out.push_str(&s.push("ret done\n"));
        out.push_str(&s.finish());
        assert_eq!(out, "x ***ret done\n");
    }

    #[test]
    fn a_short_secret_that_starts_a_longer_one_waits_for_the_next_chunk() {
        let r = redactor(&["abcd1234", "abcd1234XYZ0"]);
        // The long secret follows the boundary.
        let mut s = r.stream();
        let out = [s.push("k=abcd1234"), s.push("XYZ0 end"), s.finish()].concat();
        assert_eq!(out, "k=*** end");
        // The short one is alone.
        let mut s = r.stream();
        let out = [s.push("k=abcd1234"), s.push(" end"), s.finish()].concat();
        assert_eq!(out, "k=*** end");
        // The short one is followed by other text that begins like the long one.
        let mut s = r.stream();
        let out = [s.push("k=abcd1234"), s.push("XY end"), s.finish()].concat();
        assert_eq!(out, "k=***XY end");
        // Stream end right after the short one.
        let mut s = r.stream();
        let out = [s.push("k=abcd1234"), s.finish()].concat();
        assert_eq!(out, "k=***");
    }

    /// Small deterministic generator, so the corpus is the same on every run.
    fn lcg(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *state >> 33
    }

    #[test]
    fn streaming_equals_one_shot_for_random_chunkings() {
        let secrets = ["abcd1234", "abcd1234XYZ0", "s3cr3t-token", "p@ss w0rd!"];
        let r = redactor(&secrets);
        let pieces = [
            "abcd1234",
            "abcd1234XYZ0",
            "s3cr3t-token",
            "p@ss w0rd!",
            "abcd",
            "XYZ0",
            "s3cr3t",
            "token",
            " ",
            "\n",
            "plain text ",
            "user:",
            "-",
            "1234",
        ];
        let mut seed = 42u64;
        for _ in 0..400 {
            let mut text = String::new();
            for _ in 0..(3 + lcg(&mut seed) % 10) {
                text.push_str(pieces[(lcg(&mut seed) % pieces.len() as u64) as usize]);
            }
            let expected = r.redact(&text).into_owned();
            // A few random chunkings of the same text, at char boundaries.
            for _ in 0..6 {
                let mut cuts: Vec<usize> = (0..(1 + lcg(&mut seed) % 6))
                    .map(|_| (lcg(&mut seed) % (text.len() as u64 + 1)) as usize)
                    .filter(|i| text.is_char_boundary(*i))
                    .collect();
                cuts.sort_unstable();
                cuts.dedup();
                let mut s = r.stream();
                let mut out = String::new();
                let mut last = 0;
                for cut in cuts.into_iter().chain(std::iter::once(text.len())) {
                    out.push_str(&s.push(&text[last..cut]));
                    last = cut;
                }
                out.push_str(&s.finish());
                assert_eq!(out, expected, "text {text:?}");
                for secret in secrets {
                    assert!(!out.contains(secret), "{secret} leaked in {out:?}");
                }
            }
        }
    }
}
