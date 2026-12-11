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
        }
    }
}

/// Redacts a sequence of chunks, catching secrets split across them.
#[derive(Debug)]
pub struct RedactStream {
    redactor: Arc<Redactor>,
    pending: String,
}

impl RedactStream {
    /// Feed the next chunk; returns the text that is safe to emit. The end of
    /// the chunk is held back while it is the beginning of a secret.
    pub fn push(&mut self, chunk: &str) -> String {
        let mut buf = std::mem::take(&mut self.pending);
        buf.push_str(chunk);

        // Text up to the last full match is settled.
        let settled = self
            .redactor
            .matcher
            .find_iter(&buf)
            .last()
            .map_or(0, |m| m.end());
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
        let emit = self.redactor.redact(&buf[..cut]).into_owned();
        self.pending = buf[cut..].to_string();
        emit
    }

    /// Whether text is being held back.
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Release what is held back (end of stream, or an idle timeout): it did
    /// not turn into a secret.
    pub fn finish(&mut self) -> String {
        let rest = std::mem::take(&mut self.pending);
        self.redactor.redact(&rest).into_owned()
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
}
