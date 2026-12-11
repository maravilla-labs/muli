// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Real-time container log streaming and collection.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use base64::Engine;
use bollard::container::LogsOptions;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, broadcast};
use tracing::{debug, error, warn};

use super::client::DockerClient;
use super::container::{SUBSTEP_FINISH_MARKER, SUBSTEP_START_MARKER};
use crate::redact::{RedactStream, Redactor};

const DEFAULT_RING_BUFFER_SIZE: usize = 10_000;
const BROADCAST_CHANNEL_SIZE: usize = 1_024;
/// How long text held back as a possible secret prefix waits for the next
/// chunk before it is released.
const REDACT_IDLE_FLUSH: std::time::Duration = std::time::Duration::from_secs(2);

/// A single log line with metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogLine {
    pub sequence: u64,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub stream: LogStream,
    pub message: String,
    pub substep_name: Option<String>,
    pub event_type: String,
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LogStream {
    Stdout,
    Stderr,
}

/// Manages log collection for a single container.
pub struct LogCollector {
    buffer: Arc<RwLock<VecDeque<LogLine>>>,
    tx: broadcast::Sender<LogLine>,
    sequence: Arc<AtomicU64>,
    /// Sequence number of the next line that has not yet been flushed to durable storage.
    /// Lines with sequence < flush_offset have already been persisted via `peek_unflushed`.
    flush_offset: Arc<AtomicU64>,
    max_lines: usize,
    /// Masks secret values in every line before it is buffered, broadcast or
    /// persisted. Set by whoever knows the job's secrets.
    redactor: std::sync::RwLock<Option<Arc<Redactor>>>,
}

impl Default for LogCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl LogCollector {
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_RING_BUFFER_SIZE)
    }

    pub fn with_capacity(max_lines: usize) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CHANNEL_SIZE);
        Self {
            buffer: Arc::new(RwLock::new(VecDeque::with_capacity(max_lines))),
            tx,
            sequence: Arc::new(AtomicU64::new(0)),
            flush_offset: Arc::new(AtomicU64::new(0)),
            max_lines,
            redactor: std::sync::RwLock::new(None),
        }
    }

    /// Mask the redactor's secrets in all lines collected from now on.
    pub fn set_redactor(&self, redactor: Option<Arc<Redactor>>) {
        *self.redactor.write().unwrap_or_else(|e| e.into_inner()) = redactor;
    }

    fn redactor(&self) -> Option<Arc<Redactor>> {
        self.redactor
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Start streaming logs from a container. Returns a JoinHandle for the background task.
    pub fn start_log_stream(
        &self,
        docker: DockerClient,
        container_id: String,
    ) -> tokio::task::JoinHandle<()> {
        let buffer = self.buffer.clone();
        let tx = self.tx.clone();
        let sequence = self.sequence.clone();
        let max_lines = self.max_lines;
        let redactor = self.redactor();

        tokio::spawn(async move {
            let options = LogsOptions::<String> {
                follow: true,
                stdout: true,
                stderr: true,
                timestamps: true,
                tail: "0".to_string(),
                ..Default::default()
            };

            let mut stream = docker.inner().logs(&container_id, Some(options));
            let mut current_substep: Option<String> = None;
            let mut redactors = StreamRedactors::new(redactor.as_ref());

            loop {
                // Text held back as a possible secret prefix is released if
                // nothing follows it for a while.
                let next = if redactors.has_pending() {
                    match tokio::time::timeout(REDACT_IDLE_FLUSH, stream.next()).await {
                        Ok(next) => next,
                        Err(_) => {
                            for (stream_type, text) in redactors.idle_flush() {
                                emit_lines(
                                    &container_id,
                                    &buffer,
                                    &tx,
                                    max_lines,
                                    parse_output_lines(
                                        stream_type,
                                        &text,
                                        &mut current_substep,
                                        &sequence,
                                    ),
                                )
                                .await;
                            }
                            continue;
                        }
                    }
                } else {
                    stream.next().await
                };
                let Some(result) = next else { break };
                match result {
                    Ok(output) => {
                        let (stream_type, message) = match output {
                            bollard::container::LogOutput::StdOut { message } => {
                                (LogStream::Stdout, message)
                            }
                            bollard::container::LogOutput::StdErr { message } => {
                                (LogStream::Stderr, message)
                            }
                            bollard::container::LogOutput::Console { message } => {
                                (LogStream::Stdout, message)
                            }
                            _ => continue,
                        };

                        let text = redactors.push(stream_type, &String::from_utf8_lossy(&message));
                        emit_lines(
                            &container_id,
                            &buffer,
                            &tx,
                            max_lines,
                            parse_output_lines(stream_type, &text, &mut current_substep, &sequence),
                        )
                        .await;
                    }
                    Err(e) => {
                        warn!(
                            container_id = %container_id,
                            error = %e,
                            "Error reading container logs"
                        );
                        break;
                    }
                }
            }

            for (stream_type, text) in redactors.finish() {
                emit_lines(
                    &container_id,
                    &buffer,
                    &tx,
                    max_lines,
                    parse_output_lines(stream_type, &text, &mut current_substep, &sequence),
                )
                .await;
            }

            debug!(container_id = %container_id, "Log stream ended");
        })
    }

    /// Subscribe to live log events.
    pub fn subscribe(&self) -> broadcast::Receiver<LogLine> {
        self.tx.subscribe()
    }

    /// Return the next sequence number that would be assigned to a new line.
    pub fn next_sequence(&self) -> u64 {
        self.sequence.load(Ordering::SeqCst)
    }

    /// Get the last N lines from the ring buffer.
    pub async fn get_historical(&self, tail: usize) -> Vec<LogLine> {
        let buf = self.buffer.read().await;
        let start = buf.len().saturating_sub(tail);
        buf.iter().skip(start).cloned().collect()
    }

    /// Push a log line from an external source (e.g. a remote agent).
    /// The line's sequence number is preserved as-is; no re-sequencing is applied.
    pub async fn push_line(&self, mut line: LogLine) {
        if let Some(redactor) = self.redactor() {
            line.message = redactor.redact(&line.message).into_owned();
        }
        {
            let mut buf = self.buffer.write().await;
            if buf.len() >= self.max_lines {
                buf.pop_front();
            }
            buf.push_back(line.clone());
        }
        let _ = self.tx.send(line);
    }

    /// One-shot fetch of all container logs (non-follow). Called as a safety net
    /// after the follow stream ends.
    pub async fn fetch_remaining_logs(
        &self,
        docker: &DockerClient,
        container_id: &str,
        container_log_start_seq: u64,
    ) -> Result<usize, String> {
        debug!(container_id = %container_id, "Fetching container logs with one-shot request");

        let options = LogsOptions::<String> {
            follow: false,
            stdout: true,
            stderr: true,
            timestamps: true,
            tail: "all".to_string(),
            ..Default::default()
        };

        let mut stream = docker.inner().logs(container_id, Some(options));
        let mut fetched = Vec::new();
        let mut current_substep: Option<String> = None;
        let fallback_sequence = AtomicU64::new(0);
        let mut redactors = StreamRedactors::new(self.redactor().as_ref());

        while let Some(result) = stream.next().await {
            match result {
                Ok(output) => {
                    let (stream_type, message) = match output {
                        bollard::container::LogOutput::StdOut { message } => {
                            (LogStream::Stdout, message)
                        }
                        bollard::container::LogOutput::StdErr { message } => {
                            (LogStream::Stderr, message)
                        }
                        bollard::container::LogOutput::Console { message } => {
                            (LogStream::Stdout, message)
                        }
                        _ => continue,
                    };

                    let text = redactors.push(stream_type, &String::from_utf8_lossy(&message));
                    fetched.extend(parse_output_lines(
                        stream_type,
                        &text,
                        &mut current_substep,
                        &fallback_sequence,
                    ));
                }
                Err(e) => {
                    error!(
                        container_id = %container_id,
                        error = %e,
                        "Error reading container logs (one-shot fallback)"
                    );
                    return Err(format!(
                        "Error reading container logs (one-shot fallback): {e}"
                    ));
                }
            }
        }

        for (stream_type, text) in redactors.finish() {
            fetched.extend(parse_output_lines(
                stream_type,
                &text,
                &mut current_substep,
                &fallback_sequence,
            ));
        }

        let existing = self.snapshot_from(container_log_start_seq).await;
        let fetched_keys: Vec<(LogStream, String)> =
            fetched.iter().map(render_overlap_key).collect();
        let overlap = overlap_len(&existing, &fetched_keys);
        let mut appended = 0usize;

        for mut line in fetched.into_iter().skip(overlap) {
            line.sequence = self.sequence.fetch_add(1, Ordering::SeqCst);
            trace_container_line(container_id, &line);
            self.push_line(line).await;
            appended += 1;
        }

        Ok(appended)
    }

    /// Return all lines buffered since the last call to `peek_unflushed`, without clearing the
    /// ring buffer. Advances the flush offset so the same lines are not returned twice.
    /// Safe to call concurrently with log streaming — does not remove lines from the buffer.
    pub async fn peek_unflushed(&self) -> Vec<LogLine> {
        let offset = self.flush_offset.load(Ordering::SeqCst);
        let buf = self.buffer.read().await;
        let new_lines: Vec<LogLine> = buf
            .iter()
            .filter(|l| l.sequence >= offset)
            .cloned()
            .collect();
        if let Some(last) = new_lines.last() {
            self.flush_offset.store(last.sequence + 1, Ordering::SeqCst);
        }
        new_lines
    }

    /// Drain lines that have not yet been flushed via `peek_unflushed`, then clear the buffer.
    /// Used on job completion to capture any remaining lines after the last periodic flush.
    pub async fn drain(&self) -> Vec<LogLine> {
        let offset = self.flush_offset.load(Ordering::SeqCst);
        let mut buf = self.buffer.write().await;
        let remaining: Vec<LogLine> = buf
            .iter()
            .filter(|l| l.sequence >= offset)
            .cloned()
            .collect();
        buf.clear();
        remaining
    }

    async fn snapshot_from(&self, start_sequence: u64) -> Vec<(LogStream, String)> {
        let buf = self.buffer.read().await;
        buf.iter()
            .filter(|line| line.sequence >= start_sequence)
            .map(render_overlap_key)
            .collect()
    }
}

/// Per-stream (stdout / stderr) secret masking of raw container output.
struct StreamRedactors {
    stdout: Option<RedactStream>,
    stderr: Option<RedactStream>,
    /// Per stream: the previous frame stopped without a newline, i.e. it was
    /// the first part of a record Docker split at 16 KiB.
    stdout_partial: bool,
    stderr_partial: bool,
}

impl StreamRedactors {
    fn new(redactor: Option<&Arc<Redactor>>) -> Self {
        Self {
            stdout: redactor.map(Redactor::stream),
            stderr: redactor.map(Redactor::stream),
            stdout_partial: false,
            stderr_partial: false,
        }
    }

    fn slot(&mut self, stream: LogStream) -> &mut Option<RedactStream> {
        match stream {
            LogStream::Stdout => &mut self.stdout,
            LogStream::Stderr => &mut self.stderr,
        }
    }

    fn push(&mut self, stream: LogStream, text: &str) -> String {
        // Docker prefixes every record with a timestamp, including each 16 KiB
        // piece of a long line. A piece that continues the previous one is
        // joined to it without its prefix, so a secret straddling the split is
        // seen whole.
        let partial = match stream {
            LogStream::Stdout => &mut self.stdout_partial,
            LogStream::Stderr => &mut self.stderr_partial,
        };
        let continues = std::mem::replace(partial, !text.is_empty() && !text.ends_with('\n'));
        let text = if continues {
            strip_record_timestamp(text)
        } else {
            text
        };
        match self.slot(stream) {
            Some(r) => r.push(text),
            None => text.to_string(),
        }
    }

    fn has_pending(&self) -> bool {
        self.stdout.as_ref().is_some_and(RedactStream::has_pending)
            || self.stderr.as_ref().is_some_and(RedactStream::has_pending)
    }

    /// Nothing arrived for a while: mask what is held back (see
    /// [`RedactStream::idle_flush`]).
    fn idle_flush(&mut self) -> Vec<(LogStream, String)> {
        let mut out = Vec::new();
        for (stream, slot) in [
            (LogStream::Stdout, &mut self.stdout),
            (LogStream::Stderr, &mut self.stderr),
        ] {
            if let Some(r) = slot {
                let rest = r.idle_flush();
                if !rest.is_empty() {
                    out.push((stream, rest));
                }
            }
        }
        out
    }

    /// Release anything held back, per stream.
    fn finish(&mut self) -> Vec<(LogStream, String)> {
        let mut out = Vec::new();
        for (stream, slot) in [
            (LogStream::Stdout, &mut self.stdout),
            (LogStream::Stderr, &mut self.stderr),
        ] {
            if let Some(r) = slot {
                let rest = r.finish();
                if !rest.is_empty() {
                    out.push((stream, rest));
                }
            }
        }
        out
    }
}

/// Drop the leading `2026-01-02T03:04:05.123456789Z ` timestamp Docker puts on
/// every record. Text without one is returned unchanged.
fn strip_record_timestamp(text: &str) -> &str {
    let Some((first, rest)) = text.split_once(' ') else {
        return text;
    };
    let looks_like_timestamp = first.len() >= 20
        && first.as_bytes()[0].is_ascii_digit()
        && first.contains('T')
        && first.ends_with('Z')
        && first
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'-' | b':' | b'.' | b'T' | b'Z'));
    if looks_like_timestamp { rest } else { text }
}

async fn emit_lines(
    container_id: &str,
    buffer: &RwLock<VecDeque<LogLine>>,
    tx: &broadcast::Sender<LogLine>,
    max_lines: usize,
    lines: Vec<LogLine>,
) {
    for line in lines {
        trace_container_line(container_id, &line);
        {
            let mut buf = buffer.write().await;
            if buf.len() >= max_lines {
                buf.pop_front();
            }
            buf.push_back(line.clone());
        }
        let _ = tx.send(line);
    }
}

fn overlap_len(existing: &[(LogStream, String)], fetched: &[(LogStream, String)]) -> usize {
    let max_overlap = existing.len().min(fetched.len());
    for overlap in (0..=max_overlap).rev() {
        if existing[existing.len().saturating_sub(overlap)..] == fetched[..overlap] {
            return overlap;
        }
    }
    0
}

fn parse_output_lines(
    stream: LogStream,
    text: &str,
    current_substep: &mut Option<String>,
    sequence: &AtomicU64,
) -> Vec<LogLine> {
    text.lines()
        .filter_map(|raw_line| {
            let line_text = raw_line.trim_end_matches('\r');
            if line_text.is_empty() {
                return None;
            }

            match parse_control_marker(line_text) {
                ParsedControl::SubstepStarted(name) => {
                    *current_substep = Some(name.clone());
                    Some(LogLine {
                        sequence: sequence.fetch_add(1, Ordering::SeqCst),
                        timestamp: chrono::Utc::now(),
                        stream,
                        message: String::new(),
                        substep_name: Some(name),
                        event_type: "substep_started".to_string(),
                        exit_code: None,
                    })
                }
                ParsedControl::SubstepFinished(name, exit_code) => {
                    *current_substep = None;
                    Some(LogLine {
                        sequence: sequence.fetch_add(1, Ordering::SeqCst),
                        timestamp: chrono::Utc::now(),
                        stream,
                        message: String::new(),
                        substep_name: Some(name),
                        event_type: "substep_finished".to_string(),
                        exit_code: Some(exit_code),
                    })
                }
                ParsedControl::Visible => Some(LogLine {
                    sequence: sequence.fetch_add(1, Ordering::SeqCst),
                    timestamp: chrono::Utc::now(),
                    stream,
                    message: line_text.to_string(),
                    substep_name: current_substep.clone(),
                    event_type: "line".to_string(),
                    exit_code: None,
                }),
            }
        })
        .collect()
}

enum ParsedControl {
    Visible,
    SubstepStarted(String),
    SubstepFinished(String, i32),
}

fn parse_control_marker(line: &str) -> ParsedControl {
    let normalized = line.split_once(' ').map(|(_, rest)| rest).unwrap_or(line);

    if let Some(payload) = normalized.strip_prefix(&format!("{SUBSTEP_START_MARKER}|")) {
        return decode_substep_name(payload)
            .map(ParsedControl::SubstepStarted)
            .unwrap_or(ParsedControl::Visible);
    }

    if let Some(payload) = normalized.strip_prefix(&format!("{SUBSTEP_FINISH_MARKER}|")) {
        let mut parts = payload.splitn(2, '|');
        if let (Some(encoded_name), Some(exit_code)) = (parts.next(), parts.next())
            && let Some(name) = decode_substep_name(encoded_name)
            && let Ok(code) = exit_code.parse::<i32>()
        {
            return ParsedControl::SubstepFinished(name, code);
        }
    }

    ParsedControl::Visible
}

fn decode_substep_name(value: &str) -> Option<String> {
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(value)
        .ok()?;
    String::from_utf8(decoded).ok()
}

fn render_overlap_key(line: &LogLine) -> (LogStream, String) {
    (
        line.stream,
        format!(
            "{}|{}|{}|{}",
            line.event_type,
            line.substep_name.as_deref().unwrap_or_default(),
            line.exit_code.map(|v| v.to_string()).unwrap_or_default(),
            line.message
        ),
    )
}

fn trace_container_line(container_id: &str, line: &LogLine) {
    if line.event_type != "line" {
        debug!(
            job_id = %container_id,
            event_type = %line.event_type,
            substep_name = line.substep_name.as_deref().unwrap_or_default(),
            exit_code = line.exit_code,
            "container substep event"
        );
        return;
    }

    match line.stream {
        LogStream::Stderr => {
            warn!(job_id = %container_id, "[container:stderr] {}", line.message)
        }
        LogStream::Stdout => {
            debug!(job_id = %container_id, "[container:stdout] {}", line.message)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;

    use base64::Engine;

    use super::{
        LogCollector, LogLine, LogStream, decode_substep_name, overlap_len, parse_output_lines,
    };
    use super::{StreamRedactors, strip_record_timestamp};
    use crate::docker::container::{SUBSTEP_FINISH_MARKER, SUBSTEP_START_MARKER};
    use crate::redact::Redactor;
    use muli_core::job::model::{EnvVar, Job, JobSpec, PriorityTier};
    use muli_core::resource::limits::ResourceSpec;

    #[test]
    fn overlap_detects_full_duplicate_fetch() {
        let lines = vec![
            (LogStream::Stdout, "one".to_string()),
            (LogStream::Stderr, "two".to_string()),
        ];
        assert_eq!(overlap_len(&lines, &lines), 2);
    }

    #[test]
    fn overlap_detects_suffix_prefix_match() {
        let existing = vec![
            (LogStream::Stdout, "one".to_string()),
            (LogStream::Stdout, "two".to_string()),
            (LogStream::Stdout, "three".to_string()),
        ];
        let fetched = vec![
            (LogStream::Stdout, "two".to_string()),
            (LogStream::Stdout, "three".to_string()),
            (LogStream::Stdout, "four".to_string()),
        ];
        assert_eq!(overlap_len(&existing, &fetched), 2);
    }

    #[test]
    fn overlap_returns_zero_without_match() {
        let existing = vec![(LogStream::Stdout, "one".to_string())];
        let fetched = vec![(LogStream::Stdout, "two".to_string())];
        assert_eq!(overlap_len(&existing, &fetched), 0);
    }

    #[test]
    fn parse_output_lines_extracts_hidden_substep_markers() {
        let encoded = base64::engine::general_purpose::STANDARD.encode("Build");
        let input = format!(
            "{SUBSTEP_START_MARKER}|{encoded}\nhello\n{SUBSTEP_FINISH_MARKER}|{encoded}|0\n"
        );
        let mut current = None;
        let sequence = AtomicU64::new(0);
        let parsed = parse_output_lines(LogStream::Stdout, &input, &mut current, &sequence);

        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].event_type, "substep_started");
        assert_eq!(parsed[0].substep_name.as_deref(), Some("Build"));
        assert_eq!(parsed[1].event_type, "line");
        assert_eq!(parsed[1].substep_name.as_deref(), Some("Build"));
        assert_eq!(parsed[1].message, "hello");
        assert_eq!(parsed[2].event_type, "substep_finished");
        assert_eq!(parsed[2].exit_code, Some(0));
    }

    #[test]
    fn decode_substep_name_rejects_invalid_base64() {
        assert!(decode_substep_name("%%%").is_none());
    }

    fn job_with_env(env: &[(&str, &str, bool)]) -> Job {
        Job::new(JobSpec {
            deployment_id: "run-1".into(),
            project_id: "repo-1".into(),
            workspace_id: "acme-t".into(),
            tenant_id: "acme-t".into(),
            runner_image: "alpine:latest".into(),
            env_vars: env
                .iter()
                .map(|(name, value, secret)| EnvVar {
                    name: name.to_string(),
                    value: value.to_string(),
                    secret: *secret,
                })
                .collect(),
            resources: ResourceSpec::default(),
            priority_tier: PriorityTier::Standard,
            framework: "pipeline".into(),
            idempotency_key: None,
            registry_credentials: None,
            commands: Vec::new(),
            substeps: Vec::new(),
            checkout: None,
            artifact_downloads: Vec::new(),
            artifact_upload_paths: Vec::new(),
            artifact_upload_key: None,
            pipeline_step_run_id: None,
        })
    }

    fn line(sequence: u64, message: &str) -> LogLine {
        LogLine {
            sequence,
            timestamp: chrono::Utc::now(),
            stream: LogStream::Stdout,
            message: message.to_string(),
            substep_name: None,
            event_type: "line".into(),
            exit_code: None,
        }
    }

    /// What a step that echoes its secret, the secret's base64 and a short
    /// secret leaves in the buffered, streamed and persisted logs.
    #[tokio::test]
    async fn logs_never_carry_secret_values() {
        let secret = "s3cr3t-token";
        let encoded = base64::engine::general_purpose::STANDARD.encode(secret);
        let job = job_with_env(&[
            ("API_TOKEN", secret, true),
            ("FLAG", "abc", true),
            ("REGION", "eu-west", false),
        ]);
        let collector = LogCollector::new();
        collector.set_redactor(Redactor::for_job(&job));
        let mut live = collector.subscribe();

        for (i, text) in [
            format!("token={secret}"),
            format!("auth: {encoded}"),
            "short=abc".to_string(),
            "region=eu-west".to_string(),
        ]
        .iter()
        .enumerate()
        {
            collector.push_line(line(i as u64, text)).await;
        }

        // Streamed to a subscriber...
        let mut streamed = Vec::new();
        for _ in 0..4 {
            streamed.push(live.recv().await.unwrap().message);
        }
        // ...and what would be persisted.
        let stored: Vec<String> = collector
            .drain()
            .await
            .into_iter()
            .map(|l| l.message)
            .collect();
        for lines in [&streamed, &stored] {
            assert_eq!(lines[0], "token=***");
            assert!(lines[1].starts_with("auth: ") && lines[1].contains("***"));
            assert!(
                !lines
                    .iter()
                    .any(|l| l.contains(secret) || l.contains(&encoded))
            );
            // Too short to mask, and not a secret anyway.
            assert_eq!(lines[2], "short=abc");
            assert_eq!(lines[3], "region=eu-west");
        }
    }

    #[tokio::test]
    async fn a_collector_without_a_redactor_changes_nothing() {
        let collector = LogCollector::new();
        collector.push_line(line(0, "token=s3cr3t-token")).await;
        let lines = collector.drain().await;
        assert_eq!(lines[0].message, "token=s3cr3t-token");
    }

    #[test]
    fn a_secret_split_across_a_partial_record_boundary_is_masked() {
        // Docker prefixes every record with a timestamp, also each 16 KiB piece
        // of a long line, so the pieces arrive as separate frames.
        let redactor = Redactor::new(["s3cr3t-token-value"]).unwrap();
        let mut r = StreamRedactors::new(Some(&redactor));
        let filler = "x".repeat(16 * 1024 - 8);
        let first = format!("2026-01-02T03:04:05.123456789Z {filler} s3cr3t-tok");
        let second = "2026-01-02T03:04:05.123456790Z en-value tail\n";
        let mut out = r.push(LogStream::Stdout, &first);
        out.push_str(&r.push(LogStream::Stdout, second));
        for (_, rest) in r.finish() {
            out.push_str(&rest);
        }
        assert!(
            !out.contains("s3cr3t"),
            "leaked: {}",
            &out[out.len() - 40..]
        );
        assert!(!out.contains("en-value"));
        assert!(out.ends_with("*** tail\n"));
        // The first record keeps its own timestamp; the continuation's is gone.
        assert!(out.starts_with("2026-01-02T03:04:05.123456789Z "));
        assert!(!out.contains("123456790Z"));
    }

    #[test]
    fn a_new_record_after_a_complete_line_keeps_its_timestamp() {
        let redactor = Redactor::new(["s3cr3t-token-value"]).unwrap();
        let mut r = StreamRedactors::new(Some(&redactor));
        let a = r.push(LogStream::Stdout, "2026-01-02T03:04:05.1Z one\n");
        let b = r.push(LogStream::Stdout, "2026-01-02T03:04:06.2Z two\n");
        assert_eq!(a, "2026-01-02T03:04:05.1Z one\n");
        assert_eq!(b, "2026-01-02T03:04:06.2Z two\n");
        // stdout and stderr are tracked separately.
        let c = r.push(LogStream::Stdout, "2026-01-02T03:04:07.3Z partial");
        let d = r.push(LogStream::Stderr, "2026-01-02T03:04:08.4Z err\n");
        assert!(c.starts_with("2026-01-02T03:04:07.3Z"));
        assert_eq!(d, "2026-01-02T03:04:08.4Z err\n");
    }

    #[test]
    fn only_timestamp_prefixes_are_stripped() {
        assert_eq!(
            strip_record_timestamp("2026-01-02T03:04:05.123456789Z rest of it"),
            "rest of it"
        );
        assert_eq!(
            strip_record_timestamp("no timestamp here"),
            "no timestamp here"
        );
        assert_eq!(strip_record_timestamp("abc"), "abc");
        assert_eq!(
            strip_record_timestamp("12345 not a stamp"),
            "12345 not a stamp"
        );
    }
}
