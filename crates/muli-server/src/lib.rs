// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Muli server: gRPC services, metrics, and embedded registry/git hosting.

pub mod cleanup;
pub mod config;
pub mod embedded_agent;
pub mod enforcement;
pub mod execution;
pub mod grpc;
pub mod metrics;
mod pipeline_clone_url;
pub(crate) mod pipeline_job_submitter;
mod pipeline_trigger;
pub mod recovery;
pub mod release_storage;
pub(crate) mod secret_resolver;
pub mod shutdown;
mod start_grpc;
pub mod startup;
pub(crate) mod stores;
pub mod tenant_purge;
pub mod watchdog;

pub use pipeline_trigger::PipelineTriggerImpl;
pub use startup::run;
