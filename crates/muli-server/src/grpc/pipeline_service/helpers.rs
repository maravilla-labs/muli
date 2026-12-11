// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Shared helper functions for pipeline service RPCs.

use std::sync::Arc;

use tonic::Status;

use muli_core::pipeline::{FailureStrategy as DomainFailureStrategy, StepRun as DomainStep};
use muli_core::traits::StepRunStore;

/// Parse YAML, expand matrix, create StepRun records for a run.
pub async fn create_steps_from_yaml(
    yaml_content: &str,
    run_id: &str,
    tenant_id: &str,
    step_store: &Arc<dyn StepRunStore>,
) -> Result<Vec<DomainStep>, Status> {
    let pipeline_def = muli_pipeline::yaml::parser::parse_pipeline(yaml_content)
        .map_err(|e| Status::invalid_argument(format!("Invalid pipeline YAML: {e}")))?;

    muli_pipeline::yaml::validation::validate_pipeline(&pipeline_def)
        .map_err(|e| Status::invalid_argument(format!("Pipeline validation failed: {e}")))?;

    let mut all_steps = Vec::new();
    if !pipeline_def.jobs.is_empty() {
        for (job_name, job_def) in &pipeline_def.jobs {
            let expanded = muli_pipeline::dag::matrix::expand_job_matrix(job_name, job_def)
                .map_err(|e| Status::invalid_argument(format!("Matrix expansion failed: {e}")))?;

            for (step_name, matrix_values) in expanded {
                let failure_strategy = match job_def.failure_strategy.as_deref() {
                    Some("continue") => DomainFailureStrategy::Continue,
                    Some("ignore") => DomainFailureStrategy::Ignore,
                    _ => DomainFailureStrategy::Stop,
                };
                let mut step = DomainStep::new(
                    run_id.to_string(),
                    tenant_id.to_string(),
                    step_name,
                    failure_strategy,
                    matrix_values,
                );
                step.depends_on = job_def.needs.clone();
                step_store
                    .create_step(&step)
                    .await
                    .map_err(|e| Status::internal(format!("Failed to create step: {e}")))?;
                all_steps.push(step);
            }
        }
    } else {
        for step_def in &pipeline_def.steps {
            let expanded = muli_pipeline::dag::matrix::expand_matrix(step_def)
                .map_err(|e| Status::invalid_argument(format!("Matrix expansion failed: {e}")))?;

            for es in expanded {
                let failure_strategy = match es.failure_strategy.as_deref() {
                    Some("continue") => DomainFailureStrategy::Continue,
                    Some("ignore") => DomainFailureStrategy::Ignore,
                    _ => DomainFailureStrategy::Stop,
                };
                let step = DomainStep::new(
                    run_id.to_string(),
                    tenant_id.to_string(),
                    es.name.clone(),
                    failure_strategy,
                    None,
                );
                step_store
                    .create_step(&step)
                    .await
                    .map_err(|e| Status::internal(format!("Failed to create step: {e}")))?;
                all_steps.push(step);
            }
        }
    }
    Ok(all_steps)
}

impl super::PipelineServiceImpl {
    /// Load a run and prove it belongs to the caller's tenant and, when the
    /// request names one, to `repo_id`. A mismatch is the same NotFound as a
    /// missing run, so a run id of another repository reveals nothing.
    /// With `pipeline_require_repo_id` on, an empty `repo_id` is refused.
    pub(super) async fn authorize_run(
        &self,
        tenant_id: &str,
        run_id: &str,
        repo_id: &str,
    ) -> Result<muli_core::pipeline::PipelineRun, Status> {
        if self.require_repo_id && repo_id.is_empty() {
            return Err(Status::invalid_argument("repo_id is required"));
        }
        let not_found = || Status::not_found(format!("run {run_id} not found"));
        let run = self
            .run_store
            .get_run(tenant_id, run_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get run: {e}")))?
            .ok_or_else(not_found)?;
        if run.tenant_id != tenant_id || (!repo_id.is_empty() && run.repo_id != repo_id) {
            return Err(not_found());
        }
        Ok(run)
    }
}
