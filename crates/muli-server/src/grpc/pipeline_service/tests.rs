// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Run-scoped RPCs check that the run belongs to the repository the request
//! names. A second repository of the same tenant is the negative case.

use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use tempfile::TempDir;
use tonic::{Code, Request};

use muli_core::job::model::Job;
use muli_core::pipeline::{
    Artifact, FailureStrategy, Pipeline, PipelineRun, PipelineTrigger, StepRun,
};
use muli_core::traits::{ArtifactStore, PipelineRunStore, PipelineStore, StepRunStore};
use muli_pipeline::artifact::storage::ArtifactStorage;
use muli_pipeline::dag::executor::JobSubmitter;
use muli_proto::pipeline_service_server::PipelineService;
use muli_proto::{
    CancelPipelineRequest, DownloadArtifactRequest, GetStepLogsRequest, ListArtifactsRequest,
    RetryPipelineRequest, StreamStepLogsRequest,
};
use muli_store::sqlite::{
    SqliteArtifactStore, SqliteCacheStore, SqliteGitTokenStore, SqliteJobLogStore, SqliteJobStore,
    SqliteOrgSecretStore, SqlitePipelineRunStore, SqlitePipelineSecretStore, SqlitePipelineStore,
    SqliteRepositoryStore, SqliteStepRunStore, SqliteStoreFactory,
};

use super::PipelineServiceImpl;

const TENANT: &str = "acme-t";

struct NoopSubmitter;

#[async_trait]
impl JobSubmitter for NoopSubmitter {
    async fn submit(&self, job: Job) -> muli_core::error::Result<String> {
        Ok(job.id)
    }
}

/// One repository's run, with a step and an artifact.
struct Fixture {
    repo: String,
    run: String,
    artifact: String,
}

struct Env {
    svc: PipelineServiceImpl,
    run_store: Arc<dyn PipelineRunStore>,
    a: Fixture,
    b: Fixture,
    _dirs: (TempDir, TempDir, TempDir),
}

async fn seed(
    repo: &str,
    pipelines: &Arc<dyn PipelineStore>,
    runs: &Arc<dyn PipelineRunStore>,
    steps: &Arc<dyn StepRunStore>,
    artifacts: &Arc<dyn ArtifactStore>,
    storage: &ArtifactStorage,
) -> Fixture {
    let pipeline = Pipeline::new(TENANT.into(), repo.into(), "ci".into(), "sha".into());
    pipelines.upsert_pipeline(&pipeline).await.unwrap();
    let run = PipelineRun::new(
        pipeline.id.clone(),
        TENANT.into(),
        repo.into(),
        1,
        "deadbeef".into(),
        "refs/heads/main".into(),
        PipelineTrigger::Manual {
            triggered_by: "ci".into(),
        },
        "name: ci\n".into(),
    );
    runs.create_run(&run).await.unwrap();
    let mut step = StepRun::new(
        run.id.clone(),
        TENANT.into(),
        "build".into(),
        FailureStrategy::Stop,
        None,
    );
    step.job_id = Some(format!("job-{repo}"));
    steps.create_step(&step).await.unwrap();
    let (size, sha) = storage
        .upload(TENANT, &run.id, "out.bin", repo.as_bytes())
        .await
        .unwrap();
    let artifact = Artifact::new(
        TENANT.into(),
        run.id.clone(),
        "build".into(),
        "out.bin".into(),
        size,
        sha,
        None,
    );
    artifacts.create_artifact(&artifact).await.unwrap();
    Fixture {
        repo: repo.into(),
        run: run.id,
        artifact: artifact.id,
    }
}

async fn env(require_repo_id: bool) -> Env {
    let store_dir = TempDir::new().unwrap();
    let factory = SqliteStoreFactory::new(store_dir.path()).await.unwrap();
    let artifact_dir = TempDir::new().unwrap();
    let git_dir = TempDir::new().unwrap();

    let pipelines: Arc<dyn PipelineStore> = Arc::new(SqlitePipelineStore::new(factory.clone()));
    let run_store: Arc<dyn PipelineRunStore> =
        Arc::new(SqlitePipelineRunStore::new(factory.clone()));
    let steps: Arc<dyn StepRunStore> = Arc::new(SqliteStepRunStore::new(factory.clone()));
    let artifacts: Arc<dyn ArtifactStore> = Arc::new(SqliteArtifactStore::new(factory.clone()));
    let storage = Arc::new(ArtifactStorage::new(artifact_dir.path()));

    let a = seed(
        "repo-a", &pipelines, &run_store, &steps, &artifacts, &storage,
    )
    .await;
    let b = seed(
        "repo-b", &pipelines, &run_store, &steps, &artifacts, &storage,
    )
    .await;

    let svc = PipelineServiceImpl {
        pipeline_store: pipelines,
        run_store: run_store.clone(),
        step_store: steps,
        artifact_store: artifacts,
        artifact_storage: storage,
        cache_store: Arc::new(SqliteCacheStore::new(factory.clone())),
        secret_store: Arc::new(SqlitePipelineSecretStore::new(factory.clone())),
        job_store: Arc::new(SqliteJobStore::new(factory.clone())),
        job_log_store: Arc::new(SqliteJobLogStore::new(factory.clone())),
        log_collectors: Arc::new(DashMap::new()),
        max_log_lines: 100,
        job_submitter: Arc::new(NoopSubmitter),
        repo_store: Arc::new(SqliteRepositoryStore::new(factory.clone())),
        git_root: git_dir.path().to_path_buf(),
        token_store: Arc::new(SqliteGitTokenStore::new(factory.clone())),
        git_base_url: "http://localhost:7000".into(),
        org_secret_store: Arc::new(SqliteOrgSecretStore::new(factory)),
        pipeline_trigger: None,
        require_repo_id,
        encryption_key: None,
    };
    Env {
        svc,
        run_store,
        a,
        b,
        _dirs: (store_dir, artifact_dir, git_dir),
    }
}

fn req<T>(msg: T) -> Request<T> {
    let mut r = Request::new(msg);
    r.metadata_mut()
        .insert("x-tenant-id", TENANT.parse().unwrap());
    r
}

/// The status code each run-scoped RPC answers for `run` asked under `repo`
/// (`None` = the request was authorized and the RPC went on to run).
async fn codes(
    env: &Env,
    run: &str,
    artifact: &str,
    repo: &str,
) -> Vec<(&'static str, Option<Code>)> {
    let svc = &env.svc;
    let t = TENANT.to_string();
    vec![
        (
            "get_step_logs",
            svc.get_step_logs(req(GetStepLogsRequest {
                tenant_id: t.clone(),
                run_id: run.into(),
                step_name: "build".into(),
                tail: 10,
                repo_id: repo.into(),
            }))
            .await
            .err()
            .map(|e| e.code()),
        ),
        (
            "stream_step_logs",
            svc.stream_step_logs(req(StreamStepLogsRequest {
                tenant_id: t.clone(),
                run_id: run.into(),
                step_name: "build".into(),
                repo_id: repo.into(),
            }))
            .await
            .err()
            .map(|e| e.code()),
        ),
        (
            "list_artifacts",
            svc.list_artifacts(req(ListArtifactsRequest {
                tenant_id: t.clone(),
                run_id: run.into(),
                repo_id: repo.into(),
            }))
            .await
            .err()
            .map(|e| e.code()),
        ),
        (
            "download_artifact",
            svc.download_artifact(req(DownloadArtifactRequest {
                tenant_id: t.clone(),
                artifact_id: artifact.into(),
                repo_id: repo.into(),
            }))
            .await
            .err()
            .map(|e| e.code()),
        ),
        (
            "retry_pipeline",
            // The run is not terminal, so an authorized retry stops at a
            // precondition, never at NotFound.
            svc.retry_pipeline(req(RetryPipelineRequest {
                tenant_id: t.clone(),
                run_id: run.into(),
                repo_id: repo.into(),
            }))
            .await
            .err()
            .map(|e| e.code()),
        ),
    ]
}

#[tokio::test]
async fn another_repositorys_run_is_not_found_on_every_run_scoped_rpc() {
    let env = env(false).await;
    // Repo A's coordinates against repo B's run and artifact.
    for (rpc, code) in codes(&env, &env.b.run, &env.b.artifact, &env.a.repo).await {
        assert_eq!(code, Some(Code::NotFound), "{rpc}");
    }
    // Cancel too, and it must not have canceled anything.
    let err = env
        .svc
        .cancel_pipeline(req(CancelPipelineRequest {
            tenant_id: TENANT.into(),
            run_id: env.b.run.clone(),
            repo_id: env.a.repo.clone(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let b = env
        .run_store
        .get_run(TENANT, &env.b.run)
        .await
        .unwrap()
        .unwrap();
    assert!(!b.state.is_terminal(), "repo B's run must be untouched");
}

#[tokio::test]
async fn own_repository_is_authorized() {
    let env = env(false).await;
    for (rpc, code) in codes(&env, &env.a.run, &env.a.artifact, &env.a.repo).await {
        assert_ne!(code, Some(Code::NotFound), "{rpc}");
        assert_ne!(code, Some(Code::InvalidArgument), "{rpc}");
    }
    env.svc
        .cancel_pipeline(req(CancelPipelineRequest {
            tenant_id: TENANT.into(),
            run_id: env.a.run.clone(),
            repo_id: env.a.repo.clone(),
        }))
        .await
        .unwrap();
}

#[tokio::test]
async fn requests_without_repo_id_keep_working_by_default() {
    let env = env(false).await;
    for (rpc, code) in codes(&env, &env.a.run, &env.a.artifact, "").await {
        assert_ne!(code, Some(Code::NotFound), "{rpc}");
        assert_ne!(code, Some(Code::InvalidArgument), "{rpc}");
    }
}

#[tokio::test]
async fn the_setting_makes_repo_id_required() {
    let env = env(true).await;
    for (rpc, code) in codes(&env, &env.a.run, &env.a.artifact, "").await {
        assert_eq!(code, Some(Code::InvalidArgument), "{rpc}");
    }
    let err = env
        .svc
        .cancel_pipeline(req(CancelPipelineRequest {
            tenant_id: TENANT.into(),
            run_id: env.a.run.clone(),
            repo_id: String::new(),
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    // Naming the repository works, and the wrong one is still refused.
    for (rpc, code) in codes(&env, &env.a.run, &env.a.artifact, &env.a.repo).await {
        assert_ne!(code, Some(Code::NotFound), "{rpc}");
        assert_ne!(code, Some(Code::InvalidArgument), "{rpc}");
    }
    for (rpc, code) in codes(&env, &env.a.run, &env.a.artifact, &env.b.repo).await {
        assert_eq!(code, Some(Code::NotFound), "{rpc}");
    }
}
