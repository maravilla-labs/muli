// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! User management gRPC service.

use std::sync::Arc;

use tonic::{Request, Response, Status};
use tracing::info;

use muli_core::traits::{PipelineRunStore, StepRunStore, UserStore};
use muli_core::user::TenantUser;

use muli_proto::user_service_server::UserService;
use muli_proto::{
    CreateUserRequest, DeleteUserRequest, DeleteUserResponse, GetUserRequest, ListUsersRequest,
    ListUsersResponse, ResumeUserRequest, SuspendUserRequest, TenantUser as ProtoTenantUser,
};

use super::util::{datetime_to_proto, validate_tenant};

pub struct UserServiceImpl {
    pub user_store: Arc<dyn UserStore>,
    /// Pipeline stores, used to cancel a suspended user's active runs. `None`
    /// when pipelines are not configured.
    pub pipeline_run_store: Option<Arc<dyn PipelineRunStore>>,
    pub step_run_store: Option<Arc<dyn StepRunStore>>,
}

impl UserServiceImpl {
    /// The user of this tenant, or `NotFound` (also for another tenant's user).
    async fn tenant_user(&self, tenant_id: &str, user_id: &str) -> Result<TenantUser, Status> {
        if user_id.is_empty() {
            return Err(Status::invalid_argument("user_id is required"));
        }
        self.user_store
            .get_user_in_tenant(tenant_id, user_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get user: {e}")))?
            .ok_or_else(|| Status::not_found(format!("user {user_id} not found")))
    }

    /// Cancel the user's pending and running pipeline runs. A run belongs to a
    /// user when it was started by their push (`actor_user_id`) or manually on
    /// their behalf (`triggered_by` names their id, handle or external id).
    /// Returns the number of runs canceled.
    async fn cancel_active_runs(&self, user: &TenantUser) -> Result<usize, Status> {
        let (Some(runs), Some(steps)) = (&self.pipeline_run_store, &self.step_run_store) else {
            return Ok(0);
        };
        let names = [
            user.id.as_str(),
            user.handle.as_str(),
            user.external_id.as_str(),
        ];
        let owns = |name: &str| !name.is_empty() && names.contains(&name);
        let active = runs
            .list_active(&user.tenant_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to list runs: {e}")))?;
        let mut canceled = 0;
        for mut run in active {
            // Push and schedule runs record the tenant id as `triggered_by`; only
            // a manual run's value names a person.
            let theirs = run.actor_user_id.as_deref().is_some_and(owns)
                || (run.triggered_by != run.tenant_id && owns(&run.triggered_by));
            if theirs {
                super::pipeline_service::runs::cancel_run_and_steps(
                    runs.as_ref(),
                    steps.as_ref(),
                    &mut run,
                )
                .await?;
                canceled += 1;
            }
        }
        Ok(canceled)
    }
}

fn user_to_proto(u: &TenantUser) -> ProtoTenantUser {
    ProtoTenantUser {
        id: u.id.clone(),
        tenant_id: u.tenant_id.clone(),
        handle: u.handle.clone(),
        external_id: u.external_id.clone(),
        email: u.email.clone(),
        created_at: Some(datetime_to_proto(u.created_at)),
        suspended: u.suspended,
        suspended_at: u.suspended_at.map(datetime_to_proto),
        suspended_reason: u.suspended_reason.clone(),
    }
}

#[tonic::async_trait]
impl UserService for UserServiceImpl {
    async fn create_user(
        &self,
        request: Request<CreateUserRequest>,
    ) -> Result<Response<ProtoTenantUser>, Status> {
        let (_caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        if req.tenant_id.is_empty() {
            return Err(Status::invalid_argument("tenant_id is required"));
        }
        if req.handle.is_empty() {
            return Err(Status::invalid_argument("handle is required"));
        }
        if req.external_id.is_empty() {
            return Err(Status::invalid_argument("external_id is required"));
        }

        let user = TenantUser::new(
            req.tenant_id.clone(),
            req.handle.clone(),
            req.external_id.clone(),
            req.email.clone(),
        );

        self.user_store
            .create_user(&user)
            .await
            .map_err(|e| Status::already_exists(format!("Failed to create user: {e}")))?;

        info!(
            operation = "create_user",
            tenant_id = %req.tenant_id,
            handle = %req.handle,
            user_id = %user.id,
            "audit: tenant user created"
        );

        Ok(Response::new(user_to_proto(&user)))
    }

    async fn get_user(
        &self,
        request: Request<GetUserRequest>,
    ) -> Result<Response<ProtoTenantUser>, Status> {
        let (caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        if req.user_id.is_empty() {
            return Err(Status::invalid_argument("user_id is required"));
        }

        let user = self
            .user_store
            .get_user(&req.user_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to get user: {e}")))?
            .ok_or_else(|| Status::not_found(format!("user {} not found", req.user_id)))?;

        // Verify the user belongs to the caller's tenant
        if user.tenant_id != caller_tenant {
            return Err(Status::not_found(format!("user {} not found", req.user_id)));
        }

        Ok(Response::new(user_to_proto(&user)))
    }

    async fn delete_user(
        &self,
        request: Request<DeleteUserRequest>,
    ) -> Result<Response<DeleteUserResponse>, Status> {
        let (caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        if req.user_id.is_empty() {
            return Err(Status::invalid_argument("user_id is required"));
        }

        // Verify the user belongs to this tenant before deletion
        let user = self
            .user_store
            .get_user(&req.user_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to look up user: {e}")))?
            .ok_or_else(|| Status::not_found(format!("user {} not found", req.user_id)))?;

        if user.tenant_id != caller_tenant {
            return Err(Status::not_found(format!("user {} not found", req.user_id)));
        }

        self.user_store
            .delete_user(&req.user_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to delete user: {e}")))?;

        info!(
            operation = "delete_user",
            tenant_id = %caller_tenant,
            user_id = %req.user_id,
            "audit: tenant user deleted"
        );

        Ok(Response::new(DeleteUserResponse {}))
    }

    async fn list_users(
        &self,
        request: Request<ListUsersRequest>,
    ) -> Result<Response<ListUsersResponse>, Status> {
        let (_caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;

        let users = self
            .user_store
            .list_users(&req.tenant_id)
            .await
            .map_err(|e| Status::internal(format!("Failed to list users: {e}")))?;

        Ok(Response::new(ListUsersResponse {
            users: users.iter().map(user_to_proto).collect(),
        }))
    }

    async fn suspend_user(
        &self,
        request: Request<SuspendUserRequest>,
    ) -> Result<Response<ProtoTenantUser>, Status> {
        let (caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let mut user = self.tenant_user(&caller_tenant, &req.user_id).await?;

        if user.suspend(&req.reason) {
            self.user_store
                .update_user(&user)
                .await
                .map_err(|e| Status::internal(format!("Failed to suspend user: {e}")))?;
        }
        // Also on a repeated call, so a call that failed after the user was
        // marked suspended finishes its work when retried.
        let canceled = self.cancel_active_runs(&user).await?;

        info!(
            operation = "suspend_user",
            tenant_id = %caller_tenant,
            user_id = %user.id,
            canceled_runs = canceled,
            "audit: tenant user suspended"
        );
        Ok(Response::new(user_to_proto(&user)))
    }

    async fn resume_user(
        &self,
        request: Request<ResumeUserRequest>,
    ) -> Result<Response<ProtoTenantUser>, Status> {
        let (caller_tenant, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let mut user = self.tenant_user(&caller_tenant, &req.user_id).await?;

        if user.resume() {
            self.user_store
                .update_user(&user)
                .await
                .map_err(|e| Status::internal(format!("Failed to resume user: {e}")))?;
        }

        info!(
            operation = "resume_user",
            tenant_id = %caller_tenant,
            user_id = %user.id,
            "audit: tenant user resumed"
        );
        Ok(Response::new(user_to_proto(&user)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use muli_core::pipeline::{
        FailureStrategy, PipelineRun, PipelineRunState, PipelineTrigger, StepRun, StepRunState,
    };
    use muli_core::traits::PipelineRunStore;
    use muli_store::sqlite::{
        SqlitePipelineRunStore, SqliteStepRunStore, SqliteStoreFactory, SqliteUserStore,
    };

    const TENANT: &str = "acme-t";

    struct Harness {
        svc: UserServiceImpl,
        users: Arc<dyn UserStore>,
        runs: Arc<dyn PipelineRunStore>,
        steps: Arc<dyn StepRunStore>,
        _dir: tempfile::TempDir,
    }

    async fn harness() -> Harness {
        let dir = tempfile::tempdir().unwrap();
        let factory = SqliteStoreFactory::new(dir.path()).await.unwrap();
        let users: Arc<dyn UserStore> = Arc::new(SqliteUserStore::new(factory.clone()));
        let runs: Arc<dyn PipelineRunStore> =
            Arc::new(SqlitePipelineRunStore::new(factory.clone()));
        let steps: Arc<dyn StepRunStore> = Arc::new(SqliteStepRunStore::new(factory));
        Harness {
            svc: UserServiceImpl {
                user_store: users.clone(),
                pipeline_run_store: Some(runs.clone()),
                step_run_store: Some(steps.clone()),
            },
            users,
            runs,
            steps,
            _dir: dir,
        }
    }

    fn req<T>(msg: T, tenant: &str) -> Request<T> {
        let mut r = Request::new(msg);
        r.metadata_mut()
            .insert("x-tenant-id", tenant.parse().unwrap());
        r
    }

    async fn add_user(h: &Harness, handle: &str) -> String {
        h.svc
            .create_user(req(
                CreateUserRequest {
                    tenant_id: TENANT.into(),
                    handle: handle.into(),
                    external_id: format!("ext-{handle}"),
                    email: format!("{handle}@example.com"),
                },
                TENANT,
            ))
            .await
            .unwrap()
            .into_inner()
            .id
    }

    async fn suspend(h: &Harness, id: &str) -> Result<ProtoTenantUser, Status> {
        h.svc
            .suspend_user(req(
                SuspendUserRequest {
                    tenant_id: TENANT.into(),
                    user_id: id.into(),
                    reason: "abuse report".into(),
                },
                TENANT,
            ))
            .await
            .map(Response::into_inner)
    }

    async fn resume(h: &Harness, id: &str) -> Result<ProtoTenantUser, Status> {
        h.svc
            .resume_user(req(
                ResumeUserRequest {
                    tenant_id: TENANT.into(),
                    user_id: id.into(),
                },
                TENANT,
            ))
            .await
            .map(Response::into_inner)
    }

    /// An active run (with one pending step) acting for `actor`.
    async fn active_run(h: &Harness, n: u64, actor: Option<&str>, manual: Option<&str>) -> String {
        let trigger = match manual {
            Some(who) => PipelineTrigger::Manual {
                triggered_by: who.into(),
            },
            None => PipelineTrigger::Push {
                ref_name: "refs/heads/main".into(),
                changed_paths: vec![],
            },
        };
        let mut run = PipelineRun::new(
            "pipe".into(),
            TENANT.into(),
            "repo".into(),
            n,
            "abc".into(),
            "refs/heads/main".into(),
            trigger,
            String::new(),
        );
        run.state = PipelineRunState::Running;
        run.actor_user_id = actor.map(str::to_string);
        run.triggered_by = manual.map_or_else(|| TENANT.to_string(), str::to_string);
        h.runs.create_run(&run).await.unwrap();
        h.steps
            .create_step(&StepRun::new(
                run.id.clone(),
                TENANT.into(),
                "build".into(),
                FailureStrategy::Stop,
                None,
            ))
            .await
            .unwrap();
        run.id
    }

    async fn run_state(h: &Harness, id: &str) -> PipelineRunState {
        h.runs.get_run(TENANT, id).await.unwrap().unwrap().state
    }

    #[tokio::test]
    async fn suspend_and_resume_report_state_and_are_idempotent() {
        let h = harness().await;
        let alice = add_user(&h, "alice").await;
        let bob = add_user(&h, "bob").await;

        let first = suspend(&h, &alice).await.unwrap();
        assert!(first.suspended);
        assert_eq!(first.suspended_reason, "abuse report");
        let at = first.suspended_at.expect("suspended_at");

        // A second suspension keeps the original time and reason.
        let again = h
            .svc
            .suspend_user(req(
                SuspendUserRequest {
                    tenant_id: TENANT.into(),
                    user_id: alice.clone(),
                    reason: "something else".into(),
                },
                TENANT,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(again.suspended_at, Some(at));
        assert_eq!(again.suspended_reason, "abuse report");

        // GetUser and ListUsers report it; bob is unaffected.
        let got = h
            .svc
            .get_user(req(
                GetUserRequest {
                    tenant_id: TENANT.into(),
                    user_id: alice.clone(),
                },
                TENANT,
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(got.suspended && got.suspended_at.is_some());
        let listed = h
            .svc
            .list_users(req(
                ListUsersRequest {
                    tenant_id: TENANT.into(),
                },
                TENANT,
            ))
            .await
            .unwrap()
            .into_inner()
            .users;
        let state = |id: &str| listed.iter().find(|u| u.id == id).map(|u| u.suspended);
        assert_eq!(state(&alice), Some(true));
        assert_eq!(state(&bob), Some(false));
        assert!(muli_core::user::is_suspended(h.users.as_ref(), TENANT, &alice).await);
        assert!(!muli_core::user::is_suspended(h.users.as_ref(), TENANT, &bob).await);

        // Resume (twice) clears it.
        let resumed = resume(&h, &alice).await.unwrap();
        assert!(!resumed.suspended && resumed.suspended_at.is_none());
        assert!(resumed.suspended_reason.is_empty());
        assert!(!resume(&h, &alice).await.unwrap().suspended);
        assert!(!muli_core::user::is_suspended(h.users.as_ref(), TENANT, &alice).await);
    }

    #[tokio::test]
    async fn suspend_cancels_only_that_users_active_runs() {
        let h = harness().await;
        let alice = add_user(&h, "alice").await;
        let bob = add_user(&h, "bob").await;

        let pushed = active_run(&h, 1, Some(&alice), None).await;
        let manual_by_handle = active_run(&h, 2, None, Some("alice")).await;
        let bobs = active_run(&h, 3, Some(&bob), None).await;
        let system = active_run(&h, 4, None, None).await;

        suspend(&h, &alice).await.unwrap();

        for id in [&pushed, &manual_by_handle] {
            assert_eq!(run_state(&h, id).await, PipelineRunState::Cancelled);
            let steps = h.steps.list_by_run(TENANT, id).await.unwrap();
            assert!(steps.iter().all(|s| s.state == StepRunState::Cancelled));
        }
        for id in [&bobs, &system] {
            assert_eq!(run_state(&h, id).await, PipelineRunState::Running);
        }

        // Resuming does not revive canceled runs, and a repeated suspend is harmless.
        resume(&h, &alice).await.unwrap();
        suspend(&h, &alice).await.unwrap();
        assert_eq!(run_state(&h, &bobs).await, PipelineRunState::Running);
    }

    #[tokio::test]
    async fn suspend_validates_user_and_tenant() {
        let h = harness().await;
        let alice = add_user(&h, "alice").await;

        assert_eq!(
            suspend(&h, "").await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            suspend(&h, "nobody").await.unwrap_err().code(),
            tonic::Code::NotFound
        );
        // Another tenant cannot suspend this tenant's user.
        let err = h
            .svc
            .suspend_user(req(
                SuspendUserRequest {
                    tenant_id: "other-t".into(),
                    user_id: alice.clone(),
                    reason: String::new(),
                },
                "other-t",
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
        assert!(!muli_core::user::is_suspended(h.users.as_ref(), TENANT, &alice).await);
    }
}
