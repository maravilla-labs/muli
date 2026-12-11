// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Release management gRPC service.
//!
//! Access is tenant-scoped: every RPC validates the `x-tenant-id` metadata
//! against the request and checks the release belongs to the caller's tenant +
//! repo. That is the default-safe (private) gate; a public, anonymous-pull
//! download path (mirroring git read) is a follow-up.

use std::sync::Arc;

use chrono::Utc;
use tonic::{Request, Response, Status};

use muli_core::release::{NewRelease, Release as CoreRelease, ReleaseAsset as CoreAsset};
use muli_core::traits::ReleaseStore;

use muli_proto::release_service_server::ReleaseService;
use muli_proto::{
    CreateReleaseRequest, DeleteReleaseAssetRequest, DeleteReleaseAssetResponse,
    DeleteReleaseRequest, DeleteReleaseResponse, DownloadReleaseAssetRequest,
    DownloadReleaseAssetResponse, GetReleaseByTagRequest, GetReleaseRequest,
    ListReleaseAssetsRequest, ListReleaseAssetsResponse, ListReleasesRequest, ListReleasesResponse,
    Release as ProtoRelease, ReleaseAsset as ProtoAsset, ReleaseAssetChunk, UpdateReleaseRequest,
    UploadReleaseAssetRequest,
};

use futures::{Stream, StreamExt};
use std::pin::Pin;
use tokio_util::io::ReaderStream;

/// Bytes per streamed frame. Matches the artifact download path.
const ASSET_CHUNK_BYTES: usize = 64 * 1024;

use super::util::{datetime_to_proto, domain_err_to_grpc, validate_tenant};
use crate::release_storage::ReleaseAssetStorage;

pub struct ReleaseServiceImpl {
    pub store: Arc<dyn ReleaseStore>,
    pub asset_storage: Arc<ReleaseAssetStorage>,
    /// Refuse asset downloads that do not name their release (see
    /// `DownloadReleaseAssetRequest.release_id`). Off by default so callers
    /// written before the field existed keep working.
    pub require_release_id: bool,
}

fn asset_to_proto(a: CoreAsset) -> ProtoAsset {
    ProtoAsset {
        id: a.id,
        release_id: a.release_id,
        name: a.name,
        size: a.size,
        sha256: a.sha256,
        content_type: a.content_type,
        storage_key: a.storage_key,
        created_at: Some(datetime_to_proto(a.created_at)),
        tenant_id: a.tenant_id,
    }
}

fn release_to_proto(r: CoreRelease) -> ProtoRelease {
    ProtoRelease {
        id: r.id,
        tenant_id: r.tenant_id,
        repo_id: r.repo_id,
        tag: r.tag,
        target_commitish: r.target_commitish,
        name: r.name,
        body: r.body,
        draft: r.draft,
        prerelease: r.prerelease,
        created_by: r.created_by,
        created_at: Some(datetime_to_proto(r.created_at)),
        updated_at: Some(datetime_to_proto(r.updated_at)),
        published_at: r.published_at.map(datetime_to_proto),
        assets: r.assets.into_iter().map(asset_to_proto).collect(),
    }
}

impl ReleaseServiceImpl {
    /// Resolve the asset a download request names, proving it belongs to the
    /// request's tenant, repository and (when given) release. Every mismatch
    /// is the same NotFound, so an asset id of another repository is
    /// indistinguishable from one that does not exist.
    async fn authorize_asset(
        &self,
        req: &DownloadReleaseAssetRequest,
    ) -> Result<CoreAsset, Status> {
        if self.require_release_id && req.release_id.is_empty() {
            return Err(Status::invalid_argument("release_id is required"));
        }
        let not_found = || Status::not_found("asset not found");
        let asset = self
            .store
            .get_asset(&req.asset_id)
            .await
            .map_err(domain_err_to_grpc)?
            .filter(|a| a.tenant_id == req.tenant_id)
            .ok_or_else(not_found)?;
        if !req.release_id.is_empty() && asset.release_id != req.release_id {
            return Err(not_found());
        }
        // The release the asset hangs off must belong to the repository. This
        // is the check callers of the old request shape get too.
        if !req.repo_id.is_empty() || !req.release_id.is_empty() {
            self.owned_release(&req.tenant_id, &req.repo_id, &asset.release_id)
                .await
                .map_err(|_| not_found())?;
        }
        Ok(asset)
    }

    /// Fetch a release and enforce tenant + repo scoping.
    async fn owned_release(
        &self,
        tenant_id: &str,
        repo_id: &str,
        release_id: &str,
    ) -> Result<CoreRelease, Status> {
        self.store
            .get_release(release_id)
            .await
            .map_err(domain_err_to_grpc)?
            .filter(|r| r.tenant_id == tenant_id && r.repo_id == repo_id)
            .ok_or_else(|| Status::not_found("release not found"))
    }
}

#[tonic::async_trait]
impl ReleaseService for ReleaseServiceImpl {
    type DownloadReleaseAssetStreamStream =
        Pin<Box<dyn Stream<Item = Result<ReleaseAssetChunk, Status>> + Send>>;

    async fn create_release(
        &self,
        request: Request<CreateReleaseRequest>,
    ) -> Result<Response<ProtoRelease>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        // `create_tag` is accepted but tag creation via git is a follow-up; the
        // common flow pushes the tag, then records the release against it.
        let rel = CoreRelease::new(NewRelease {
            tenant_id: req.tenant_id,
            repo_id: req.repo_id,
            tag: req.tag,
            target_commitish: req.target_commitish,
            name: req.name,
            body: req.body,
            draft: req.draft,
            prerelease: req.prerelease,
            created_by: req.created_by,
        })
        .map_err(domain_err_to_grpc)?;
        self.store
            .create_release(&rel)
            .await
            .map_err(domain_err_to_grpc)?;
        Ok(Response::new(release_to_proto(rel)))
    }

    async fn get_release(
        &self,
        request: Request<GetReleaseRequest>,
    ) -> Result<Response<ProtoRelease>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let rel = self
            .owned_release(&req.tenant_id, &req.repo_id, &req.release_id)
            .await?;
        Ok(Response::new(release_to_proto(rel)))
    }

    async fn get_release_by_tag(
        &self,
        request: Request<GetReleaseByTagRequest>,
    ) -> Result<Response<ProtoRelease>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let rel = self
            .store
            .get_release_by_tag(&req.repo_id, &req.tag)
            .await
            .map_err(domain_err_to_grpc)?
            .filter(|r| r.tenant_id == req.tenant_id)
            .ok_or_else(|| Status::not_found("release not found"))?;
        Ok(Response::new(release_to_proto(rel)))
    }

    async fn list_releases(
        &self,
        request: Request<ListReleasesRequest>,
    ) -> Result<Response<ListReleasesResponse>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        // Fetch all (filtered) so we can return an accurate `total` with the page.
        let all = self
            .store
            .list_releases(&req.repo_id, req.published_only, 0, 0)
            .await
            .map_err(domain_err_to_grpc)?;
        let all: Vec<CoreRelease> = all
            .into_iter()
            .filter(|r| r.tenant_id == req.tenant_id)
            .collect();
        let total = all.len() as u32;
        let take = if req.limit == 0 {
            usize::MAX
        } else {
            req.limit as usize
        };
        let releases = all
            .into_iter()
            .skip(req.offset as usize)
            .take(take)
            .map(release_to_proto)
            .collect();
        Ok(Response::new(ListReleasesResponse { releases, total }))
    }

    async fn update_release(
        &self,
        request: Request<UpdateReleaseRequest>,
    ) -> Result<Response<ProtoRelease>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let mut rel = self
            .owned_release(&req.tenant_id, &req.repo_id, &req.release_id)
            .await?;
        if let Some(name) = req.name {
            rel.name = name;
        }
        if let Some(body) = req.body {
            rel.body = body;
        }
        if let Some(prerelease) = req.prerelease {
            rel.prerelease = prerelease;
        }
        if let Some(draft) = req.draft {
            // Publishing a previously-draft release stamps `published_at`.
            if rel.draft && !draft && rel.published_at.is_none() {
                rel.published_at = Some(Utc::now());
            }
            rel.draft = draft;
        }
        rel.updated_at = Utc::now();
        self.store
            .update_release(&rel)
            .await
            .map_err(domain_err_to_grpc)?;
        Ok(Response::new(release_to_proto(rel)))
    }

    async fn delete_release(
        &self,
        request: Request<DeleteReleaseRequest>,
    ) -> Result<Response<DeleteReleaseResponse>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let rel = self
            .owned_release(&req.tenant_id, &req.repo_id, &req.release_id)
            .await?;
        for asset in &rel.assets {
            let _ = self
                .asset_storage
                .delete(&req.tenant_id, &rel.id, &asset.id)
                .await;
        }
        self.store
            .delete_release(&rel.id)
            .await
            .map_err(domain_err_to_grpc)?;
        Ok(Response::new(DeleteReleaseResponse {}))
    }

    async fn upload_release_asset(
        &self,
        request: Request<UploadReleaseAssetRequest>,
    ) -> Result<Response<ProtoAsset>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let rel = self
            .owned_release(&req.tenant_id, &req.repo_id, &req.release_id)
            .await?;
        let mut asset = CoreAsset::new(
            req.tenant_id.clone(),
            rel.id.clone(),
            req.name,
            0,
            String::new(),
            req.content_type,
            String::new(),
        );
        let (size, sha256) = self
            .asset_storage
            .upload(&req.tenant_id, &rel.id, &asset.id, &req.data)
            .await
            .map_err(domain_err_to_grpc)?;
        asset.size = size;
        asset.sha256 = sha256;
        asset.storage_key = ReleaseAssetStorage::key(&req.tenant_id, &rel.id, &asset.id);
        self.store
            .add_asset(&asset)
            .await
            .map_err(domain_err_to_grpc)?;
        Ok(Response::new(asset_to_proto(asset)))
    }

    async fn download_release_asset(
        &self,
        request: Request<DownloadReleaseAssetRequest>,
    ) -> Result<Response<DownloadReleaseAssetResponse>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let asset = self.authorize_asset(&req).await?;
        let data = self
            .asset_storage
            .download(&req.tenant_id, &asset.release_id, &asset.id)
            .await
            .map_err(domain_err_to_grpc)?;
        Ok(Response::new(DownloadReleaseAssetResponse {
            data,
            content_type: asset.content_type,
            name: asset.name,
        }))
    }

    /// Stream an asset off disk.
    ///
    /// Unlike the unary form above — and unlike the artifact download path, which
    /// reads the whole file into a `Vec` before chunking it — this never holds more
    /// than one frame in memory: `ReaderStream` pulls from the file handle lazily as
    /// the client consumes. That removes the message-size ceiling entirely rather
    /// than raising it.
    ///
    /// The first frame carries metadata and no data so a proxy can set response
    /// headers before forwarding bytes.
    async fn download_release_asset_stream(
        &self,
        request: Request<DownloadReleaseAssetRequest>,
    ) -> Result<Response<Self::DownloadReleaseAssetStreamStream>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let asset = self.authorize_asset(&req).await?;

        let (file, size) = self
            .asset_storage
            .open(&req.tenant_id, &asset.release_id, &asset.id)
            .await
            .map_err(domain_err_to_grpc)?;

        let head = ReleaseAssetChunk {
            data: Vec::new(),
            content_type: asset.content_type,
            name: asset.name,
            size,
        };

        let body = ReaderStream::with_capacity(file, ASSET_CHUNK_BYTES).map(|frame| {
            frame
                .map(|bytes| ReleaseAssetChunk {
                    data: bytes.to_vec(),
                    ..Default::default()
                })
                .map_err(|e| Status::internal(format!("read asset: {e}")))
        });

        let stream = futures::stream::once(async move { Ok(head) }).chain(body);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn list_release_assets(
        &self,
        request: Request<ListReleaseAssetsRequest>,
    ) -> Result<Response<ListReleaseAssetsResponse>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        // Ensure the release belongs to the caller before listing its assets.
        let _ = self
            .owned_release(&req.tenant_id, &req.repo_id, &req.release_id)
            .await?;
        let assets = self
            .store
            .list_assets(&req.release_id)
            .await
            .map_err(domain_err_to_grpc)?
            .into_iter()
            .map(asset_to_proto)
            .collect();
        Ok(Response::new(ListReleaseAssetsResponse { assets }))
    }

    async fn delete_release_asset(
        &self,
        request: Request<DeleteReleaseAssetRequest>,
    ) -> Result<Response<DeleteReleaseAssetResponse>, Status> {
        let (_t, req) = validate_tenant(request, |r| &r.tenant_id)?;
        let _ = self
            .owned_release(&req.tenant_id, &req.repo_id, &req.release_id)
            .await?;
        let asset = self
            .store
            .get_asset(&req.asset_id)
            .await
            .map_err(domain_err_to_grpc)?
            .filter(|a| a.tenant_id == req.tenant_id && a.release_id == req.release_id)
            .ok_or_else(|| Status::not_found("asset not found"))?;
        let _ = self
            .asset_storage
            .delete(&req.tenant_id, &asset.release_id, &asset.id)
            .await;
        self.store
            .delete_asset(&asset.id)
            .await
            .map_err(domain_err_to_grpc)?;
        Ok(Response::new(DeleteReleaseAssetResponse {}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use muli_store::memory::MemoryReleaseStore;
    use tonic::Code;

    const TENANT: &str = "acme-t";

    struct Harness {
        svc: ReleaseServiceImpl,
        _dir: tempfile::TempDir,
    }

    /// Two repositories of one tenant, each with a release and one asset.
    struct Seeded {
        h: Harness,
        /// (repo, release, asset) of repository "repo-a" and "repo-b".
        a: (String, String, String),
        b: (String, String, String),
    }

    fn harness(require_release_id: bool) -> Harness {
        let dir = tempfile::tempdir().unwrap();
        Harness {
            svc: ReleaseServiceImpl {
                store: Arc::new(MemoryReleaseStore::new()),
                asset_storage: Arc::new(ReleaseAssetStorage::new(dir.path())),
                require_release_id,
            },
            _dir: dir,
        }
    }

    fn as_tenant<T>(msg: T, tenant: &str) -> Request<T> {
        let mut req = Request::new(msg);
        req.metadata_mut()
            .insert("x-tenant-id", tenant.parse().unwrap());
        req
    }

    async fn publish(
        svc: &ReleaseServiceImpl,
        repo: &str,
        data: &[u8],
    ) -> (String, String, String) {
        let rel = svc
            .create_release(as_tenant(
                CreateReleaseRequest {
                    tenant_id: TENANT.into(),
                    repo_id: repo.into(),
                    tag: "v1".into(),
                    name: "v1".into(),
                    ..Default::default()
                },
                TENANT,
            ))
            .await
            .unwrap()
            .into_inner();
        let asset = svc
            .upload_release_asset(as_tenant(
                UploadReleaseAssetRequest {
                    tenant_id: TENANT.into(),
                    repo_id: repo.into(),
                    release_id: rel.id.clone(),
                    name: format!("{repo}.bin"),
                    content_type: "application/octet-stream".into(),
                    data: data.to_vec(),
                },
                TENANT,
            ))
            .await
            .unwrap()
            .into_inner();
        (repo.to_string(), rel.id, asset.id)
    }

    async fn seeded(require_release_id: bool) -> Seeded {
        let h = harness(require_release_id);
        let a = publish(&h.svc, "repo-a", b"alpha").await;
        let b = publish(&h.svc, "repo-b", b"bravo").await;
        Seeded { h, a, b }
    }

    fn req(tenant: &str, repo: &str, release: &str, asset: &str) -> DownloadReleaseAssetRequest {
        DownloadReleaseAssetRequest {
            tenant_id: tenant.into(),
            repo_id: repo.into(),
            asset_id: asset.into(),
            release_id: release.into(),
        }
    }

    /// Both download RPCs must agree; returns the unary result.
    async fn download(
        svc: &ReleaseServiceImpl,
        r: DownloadReleaseAssetRequest,
    ) -> Result<Vec<u8>, Status> {
        let tenant = r.tenant_id.clone();
        let streamed = svc
            .download_release_asset_stream(as_tenant(r.clone(), &tenant))
            .await
            .map(|_| ());
        let unary = svc
            .download_release_asset(as_tenant(r, &tenant))
            .await
            .map(|resp| resp.into_inner().data);
        assert_eq!(
            unary.as_ref().err().map(Status::code),
            streamed.as_ref().err().map(Status::code),
            "unary and streaming downloads disagree"
        );
        unary
    }

    #[tokio::test]
    async fn download_with_matching_release_succeeds() {
        let s = seeded(false).await;
        let (repo, rel, asset) = &s.a;
        assert_eq!(
            download(&s.h.svc, req(TENANT, repo, rel, asset))
                .await
                .unwrap(),
            b"alpha"
        );
        let (repo, rel, asset) = &s.b;
        assert_eq!(
            download(&s.h.svc, req(TENANT, repo, rel, asset))
                .await
                .unwrap(),
            b"bravo"
        );
    }

    #[tokio::test]
    async fn another_repositorys_asset_is_not_found() {
        let s = seeded(false).await;
        let (a_repo, a_rel, a_asset) = &s.a;
        let (b_repo, b_rel, b_asset) = &s.b;
        // Repo A's coordinates with repo B's asset, in every combination.
        for (repo, rel, asset) in [
            (a_repo, a_rel, b_asset),
            (a_repo, b_rel, b_asset),
            (b_repo, a_rel, b_asset),
            (b_repo, b_rel, a_asset),
            (a_repo, &String::new(), b_asset),
            (b_repo, &String::new(), a_asset),
        ] {
            let err = download(&s.h.svc, req(TENANT, repo, rel, asset))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::NotFound, "{repo} {rel} {asset}");
        }
    }

    #[tokio::test]
    async fn requests_without_release_id_still_check_the_repository() {
        let s = seeded(false).await;
        let (a_repo, _, a_asset) = &s.a;
        // The old request shape keeps working for the asset's own repository.
        assert_eq!(
            download(&s.h.svc, req(TENANT, a_repo, "", a_asset))
                .await
                .unwrap(),
            b"alpha"
        );
        // A release id that is not the asset's is refused.
        let (_, b_rel, _) = &s.b;
        let err = download(&s.h.svc, req(TENANT, a_repo, b_rel, a_asset))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn another_tenants_asset_is_not_found() {
        let s = seeded(false).await;
        let (repo, rel, asset) = &s.a;
        let err = download(&s.h.svc, req("other-t", repo, rel, asset))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn the_setting_makes_release_id_required() {
        let s = seeded(true).await;
        let (repo, rel, asset) = &s.a;
        let err = download(&s.h.svc, req(TENANT, repo, "", asset))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(
            download(&s.h.svc, req(TENANT, repo, rel, asset))
                .await
                .unwrap(),
            b"alpha"
        );
        // Still scoped: repo B's asset is not reachable through repo A.
        let (_, _, b_asset) = &s.b;
        let err = download(&s.h.svc, req(TENANT, repo, rel, b_asset))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
    }
}
