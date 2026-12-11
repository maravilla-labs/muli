# Muli Security Model

This document describes the current security posture and trust boundaries for Muli deployments.

## Trust Boundaries

- **Control plane (gRPC):** job submission, token management, tenant APIs.
- **Data plane (agents + Docker):** job execution and log streaming.
- **Git/Registry HTTP services:** tenant-scoped artifact and source access.
- **Persistence layer:** SQLite/MongoDB state, git repos, registry blobs.

## Authentication and Authorization

- gRPC uses a shared Bearer API key when `MULI_API_KEY` is set.
- `MULI_REQUIRE_AUTH=true` enforces fail-fast startup if the API key is missing.
- Tenant scoping is enforced through `x-tenant-id` metadata and per-resource ownership checks.
- Git/registry tokens are scoped per tenant and permission-checked (`pull` / `push` / `admin`).

### Secret masking in job logs

Job log output is masked before it is stored or streamed. The values of env vars
flagged `secret` (pipeline runs flag repository and organization secrets, the
ambient registry token and variables built from a secret) are replaced with
`***`, in raw, base64 and percent-encoded form. Values shorter than 4 characters
are not masked. Masking is by value, so it cannot catch a secret a script
transforms in other ways (hashing, splitting into pieces, reversing); treat it as
a safety net, not a reason to print secrets. A secret spanning a Docker log
record boundary of more than 16 KiB may escape detection.

### Scoped registry tokens

A registry token is limited to its tenant. `CreateRegistryToken` may further
restrict it with `scope`: a list of namespaces (`@acme`, every package named
`@acme/...`) and name prefixes (`ui-`). Names are compared exactly, so
`@acme-evil/x` is outside `@acme`. A scoped token can read (metadata, tarball,
index, search) and publish or yank only matching npm and Luat packages; a
request for any other package is refused with 403 whether or not the package
exists, and search results never include packages outside the scope. Container
images, crates and Maven artifacts have no scope support yet, so a scoped
token is refused there rather than allowed to bypass its scope. Tokens without
a scope behave as before.

### Suspending a user

`UserService.SuspendUser` / `ResumeUser` (admin API, idempotent) take a tenant
user out of service without deleting anything. While suspended, every
authentication as that user is refused: SSH keys, personal git tokens,
registry tokens and HTTP basic auth. The refusal is the same response an
unknown credential gets (401 over HTTP, a rejected key over SSH), so it does not
reveal that the account exists; open SSH sessions are re-checked on every
command. Keys, tokens, collaborator entries and owned repositories stay
stored, so `ResumeUser` restores access exactly. Pending and running pipeline
runs started by the user's pushes or triggered manually on their behalf are
canceled, and no new run is admitted for them. `GetUser` and `ListUsers` report
`suspended`, `suspended_at` and `suspended_reason`. Credentials that belong to
no user (repository-scoped CI tokens, tenant-wide tokens without a `user_id`)
are not affected.

## Transport Security

- gRPC TLS is optional but strongly recommended in production (`MULI_TLS_CERT_PATH`, `MULI_TLS_KEY_PATH`).
- Registry TLS is optional but strongly recommended in production (`MULI_REGISTRY_TLS_CERT_PATH`, `MULI_REGISTRY_TLS_KEY_PATH`).
- Git HTTP should be TLS-protected (either directly or via reverse proxy).

## Webhook Security

- Webhook URLs are validated on create and before delivery:
  - only `http`/`https`
  - rejects localhost and private/link-local IPs
  - DNS resolution checks block domains that resolve to private targets
- Redirects are disabled for webhook delivery requests.
- Webhook payloads are signed with `X-Hub-Signature-256` (HMAC-SHA256).
- **Current limitation:** webhook secrets are stored plaintext at rest to support signing.

## Token and Secret Storage

- Registry/git tokens are stored as Argon2id hashes with a short lookup prefix.
- Webhook secrets are currently plaintext in storage.
- Recommended mitigations:
  - encrypt disks and database volumes
  - restrict DB access with least privilege
  - isolate service accounts and backups

## Threat Assumptions

- Host and container runtime are trusted and patched.
- Deployment perimeter (load balancer / reverse proxy / firewall) enforces expected network segmentation.
- Operators protect environment variables and config files containing secrets.

## Non-Goals (Current)

- Per-user gRPC identity model (today: shared API key).
- Built-in KMS integration for encrypted webhook secret storage.
- mTLS between all internal components by default.
