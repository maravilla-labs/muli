# Changelog

All notable changes to the `@maravilla-labs/muli` CLI are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.4] - 2026-12-11

### Security

- Raised the minimum versions of the gRPC and protobuf runtime dependencies (`@grpc/grpc-js` 1.14.7, `protobufjs` 7.6.6, `ws` 8.23.2) and refreshed the lockfile (also `ws` 8.23.2 through `ink`), which fixes the published advisories for crafted protobuf input, malformed gRPC messages and WebSocket memory use. No behavior change.

## [0.1.3] - 2026-03-10

### Fixed

- Port-availability probing now checks wildcard bind addresses used by `muli-server` (`0.0.0.0` and `::`) instead of loopback-only.
- `muli server start` now avoids false "port free" results and correctly auto-selects the next available port when defaults are already occupied.

## [0.1.2] - 2026-03-10

### Changed

- `muli server start` now runs in the foreground by default.
- `muli server start --detach` remains available for background execution.

### Fixed

- Detached start now validates that `muli-server` is still running shortly after launch.
- If detached startup fails, CLI now returns a clear error instead of false success.
- Startup failure output now includes recent server log context to speed up debugging.
