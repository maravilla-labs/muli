// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Registry tokens scoped below the tenant: a token limited to `@acme` (or to
//! a name prefix) reads and publishes only matching npm and Luat packages, on
//! metadata, tarball, search and publish alike. Unscoped tokens are unchanged.

mod luat_common;

use axum::body::Body;
use luat_common::{ACME_SCOPED, ALICE, LuatRegistry, PREFIX_SCOPED, Reply, UNBOUND, json, tarball};
use muli_core::registry::model::RegistryVisibilityLevel;

/// Private, so reads need a token (a public registry would serve them
/// anonymously and never look at the scope).
async fn registry() -> LuatRegistry {
    LuatRegistry::with_visibility(RegistryVisibilityLevel::Private).await
}

async fn get(reg: &LuatRegistry, token: &str, path: &str) -> Reply {
    reg.send(
        reg.request("GET", path, Some(token))
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

async fn npm_publish(reg: &LuatRegistry, token: &str, name: &str) -> Reply {
    let data = format!("tarball-of-{name}");
    let file = format!("{}-1.0.0.tgz", name.rsplit('/').next().unwrap());
    let body = serde_json::json!({
        "name": name,
        "dist-tags": { "latest": "1.0.0" },
        "versions": { "1.0.0": {
            "name": name, "version": "1.0.0", "dist": { "tarball": "", "shasum": "" }
        }},
        "_attachments": { file: {
            "data": base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &data),
            "length": data.len()
        }}
    });
    reg.send(
        reg.request("PUT", &format!("/-/npm/{name}"), Some(token))
            .header("Content-Type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap(),
    )
    .await
}

fn tarball_path(name: &str) -> String {
    format!(
        "/-/npm/{name}/-/{}-1.0.0.tgz",
        name.rsplit('/').next().unwrap()
    )
}

fn npm_search_names(reply: &Reply) -> Vec<String> {
    json(&reply.2)["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["package"]["name"].as_str().unwrap().to_string())
        .collect()
}

/// Packages of two namespaces plus unscoped ones, published with unscoped
/// tokens.
async fn seeded() -> LuatRegistry {
    let reg = registry().await;
    for name in ["@acme/x", "@globex/y", "ui-kit", "other-lib"] {
        let (status, _, body) = npm_publish(&reg, UNBOUND, name).await;
        assert_eq!(status, 200, "{name}: {}", String::from_utf8_lossy(&body));
    }
    reg.publish_ok("@acme/x", "1.0.0").await;
    reg.publish_ok("@globex/y", "1.0.0").await;
    reg
}

#[tokio::test]
async fn namespace_scoped_token_reads_and_publishes_only_its_namespace_on_npm() {
    let reg = seeded().await;

    // Metadata and tarball: inside the scope works, outside is refused.
    assert_eq!(get(&reg, ACME_SCOPED, "/-/npm/@acme/x").await.0, 200);
    assert_eq!(
        get(&reg, ACME_SCOPED, &tarball_path("@acme/x")).await.0,
        200
    );
    assert_eq!(get(&reg, ACME_SCOPED, "/-/npm/@globex/y").await.0, 403);
    assert_eq!(
        get(&reg, ACME_SCOPED, &tarball_path("@globex/y")).await.0,
        403
    );
    // Unscoped names and look-alike namespaces are outside `@acme`.
    assert_eq!(get(&reg, ACME_SCOPED, "/-/npm/ui-kit").await.0, 403);
    assert_eq!(get(&reg, ACME_SCOPED, "/-/npm/@acme-evil/x").await.0, 403);
    // An encoded slash cannot smuggle another namespace past the scope.
    assert_eq!(get(&reg, ACME_SCOPED, "/-/npm/@globex%2fy").await.0, 403);
    // The refusal does not depend on the package existing.
    assert_eq!(get(&reg, ACME_SCOPED, "/-/npm/@globex/nope").await.0, 403);

    // Search never lists what the token may not read.
    let search = get(&reg, ACME_SCOPED, "/-/v1/search?text=&size=50").await;
    assert_eq!(search.0, 200);
    assert_eq!(npm_search_names(&search), vec!["@acme/x"]);

    // Publish: its own namespace works, another does not and writes nothing.
    assert_eq!(npm_publish(&reg, ACME_SCOPED, "@acme/z").await.0, 200);
    assert_eq!(npm_publish(&reg, ACME_SCOPED, "@globex/z").await.0, 403);
    assert_eq!(npm_publish(&reg, ACME_SCOPED, "plain").await.0, 403);
    assert_eq!(get(&reg, UNBOUND, "/-/npm/@globex/z").await.0, 404);
    assert_eq!(get(&reg, UNBOUND, "/-/npm/plain").await.0, 404);
    assert_eq!(get(&reg, UNBOUND, "/-/npm/@acme/z").await.0, 200);
}

#[tokio::test]
async fn namespace_scoped_token_reads_and_publishes_only_its_namespace_on_luat() {
    let reg = seeded().await;

    for path in [
        "/index/@acme/x",
        "/api/v1/packages/@acme/x",
        "/api/v1/packages/@acme/x/1.0.0",
        "/api/v1/packages/@acme/x/1.0.0/download",
    ] {
        assert_eq!(get(&reg, ACME_SCOPED, path).await.0, 200, "{path}");
        let other = path.replace("@acme/x", "@globex/y");
        assert_eq!(get(&reg, ACME_SCOPED, &other).await.0, 403, "{other}");
        // The refusal is the scope's, not a missing package.
        let missing = path.replace("@acme/x", "@globex/nope");
        assert_eq!(get(&reg, ACME_SCOPED, &missing).await.0, 403, "{missing}");
    }

    let search = get(&reg, ACME_SCOPED, "/api/v1/packages?per_page=50").await;
    assert_eq!(search.0, 200);
    let body = json(&search.2);
    let names: Vec<&str> = body["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["@acme/x"]);
    assert_eq!(body["total"], 1);

    // Publishing to another namespace is refused although alice owns it.
    let (status, _, _) = reg
        .publish(
            Some(ACME_SCOPED),
            "@globex/z",
            "1.0.0",
            tarball::simple("@globex/z", "1.0.0"),
        )
        .await;
    assert_eq!(status, 403);
    assert_eq!(get(&reg, ALICE, "/index/@globex/z").await.0, 404);
    // Alice's unscoped token still can; the scoped one publishes in scope.
    reg.publish_ok("@globex/z", "1.0.0").await;
    let (status, _, _) = reg
        .publish(
            Some(ACME_SCOPED),
            "@acme/z",
            "1.0.0",
            tarball::simple("@acme/z", "1.0.0"),
        )
        .await;
    assert_eq!(status, 201);

    // Yank follows the same scope.
    assert_eq!(
        reg.yank(Some(ACME_SCOPED), "@globex/y", "1.0.0", true)
            .await
            .0,
        403
    );
    assert_eq!(
        reg.yank(Some(ACME_SCOPED), "@acme/x", "1.0.0", true)
            .await
            .0,
        200
    );
}

#[tokio::test]
async fn prefix_scoped_token_matches_names_by_prefix() {
    let reg = seeded().await;
    assert_eq!(get(&reg, PREFIX_SCOPED, "/-/npm/ui-kit").await.0, 200);
    assert_eq!(get(&reg, PREFIX_SCOPED, "/-/npm/other-lib").await.0, 403);
    assert_eq!(get(&reg, PREFIX_SCOPED, "/-/npm/@acme/x").await.0, 403);
    let search = get(&reg, PREFIX_SCOPED, "/-/v1/search?text=&size=50").await;
    assert_eq!(npm_search_names(&search), vec!["ui-kit"]);
    assert_eq!(npm_publish(&reg, PREFIX_SCOPED, "ui-extra").await.0, 200);
    assert_eq!(npm_publish(&reg, PREFIX_SCOPED, "extra-ui").await.0, 403);
}

#[tokio::test]
async fn unscoped_tokens_still_read_and_publish_everywhere() {
    let reg = seeded().await;
    for token in [ALICE, UNBOUND] {
        assert_eq!(get(&reg, token, "/-/npm/@acme/x").await.0, 200);
        assert_eq!(get(&reg, token, "/-/npm/@globex/y").await.0, 200);
        assert_eq!(get(&reg, token, "/index/@globex/y").await.0, 200);
    }
    let search = get(&reg, UNBOUND, "/-/v1/search?text=&size=50").await;
    let mut names = npm_search_names(&search);
    names.sort();
    assert_eq!(names, vec!["@acme/x", "@globex/y", "other-lib", "ui-kit"]);
    let luat = json(&get(&reg, ALICE, "/api/v1/packages?per_page=50").await.2);
    assert_eq!(luat["total"], 2);
    assert_eq!(npm_publish(&reg, UNBOUND, "@globex/z").await.0, 200);
}

#[tokio::test]
async fn scoped_token_is_refused_on_formats_that_cannot_honor_its_scope() {
    let reg = seeded().await;
    for path in ["/v2/_catalog", "/api/v1/crates", "/-/maven/_list"] {
        assert_eq!(get(&reg, ACME_SCOPED, path).await.0, 403, "{path}");
        // The same path works for an unscoped token.
        assert_eq!(get(&reg, UNBOUND, path).await.0, 200, "{path}");
    }
    // Identity and liveness stay available.
    assert_eq!(get(&reg, ACME_SCOPED, "/api/v1/me").await.0, 200);
    assert_eq!(get(&reg, ACME_SCOPED, "/-/ping").await.0, 200);
}

#[tokio::test]
async fn double_underscore_names_cannot_collide_across_namespaces() {
    let reg = seeded().await;

    // `@acme/x__y` and `@acme__x/y` would share the directory `@acme__x__y`.
    // New names containing `__` are refused for every token, scoped or not.
    // An unscoped token is refused by the handler (400), a scoped one already
    // by the scope check (403).
    for (token, expected) in [(UNBOUND, 400), (ACME_SCOPED, 403)] {
        for name in ["@acme/x__y", "@acme__x/y", "acme__x"] {
            let (status, _, _) = npm_publish(&reg, token, name).await;
            assert_eq!(status, expected, "{name} must be refused");
        }
    }

    // A scoped token never reaches a `__` name on a read either, so it cannot
    // read another namespace's package stored under such a key.
    for path in [
        "/-/npm/@acme__x/y",
        "/-/npm/@globex__y",
        "/-/npm/@acme/x__y",
        "/-/npm/acme__x",
    ] {
        let (status, _, _) = get(&reg, ACME_SCOPED, path).await;
        assert_eq!(status, 403, "{path}");
    }

    // Ordinary names keep working for both token kinds.
    let (status, _, _) = get(&reg, ACME_SCOPED, "/-/npm/@acme/x").await;
    assert_eq!(status, 200);
    let (status, _, _) = get(&reg, UNBOUND, "/-/npm/@globex/y").await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn index_paths_of_other_formats_are_refused_to_scoped_tokens() {
    let reg = seeded().await;

    // Not the Luat route shape (no `@scope` first): Cargo index and crate
    // paths, which a scoped token cannot use.
    for path in [
        "/index/config.json",
        "/index/ac/me/acme-lib",
        "/index/acme-lib",
        "/api/v1/packages/acme-lib",
        "/api/v1/crates/acme-lib/1.0.0/download",
    ] {
        let (status, _, _) = get(&reg, ACME_SCOPED, path).await;
        assert_eq!(status, 403, "{path}");
        let (status, _, _) = get(&reg, PREFIX_SCOPED, path).await;
        assert_eq!(status, 403, "{path} (prefix token)");
    }

    // The real Luat routes still honor the scope, and unscoped tokens are
    // unchanged on every path.
    let (status, _, _) = get(&reg, ACME_SCOPED, "/index/@acme/x").await;
    assert_eq!(status, 200);
    let (status, _, _) = get(&reg, ACME_SCOPED, "/index/@globex/y").await;
    assert_eq!(status, 403);
    let (status, _, _) = get(&reg, UNBOUND, "/index/@globex/y").await;
    assert_eq!(status, 200);
    let (status, _, _) = get(&reg, UNBOUND, "/index/config.json").await;
    assert_ne!(status, 403);
}

#[tokio::test]
async fn encoded_and_odd_paths_cannot_slip_past_the_scope_check() {
    let reg = seeded().await;

    // Underscores, letters and slashes written as escapes, double-encoded
    // escapes and mixed-case hex: all refused for a scoped token.
    for path in [
        "/-/npm/@acme%5F%5Fx/y",
        "/-/npm/@acme/x%5f%5fy",
        "/-/npm/%40acme%2Fx%5F%5Fy",
        "/-/npm/@acme%252fx",
        "/-/npm/%2540acme%252Fx",
        "/-/npm/%61cme%5F%5Fx",
        "/-/npm/@acme/x%2",
        "/-/npm/@acme/%ff",
        "/index/@acme%252fx",
        "/index/@globex%2Fy",
        "/api/v1/packages/@acme%5F/x",
    ] {
        let (status, _, _) = get(&reg, ACME_SCOPED, path).await;
        assert_eq!(status, 403, "{path}");
    }

    // A single-encoded slash in the scoped name is decoded once and checked.
    let (status, _, _) = get(&reg, ACME_SCOPED, "/-/npm/@acme%2Fx").await;
    assert_eq!(status, 200);
    let (status, _, _) = get(&reg, ACME_SCOPED, "/-/npm/@globex%2Fy").await;
    assert_eq!(status, 403);
}

#[tokio::test]
async fn only_the_exact_luat_and_npm_route_shapes_pass_the_scope_gate() {
    let reg = seeded().await;

    // Extra segments after a valid Luat route are not that route.
    for path in [
        "/index/@acme/x/extra",
        "/index/@acme/x/extra/more",
        "/index/@acme/x/",
        "/api/v1/packages/@acme/x/1.0.0/download/extra",
        "/api/v1/packages/@acme/x/1.0.0/other",
        "/api/v1/packages/@acme/x/1.0.0/download/",
        "/-/npm/@acme/x/extra",
        "/-/npm/@acme/x/-",
        "/-/npm/@acme/x/-/a/b",
        "/-/npm/x/-/a/b",
    ] {
        let (status, _, _) = get(&reg, ACME_SCOPED, path).await;
        assert_eq!(status, 403, "{path}");
    }

    // The real routes still work for the scoped token and for unscoped ones.
    for path in [
        "/index/@acme/x",
        "/api/v1/packages/@acme/x",
        "/api/v1/packages/@acme/x/1.0.0",
        "/api/v1/packages/@acme/x/1.0.0/download",
        "/-/npm/@acme/x",
        "/-/npm/@acme/x/-/x-1.0.0.tgz",
    ] {
        let (status, _, _) = get(&reg, ACME_SCOPED, path).await;
        assert_eq!(status, 200, "{path}");
        let (status, _, _) = get(&reg, UNBOUND, path).await;
        assert_eq!(status, 200, "{path} (unscoped)");
    }
}
