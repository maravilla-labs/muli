// Copyright 2026 Maravilla Labs
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Registry tokens of a suspended user are refused like unknown tokens, and
//! work again, unchanged, after the user is resumed.

mod luat_common;

use axum::body::Body;
use luat_common::{ALICE, BOB, LuatRegistry, Reply, TENANT, tarball};
use muli_core::traits::UserStore;

async fn me(reg: &LuatRegistry, token: &str) -> Reply {
    reg.send(
        reg.request("GET", "/api/v1/me", Some(token))
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

async fn set_suspended(reg: &LuatRegistry, handle: &str, suspended: bool) {
    let mut user = reg
        .users
        .get_user_by_handle(TENANT, handle)
        .await
        .unwrap()
        .unwrap();
    if suspended {
        user.suspend("test");
    } else {
        user.resume();
    }
    reg.users.update_user(&user).await.unwrap();
}

#[tokio::test]
async fn suspended_user_token_is_refused_like_an_unknown_token_until_resumed() {
    let reg = LuatRegistry::new().await;
    assert_eq!(me(&reg, ALICE).await.0, 200);
    let unknown = me(&reg, "not-a-real-token-at-all").await;

    set_suspended(&reg, "alice", true).await;

    // Same status, same body as a token that does not exist.
    let refused = me(&reg, ALICE).await;
    assert_eq!(refused.0, 401);
    assert_eq!((refused.0, &refused.2), (unknown.0, &unknown.2));

    // Publishing is refused the same way.
    let (status, _, _) = reg
        .publish(
            Some(ALICE),
            "@acme/ui",
            "1.0.0",
            tarball::simple("@acme/ui", "1.0.0"),
        )
        .await;
    assert_eq!(status, 401);

    // Another user of the same tenant is unaffected.
    assert_eq!(me(&reg, BOB).await.0, 200);

    // Suspending twice changes nothing; resume restores the same token.
    set_suspended(&reg, "alice", true).await;
    assert_eq!(me(&reg, ALICE).await.0, 401);
    set_suspended(&reg, "alice", false).await;
    set_suspended(&reg, "alice", false).await;
    assert_eq!(me(&reg, ALICE).await.0, 200);
    reg.publish_ok("@acme/ui", "1.0.0").await;
}
