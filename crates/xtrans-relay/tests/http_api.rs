use axum::{
    body::Body,
    http::{
        Request, StatusCode,
        header::{AUTHORIZATION, CONTENT_TYPE},
    },
};
use http_body_util::BodyExt;
use tower::ServiceExt;
use xtrans_relay::{AppState, Config, Database, TokenAuth, router};

async fn app(auth: bool) -> (axum::Router, tempfile::TempDir, Option<String>) {
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        data_dir: dir.path().join("data"),
        database_path: dir.path().join("relay.db"),
        auth_required: auth,
        max_blob_size: 64,
        daily_quota: 10,
        ..Config::default()
    };
    let token = auth.then(TokenAuth::generate);
    if let Some(token) = &token {
        Database::open(&config.database_path)
            .unwrap()
            .register_token(&TokenAuth::hash(token), "0000000000000001", 0)
            .unwrap();
    }
    let state = AppState::new(config).unwrap();
    (router(state), dir, token)
}

async fn send(app: &axum::Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = app.clone().oneshot(request).await.unwrap();
    (
        response.status(),
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
}

#[tokio::test]
async fn blob_lifecycle_and_quota() {
    let (app, _dir, _) = app(false).await;
    let request = Request::post("/v1/blob")
        .header(CONTENT_TYPE, "application/octet-stream")
        .header("X-Xt-From", "0000000000000001")
        .header("X-Xt-To", "0000000000000002")
        .header("X-Xt-Ttl", "60")
        .body(Body::from("cipher"))
        .unwrap();
    let (status, bytes) = send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED);
    let uploaded: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id = uploaded["id"].as_str().unwrap();
    assert_eq!(id.len(), 26);
    assert_eq!(uploaded["size"], 6);
    let (_, bytes) = send(
        &app,
        Request::get(format!("/v1/blob/{id}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(bytes, b"cipher");
    let (_, bytes) = send(
        &app,
        Request::get("/v1/quota")
            .header("X-Xt-From", "0000000000000001")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let quota: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(quota["used"], 6);
    assert_eq!(quota["limit"], 10);
    let (status, _) = send(
        &app,
        Request::delete(format!("/v1/blob/{id}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = send(
        &app,
        Request::get(format!("/v1/blob/{id}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn auth_quota_and_rendezvous_validation() {
    let (app, _dir, token) = app(true).await;
    let (status, _) = send(&app, Request::get("/v1/quota").body(Body::empty()).unwrap()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, bytes) = send(
        &app,
        Request::get("/v1/quota")
            .header(AUTHORIZATION, format!("Bearer {}", token.unwrap()))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["used"],
        0
    );
    let (status, _) = send(
        &app,
        Request::post("/v1/rendezvous")
            .header(AUTHORIZATION, "Bearer bad")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"code":"ABC234"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn authenticated_blob_lifecycle_and_token_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        data_dir: dir.path().join("data"),
        database_path: dir.path().join("relay.db"),
        auth_required: true,
        daily_quota: 100,
        ..Config::default()
    };
    let token = TokenAuth::generate();
    let db = Database::open(&config.database_path).unwrap();
    db.register_token(&TokenAuth::hash(&token), "0000000000000001", 0)
        .unwrap();
    db.register_token(&TokenAuth::hash("receiver"), "0000000000000002", 0)
        .unwrap();
    let app = router(AppState::new(config).unwrap());
    let upload = || {
        Request::post("/v1/blob")
            .header(CONTENT_TYPE, "application/octet-stream")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header("X-Xt-From", "0000000000000001")
            .header("X-Xt-To", "0000000000000002")
            .body(Body::from("encrypted"))
            .unwrap()
    };
    let (status, bytes) = send(&app, upload()).await;
    assert_eq!(status, StatusCode::CREATED);
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id = value["id"].as_str().unwrap();
    let (status, _) = send(
        &app,
        Request::get(format!("/v1/blob/{id}"))
            .header(AUTHORIZATION, "Bearer receiver")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, quota) = send(
        &app,
        Request::get("/v1/quota")
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&quota).unwrap()["used"],
        9
    );
}

#[tokio::test]
async fn rendezvous_round_trip_and_single_use() {
    let (app, _dir, _) = app(false).await;
    let body = r#"{"code":"A7K2Q9"}"#;
    let request = || {
        Request::post("/v1/rendezvous")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap()
    };
    let (_, first) = send(&app, request()).await;
    let first: serde_json::Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(first["role"], "wait");
    let slot = first["slot"].as_str().unwrap();
    let (_, second) = send(&app, request()).await;
    let second: serde_json::Value = serde_json::from_slice(&second).unwrap();
    assert_eq!(second["role"], "joined");
    assert_eq!(second["slot"], slot);
    let (status, _) = send(
        &app,
        Request::put(format!("/v1/rendezvous/{slot}"))
            .body(Body::from(vec![1, 2, 3]))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, messages) = send(
        &app,
        Request::get(format!("/v1/rendezvous/{slot}?since=0"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let messages: serde_json::Value = serde_json::from_slice(&messages).unwrap();
    assert_eq!(messages["next"], 1);
    assert_eq!(messages["msgs"][0], "AQID");
    let (status, _) = send(&app, request()).await;
    assert_eq!(status, StatusCode::GONE);
}

/// The slot carries a whole handshake (dozens of messages), not two writes.
#[tokio::test]
async fn rendezvous_slot_accepts_a_full_handshake_and_caps_storage() {
    let (app, _dir, _) = app(false).await;
    let open = || {
        Request::post("/v1/rendezvous")
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"code":"B7K2Q9"}"#))
            .unwrap()
    };
    let (_, first) = send(&app, open()).await;
    let slot = serde_json::from_slice::<serde_json::Value>(&first).unwrap()["slot"]
        .as_str()
        .unwrap()
        .to_string();
    send(&app, open()).await;
    for _ in 0..64 {
        let (status, _) = send(
            &app,
            Request::put(format!("/v1/rendezvous/{slot}"))
                .body(Body::from(vec![9; 512]))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }
    let (status, _) = send(
        &app,
        Request::put(format!("/v1/rendezvous/{slot}"))
            .body(Body::from(vec![9; 512]))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}
