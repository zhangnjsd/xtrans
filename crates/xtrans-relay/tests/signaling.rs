use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use xtrans_relay::{AppState, Config, router};

#[tokio::test]
async fn pending_notification_and_ack_over_real_websocket() {
    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        data_dir: dir.path().join("data"),
        database_path: dir.path().join("relay.db"),
        auth_required: false,
        ..Config::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let state = AppState::new(config).unwrap();
    tokio::spawn(axum::serve(listener, router(state)).into_future());
    let response = reqwest::Client::new()
        .post(format!("http://{address}/v1/blob"))
        .header("Content-Type", "application/octet-stream")
        .header("X-Xt-From", "0000000000000001")
        .header("X-Xt-To", "0000000000000002")
        .body(b"ciphertext".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/ws?device=0000000000000002"))
            .await
            .unwrap();
    let Message::Text(text) =
        tokio::time::timeout(std::time::Duration::from_secs(3), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    else {
        panic!("expected text")
    };
    let notify: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(notify["t"], "notify");
    assert_eq!(notify["size"], 10);
    assert_eq!(notify["from"], "0000000000000001");
    socket
        .send(Message::Text(
            serde_json::json!({"t":"ack", "id":notify["id"]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
}
