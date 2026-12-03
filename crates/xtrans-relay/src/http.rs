use crate::db::NewBlob;
use crate::{AppState, Error, Notification};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        Path, Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rand::{RngExt as _, rng};
use serde::{Deserialize, Serialize};
use std::time::Duration;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/blob", post(upload))
        .route("/v1/blob/{id}", get(download).delete(remove))
        .route("/v1/quota", get(quota).head(quota))
        .route("/v1/ws", get(mailbox))
        .route("/v1/rendezvous", post(rendezvous_create))
        .route(
            "/v1/rendezvous/{slot}",
            put(rendezvous_put).get(rendezvous_get),
        )
        .with_state(state)
}

fn id() -> String {
    base32::encode(base32::Alphabet::Crockford, &rng().random::<[u8; 16]>()).to_ascii_uppercase()
}

fn valid_id(id: &str) -> bool {
    id.len() == 26 && base32::decode(base32::Alphabet::Crockford, id).is_some_and(|b| b.len() == 16)
}

fn header<'a>(headers: &'a HeaderMap, name: &'static str) -> Result<&'a str, Error> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| Error::BadRequest(format!("missing {name}")))
}

fn device_id(value: &str) -> bool {
    value.len() == 16 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Serialize)]
struct UploadResponse {
    id: String,
    expires_at: i64,
    size: u64,
}

async fn upload(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(StatusCode, Json<UploadResponse>), Error> {
    if headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()) != Some("application/octet-stream") {
        return Err(Error::BadRequest(
            "content type must be application/octet-stream".into(),
        ));
    }
    let from = header(&headers, "x-xt-from")?;
    let to = header(&headers, "x-xt-to")?;
    if !device_id(from) || !device_id(to) {
        return Err(Error::BadRequest(
            "device ids must be 16 hexadecimal characters".into(),
        ));
    }
    let owner = state.auth.device_id(&headers, from, &state.db)?;
    let size = body.len() as u64;
    if size > state.config.max_blob_size {
        return Err(Error::QuotaExceeded);
    }
    let ttl = headers
        .get("x-xt-ttl")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.parse::<u64>())
        .transpose()
        .map_err(|_| Error::BadRequest("invalid TTL".into()))?
        .unwrap_or(state.config.default_ttl);
    if ttl == 0 || ttl > state.config.max_ttl {
        return Err(Error::BadRequest(
            "TTL must be between 1 and 604800 seconds".into(),
        ));
    }
    let kind = headers
        .get("x-xt-kind")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("1")
        .parse::<u8>()
        .map_err(|_| Error::BadRequest("invalid kind".into()))?;
    let now = jiff::Timestamp::now().as_second();
    let expires_at = now
        .checked_add(ttl as i64)
        .ok_or_else(|| Error::BadRequest("invalid TTL".into()))?;
    let id = id();
    let recipient = if state.auth.enabled() {
        to.to_owned()
    } else {
        format!("device:{}", to)
    };
    let notification = Notification {
        id: id.clone(),
        from: from.into(),
        // `to` is the routing key: mailbox subscriptions are keyed by the same value.
        to: recipient.clone(),
        size,
        kind,
        expires_at,
    };
    state.db.insert_blob(
        NewBlob {
            id: &id,
            owner: &owner,
            recipient: &recipient,
            size,
            kind,
            expires_at,
        },
        now,
        state.config.daily_quota,
    )?;
    let path = state.blob_path(&id);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if let Err(error) = tokio::fs::write(&path, body).await {
        let _ = state.db.delete_blob(&id);
        return Err(error.into());
    }
    state.notify(notification)?;
    Ok((
        StatusCode::CREATED,
        Json(UploadResponse {
            id,
            expires_at,
            size,
        }),
    ))
}

fn authorize_blob(
    state: &AppState,
    headers: &HeaderMap,
    record: &crate::db::BlobRecord,
) -> Result<(), Error> {
    let subject = state
        .auth
        .device_id(headers, &record.recipient, &state.db)?;
    if state.auth.enabled() && subject != record.owner && subject != record.recipient {
        return Err(Error::Unauthorized);
    }
    Ok(())
}

async fn download(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Error> {
    if !valid_id(&id) {
        return Err(Error::NotFound);
    }
    let record = state.db.blob(&id)?.ok_or(Error::NotFound)?;
    if record.expires_at <= jiff::Timestamp::now().as_second() {
        let _ = tokio::fs::remove_file(state.blob_path(&id)).await;
        state.db.delete_blob(&id)?;
        return Err(Error::Expired);
    }
    authorize_blob(&state, &headers, &record)?;
    let bytes = tokio::fs::read(state.blob_path(&id)).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::NotFound
        } else {
            e.into()
        }
    })?;
    Ok(([(CONTENT_TYPE, "application/octet-stream")], bytes).into_response())
}

async fn remove(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, Error> {
    if !valid_id(&id) {
        return Err(Error::NotFound);
    }
    let record = state.db.blob(&id)?.ok_or(Error::NotFound)?;
    authorize_blob(&state, &headers, &record)?;
    state.db.delete_blob(&id)?;
    match tokio::fs::remove_file(state.blob_path(&id)).await {
        Ok(()) => Ok(StatusCode::NO_CONTENT),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(StatusCode::NO_CONTENT),
        Err(e) => Err(e.into()),
    }
}

#[derive(Serialize)]
struct QuotaResponse {
    used: u64,
    limit: u64,
    ttl_max: u64,
}

async fn quota(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<QuotaResponse>, Error> {
    let subject = if state.auth.enabled() {
        state.auth.device_id(&headers, "quota", &state.db)?
    } else {
        format!("device:{}", header(&headers, "x-xt-from")?)
    };
    let (used, limit) = state.db.quota(
        &subject,
        jiff::Timestamp::now().as_second(),
        state.config.daily_quota,
    )?;
    Ok(Json(QuotaResponse {
        used,
        limit,
        ttl_max: state.config.max_ttl,
    }))
}

#[derive(Deserialize)]
struct WsQuery {
    token: Option<String>,
    device: Option<String>,
}

async fn mailbox(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Result<Response, Error> {
    let device = state.auth.ws_device_id(
        &headers,
        query.token.as_deref().or(query.device.as_deref()),
        &state.db,
    )?;
    Ok(ws.on_upgrade(move |socket| mailbox_socket(state, device, socket)))
}

async fn mailbox_socket(state: AppState, device: String, mut socket: WebSocket) {
    let mut receiver = state.subscribe(device.clone());
    let pending = state
        .db
        .pending(&device, jiff::Timestamp::now().as_second())
        .unwrap_or_default();
    for item in pending {
        if send_notification(&mut socket, &item).await.is_err() {
            state.disconnect(&device);
            return;
        }
    }
    loop {
        tokio::select! {
            item = receiver.recv() => match item {
                Some(item) => if send_notification(&mut socket, &item).await.is_err() { break },
                None => break,
            },
            message = socket.recv() => match message {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) {
                        match value.get("t").and_then(|v| v.as_str()) {
                            Some("ack") => if let Some(id) = value.get("id").and_then(|v| v.as_str()) { let _ = state.db.ack(&device, id); },
                            Some("pong") => {},
                            _ => {},
                        }
                    }
                },
                Some(Ok(Message::Ping(data))) => if socket.send(Message::Pong(data)).await.is_err() { break },
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                _ => {},
            }
        }
    }
    state.disconnect(&device);
}

async fn send_notification(socket: &mut WebSocket, item: &Notification) -> Result<(), ()> {
    let text = serde_json::json!({"t":"notify","id":item.id,"from":item.from,"size":item.size,"kind":item.kind,"expires_at":item.expires_at});
    socket
        .send(Message::Text(text.to_string().into()))
        .await
        .map_err(|_| ())
}

#[derive(Deserialize)]
struct RendezvousRequest {
    code: String,
}
#[derive(Serialize)]
struct RendezvousResponse {
    role: &'static str,
    slot: String,
}

async fn rendezvous_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<RendezvousRequest>,
) -> Result<(StatusCode, Json<RendezvousResponse>), Error> {
    state.auth.ws_device_id(&headers, None, &state.db)?;
    let code = request.code.to_ascii_uppercase();
    if code.len() != 6
        || !code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        || code.bytes().any(|b| matches!(b, b'I' | b'L' | b'O' | b'U'))
    {
        return Err(Error::BadRequest("invalid Crockford pairing code".into()));
    }
    let (role, slot) =
        state.rendezvous_create(code, id(), jiff::Timestamp::now().as_second() + 300)?;
    Ok((StatusCode::CREATED, Json(RendezvousResponse { role, slot })))
}

async fn rendezvous_put(
    State(state): State<AppState>,
    Path(slot): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, Error> {
    state.auth.ws_device_id(&headers, None, &state.db)?;
    state.rendezvous_put(&slot, body.to_vec())?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct Since {
    #[serde(default)]
    since: usize,
}

async fn rendezvous_get(
    State(state): State<AppState>,
    Path(slot): Path<String>,
    Query(query): Query<Since>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, Error> {
    state.auth.ws_device_id(&headers, None, &state.db)?;
    let (messages, next) = state.rendezvous_get(&slot, query.since)?;
    let messages: Vec<String> = messages.into_iter().map(|m| STANDARD.encode(m)).collect();
    Ok(Json(serde_json::json!({"msgs":messages,"next":next})))
}

/// Starts the periodic expiry task.
pub async fn cleanup_loop(state: AppState) {
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        if let Ok(ids) = state.db.cleanup(jiff::Timestamp::now().as_second()) {
            for id in ids {
                let _ = tokio::fs::remove_file(state.blob_path(&id)).await;
            }
        }
    }
}
