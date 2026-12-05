use crate::{Backoff, Error, Result};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use reqwest::{
    Client, StatusCode,
    header::{AUTHORIZATION, CONTENT_TYPE},
};
use serde::{Deserialize, Serialize};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest, handshake::client::Request},
};

#[derive(Debug, Clone)]
pub struct RelayClient {
    base: String,
    token: Option<String>,
    http: Client,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BlobUpload {
    pub id: String,
    pub expires_at: i64,
    pub size: u64,
}
#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
pub struct Quota {
    pub used: u64,
    pub limit: u64,
    pub ttl_max: u64,
}

impl RelayClient {
    pub fn new(base: impl Into<String>, token: Option<String>) -> Result<Self> {
        let base = base.into().trim_end_matches('/').to_owned();
        if reqwest::Url::parse(&base).is_err() {
            return Err(Error::InvalidArgument("invalid relay URL".into()));
        }
        Ok(Self {
            base,
            token,
            http: Client::new(),
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base
    }

    fn auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.token {
            Some(token) => request.header(AUTHORIZATION, format!("Bearer {token}")),
            None => request,
        }
    }

    pub async fn upload(
        &self,
        from: [u8; 8],
        to: [u8; 8],
        ttl: Option<u64>,
        kind: u8,
        ciphertext: Vec<u8>,
    ) -> Result<BlobUpload> {
        let mut request = self
            .http
            .post(format!("{}/v1/blob", self.base))
            .header(CONTENT_TYPE, "application/octet-stream")
            .header("X-Xt-From", hex(&from))
            .header("X-Xt-To", hex(&to))
            .header("X-Xt-Kind", kind.to_string())
            .body(ciphertext);
        if let Some(ttl) = ttl {
            request = request.header("X-Xt-Ttl", ttl.to_string());
        }
        decode_json(self.auth(request).send().await?).await
    }

    pub async fn download(&self, id: &str) -> Result<Vec<u8>> {
        let response = self
            .auth(self.http.get(format!("{}/v1/blob/{id}", self.base)))
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(status(response).await);
        }
        Ok(response.bytes().await?.to_vec())
    }

    pub async fn delete(&self, id: &str) -> Result<()> {
        let response = self
            .auth(self.http.delete(format!("{}/v1/blob/{id}", self.base)))
            .send()
            .await?;
        if response.status() == StatusCode::NO_CONTENT {
            Ok(())
        } else {
            Err(status(response).await)
        }
    }

    pub async fn quota(&self) -> Result<Quota> {
        let response = self
            .auth(self.http.head(format!("{}/v1/quota", self.base)))
            .send()
            .await?;
        if !response.status().is_success() {
            return Err(status(response).await);
        }
        // HEAD has no body; retry GET to expose the documented JSON fields.
        decode_json(
            self.auth(self.http.get(format!("{}/v1/quota", self.base)))
                .send()
                .await?,
        )
        .await
    }

    /// Opens the mailbox. `device` names this device when the relay runs without tokens;
    /// with a token the relay derives the identity from the `Authorization` header.
    pub async fn mailbox_for(&self, device: [u8; 8]) -> Result<Mailbox> {
        let (socket, _) = connect_async(self.mailbox_request(device)?).await?;
        Ok(Mailbox { socket })
    }

    fn mailbox_request(&self, device: [u8; 8]) -> Result<Request> {
        let mut url = format!("{}/v1/ws", self.base);
        if url.starts_with("https:") {
            url.replace_range(..6, "wss:");
        } else if url.starts_with("http:") {
            url.replace_range(..5, "ws:");
        }
        if self.token.is_none() {
            url.push_str("?device=");
            url.push_str(&hex(&device));
        }
        let mut request = url.into_client_request()?;
        if let Some(token) = &self.token {
            request.headers_mut().insert(
                AUTHORIZATION.as_str(),
                format!("Bearer {token}")
                    .parse()
                    .map_err(|_| Error::Authentication)?,
            );
        }
        Ok(request)
    }

    /// Opens the mailbox without naming a device; only useful when a token is configured.
    pub async fn mailbox(&self) -> Result<Mailbox> {
        self.mailbox_for([0; 8]).await
    }

    pub async fn rendezvous(&self, code: &str) -> Result<Rendezvous> {
        let slot: RendezvousSlot = decode_json(
            self.auth(self.http.post(format!("{}/v1/rendezvous", self.base)))
                .json(&serde_json::json!({"code":code}))
                .send()
                .await?,
        )
        .await?;
        Ok(Rendezvous {
            client: self.clone(),
            slot: slot.slot,
            role: slot.role,
        })
    }

    pub async fn upload_encrypted(
        &self,
        cipher: &crate::RelayCipher,
        from: [u8; 8],
        to: [u8; 8],
        ttl: Option<u64>,
        kind: u8,
        plaintext: &[u8],
    ) -> Result<BlobUpload> {
        // Expiration is returned by the service; encrypt with the requested TTL timestamp.
        let expires = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| Error::InvalidArgument(e.to_string()))?
            .as_secs()
            + ttl.unwrap_or(72 * 3600);
        self.upload(from, to, ttl, kind, cipher.encrypt(expires, plaintext)?)
            .await
    }

    pub async fn connect_mailbox_with_backoff(
        &self,
        device: [u8; 8],
        backoff: &mut Backoff,
    ) -> Result<Mailbox> {
        loop {
            match self.mailbox_for(device).await {
                Ok(mailbox) => {
                    backoff.reset();
                    return Ok(mailbox);
                }
                Err(error) => {
                    let delay = backoff.next_delay();
                    tracing::debug!(delay_ms = delay.as_millis(), error = %error, "mailbox reconnect delayed");
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }
}

#[derive(Deserialize)]
struct RendezvousSlot {
    role: String,
    slot: String,
}

#[derive(Debug, Clone)]
pub struct Rendezvous {
    client: RelayClient,
    pub slot: String,
    pub role: String,
}

impl Rendezvous {
    pub async fn send(&self, bytes: Vec<u8>) -> Result<()> {
        if bytes.len() > 4096 {
            return Err(Error::InvalidArgument(
                "rendezvous message exceeds 4 KiB".into(),
            ));
        }
        let response = self
            .client
            .auth(
                self.client
                    .http
                    .put(format!("{}/v1/rendezvous/{}", self.client.base, self.slot)),
            )
            .body(bytes)
            .send()
            .await?;
        if response.status() == StatusCode::NO_CONTENT {
            Ok(())
        } else {
            Err(status(response).await)
        }
    }

    pub async fn poll(&self, since: u64) -> Result<(Vec<Vec<u8>>, u64)> {
        #[derive(Deserialize)]
        struct Reply {
            msgs: Vec<String>,
            next: u64,
        }
        let reply: Reply = decode_json(
            self.client
                .auth(self.client.http.get(format!(
                    "{}/v1/rendezvous/{}?since={since}",
                    self.client.base, self.slot
                )))
                .send()
                .await?,
        )
        .await?;
        let messages = reply
            .msgs
            .into_iter()
            .map(|m| {
                STANDARD
                    .decode(m)
                    .map_err(|e| Error::InvalidResponse(e.to_string()))
            })
            .collect::<Result<_>>()?;
        Ok((messages, reply.next))
    }
}

pub struct Mailbox {
    socket: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
}

impl std::fmt::Debug for Mailbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mailbox").finish_non_exhaustive()
    }
}

impl Mailbox {
    pub async fn next(&mut self) -> Result<Option<MailboxMessage>> {
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    let value: serde_json::Value = serde_json::from_str(&text)?;
                    let message = match value.get("t").and_then(|v| v.as_str()) {
                        Some("notify") => MailboxMessage::Notify(serde_json::from_value(value)?),
                        Some("ping") => MailboxMessage::Ping,
                        Some("pong") => MailboxMessage::Pong,
                        _ => continue,
                    };
                    return Ok(Some(message));
                }
                Some(Ok(Message::Ping(bytes))) => {
                    self.socket.send(Message::Pong(bytes)).await?;
                }
                Some(Ok(Message::Close(_))) | None => return Ok(None),
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e.into()),
            }
        }
    }

    pub async fn ack(&mut self, id: &str) -> Result<()> {
        self.socket
            .send(Message::Text(
                serde_json::json!({"t":"ack","id":id}).to_string().into(),
            ))
            .await?;
        Ok(())
    }

    pub async fn pong(&mut self) -> Result<()> {
        self.socket
            .send(Message::Text("{\"t\":\"pong\"}".into()))
            .await?;
        Ok(())
    }

    pub async fn close(&mut self) -> Result<()> {
        self.socket.close(None).await.map_err(Into::into)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Notify {
    #[serde(rename = "t")]
    pub kind_tag: Option<String>,
    pub id: String,
    pub from: String,
    pub size: u64,
    pub kind: u8,
    pub expires_at: Option<i64>,
}
#[derive(Debug, Clone)]
pub enum MailboxMessage {
    Notify(Notify),
    Ping,
    Pong,
}

async fn decode_json<T: serde::de::DeserializeOwned>(response: reqwest::Response) -> Result<T> {
    if !response.status().is_success() {
        return Err(status(response).await);
    }
    response.json().await.map_err(Into::into)
}

async fn status(response: reqwest::Response) -> Error {
    Error::HttpStatus {
        status: response.status(),
        message: response.text().await.unwrap_or_default(),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authenticated_mailbox_request_keeps_token_out_of_url() {
        let client =
            RelayClient::new("https://relay.example", Some("secret-token".into())).unwrap();
        let request = client.mailbox_request([0xab; 8]).unwrap();
        assert_eq!(request.uri().to_string(), "wss://relay.example/v1/ws");
        assert_eq!(
            request
                .headers()
                .get(AUTHORIZATION)
                .unwrap()
                .to_str()
                .unwrap(),
            "Bearer secret-token"
        );
    }

    #[test]
    fn unauthenticated_mailbox_request_uses_device_query() {
        let client = RelayClient::new("http://relay.example", None).unwrap();
        let request = client.mailbox_request([0xab; 8]).unwrap();
        assert_eq!(
            request.uri().to_string(),
            "ws://relay.example/v1/ws?device=abababababababab"
        );
        assert!(!request.headers().contains_key(AUTHORIZATION));
    }
}
