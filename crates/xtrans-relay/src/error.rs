use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("unauthorized")]
    Unauthorized,
    #[error("not found")]
    NotFound,
    #[error("expired")]
    Expired,
    #[error("invalid request: {0}")]
    BadRequest(String),
    #[error("quota exceeded")]
    QuotaExceeded,
    #[error("storage: {0}")]
    Storage(String),
    #[error("database: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match self {
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::Expired => StatusCode::GONE,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::QuotaExceeded => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Storage(_) | Self::Database(_) | Self::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let message = self.to_string();
        if status.is_server_error() {
            tracing::warn!(error = %message, "relay request failed");
        }
        (status, Json(serde_json::json!({"error": message}))).into_response()
    }
}
