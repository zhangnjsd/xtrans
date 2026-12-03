//! Desktop clipboard access and loop prevention.

use arboard::Clipboard;
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClipContent {
    Text(String),
    Png(Vec<u8>),
}

impl ClipContent {
    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Png(bytes) => bytes,
        }
    }
    pub fn hash(&self) -> [u8; 32] {
        Sha256::digest(self.bytes()).into()
    }
    pub fn mime(&self) -> &'static str {
        match self {
            Self::Text(_) => "text/plain",
            Self::Png(_) => "image/png",
        }
    }
    pub fn preview(&self) -> String {
        match self {
            Self::Text(text) => text.chars().take(120).collect(),
            Self::Png(bytes) => format!("PNG image, {} bytes", bytes.len()),
        }
    }
}

#[derive(Debug, Error)]
pub enum ClipError {
    #[error("clipboard access failed: {0}")]
    Access(#[from] arboard::Error),
    #[error("image encoding failed: {0}")]
    Image(#[from] image::ImageError),
}

pub struct DesktopClipboard {
    clipboard: Clipboard,
    applied_hash: Option<[u8; 32]>,
    last_hash: Option<[u8; 32]>,
    oscillation: Option<([u8; 32], Instant)>,
    read_failure: Option<(String, Instant)>,
}

impl DesktopClipboard {
    pub fn new() -> Result<Self, ClipError> {
        Ok(Self {
            clipboard: Clipboard::new()?,
            applied_hash: None,
            last_hash: None,
            oscillation: None,
            read_failure: None,
        })
    }

    pub fn read(&mut self) -> Result<Option<ClipContent>, ClipError> {
        if let Ok(text) = self.clipboard.get_text() {
            return Ok(Some(ClipContent::Text(text)));
        }
        let image = match self.clipboard.get_image() {
            Ok(image) => image,
            Err(arboard::Error::ContentNotAvailable) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let width = u32::try_from(image.width).unwrap_or(u32::MAX);
        let height = u32::try_from(image.height).unwrap_or(u32::MAX);
        let mut png = Vec::new();
        image::RgbaImage::from_raw(width, height, image.bytes.into_owned())
            .ok_or(arboard::Error::ConversionFailure)?
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)?;
        Ok(Some(ClipContent::Png(png)))
    }

    pub fn poll(&mut self) -> Result<Option<ClipContent>, ClipError> {
        let content = match self.read() {
            Ok(content) => content,
            Err(error) => {
                // An unreadable selection stays on the clipboard until the user
                // copies something else, so report it once per quiet period.
                let text = error.to_string();
                let quiet = self.read_failure.as_ref().is_none_or(|(previous, at)| {
                    previous != &text || at.elapsed() > Duration::from_secs(30)
                });
                if quiet {
                    tracing::warn!(%error, "clipboard read failed; retrying quietly");
                    self.read_failure = Some((text, Instant::now()));
                }
                return Ok(None);
            }
        };
        self.read_failure = None;
        let Some(content) = content else {
            return Ok(None);
        };
        let hash = content.hash();
        if self.applied_hash == Some(hash) || self.last_hash == Some(hash) {
            return Ok(None);
        }
        self.last_hash = Some(hash);
        if let Some((previous, at)) = self.oscillation
            && previous == hash
            && at.elapsed() < Duration::from_secs(3)
        {
            tracing::warn!("suppressed oscillating clipboard item");
            return Ok(None);
        }
        self.oscillation = Some((hash, Instant::now()));
        Ok(Some(content))
    }

    pub fn write(&mut self, content: &ClipContent) -> Result<(), ClipError> {
        let hash = content.hash();
        self.applied_hash = Some(hash);
        self.last_hash = Some(hash);
        match content {
            ClipContent::Text(text) => self.clipboard.set_text(text.clone())?,
            ClipContent::Png(bytes) => {
                let image =
                    image::load_from_memory_with_format(bytes, image::ImageFormat::Png)?.to_rgba8();
                self.clipboard.set_image(arboard::ImageData {
                    width: image.width() as usize,
                    height: image.height() as usize,
                    bytes: image.into_raw().into(),
                })?;
            }
        }
        Ok(())
    }
}

impl xtrans_engine::io::ClipboardSink for DesktopClipboard {
    fn apply<'a>(&'a mut self, content: &'a [u8]) -> xtrans_engine::io::IoFuture<'a, ()> {
        Box::pin(async move {
            let content = match content {
                bytes if bytes.starts_with(b"\x89PNG") => ClipContent::Png(bytes.to_vec()),
                bytes => ClipContent::Text(String::from_utf8_lossy(bytes).into_owned()),
            };
            self.write(&content)
                .map_err(|error| xtrans_engine::EngineError::Peer(error.to_string()))
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SensitiveAction {
    Allow,
    Confirm,
    Ignore,
}

pub fn sensitive_text(text: &str) -> bool {
    let trimmed = text.trim();
    (trimmed.len() == 6 && trimmed.bytes().all(|byte| byte.is_ascii_digit()))
        || trimmed.starts_with("otpauth://")
        || trimmed.starts_with("-----BEGIN ")
        || (trimmed.len() >= 24
            && !trimmed.chars().any(char::is_whitespace)
            && trimmed.chars().any(|c| c.is_ascii_uppercase())
            && trimmed.chars().any(|c| c.is_ascii_lowercase())
            && trimmed.chars().any(|c| c.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn detects_sensitive_content() {
        assert!(sensitive_text("483920"));
        assert!(sensitive_text("-----BEGIN PRIVATE KEY-----"));
        assert!(sensitive_text("aB3dE5fG7hJ9kL2mN4pQ6rS8"));
        assert!(!sensitive_text(
            "482901 is an example, not a standalone code"
        ));
        assert!(!sensitive_text("hello world"));
    }
}
