use crate::error::EngineError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ChunkBitmap(#[serde(with = "serde_bytes")] Vec<u8>);

impl ChunkBitmap {
    pub fn new(chunk_count: u32) -> Self {
        Self(vec![0; chunk_count.div_ceil(8) as usize])
    }

    pub fn from_bytes(bytes: Vec<u8>, chunk_count: u32) -> Result<Self, EngineError> {
        if bytes.len() != chunk_count.div_ceil(8) as usize {
            return Err(EngineError::InvalidMessage("invalid bitmap length".into()));
        }
        if !chunk_count.is_multiple_of(8)
            && bytes
                .last()
                .is_some_and(|last| last >> (chunk_count % 8) != 0)
        {
            return Err(EngineError::InvalidMessage(
                "bitmap has trailing bits".into(),
            ));
        }
        Ok(Self(bytes))
    }

    pub fn contains(&self, index: u32) -> bool {
        self.0
            .get((index / 8) as usize)
            .is_some_and(|byte| byte & (1 << (index % 8)) != 0)
    }

    pub fn insert(&mut self, index: u32) -> Result<(), EngineError> {
        let byte = self
            .0
            .get_mut((index / 8) as usize)
            .ok_or_else(|| EngineError::InvalidMessage("chunk index out of range".into()))?;
        *byte |= 1 << (index % 8);
        Ok(())
    }

    pub fn bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    pub fn count(&self) -> u32 {
        self.0.iter().map(|byte| byte.count_ones()).sum()
    }
}
