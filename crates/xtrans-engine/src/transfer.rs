use crate::bitmap::ChunkBitmap;
use crate::error::EngineError;
use blake3::Hasher;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use xtrans_proto::msg::{
    ByteString, DeviceId, TransferAccept, TransferData, TransferEnd, TransferOffer,
};

pub const CHUNK_SIZE: u32 = 16_384;
pub const WINDOW_SIZE: usize = 4;
const MAX_INLINE_CHUNKS: u32 = 4096;

/// A seekable source for an outbound file. `File` implements it; platforms whose
/// files live behind a system picker (Android content URIs) implement it through
/// their own read callback.
pub trait ChunkSource: Send + Sync {
    fn size(&self) -> u64;
    fn read_at(&self, offset: u64, data: &mut [u8]) -> Result<(), EngineError>;
}

impl ChunkSource for File {
    fn size(&self) -> u64 {
        std::fs::File::metadata(self)
            .map(|meta| meta.len())
            .unwrap_or(0)
    }

    fn read_at(&self, offset: u64, data: &mut [u8]) -> Result<(), EngineError> {
        let mut file = self;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(data)?;
        Ok(())
    }
}

/// In-memory source for clipboard images and other content that never touches
/// the filesystem on the sending side.
impl ChunkSource for Vec<u8> {
    fn size(&self) -> u64 {
        self.len() as u64
    }

    fn read_at(&self, offset: u64, data: &mut [u8]) -> Result<(), EngineError> {
        let start = offset as usize;
        let end = start + data.len();
        data.copy_from_slice(self.get(start..end).ok_or_else(|| {
            EngineError::InvalidTransfer(
                "clipboard content ended before the requested chunk".into(),
            )
        })?);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferPlan {
    pub size: u64,
    pub chunk_count: u32,
    pub sha256: [u8; 32],
    pub blake3: [u8; 32],
    pub chunk_hashes: Vec<[u8; 32]>,
}

impl TransferPlan {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, EngineError> {
        let chunk_count = chunk_count(bytes.len() as u64)?;
        let inline_hashes = chunk_count <= MAX_INLINE_CHUNKS;
        let mut chunks = if inline_hashes {
            Vec::with_capacity(chunk_count as usize)
        } else {
            Vec::new()
        };
        for chunk in bytes.chunks(CHUNK_SIZE as usize) {
            if inline_hashes {
                chunks.push(*blake3::hash(chunk).as_bytes());
            }
        }
        Ok(Self {
            size: bytes.len() as u64,
            chunk_count,
            sha256: Sha256::digest(bytes).into(),
            blake3: *blake3::hash(bytes).as_bytes(),
            chunk_hashes: chunks,
        })
    }

    pub fn from_file(file: &File) -> Result<Self, EngineError> {
        Self::from_source(file)
    }

    /// Hashes every chunk of `source` in CHUNK_SIZE steps.
    pub fn from_source(source: &dyn ChunkSource) -> Result<Self, EngineError> {
        let size = source.size();
        let count = chunk_count(size)?;
        let mut sha256 = Sha256::new();
        let mut blake3 = Hasher::new();
        let inline_hashes = count <= MAX_INLINE_CHUNKS;
        let mut chunk_hashes = if inline_hashes {
            Vec::with_capacity(count as usize)
        } else {
            Vec::new()
        };
        let mut buffer = vec![0; CHUNK_SIZE as usize];
        for index in 0..count {
            let expected = chunk_len(size, index)?;
            let chunk = &mut buffer[..expected];
            source.read_at(u64::from(index) * u64::from(CHUNK_SIZE), chunk)?;
            let chunk: &[u8] = chunk;
            sha256.update(chunk);
            blake3.update(chunk);
            if inline_hashes {
                chunk_hashes.push(*blake3::hash(chunk).as_bytes());
            }
        }
        Ok(Self {
            size,
            chunk_count: count,
            sha256: sha256.finalize().into(),
            blake3: blake3.finalize().into(),
            chunk_hashes,
        })
    }

    pub fn offer(
        &self,
        tid: u64,
        name: String,
        kind: u8,
        mime: Option<String>,
        req: u32,
    ) -> Result<TransferOffer, EngineError> {
        let chunk_hashes = (self.chunk_count <= MAX_INLINE_CHUNKS)
            .then(|| ByteString(self.chunk_hashes.iter().flatten().copied().collect()));
        let offer = TransferOffer {
            tid,
            name,
            size: self.size,
            kind,
            sha256: self.sha256,
            chunk_size: CHUNK_SIZE,
            chunk_count: self.chunk_count,
            mime,
            chunk_hashes,
            req,
            item_id: None,
            mtime: None,
        };
        FileOffer::new(offer.clone())?;
        Ok(offer)
    }
}

/// Reads chunks of an outbound file on demand; the whole file is hashed once
/// up front so the offer carries its digests.
pub struct Chunker {
    source: Box<dyn ChunkSource>,
    plan: TransferPlan,
}

impl std::fmt::Debug for Chunker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Chunker").field("plan", &self.plan).finish()
    }
}

impl Chunker {
    pub fn new(file: File) -> Result<Self, EngineError> {
        Self::with_source(Box::new(file))
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, EngineError> {
        Self::with_source(Box::new(bytes))
    }

    pub fn with_source(source: Box<dyn ChunkSource>) -> Result<Self, EngineError> {
        let plan = TransferPlan::from_source(source.as_ref())?;
        Ok(Self { source, plan })
    }

    pub fn plan(&self) -> &TransferPlan {
        &self.plan
    }

    pub fn chunk(&mut self, index: u32) -> Result<TransferData, EngineError> {
        let expected = chunk_len(self.plan.size, index)?;
        let mut data = vec![0; expected];
        self.source
            .read_at(u64::from(index) * u64::from(CHUNK_SIZE), &mut data)?;
        if let Some(expected) = self.plan.chunk_hashes.get(index as usize)
            && blake3::hash(&data).as_bytes() != expected
        {
            return Err(EngineError::InvalidTransfer("source file changed".into()));
        }
        Ok(TransferData {
            tid: 0,
            idx: index,
            data: ByteString(data),
        })
    }
}

#[derive(Debug, Clone)]
pub struct FileOffer {
    inner: TransferOffer,
}

impl FileOffer {
    pub fn new(offer: TransferOffer) -> Result<Self, EngineError> {
        if offer.chunk_size != CHUNK_SIZE {
            return Err(EngineError::InvalidTransfer(
                "chunk_size must be 16384".into(),
            ));
        }
        if offer.chunk_count != chunk_count(offer.size)? {
            return Err(EngineError::InvalidTransfer("invalid chunk count".into()));
        }
        if offer.name.is_empty()
            || offer.name.len() > 255
            || Path::new(&offer.name)
                .file_name()
                .is_none_or(|name| name != offer.name.as_str())
        {
            return Err(EngineError::InvalidTransfer("invalid file name".into()));
        }
        if let Some(hashes) = &offer.chunk_hashes
            && (hashes.0.len() != offer.chunk_count as usize * 32
                || offer.chunk_count > MAX_INLINE_CHUNKS)
        {
            return Err(EngineError::InvalidTransfer("invalid chunk hashes".into()));
        }
        Ok(Self { inner: offer })
    }

    pub fn message(&self) -> &TransferOffer {
        &self.inner
    }

    pub fn chunk_hash(&self, index: u32) -> Option<[u8; 32]> {
        let bytes = self.inner.chunk_hashes.as_ref()?.0.as_slice();
        let start = index as usize * 32;
        bytes
            .get(start..start + 32)
            .map(|hash| hash.try_into().expect("validated 32-byte chunk hash"))
    }
}

#[derive(Debug)]
pub struct Sender {
    tid: u64,
    chunker: Chunker,
    have: ChunkBitmap,
    next: u32,
    in_flight: VecDeque<u32>,
}

impl Sender {
    pub fn new(tid: u64, chunker: Chunker) -> Self {
        let have = ChunkBitmap::new(chunker.plan.chunk_count);
        Self {
            tid,
            chunker,
            have,
            next: 0,
            in_flight: VecDeque::new(),
        }
    }

    pub fn plan(&self) -> &TransferPlan {
        &self.chunker.plan
    }

    pub fn tid(&self) -> u64 {
        self.tid
    }

    pub fn resume(&mut self, accept: TransferAccept) -> Result<Vec<TransferData>, EngineError> {
        if accept.tid != self.tid {
            return Err(EngineError::UnknownTransfer(accept.tid));
        }
        self.have = ChunkBitmap::from_bytes(accept.have.0, self.chunker.plan.chunk_count)?;
        self.next = 0;
        self.in_flight.clear();
        self.fill()
    }

    pub fn next_batch(&mut self) -> Result<Vec<TransferData>, EngineError> {
        self.fill()
    }

    pub fn acknowledge(&mut self, index: u32) -> Result<(), EngineError> {
        if !self.in_flight.iter().any(|in_flight| *in_flight == index) {
            return Err(EngineError::InvalidMessage(
                "chunk was not in flight".into(),
            ));
        }
        self.in_flight.retain(|in_flight| *in_flight != index);
        self.have.insert(index)?;
        Ok(())
    }

    pub fn finish(&self, req: u32) -> Result<TransferEnd, EngineError> {
        if self.have.count() != self.chunker.plan.chunk_count || !self.in_flight.is_empty() {
            return Err(EngineError::Incomplete(self.tid));
        }
        Ok(TransferEnd {
            tid: self.tid,
            ok: true,
            blake3: self.chunker.plan.blake3,
            req,
        })
    }

    pub fn bytes_acked(&self) -> u64 {
        (0..self.chunker.plan.chunk_count)
            .filter(|index| self.have.contains(*index))
            .map(|index| chunk_len(self.chunker.plan.size, index).unwrap_or(0) as u64)
            .sum()
    }

    fn fill(&mut self) -> Result<Vec<TransferData>, EngineError> {
        let mut batch = Vec::new();
        while self.in_flight.len() < WINDOW_SIZE && self.next < self.chunker.plan.chunk_count {
            let index = self.next;
            self.next += 1;
            if self.have.contains(index) {
                continue;
            }
            let mut data = self.chunker.chunk(index)?;
            data.tid = self.tid;
            self.in_flight.push_back(index);
            batch.push(data);
        }
        Ok(batch)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct ResumeMetadata {
    #[serde(rename = "1")]
    tid: u64,
    #[serde(rename = "2", with = "hash_serde")]
    sha256: [u8; 32],
    #[serde(rename = "3")]
    size: u64,
    #[serde(rename = "4")]
    chunk_size: u32,
    #[serde(rename = "5")]
    chunk_count: u32,
    #[serde(rename = "6")]
    have: ByteString,
    #[serde(rename = "7", with = "hash_serde")]
    peer: DeviceId,
    #[serde(rename = "8")]
    name: String,
}

mod hash_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    pub fn serialize<S: Serializer, const N: usize>(
        value: &[u8; N],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serde_bytes::Bytes::new(value).serialize(serializer)
    }
    pub fn deserialize<'de, D: Deserializer<'de>, const N: usize>(
        deserializer: D,
    ) -> Result<[u8; N], D::Error> {
        let bytes = serde_bytes::ByteBuf::deserialize(deserializer)?;
        bytes
            .as_ref()
            .try_into()
            .map_err(|_| serde::de::Error::invalid_length(bytes.len(), &"a fixed-size byte string"))
    }
}

pub trait ChunkStorage: Send {
    type Output;
    fn set_len(&mut self, len: u64) -> Result<(), EngineError>;
    fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<(), EngineError>;
    fn read_at(&mut self, offset: u64, data: &mut [u8]) -> Result<(), EngineError>;
    fn sync(&mut self) -> Result<(), EngineError>;
    fn commit(&mut self, name: &str) -> Result<Self::Output, EngineError>;
}

#[derive(Debug)]
pub struct FileChunkStorage {
    file: File,
    part_path: PathBuf,
    final_path: PathBuf,
}

impl ChunkStorage for FileChunkStorage {
    type Output = PathBuf;
    fn set_len(&mut self, len: u64) -> Result<(), EngineError> {
        self.file.set_len(len)?;
        Ok(())
    }
    fn write_at(&mut self, offset: u64, data: &[u8]) -> Result<(), EngineError> {
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(data)?;
        Ok(())
    }
    fn read_at(&mut self, offset: u64, data: &mut [u8]) -> Result<(), EngineError> {
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.read_exact(data)?;
        Ok(())
    }
    fn sync(&mut self) -> Result<(), EngineError> {
        self.file.sync_data()?;
        Ok(())
    }
    fn commit(&mut self, _name: &str) -> Result<PathBuf, EngineError> {
        self.file.sync_all()?;
        commit_unique(&self.part_path, &self.final_path)
    }
}

#[derive(Debug)]
pub struct Receiver<S: ChunkStorage = FileChunkStorage> {
    offer: FileOffer,
    peer: DeviceId,
    have: ChunkBitmap,
    storage: S,
    meta_path: Option<PathBuf>,
    sha256: Sha256,
    blake3: Hasher,
    complete: bool,
}

impl Receiver<FileChunkStorage> {
    pub fn open(
        offer: TransferOffer,
        peer: DeviceId,
        directory: impl AsRef<Path>,
    ) -> Result<(Self, TransferAccept), EngineError> {
        fs::create_dir_all(directory.as_ref())?;
        let offer = FileOffer::new(offer)?;
        let transfer_dir = directory
            .as_ref()
            .join(format!(".xtrans-{}", offer.message().tid));
        fs::create_dir_all(&transfer_dir)?;
        let part_path = transfer_dir.join("data.part");
        let meta_path = transfer_dir.join("resume.xtmeta");
        let final_path = directory.as_ref().join(offer.message().name.clone());
        let mut part = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&part_path)?;
        let have = match load_resume(&meta_path, &offer, peer, &mut part) {
            Ok(Some(have)) => have,
            // Stale or damaged partial data is discarded; the transfer restarts from zero.
            Ok(None) | Err(_) => {
                let _ = fs::remove_file(&meta_path);
                part.set_len(0)?;
                ChunkBitmap::new(offer.message().chunk_count)
            }
        };
        part.set_len(offer.message().size)?;
        let mode = u8::from(have.count() != 0);
        let accept = TransferAccept {
            req: offer.message().req,
            tid: offer.message().tid,
            mode,
            have: ByteString(have.bytes().to_vec()),
        };
        let receiver = Self {
            offer,
            peer,
            have,
            storage: FileChunkStorage {
                file: part,
                part_path,
                final_path,
            },
            meta_path: Some(meta_path),
            sha256: Sha256::new(),
            blake3: Hasher::new(),
            complete: false,
        };
        receiver.persist()?;
        Ok((receiver, accept))
    }
}

impl<S: ChunkStorage> Receiver<S> {
    pub fn with_storage(
        offer: TransferOffer,
        peer: DeviceId,
        mut storage: S,
    ) -> Result<(Self, TransferAccept), EngineError> {
        let offer = FileOffer::new(offer)?;
        let have = ChunkBitmap::new(offer.message().chunk_count);
        storage.set_len(offer.message().size)?;
        let accept = TransferAccept {
            req: offer.message().req,
            tid: offer.message().tid,
            mode: 0,
            have: ByteString(have.bytes().to_vec()),
        };
        Ok((
            Self {
                offer,
                peer,
                have,
                storage,
                meta_path: None,
                sha256: Sha256::new(),
                blake3: Hasher::new(),
                complete: false,
            },
            accept,
        ))
    }

    pub fn receive(&mut self, data: TransferData) -> Result<bool, EngineError> {
        if data.tid != self.offer.message().tid {
            return Err(EngineError::UnknownTransfer(data.tid));
        }
        if self.complete {
            return Err(EngineError::InvalidMessage(
                "transfer already complete".into(),
            ));
        }
        let expected = chunk_len(self.offer.message().size, data.idx)?;
        if data.data.0.len() != expected {
            return Err(EngineError::InvalidMessage("invalid chunk length".into()));
        }
        if let Some(hash) = self.offer.chunk_hash(data.idx)
            && blake3::hash(&data.data.0).as_bytes() != &hash
        {
            return Err(EngineError::ChunkHash(data.idx));
        }
        self.storage
            .write_at(data.idx as u64 * CHUNK_SIZE as u64, &data.data.0)?;
        self.storage.sync()?;
        self.have.insert(data.idx)?;
        self.persist()?;
        Ok(self.have.count() == self.offer.message().chunk_count)
    }

    /// Transfer identifier of the offer being received.
    pub fn tid(&self) -> u64 {
        self.offer.message().tid
    }

    /// Bytes verified and written so far.
    pub fn bytes_done(&self) -> u64 {
        (0..self.offer.message().chunk_count)
            .filter(|index| self.have.contains(*index))
            .map(|index| chunk_len(self.offer.message().size, index).unwrap_or(0) as u64)
            .sum()
    }

    /// Name of the file being received.
    pub fn name(&self) -> &str {
        &self.offer.message().name
    }

    /// Total size announced in the offer.
    pub fn size(&self) -> u64 {
        self.offer.message().size
    }

    pub fn accept(&self) -> TransferAccept {
        TransferAccept {
            req: self.offer.message().req,
            tid: self.offer.message().tid,
            mode: u8::from(self.have.count() != 0),
            have: ByteString(self.have.bytes().to_vec()),
        }
    }

    pub fn verify(&mut self, end: &TransferEnd) -> Result<S::Output, EngineError> {
        if end.tid != self.offer.message().tid || !end.ok {
            return Err(EngineError::InvalidTransfer(
                "sender ended with failure".into(),
            ));
        }
        if self.have.count() != self.offer.message().chunk_count {
            return Err(EngineError::Incomplete(end.tid));
        }
        let mut buffer = vec![0; CHUNK_SIZE as usize];
        let mut offset = 0_u64;
        while offset < self.offer.message().size {
            let length = (self.offer.message().size - offset).min(CHUNK_SIZE as u64) as usize;
            self.storage.read_at(offset, &mut buffer[..length])?;
            self.sha256.update(&buffer[..length]);
            self.blake3.update(&buffer[..length]);
            offset += length as u64;
        }
        let sha256: [u8; 32] = self.sha256.clone().finalize().into();
        if sha256 != self.offer.message().sha256 {
            return Err(EngineError::FileHash("sha256"));
        }
        if self.blake3.clone().finalize().as_bytes() != &end.blake3 {
            return Err(EngineError::FileHash("blake3"));
        }
        self.storage.sync()?;
        let output = self.storage.commit(&self.offer.message().name)?;
        if let Some(path) = &self.meta_path {
            fs::remove_file(path)?;
            if let Some(directory) = path.parent() {
                let _ = fs::remove_dir(directory);
            }
        }
        self.complete = true;
        Ok(output)
    }

    fn persist(&self) -> Result<(), EngineError> {
        let Some(meta_path) = &self.meta_path else {
            return Ok(());
        };
        let metadata = ResumeMetadata {
            tid: self.offer.message().tid,
            sha256: self.offer.message().sha256,
            size: self.offer.message().size,
            chunk_size: CHUNK_SIZE,
            chunk_count: self.offer.message().chunk_count,
            have: ByteString(self.have.bytes().to_vec()),
            peer: self.peer,
            name: self.offer.message().name.clone(),
        };
        let mut encoded = Vec::new();
        ciborium::into_writer(&metadata, &mut encoded)
            .map_err(|error| EngineError::InvalidTransfer(error.to_string()))?;
        let temporary = meta_path.with_extension("xtmeta.tmp");
        let mut file = File::create(&temporary)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        fs::rename(temporary, meta_path)?;
        Ok(())
    }
}

/// Revalidates stored chunks against the offer; returns None when nothing can be reused.
fn load_resume(
    meta_path: &Path,
    offer: &FileOffer,
    peer: DeviceId,
    part: &mut File,
) -> Result<Option<ChunkBitmap>, EngineError> {
    let bytes = fs::read(meta_path)?;
    let metadata: ResumeMetadata = decode_metadata(&bytes)?;
    if metadata.tid != offer.message().tid
        || metadata.sha256 != offer.message().sha256
        || metadata.size != offer.message().size
        || metadata.chunk_size != CHUNK_SIZE
        || metadata.chunk_count != offer.message().chunk_count
        || metadata.peer != peer
        || metadata.name != offer.message().name
    {
        return Ok(None);
    }
    let have = ChunkBitmap::from_bytes(metadata.have.0, offer.message().chunk_count)?;
    for index in 0..offer.message().chunk_count {
        if have.contains(index) && verify_stored_chunk(offer, part, index).is_err() {
            return Ok(None);
        }
    }
    Ok(Some(have))
}

fn decode_metadata(bytes: &[u8]) -> Result<ResumeMetadata, EngineError> {
    ciborium::from_reader(bytes).map_err(|error| EngineError::InvalidTransfer(error.to_string()))
}

fn verify_stored_chunk(offer: &FileOffer, file: &mut File, index: u32) -> Result<(), EngineError> {
    file.seek(SeekFrom::Start(index as u64 * CHUNK_SIZE as u64))?;
    let mut data = vec![0; chunk_len(offer.message().size, index)?];
    file.read_exact(&mut data)?;
    if blake3::hash(&data).as_bytes()
        != &offer.chunk_hash(index).ok_or_else(|| {
            EngineError::InvalidTransfer("resume requires per-chunk hashes".into())
        })?
    {
        return Err(EngineError::ChunkHash(index));
    }
    Ok(())
}

fn commit_unique(part: &Path, original: &Path) -> Result<PathBuf, EngineError> {
    let stem = original.file_stem().unwrap_or_default().to_string_lossy();
    let extension = original.extension().map(|value| value.to_string_lossy());
    for number in 0_u32.. {
        let name = match &extension {
            Some(extension) if number > 0 => format!("{stem} ({number}).{extension}"),
            Some(extension) => format!("{stem}.{extension}"),
            None if number > 0 => format!("{stem} ({number})"),
            None => stem.to_string(),
        };
        let candidate = original.with_file_name(name);
        match fs::hard_link(part, &candidate) {
            Ok(()) => {
                let _ = fs::remove_file(part);
                return Ok(candidate);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(EngineError::InvalidTransfer(
        "could not allocate a unique destination".into(),
    ))
}

fn chunk_count(size: u64) -> Result<u32, EngineError> {
    let count = size.div_ceil(CHUNK_SIZE as u64);
    u32::try_from(count).map_err(|_| EngineError::InvalidTransfer("file too large".into()))
}

fn chunk_len(size: u64, index: u32) -> Result<usize, EngineError> {
    let count = chunk_count(size)?;
    if index >= count {
        return Err(EngineError::InvalidMessage(
            "chunk index out of range".into(),
        ));
    }
    let offset = index as u64 * CHUNK_SIZE as u64;
    Ok((size - offset).min(CHUNK_SIZE as u64) as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ZeroSource(u64);

    impl ChunkSource for ZeroSource {
        fn size(&self) -> u64 {
            self.0
        }

        fn read_at(&self, _offset: u64, data: &mut [u8]) -> Result<(), EngineError> {
            data.fill(0);
            Ok(())
        }
    }

    #[test]
    fn large_transfers_omit_inline_chunk_hashes() {
        let size = u64::from(CHUNK_SIZE) * (u64::from(MAX_INLINE_CHUNKS) + 1);
        let mut chunker = Chunker::with_source(Box::new(ZeroSource(size))).unwrap();

        assert_eq!(chunker.plan().chunk_count, MAX_INLINE_CHUNKS + 1);
        assert!(chunker.plan().chunk_hashes.is_empty());
        assert_eq!(chunker.plan().chunk_hashes.capacity(), 0);
        assert!(
            chunker
                .plan()
                .offer(1, "large.bin".into(), 1, None, 1)
                .unwrap()
                .chunk_hashes
                .is_none()
        );
        assert_eq!(
            chunker.chunk(MAX_INLINE_CHUNKS).unwrap().data.0.len(),
            CHUNK_SIZE as usize
        );
    }

    #[test]
    fn commit_does_not_replace_an_existing_file() {
        let directory = tempfile::tempdir().unwrap();
        let part = directory.path().join("report.txt.part");
        let final_path = directory.path().join("report.txt");
        fs::write(&part, b"received").unwrap();
        fs::write(&final_path, b"existing").unwrap();

        let committed = commit_unique(&part, &final_path).unwrap();

        assert_eq!(committed, directory.path().join("report (1).txt"));
        assert_eq!(fs::read(&final_path).unwrap(), b"existing");
        assert_eq!(fs::read(&committed).unwrap(), b"received");
        assert!(!part.exists());
    }
}
