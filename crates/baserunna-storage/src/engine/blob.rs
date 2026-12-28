//! Out-of-band blobs: immutable byte sequences stored as fixed-size chunk
//! objects under `dbs/{db}/blob/{id}/`.

use super::db::Db;
use super::types::{BlobRef, make_blob_id};
use super::{EngineConfig, Shared, blob_chunk_key, pin_key};
use crate::crc32c::{crc32c, extend};
use crate::store::{GetOpts, PutMode};
use baserunna_util::Sha256;
use baserunna_util::error::{Error, Result};
use bytes::Bytes;
use std::ops::Range;
use std::sync::Arc;

/// Data bytes per checksummed block inside a blob chunk object.
const BLOB_BLOCK_SIZE: usize = 64 * 1024;
const CHECKSUM_LEN: usize = 4;

pub struct BlobWriter {
    shared: Arc<Shared>,
    db: String,
    id: String,
    buf: Vec<u8>,
    next_chunk: u64,
    size: u64,
    sha: Sha256,
    content_type: String,
    quota: Option<StageGuard>,
}

/// Tracks reserved quota for an in-flight blob upload, releasing uncommitted bytes if dropped.
pub struct StageGuard {
    db: Arc<Db>,
    reserved: u64,
}

impl StageGuard {
    pub(crate) fn new(db: Arc<Db>) -> StageGuard {
        StageGuard { db, reserved: 0 }
    }

    fn finish(mut self, r: &BlobRef) {
        self.db.end_staging(std::mem::take(&mut self.reserved), Some((&r.id, r.size)));
    }
}

impl Drop for StageGuard {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.db.end_staging(self.reserved, None);
        }
    }
}

impl BlobWriter {
    pub fn new(shared: Arc<Shared>, db: &str, content_type: &str) -> BlobWriter {
        let id = make_blob_id(shared.time_ms(), &shared.env.random_bytes(10));
        BlobWriter {
            buf: Vec::with_capacity(shared.cfg.blob_chunk_size.min(1 << 20)),
            shared,
            db: db.to_string(),
            id,
            next_chunk: 0,
            size: 0,
            sha: Sha256::new(),
            content_type: content_type.to_string(),
            quota: None,
        }
    }

    /// Enforces database size quota limits during blob staging.
    pub fn with_quota(mut self, g: StageGuard) -> BlobWriter {
        self.quota = Some(g);
        self
    }

    pub async fn write(&mut self, mut data: &[u8]) -> Result<()> {
        self.size += data.len() as u64;
        if self.size > self.shared.cfg.blob_max {
            return Err(Error::TooLarge(format!("blob exceeds {} bytes", self.shared.cfg.blob_max)));
        }
        if let Some(g) = &mut self.quota {
            g.db.reserve_staging(data.len() as u64)?;
            g.reserved += data.len() as u64;
        }
        self.sha.update(data);
        let cs = self.shared.cfg.blob_chunk_size;
        while !data.is_empty() {
            let take = (cs - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.buf.len() == cs {
                let chunk = std::mem::replace(&mut self.buf, Vec::with_capacity(cs.min(1 << 20)));
                self.flush_chunk(&chunk).await?;
            }
        }
        Ok(())
    }

    pub async fn finish(mut self) -> Result<BlobRef> {
        if !self.buf.is_empty() {
            let chunk = std::mem::take(&mut self.buf);
            self.flush_chunk(&chunk).await?;
        }
        let r = BlobRef { id: self.id, size: self.size, sha256: self.sha.finish(), content_type: self.content_type };
        let meta = encode_blob_meta(&r);
        let key = blob_meta_key(&self.db, &r.id);
        self.shared.retry.run(|| self.shared.store.put(&key, meta.clone(), PutMode::Overwrite)).await?;
        if let Some(g) = self.quota.take() {
            g.finish(&r);
        }
        Ok(r)
    }

    async fn flush_chunk(&mut self, chunk_data: &[u8]) -> Result<()> {
        let key = blob_chunk_key(&self.db, &self.id, self.next_chunk);
        let encoded = encode_chunk(&self.id, self.next_chunk, chunk_data);
        self.shared.retry.run(|| self.shared.store.put(&key, encoded.clone(), PutMode::Overwrite)).await?;
        self.next_chunk += 1;
        Ok(())
    }
}

pub fn blob_meta_key(db: &str, id: &str) -> String {
    format!("{}meta", super::blob_prefix(db, id))
}

/// Loads and verifies the checksummed descriptor of a staged blob by id.
pub async fn load_staged(shared: &Shared, db: &str, id: &str) -> Result<BlobRef> {
    if !super::types::valid_object_id(id) {
        return Err(Error::invalid(format!("invalid blob id {id:?}")));
    }
    let key = blob_meta_key(db, id);
    let g = shared.retry.run(|| shared.store.get(&key, GetOpts::default())).await.map_err(|e| match e {
        crate::store::StoreError::NotFound => Error::not_found(format!("blob {id} not found")),
        other => other.into(),
    })?;
    let blob_ref = decode_blob_meta(&g.data)?;
    if blob_ref.id != id {
        return Err(Error::internal("corrupt blob metadata: descriptor id mismatch"));
    }
    Ok(blob_ref)
}

/// Interval at which long-running blob reads write and renew pins.
pub fn pin_interval_ms(cfg: &EngineConfig) -> u64 {
    cfg.gc_grace_ms / 3
}

/// Duration for which a pin prevents garbage collection in store time
/// (two renewal intervals plus maximum clock error on the reader and collector).
pub fn pin_ttl_ms(cfg: &EngineConfig) -> u64 {
    2 * pin_interval_ms(cfg) + 2 * cfg.clock_sync_max_error_ms
}

/// Writes a pin object so garbage collection does not delete `id` while
/// the pin age is within [`pin_ttl_ms`].
pub async fn pin(shared: &Shared, db: &str, id: &str) -> Result<()> {
    let key = pin_key(db, id);
    baserunna_util::probe::hit(baserunna_util::probe::Probe::BlobPinWritten);
    shared.retry.run(|| shared.store.put(&key, Bytes::new(), PutMode::Overwrite)).await?;
    Ok(())
}

/// Returns true if an unexpired pin protects blob `id` at store time `now_ms`.
pub async fn pinned(shared: &Shared, db: &str, id: &str, now_ms: u64) -> Result<bool> {
    let key = pin_key(db, id);
    match shared.retry.run(|| shared.store.get(&key, GetOpts::default())).await {
        Ok(g) => Ok(g.last_modified_ms + pin_ttl_ms(&shared.cfg) > now_ms),
        Err(crate::store::StoreError::NotFound) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Writes an in-memory byte slice as a blob.
pub async fn write_blob(shared: &Arc<Shared>, db: &str, data: &[u8], content_type: &str) -> Result<BlobRef> {
    let mut w = BlobWriter::new(shared.clone(), db, content_type);
    w.write(data).await?;
    w.finish().await
}

/// Returns the `(chunk_index, chunk_range)` pairs needed to read `range` of a blob.
pub fn chunk_plan(chunk_size: u64, range: Range<u64>) -> Vec<(u64, Range<u64>)> {
    let mut out = Vec::new();
    let mut pos = range.start;
    while pos < range.end {
        let ci = pos / chunk_size;
        let cstart = ci * chunk_size;
        let end = range.end.min(cstart + chunk_size);
        out.push((ci, pos - cstart..end - cstart));
        pos = end;
    }
    out
}

/// Reads and verifies a logical byte range from chunk `chunk_index` of `blob`.
pub async fn read_chunk(
    shared: &Shared,
    db: &str,
    blob: &BlobRef,
    chunk_index: u64,
    logical_range: Range<u64>,
) -> Result<Bytes> {
    let chunk_len = chunk_data_len(blob.size, shared.cfg.blob_chunk_size as u64, chunk_index);
    if logical_range.start > logical_range.end || logical_range.end > chunk_len {
        return Err(Error::invalid("blob chunk range out of bounds"));
    }
    if logical_range.is_empty() {
        return Ok(Bytes::new());
    }
    let stored_range = chunk_stored_range(chunk_len, logical_range.clone());
    let key = blob_chunk_key(db, &blob.id, chunk_index);
    let got = shared
        .retry
        .run(|| shared.store.get(&key, GetOpts { range: Some(stored_range.clone()), ..Default::default() }))
        .await
        .map_err(|e| match e {
            crate::store::StoreError::NotFound => {
                Error::unavailable(format!("blob {} was garbage collected during the read; retry", blob.id))
            }
            other => other.into(),
        })?;
    if got.data.len() as u64 != stored_range.end - stored_range.start {
        return Err(Error::internal(format!("corrupt blob {} chunk {chunk_index}: short read", blob.id)));
    }
    decode_chunk_blocks(&blob.id, chunk_index, chunk_len, logical_range, &got.data)
}

/// Reads a byte range of `blob` into memory, verifying per-block checksums and
/// full-blob SHA-256 on full reads.
pub async fn read_range(shared: &Shared, db: &str, blob: &BlobRef, range: Range<u64>) -> Result<Bytes> {
    if range.start > range.end || range.end > blob.size {
        return Err(Error::invalid("blob range out of bounds"));
    }
    let is_full_read = range.start == 0 && range.end == blob.size;
    let mut out = Vec::with_capacity((range.end - range.start) as usize);
    for (chunk_index, chunk_range) in chunk_plan(shared.cfg.blob_chunk_size as u64, range) {
        out.extend_from_slice(&read_chunk(shared, db, blob, chunk_index, chunk_range).await?);
    }
    if is_full_read {
        let mut hasher = Sha256::new();
        hasher.update(&out);
        if hasher.finish() != blob.sha256 {
            return Err(Error::internal(format!("corrupt blob {}: sha256 mismatch", blob.id)));
        }
    }
    Ok(Bytes::from(out))
}

fn encode_blob_meta(blob_ref: &BlobRef) -> Bytes {
    let mut writer = baserunna_util::codec::Writer::new();
    blob_ref.encode(&mut writer);
    let checksum = crc32c(&writer.buf);
    writer.u32(checksum);
    Bytes::from(writer.into_inner())
}

fn decode_blob_meta(encoded: &[u8]) -> Result<BlobRef> {
    let Some(body_len) = encoded.len().checked_sub(CHECKSUM_LEN) else {
        return Err(Error::internal("corrupt blob metadata: too short"));
    };
    let (body, checksum_bytes) = encoded.split_at(body_len);
    let stored_checksum = u32::from_le_bytes(checksum_bytes.try_into().expect("4-byte checksum"));
    if crc32c(body) != stored_checksum {
        return Err(Error::internal("corrupt blob metadata: checksum mismatch"));
    }
    let mut reader = baserunna_util::codec::Reader::new(body);
    let blob_ref = BlobRef::decode(&mut reader)?;
    if !reader.is_empty() {
        return Err(Error::internal("corrupt blob metadata: trailing bytes"));
    }
    Ok(blob_ref)
}

fn encode_chunk(blob_id: &str, chunk_index: u64, chunk_data: &[u8]) -> Bytes {
    let block_count = chunk_data.len().div_ceil(BLOB_BLOCK_SIZE);
    let mut encoded = Vec::with_capacity(chunk_data.len() + block_count * CHECKSUM_LEN);
    for (block_index, block_data) in chunk_data.chunks(BLOB_BLOCK_SIZE).enumerate() {
        encoded.extend_from_slice(block_data);
        let checksum = block_checksum(blob_id, chunk_index, block_index as u64, block_data);
        encoded.extend_from_slice(&checksum.to_le_bytes());
    }
    Bytes::from(encoded)
}

fn chunk_data_len(blob_size: u64, chunk_size: u64, chunk_index: u64) -> u64 {
    let chunk_start = chunk_index.saturating_mul(chunk_size);
    blob_size.saturating_sub(chunk_start).min(chunk_size)
}

fn chunk_stored_range(chunk_len: u64, logical_range: Range<u64>) -> Range<u64> {
    let block_size = BLOB_BLOCK_SIZE as u64;
    let block_stride = (BLOB_BLOCK_SIZE + CHECKSUM_LEN) as u64;
    let first_block = logical_range.start / block_size;
    let last_block = (logical_range.end - 1) / block_size;
    let stored_start = first_block * block_stride;
    let last_block_data_len = (chunk_len - last_block * block_size).min(block_size);
    let stored_end = last_block * block_stride + last_block_data_len + CHECKSUM_LEN as u64;
    stored_start..stored_end
}

fn decode_chunk_blocks(
    blob_id: &str,
    chunk_index: u64,
    chunk_len: u64,
    logical_range: Range<u64>,
    stored_blocks: &[u8],
) -> Result<Bytes> {
    let block_size = BLOB_BLOCK_SIZE as u64;
    let first_block = logical_range.start / block_size;
    let last_block = (logical_range.end - 1) / block_size;
    let mut output = Vec::with_capacity((logical_range.end - logical_range.start) as usize);
    let mut cursor = 0usize;
    for block_index in first_block..=last_block {
        let block_logical_start = block_index * block_size;
        let block_data_len = (chunk_len - block_logical_start).min(block_size) as usize;
        let block_data = &stored_blocks[cursor..cursor + block_data_len];
        let checksum_bytes = &stored_blocks[cursor + block_data_len..cursor + block_data_len + CHECKSUM_LEN];
        cursor += block_data_len + CHECKSUM_LEN;

        let stored_checksum = u32::from_le_bytes(checksum_bytes.try_into().expect("4-byte checksum"));
        let expected_checksum = block_checksum(blob_id, chunk_index, block_index, block_data);
        if stored_checksum != expected_checksum {
            return Err(Error::internal(format!(
                "corrupt blob {blob_id} chunk {chunk_index} block {block_index}: checksum mismatch"
            )));
        }

        let slice_start = logical_range.start.saturating_sub(block_logical_start) as usize;
        let slice_end = (logical_range.end - block_logical_start).min(block_data_len as u64) as usize;
        output.extend_from_slice(&block_data[slice_start..slice_end]);
    }
    Ok(Bytes::from(output))
}

fn block_checksum(blob_id: &str, chunk_index: u64, block_index: u64, block_data: &[u8]) -> u32 {
    let mut crc = crc32c(blob_id.as_bytes());
    crc = extend(crc, &chunk_index.to_le_bytes());
    crc = extend(crc, &block_index.to_le_bytes());
    extend(crc, block_data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pins_are_written_in_time_and_renewed_before_expiry() {
        for cfg in [EngineConfig::default(), EngineConfig::small_for_tests()] {
            let (interval, ttl) = (pin_interval_ms(&cfg), pin_ttl_ms(&cfg));
            assert!(interval > 0 && 2 * interval < cfg.gc_grace_ms, "{interval} ms against {}", cfg.gc_grace_ms);
            assert_eq!(ttl, 2 * interval + 2 * cfg.clock_sync_max_error_ms);
        }
    }

    #[test]
    fn plan() {
        assert_eq!(chunk_plan(10, 0..0), vec![]);
        assert_eq!(chunk_plan(10, 0..10), vec![(0, 0..10)]);
        assert_eq!(chunk_plan(10, 5..25), vec![(0, 5..10), (1, 0..10), (2, 0..5)]);
        assert_eq!(chunk_plan(10, 20..21), vec![(2, 0..1)]);
    }

    #[test]
    fn chunk_blocks_round_trip_and_detect_block_shift() {
        let chunk_data: Vec<u8> = (0..(BLOB_BLOCK_SIZE * 2 + 17)).map(|i| (i % 251) as u8).collect();
        let encoded = encode_chunk("blob-a", 0, &chunk_data);
        let chunk_len = chunk_data.len() as u64;

        let cross_boundary = (BLOB_BLOCK_SIZE as u64 - 10)..(BLOB_BLOCK_SIZE as u64 + 10);
        let stored_range = chunk_stored_range(chunk_len, cross_boundary.clone());
        let decoded = decode_chunk_blocks(
            "blob-a",
            0,
            chunk_len,
            cross_boundary.clone(),
            &encoded[stored_range.start as usize..stored_range.end as usize],
        )
        .unwrap();
        assert_eq!(decoded.as_ref(), &chunk_data[cross_boundary.start as usize..cross_boundary.end as usize]);

        // Serving block 1 bytes in place of block 0 must fail block-index checksum verification.
        let block_stride = BLOB_BLOCK_SIZE + CHECKSUM_LEN;
        let block1_bytes = &encoded[block_stride..block_stride * 2];
        assert!(decode_chunk_blocks("blob-a", 0, chunk_len, 0..100, block1_bytes).is_err());
        // Serving the same chunk under a different blob ID or chunk index must also fail.
        assert!(decode_chunk_blocks("blob-b", 0, chunk_len, 0..100, &encoded[..block_stride]).is_err());
        assert!(decode_chunk_blocks("blob-a", 1, chunk_len, 0..100, &encoded[..block_stride]).is_err());
    }
}
