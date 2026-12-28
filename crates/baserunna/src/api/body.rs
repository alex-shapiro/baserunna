//! Streaming blob request/response bodies and HTTP Range parsing.

use crate::node::Deadline;
use axum::body::Body;
use baserunna_storage::engine::blob::{self, BlobWriter, chunk_plan, read_chunk};
use baserunna_storage::engine::{BlobRef, Shared};
use baserunna_util::error::{Error, Result};
use baserunna_util::{BoxFut, Sha256};
use bytes::Bytes;
use http_body::Frame;
use http_body_util::BodyExt;
use std::collections::VecDeque;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::Instant;

/// Streams a byte range of a blob chunk by chunk, periodically pinning the
/// blob so garbage collection cannot remove it during a long read.
pub struct BlobBody {
    shared: Arc<Shared>,
    db: String,
    blob: BlobRef,
    plan: VecDeque<(u64, Range<u64>)>,
    remaining: u64,
    full_read_sha: Option<Sha256>,
    fut: Option<BoxFut<'static, Result<Bytes>>>,
    pinned_at: Instant,
    pin_now: bool,
}

impl BlobBody {
    pub fn new(shared: Arc<Shared>, db: &str, blob: BlobRef, range: Range<u64>) -> BlobBody {
        let plan = chunk_plan(shared.cfg.blob_chunk_size as u64, range.clone()).into();
        let full_read_sha = (range.start == 0 && range.end == blob.size).then(Sha256::new);
        BlobBody {
            shared,
            db: db.to_string(),
            blob,
            plan,
            remaining: range.end - range.start,
            full_read_sha,
            fut: None,
            pinned_at: Instant::now(),
            pin_now: false,
        }
    }

    /// Pins the blob before reading the first chunk, for blobs already marked obsolete.
    pub fn pinned_first(mut self) -> BlobBody {
        self.pin_now = true;
        self
    }

    fn finish_full_read_sha(&mut self) -> Result<()> {
        if let Some(hasher) = self.full_read_sha.take()
            && hasher.finish() != self.blob.sha256
        {
            return Err(Error::internal(format!("corrupt blob {}: sha256 mismatch", self.blob.id)));
        }
        Ok(())
    }

    fn log_read_error(&self, err: &Error) {
        baserunna_util::warn!("reading blob {} of {} failed: {err}", self.blob.id, self.db);
    }
}

impl http_body::Body for BlobBody {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, Error>>> {
        let this = self.get_mut();
        loop {
            if let Some(f) = this.fut.as_mut() {
                return match f.as_mut().poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(result) => {
                        this.fut = None;
                        let frame = result.and_then(|chunk_bytes| {
                            this.remaining = this.remaining.saturating_sub(chunk_bytes.len() as u64);
                            if let Some(hasher) = &mut this.full_read_sha {
                                hasher.update(&chunk_bytes);
                                if this.plan.is_empty() {
                                    this.finish_full_read_sha()?;
                                }
                            }
                            Ok(Frame::data(chunk_bytes))
                        });
                        if let Err(err) = &frame {
                            this.log_read_error(err);
                        }
                        Poll::Ready(Some(frame))
                    }
                };
            }
            match this.plan.pop_front() {
                None => match this.finish_full_read_sha() {
                    Ok(()) => return Poll::Ready(None),
                    Err(err) => {
                        this.log_read_error(&err);
                        return Poll::Ready(Some(Err(err)));
                    }
                },
                Some((chunk_index, chunk_range)) => {
                    let shared = this.shared.clone();
                    let db = this.db.clone();
                    let blob = this.blob.clone();
                    let interval = Duration::from_millis(blob::pin_interval_ms(&shared.cfg));
                    let pin = std::mem::take(&mut this.pin_now) || this.pinned_at.elapsed() >= interval;
                    if pin {
                        this.pinned_at = Instant::now();
                    }
                    this.fut = Some(Box::pin(async move {
                        if pin && let Err(e) = blob::pin(&shared, &db, &blob.id).await {
                            baserunna_util::warn!("could not pin blob {} of {db} for a long read: {e}", blob.id);
                        }
                        read_chunk(&shared, &db, &blob, chunk_index, chunk_range).await
                    }));
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.fut.is_none() && self.plan.is_empty() && self.full_read_sha.is_none()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.remaining)
    }
}

/// Uploaded request body, buffered in memory when small or written as a blob.
pub enum Upload {
    Small(Bytes),
    Blob(BlobRef),
}

/// Reads `body`, buffering up to `inline_max` bytes in memory unless `force_blob`
/// is set, and streaming larger payloads into a blob.
pub async fn read_upload<F: std::future::Future<Output = BlobWriter>>(
    body: Body,
    inline_max: usize,
    force_blob: bool,
    writer: impl FnOnce() -> F,
) -> Result<Upload> {
    let mut body = body;
    let mut buf: Vec<u8> = Vec::new();
    let mut w: Option<BlobWriter> = None;
    let mut make = Some(writer);
    if force_blob && let Some(f) = make.take() {
        w = Some(f().await);
    }
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| Error::invalid(format!("could not read body: {e}")))?;
        let Ok(data) = frame.into_data() else { continue };
        match w.as_mut() {
            Some(w) => w.write(&data).await?,
            None => {
                buf.extend_from_slice(&data);
                if buf.len() > inline_max {
                    let mut nw = make.take().ok_or_else(|| Error::internal("writer"))?().await;
                    nw.write(&buf).await?;
                    buf = Vec::new();
                    w = Some(nw);
                }
            }
        }
    }
    match w {
        Some(w) => Ok(Upload::Blob(w.finish().await?)),
        None => Ok(Upload::Small(Bytes::from(buf))),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unsatisfiable;

/// Request body wrapper that records whether the stream has been fully consumed.
pub struct TrackedBody {
    inner: Body,
    consumed: Arc<std::sync::atomic::AtomicBool>,
}

impl TrackedBody {
    pub fn new(inner: Body) -> (TrackedBody, Arc<std::sync::atomic::AtomicBool>) {
        let consumed = Arc::new(std::sync::atomic::AtomicBool::new(http_body::Body::is_end_stream(&inner)));
        (TrackedBody { inner, consumed: consumed.clone() }, consumed)
    }
}

impl http_body::Body for TrackedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let polled = Pin::new(&mut self.inner).poll_frame(cx);
        // Hyper stops polling as soon as `is_end_stream()` is true,
        // without waiting for `Poll::Ready(None)`.
        let ended = match &polled {
            Poll::Ready(None) => true,
            Poll::Ready(Some(Ok(_))) => self.inner.is_end_stream(),
            _ => false,
        };
        if ended {
            self.consumed.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Request body wrapper that pauses the request [`Deadline`] while waiting for client data.
pub struct DeadlinePausingBody {
    inner: Body,
    deadline: Deadline,
    reset_duration: Option<Duration>,
}

impl DeadlinePausingBody {
    pub fn new(inner: Body, deadline: Deadline, reset_duration: Option<Duration>) -> DeadlinePausingBody {
        DeadlinePausingBody { inner, deadline, reset_duration }
    }
}

impl http_body::Body for DeadlinePausingBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let polled = Pin::new(&mut self.inner).poll_frame(cx);
        match polled {
            Poll::Pending => self.deadline.pause(),
            Poll::Ready(_) => {
                self.deadline.resume();
                if let Some(duration) = self.reset_duration {
                    self.deadline.reset(duration);
                }
            }
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for DeadlinePausingBody {
    fn drop(&mut self) {
        self.deadline.resume();
    }
}

/// Parses a single-range `Range` header against an object of `size` bytes.
/// Returns `Ok(None)` when no single-range header is present.
pub fn parse_range(h: Option<&str>, size: u64) -> std::result::Result<Option<Range<u64>>, Unsatisfiable> {
    let Some(h) = h else { return Ok(None) };
    let Some(spec) = h.trim().strip_prefix("bytes=") else { return Ok(None) };
    if spec.contains(',') {
        return Ok(None);
    }
    let (a, b) = spec.split_once('-').ok_or(Unsatisfiable)?;
    let (a, b) = (a.trim(), b.trim());
    let r = if a.is_empty() {
        let n: u64 = b.parse().map_err(|_| Unsatisfiable)?;
        if n == 0 {
            return Err(Unsatisfiable);
        }
        size.saturating_sub(n)..size
    } else {
        let start: u64 = a.parse().map_err(|_| Unsatisfiable)?;
        let end = if b.is_empty() {
            size
        } else {
            let e: u64 = b.parse().map_err(|_| Unsatisfiable)?;
            if e < start {
                return Err(Unsatisfiable);
            }
            (e + 1).min(size)
        };
        start..end
    };
    if r.start >= size || r.start >= r.end {
        return Err(Unsatisfiable);
    }
    Ok(Some(r))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges() {
        assert_eq!(parse_range(None, 10), Ok(None));
        assert_eq!(parse_range(Some("bytes=0-4"), 10), Ok(Some(0..5)));
        assert_eq!(parse_range(Some("bytes=5-"), 10), Ok(Some(5..10)));
        assert_eq!(parse_range(Some("bytes=-3"), 10), Ok(Some(7..10)));
        assert_eq!(parse_range(Some("bytes=-30"), 10), Ok(Some(0..10)));
        assert_eq!(parse_range(Some("bytes=8-100"), 10), Ok(Some(8..10)));
        assert_eq!(parse_range(Some("bytes=10-"), 10), Err(Unsatisfiable));
        assert_eq!(parse_range(Some("bytes=5-2"), 10), Err(Unsatisfiable));
        assert_eq!(parse_range(Some("bytes=0-1,3-4"), 10), Ok(None));
        assert_eq!(parse_range(Some("items=0-1"), 10), Ok(None));
        assert_eq!(parse_range(Some("bytes=x-1"), 10), Err(Unsatisfiable));
        assert_eq!(parse_range(Some("bytes=0-0"), 0), Err(Unsatisfiable));
    }
}
