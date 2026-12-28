use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Stream of byte chunks for large uploads and downloads.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, TransportError>> + Send>>;

/// HTTP transport for sending requests to a Baserunna server.
///
/// Request URIs contain only the path and query string. The transport prepends the server URL.
pub trait Transport: Send + Sync {
    fn send(&self, req: http::Request<Bytes>) -> BoxFuture<'_, Result<http::Response<Bytes>, TransportError>>;

    /// Sends a request with an optional streamed body and returns a streamed response.
    ///
    /// The default implementation buffers the request body and calls [`Transport::send`].
    fn send_streamed(
        &self,
        req: http::Request<Option<ByteStream>>,
    ) -> BoxFuture<'_, Result<http::Response<ByteStream>, TransportError>> {
        Box::pin(async move {
            let (parts, body) = req.into_parts();
            let bytes = match body {
                Some(s) => collect_byte_stream(s, usize::MAX)
                    .await
                    .map_err(|e| TransportError::NotSent(e.to_string()))?
                    .unwrap_or_default(),
                None => Bytes::new(),
            };
            let resp = self.send(http::Request::from_parts(parts, bytes)).await?;
            Ok(resp.map(|b| -> ByteStream {
                if b.is_empty() {
                    Box::pin(futures_util::stream::empty())
                } else {
                    Box::pin(futures_util::stream::once(async move { Ok(b) }))
                }
            }))
        })
    }
}

impl<T: Transport + ?Sized> Transport for Arc<T> {
    fn send(&self, req: http::Request<Bytes>) -> BoxFuture<'_, Result<http::Response<Bytes>, TransportError>> {
        (**self).send(req)
    }

    fn send_streamed(
        &self,
        req: http::Request<Option<ByteStream>>,
    ) -> BoxFuture<'_, Result<http::Response<ByteStream>, TransportError>> {
        (**self).send_streamed(req)
    }
}

/// Request extension that holds the endpoint route template.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Route(pub &'static str);

/// Transport-level failure before receiving a complete HTTP response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransportError {
    /// The request failed before it was sent to the server.
    NotSent(String),
    /// The request failed after it may have reached the server.
    Unknown(String),
    /// The request timed out.
    TimedOut(String),
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TransportError::NotSent(m) => write!(f, "not sent: {m}"),
            TransportError::Unknown(m) => write!(f, "failed: {m}"),
            TransportError::TimedOut(m) => write!(f, "timed out: {m}"),
        }
    }
}

impl std::error::Error for TransportError {}

#[cfg(feature = "reqwest")]
pub use http_transport::HttpTransport;

#[cfg(feature = "reqwest")]
mod http_transport {
    use super::{BoxFuture, ByteStream, Transport, TransportError};
    use bytes::Bytes;
    use futures_util::StreamExt as _;
    use std::time::Duration;

    /// HTTP and HTTPS transport backed by `reqwest`.
    pub struct HttpTransport {
        base: String,
        client: reqwest::Client,
        timeout: Option<Duration>,
    }

    impl HttpTransport {
        /// Creates a transport for `base_url`.
        ///
        /// Buffered requests time out after 90 s. Streamed transfers omit the total timeout.
        pub fn new(base_url: &str) -> HttpTransport {
            let client = reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .pool_idle_timeout(Duration::from_secs(50))
                .build()
                .expect("an HTTP client");
            HttpTransport {
                base: base_url.trim_end_matches('/').to_string(),
                client,
                timeout: Some(Duration::from_secs(90)),
            }
        }

        pub fn with_client(base_url: &str, client: reqwest::Client) -> HttpTransport {
            HttpTransport { base: base_url.trim_end_matches('/').to_string(), client, timeout: None }
        }
    }

    impl Transport for HttpTransport {
        fn send(&self, req: http::Request<Bytes>) -> BoxFuture<'_, Result<http::Response<Bytes>, TransportError>> {
            Box::pin(async move {
                let (parts, body) = req.into_parts();
                let mut builder = self
                    .client
                    .request(parts.method, format!("{}{}", self.base, parts.uri))
                    .headers(parts.headers)
                    .body(body);
                if let Some(timeout) = self.timeout {
                    builder = builder.timeout(timeout);
                }
                let resp = builder.send().await.map_err(send_error)?;
                let out = response_head(&resp);
                let body = resp.bytes().await.map_err(body_error)?;
                out.body(body).map_err(|e| TransportError::Unknown(e.to_string()))
            })
        }

        fn send_streamed(
            &self,
            req: http::Request<Option<ByteStream>>,
        ) -> BoxFuture<'_, Result<http::Response<ByteStream>, TransportError>> {
            Box::pin(async move {
                let (parts, body) = req.into_parts();
                let mut builder =
                    self.client.request(parts.method, format!("{}{}", self.base, parts.uri)).headers(parts.headers);
                if let Some(body) = body {
                    builder = builder.body(reqwest::Body::wrap_stream(body));
                }
                let resp = builder.send().await.map_err(send_error)?;
                let out = response_head(&resp);
                let stream: ByteStream = Box::pin(resp.bytes_stream().map(|r| r.map_err(body_error)));
                out.body(stream).map_err(|e| TransportError::Unknown(e.to_string()))
            })
        }
    }

    fn response_head(resp: &reqwest::Response) -> http::response::Builder {
        let mut out = http::Response::builder().status(resp.status());
        if let Some(h) = out.headers_mut() {
            *h = resp.headers().clone();
        }
        out
    }

    fn send_error(e: reqwest::Error) -> TransportError {
        // A connect timeout reports `is_timeout()`, so check `is_connect()` first.
        if e.is_connect() || e.is_builder() {
            TransportError::NotSent(e.to_string())
        } else if e.is_timeout() {
            TransportError::TimedOut(e.to_string())
        } else {
            TransportError::Unknown(e.to_string())
        }
    }

    fn body_error(e: reqwest::Error) -> TransportError {
        if e.is_timeout() { TransportError::TimedOut(e.to_string()) } else { TransportError::Unknown(e.to_string()) }
    }
}

/// Reads all chunks from `stream` up to `max_bytes`, or returns `Ok(None)` if it exceeds `max_bytes`.
pub(crate) async fn collect_byte_stream(
    mut stream: ByteStream,
    max_bytes: usize,
) -> Result<Option<Bytes>, TransportError> {
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Ok(None);
        }
        out.extend_from_slice(&chunk);
    }
    Ok(Some(Bytes::from(out)))
}
