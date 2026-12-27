//! Pooled HTTP/1.1 client over local Unix domain sockets.

use crate::cluster::TransportError;
use axum::body::Body;
use baserunna_util::BoxFut;
use http::{Request, Response, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::net::UnixStream;

const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const LOCAL_HOST_SUFFIX: &str = ".local";

/// Authority targeting the parent server's `host.sock` callback listener.
pub(crate) const HOST_AUTHORITY: http::uri::Authority = http::uri::Authority::from_static("host.local");

/// Adapts [`UnixStream`] to hyper's [`Connection`] trait.
struct UnixStreamIo(TokioIo<UnixStream>);

impl hyper::rt::Read for UnixStreamIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl hyper::rt::Write for UnixStreamIo {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
    }
}

impl Connection for UnixStreamIo {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

/// Tower connector that maps `http://<stem>.local/...` to `<dir>/<stem>.sock`.
#[derive(Clone)]
struct UnixConnector {
    dir: PathBuf,
}

impl tower::Service<Uri> for UnixConnector {
    type Response = UnixStreamIo;
    type Error = std::io::Error;
    type Future = BoxFut<'static, std::io::Result<UnixStreamIo>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        let host = dst.host().unwrap_or_default().strip_suffix(LOCAL_HOST_SUFFIX).unwrap_or_default().to_string();
        let path = self.dir.join(format!("{host}.sock"));
        Box::pin(async move {
            let stream = UnixStream::connect(&path).await?;
            Ok(UnixStreamIo(TokioIo::new(stream)))
        })
    }
}

/// Pooled HTTP/1.1 client over local Unix domain sockets in a runtime directory.
#[derive(Clone)]
pub(crate) struct UnixHttpClient {
    client: Client<UnixConnector, Body>,
}

impl UnixHttpClient {
    pub(crate) fn new(dir: PathBuf) -> UnixHttpClient {
        let client =
            Client::builder(TokioExecutor::new()).pool_idle_timeout(POOL_IDLE_TIMEOUT).build(UnixConnector { dir });
        UnixHttpClient { client }
    }

    /// Formats `<stem>.local` as a URI authority for `<dir>/<stem>.sock`.
    pub(crate) fn authority(stem: &str) -> Result<http::uri::Authority, TransportError> {
        format!("{stem}{LOCAL_HOST_SUFFIX}")
            .parse()
            .map_err(|e: http::uri::InvalidUri| TransportError { message: e.to_string(), maybe_delivered: false })
    }

    pub(crate) async fn call(
        &self,
        authority: &http::uri::Authority,
        mut req: Request<Body>,
    ) -> Result<Response<Body>, TransportError> {
        let mut parts = req.uri().clone().into_parts();
        parts.scheme = Some(http::uri::Scheme::HTTP);
        parts.authority = Some(authority.clone());
        if parts.path_and_query.is_none() {
            parts.path_and_query = Some(http::uri::PathAndQuery::from_static("/"));
        }
        *req.uri_mut() =
            Uri::from_parts(parts).map_err(|e| TransportError { message: e.to_string(), maybe_delivered: false })?;
        *req.version_mut() = http::Version::HTTP_11;
        req.headers_mut().remove(http::header::HOST);
        match self.client.request(req).await {
            Ok(resp) => Ok(resp.map(Body::new)),
            Err(e) => Err(TransportError { maybe_delivered: !e.is_connect(), message: e.to_string() }),
        }
    }
}
