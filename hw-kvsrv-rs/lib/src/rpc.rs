//! gRPC transport over the simulated network.
//!
//! Every node runs as a host named `node-<i>` (or `kv` for the single
//! server) and listens on [`PORT`]. The test harness gives each Raft peer a
//! generated gRPC client for each node in the cluster.
//!
//! ```ignore
//! let mut client = self.peers[i].clone();
//! match client.request_vote(args).await {
//!     Ok(reply) => { let reply = reply.into_inner(); /* ... */ }
//!     Err(status) => { /* dropped, timed out, or peer is down */ }
//! }
//! ```
//!
//! The test harness injects faults into `Channel`: requests can be
//! dropped before reaching the server, replies can be dropped after the
//! server has executed the request, RPCs can be delayed, and nodes can be
//! partitioned from each other. A failed RPC always returns an `Err(Status)`
//! (never hangs forever), but you cannot tell whether the server ran it.

use std::cell::RefCell;
use std::collections::HashSet;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use rand::Rng;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::body::Body;
use tonic::transport::server::{Connected, Router};
use tonic::transport::{Channel as TonicChannel, Endpoint, Uri};
use tower::{Service, ServiceExt};

/// Port every simulated node listens on.
pub const PORT: u16 = 9000;

/// Upper bound on a single RPC. A call that takes longer fails with
/// `DeadlineExceeded`.
pub const RPC_TIMEOUT: Duration = Duration::from_secs(3);

type BoxError = Box<dyn std::error::Error + Send + Sync>;

// Channel
/// A cheaply clonable gRPC channel from one node to another.
///
/// Pass it to any tonic-generated client, e.g. `KvServiceClient::new(ch)`.
/// Connections are established lazily and re-established automatically after
/// the remote node restarts.
#[derive(Clone)]
pub struct Channel {
    from: Arc<str>,
    to: Arc<str>,
    inner: TonicChannel,
}

impl Channel {
    /// Create a channel from host `from` to host `to`.
    ///
    /// Must be called from inside the simulation (i.e. from async code).
    pub fn new(from: impl Into<String>, to: impl Into<String>) -> Self {
        let from: String = from.into();
        let to: String = to.into();
        let inner = connect_raw(&to);
        Channel {
            from: from.into(),
            to: to.into(),
            inner,
        }
    }

    /// The host this channel connects to.
    pub fn target(&self) -> &str {
        &self.to
    }
}

/// A plain tonic channel to `host` with no fault injection.
#[doc(hidden)]
pub fn connect_raw(host: &str) -> TonicChannel {
    let uri = format!("http://{host}:{PORT}");
    Endpoint::from_shared(uri)
        .expect("valid uri")
        .connect_with_connector_lazy(tower::service_fn(|uri: Uri| async move {
            let host = uri.host().unwrap_or_default().to_string();
            let port = uri.port_u16().unwrap_or(PORT);
            let stream = turmoil::net::TcpStream::connect((host.as_str(), port)).await?;
            Ok::<_, io::Error>(TokioIo::new(stream))
        }))
}

impl Service<http::Request<Body>> for Channel {
    type Response = http::Response<Body>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, BoxError>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        // Readiness is checked per call below (`oneshot`).
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let inner = self.inner.clone();
        let from = self.from.clone();
        let to = self.to.clone();
        Box::pin(async move {
            let fate = faults::decide(&from, &to);
            faults::delay().await;
            if fate == faults::Fate::DropRequest {
                return Err(dropped());
            }

            let resp = match tokio::time::timeout(RPC_TIMEOUT, inner.oneshot(req)).await {
                Ok(resp) => resp?,
                Err(_) => {
                    return Err(Box::new(tonic::Status::deadline_exceeded("rpc timed out")));
                }
            };

            faults::delay().await;
            if fate == faults::Fate::DropReply || faults::is_blocked(&from, &to) {
                return Err(dropped());
            }
            Ok(resp)
        })
    }
}

fn dropped() -> BoxError {
    Box::new(tonic::Status::unavailable("rpc dropped by network"))
}

// Server
/// Serve `router` on this node's [`PORT`] until the node is crashed.
///
/// ```ignore
/// let router = Server::builder().add_service(KvServiceServer::new(server));
/// kvsrv_lib::rpc::serve(router).await
/// ```
pub async fn serve(router: Router) -> Result<(), BoxError> {
    let listener = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        let conn = listener.accept().await.map(|(stream, _)| SimStream(stream));
        Some((conn, listener))
    });
    router.serve_with_incoming(incoming).await?;
    Ok(())
}

/// Adapts a turmoil stream so tonic can serve on it.
struct SimStream(turmoil::net::TcpStream);

impl Connected for SimStream {
    type ConnectInfo = ();
    fn connect_info(&self) -> Self::ConnectInfo {}
}

impl AsyncRead for SimStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for SimStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

// Fault injection (controlled by the test harness)
/// Network fault settings applied to every [`Channel`].
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct NetworkConfig {
    pub request_drop_rate: f64,
    pub reply_drop_rate: f64,
    pub min_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl NetworkConfig {
    pub fn reliable() -> Self {
        NetworkConfig {
            request_drop_rate: 0.0,
            reply_drop_rate: 0.0,
            min_delay_ms: 0,
            max_delay_ms: 0,
        }
    }

    pub fn unreliable() -> Self {
        NetworkConfig {
            request_drop_rate: 0.5,
            reply_drop_rate: 0.5,
            min_delay_ms: 1,
            max_delay_ms: 5,
        }
    }
}

#[doc(hidden)]
pub mod faults {
    use super::*;

    struct State {
        config: NetworkConfig,
        blocked: HashSet<(String, String)>,
    }

    thread_local! {
        // The simulation is single-threaded; each test thread has its own.
        static NET: RefCell<State> = RefCell::new(State {
            config: NetworkConfig::reliable(),
            blocked: HashSet::new(),
        });
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Fate {
        Deliver,
        DropRequest,
        DropReply,
    }

    /// Reset to a reliable, fully connected network.
    pub fn reset() {
        NET.with(|n| {
            let mut n = n.borrow_mut();
            n.config = NetworkConfig::reliable();
            n.blocked.clear();
        });
    }

    pub fn set_config(config: NetworkConfig) {
        NET.with(|n| n.borrow_mut().config = config);
    }

    /// Drop all RPCs sent by `from` to `to`.
    pub fn block(from: &str, to: &str) {
        NET.with(|n| n.borrow_mut().blocked.insert((from.into(), to.into())));
    }

    pub fn unblock(from: &str, to: &str) {
        NET.with(|n| n.borrow_mut().blocked.remove(&(from.into(), to.into())));
    }

    pub fn unblock_all() {
        NET.with(|n| n.borrow_mut().blocked.clear());
    }

    pub fn is_blocked(from: &str, to: &str) -> bool {
        NET.with(|n| n.borrow().blocked.contains(&(from.into(), to.into())))
    }

    pub(super) fn decide(from: &str, to: &str) -> Fate {
        if is_blocked(from, to) {
            return Fate::DropRequest;
        }
        let (req, reply) = NET.with(|n| {
            let c = &n.borrow().config;
            (c.request_drop_rate, c.reply_drop_rate)
        });
        let mut rng = crate::rand::rng();
        if rng.random_bool(req.clamp(0.0, 1.0)) {
            Fate::DropRequest
        } else if rng.random_bool(reply.clamp(0.0, 1.0)) {
            Fate::DropReply
        } else {
            Fate::Deliver
        }
    }

    pub(super) async fn delay() {
        let (lo, hi) = NET.with(|n| {
            let c = &n.borrow().config;
            (c.min_delay_ms, c.max_delay_ms)
        });
        let ms = if lo >= hi {
            lo
        } else {
            crate::rand::rng().random_range(lo..=hi)
        };
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
    }
}
