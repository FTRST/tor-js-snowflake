//! Snowflake client transport: WebRTC -> Turbo -> KCP -> SMUX byte pipe.
//!
//! Ported from webtor-rs (MIT). Unlike webtor-rs's `SnowflakeStream`, this
//! module stops at the SMUX byte stream: the caller (Arti in tor-js) performs
//! the Tor link TLS handshake and protocol itself over the returned pipe.

use crate::error::{Result, TorError};
use crate::kcp_stream::{KcpConfig, KcpStream};
use crate::smux::SmuxStream;
use crate::snowflake_broker::{BROKER_URL, DEFAULT_BRIDGE_FINGERPRINT};
use crate::turbo::TurboStream;
use crate::webrtc_stream::WebRtcStream;
use futures::{AsyncRead, AsyncWrite};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tracing::{info, warn};

/// Snowflake client configuration.
#[derive(Debug, Clone)]
pub struct SnowflakeConfig {
    /// Broker URL for WebRTC signaling
    pub broker_url: String,
    /// Bridge fingerprint sent to the broker (which bridge to target)
    pub fingerprint: String,
    /// Connection timeout
    pub connection_timeout: Duration,
    /// KCP conversation ID (0 for Snowflake)
    pub kcp_conv: Option<u32>,
    /// SMUX stream ID (default: 3)
    pub smux_stream_id: Option<u32>,
}

impl SnowflakeConfig {
    pub fn new() -> Self {
        Self {
            broker_url: BROKER_URL.to_string(),
            fingerprint: DEFAULT_BRIDGE_FINGERPRINT.to_string(),
            connection_timeout: Duration::from_secs(60),
            kcp_conv: None,
            smux_stream_id: None,
        }
    }

    pub fn with_broker(mut self, broker_url: String) -> Self {
        self.broker_url = broker_url;
        self
    }

    pub fn with_fingerprint(mut self, fingerprint: String) -> Self {
        self.fingerprint = fingerprint;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.connection_timeout = timeout;
        self
    }

    pub fn with_stream_id(mut self, stream_id: u32) -> Self {
        self.smux_stream_id = Some(stream_id);
        self
    }
}

impl Default for SnowflakeConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// The Snowflake byte pipe to the Snowflake bridge: SMUX over KCP over Turbo
/// over a WebRTC DataChannel.
pub type SnowflakeStream = SmuxStream<KcpStream<TurboStream<WebRtcStream>>>;

/// Connect through a volunteer Snowflake proxy and return a byte pipe to the
/// Snowflake bridge.
///
/// The returned stream carries raw bytes: the Tor client speaks TLS and the
/// Tor protocol over it, authenticating the bridge with the Tor CERTS cells.
pub async fn connect(config: SnowflakeConfig) -> Result<SnowflakeStream> {
    const MAX_WEBRTC_RETRIES: u32 = 3;

    info!("Connecting to Snowflake via WebRTC");
    info!("Broker: {}", config.broker_url);
    info!("Fingerprint: {}", config.fingerprint);

    // 1. Establish WebRTC connection via broker (with retry for unreliable proxies)
    let mut webrtc = None;
    let mut last_error = None;

    for attempt in 1..=MAX_WEBRTC_RETRIES {
        info!(
            "Connecting to volunteer proxy via WebRTC (attempt {}/{})...",
            attempt, MAX_WEBRTC_RETRIES
        );

        match WebRtcStream::connect(&config.broker_url, &config.fingerprint).await {
            Ok(stream) => {
                info!("WebRTC DataChannel established on attempt {}", attempt);
                webrtc = Some(stream);
                break;
            }
            Err(e) => {
                let err_str = e.to_string();
                warn!("WebRTC connection attempt {} failed: {}", attempt, err_str);
                last_error = Some(e);

                // Only retry on timeout errors (proxy didn't respond)
                if !err_str.contains("timeout") {
                    return Err(last_error.unwrap());
                }

                if attempt < MAX_WEBRTC_RETRIES {
                    info!("Retrying with a different volunteer proxy...");
                }
            }
        }
    }

    let webrtc = webrtc.ok_or_else(|| {
        last_error.unwrap_or_else(|| {
            TorError::Network("WebRTC connection failed after all retries".to_string())
        })
    })?;
    info!("WebRTC DataChannel established");

    // 2. Wrap with Turbo framing
    info!("Initializing Turbo layer...");
    let mut turbo = TurboStream::new(webrtc);
    turbo.initialize().await?;
    info!("Turbo layer initialized");

    // 3. Wrap with KCP for reliability
    info!("Initializing KCP layer...");
    let kcp_config = KcpConfig {
        conv: config.kcp_conv.unwrap_or(0),
        ..Default::default()
    };
    let kcp = KcpStream::new(turbo, kcp_config);
    info!("KCP layer initialized");

    // 4. Wrap with SMUX for multiplexing
    info!("Initializing SMUX layer...");
    let stream_id = config.smux_stream_id.unwrap_or(3);
    let mut smux = SmuxStream::with_stream_id(kcp, stream_id);
    smux.initialize().await?;
    info!("SMUX layer initialized — Snowflake pipe ready (WebRTC -> Turbo -> KCP -> SMUX)");

    Ok(smux)
}

// Re-export the AsyncRead/AsyncWrite impls: they are implemented on the
// concrete generic types in their own modules, so no wrapper is required.

/// Convenience: type-erased boxed pipe for callers that do not care about the
/// concrete stack.
pub type BoxedSnowflakeStream = Pin<Box<dyn AsyncReadWrite>>;

/// Helper trait alias for a bidirectional byte stream.
pub trait AsyncReadWrite: AsyncRead + AsyncWrite {}
impl<T: AsyncRead + AsyncWrite> AsyncReadWrite for T {}

/// Poll helpers kept minimal: the stream is used through `futures::AsyncReadExt`
/// / `AsyncWriteExt` by the wasm bindings.
pub fn _assert_traits<S: AsyncRead + AsyncWrite + Unpin>() {}

// Keep `Poll`/`Context`/`io` imports used in case a wrapper is added later.
#[allow(dead_code)]
fn _unused(_: Poll<io::Result<usize>>, _: &mut Context<'_>) {}
