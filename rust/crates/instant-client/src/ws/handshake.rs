//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  OPENING A WEBSOCKET                                                        │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  TCP, TLS for `wss`, the HTTP request that asks for a WebSocket, and the    │
//! │  server's answer: what it must say (RFC 6455, 4.1) and whether it agreed    │
//! │  to compress messages (RFC 7692).                                           │
//! │                                                                             │
//! │    uri ──▶ TCP ──▶ TLS (wss) ──▶ GET … Upgrade: websocket                   │
//! │                                  Sec-WebSocket-Extensions: permessage-deflate│
//! │         ◀── 101 Switching Protocols [Sec-WebSocket-Extensions: …]           │
//! │    ──▶ a Reader and a Writer, compressing or not as the answer says         │
//! │                                                                             │
//! │  The request is made, and the answer parsed, by the WebSocket library's     │
//! │  own functions. The answer is read through the reader's buffer, so a        │
//! │  frame the server sends right behind its answer is the reader's first.      │
//! │                                                                             │
//! │  TLS is rustls with the bundled web roots, as it was through the library.   │
//! │                                                                             │
//! │  TESTED BY: tests/socket_deflate.rs (offer, agreement, a decline), every    │
//! │  test that connects to the fake server, `deflate::tests` (the answer's      │
//! │  parameters).                                                               │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/src/ws/handshake.rs                                │
//! └─────────────────────────────────────────────────────────────────────────────┘

use std::sync::{Arc, OnceLock};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tungstenite::client::{uri_mode, IntoClientRequest};
use tungstenite::error::{Error as WsError, ProtocolError, UrlError};
use tungstenite::handshake::client::{generate_request, Response};
use tungstenite::handshake::derive_accept_key;
use tungstenite::handshake::machine::TryParse;
use tungstenite::http::{HeaderValue, StatusCode};
use tungstenite::stream::Mode;

use super::deflate::{self, Deflater, Inflater};
use super::{Pongs, ReadError, Reader, Writer};
use crate::connection::SocketMeter;
use crate::error::Result;

/// A connection's bytes, plain or under TLS.
pub(crate) trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// The two halves of the client's own socket.
pub(crate) type SocketReader = Reader<ReadHalf<Box<dyn Io>>>;
pub(crate) type SocketWriter = Writer<WriteHalf<Box<dyn Io>>>;

/// An open WebSocket, as its two halves.
pub(crate) struct Opened {
    pub(crate) reader: SocketReader,
    pub(crate) writer: SocketWriter,
    /// Where the reader leaves a Ping's payload for the writer to answer.
    pub(crate) pongs: Pongs,
}

fn refused(what: impl Into<String>) -> WsError {
    WsError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, what.into()))
}

/// Open a WebSocket to `uri` (`ws://` or `wss://`). `limit` is the largest
/// message taken from the server; with `compression`, the server is asked
/// to compress each message.
pub(crate) async fn open(uri: &str, limit: usize, compression: bool, meter: Arc<SocketMeter>) -> Result<Opened> {
    let mut request = uri.into_client_request()?;
    if compression {
        request.headers_mut().insert("Sec-WebSocket-Extensions", HeaderValue::from_static(deflate::OFFER));
    }
    let mode = uri_mode(request.uri())?;
    let host = request.uri().host().ok_or(WsError::Url(UrlError::NoHostName))?;
    // An IPv6 address is written in brackets, which are not part of it.
    let host = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(host).to_owned();
    let port = request.uri().port_u16().unwrap_or(match mode {
        Mode::Plain => 80,
        Mode::Tls => 443,
    });
    let (asked, key) = generate_request(request)?;

    let tcp = TcpStream::connect((host.as_str(), port)).await.map_err(WsError::Io)?;
    let stream: Box<dyn Io> = match mode {
        Mode::Plain => Box::new(tcp),
        Mode::Tls => Box::new(tls(&host, tcp).await?),
    };
    let (read, mut write) = tokio::io::split(stream);
    write.write_all(&asked).await.map_err(WsError::Io)?;
    write.flush().await.map_err(WsError::Io)?;

    let mut reader = Reader::new(read, limit, meter.clone());
    let response = reader.response().await?;
    let agreed = answered(&response, &key, compression)?;

    let pongs = Pongs::default();
    let mut writer = Writer::new(write, pongs.clone(), meter.clone());
    if let Some(agreed) = agreed {
        reader.inflater = Some(Inflater::new());
        writer.deflater = Deflater::new(agreed);
    }
    meter.compressed.store(agreed.is_some(), std::sync::atomic::Ordering::Relaxed);
    Ok(Opened { reader, writer, pongs })
}

/// The client's side of a TLS connection to `host`.
async fn tls(host: &str, tcp: TcpStream) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
    // The roots are read once for the process, not once a connection.
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    let config = CONFIG.get_or_init(|| {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        // The provider is named: with one asked for by name, a build that
        // links two (another crate turned on a second) still starts.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("ring carries the default protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Arc::new(config)
    });
    let name = rustls::pki_types::ServerName::try_from(host.to_owned())
        .map_err(|_| refused(format!("{host} is not a name a certificate can be checked against")))?;
    Ok(tokio_rustls::TlsConnector::from(config.clone()).connect(name, tcp).await.map_err(WsError::Io)?)
}

/// Check the server's answer to the request made with `key` (RFC 6455,
/// 4.1), and read what it agreed to compress.
fn answered(response: &Response, key: &str, offered: bool) -> Result<Option<deflate::Agreed>> {
    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        let mut refusal = Response::new(None);
        *refusal.status_mut() = response.status();
        *refusal.headers_mut() = response.headers().clone();
        return Err(WsError::Http(Box::new(refusal)).into());
    }
    let headers = response.headers();
    let names = |header: &str, token: &str| {
        headers
            .get_all(header)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|part| part.trim().eq_ignore_ascii_case(token))
    };
    if !names("Upgrade", "websocket") {
        return Err(WsError::Protocol(ProtocolError::MissingUpgradeWebSocketHeader).into());
    }
    if !names("Connection", "Upgrade") {
        return Err(WsError::Protocol(ProtocolError::MissingConnectionUpgradeHeader).into());
    }
    if headers.get("Sec-WebSocket-Accept").map(|accept| accept.as_bytes())
        != Some(derive_accept_key(key.as_bytes()).as_bytes())
    {
        return Err(WsError::Protocol(ProtocolError::SecWebSocketAcceptKeyMismatch).into());
    }
    let extensions = headers.get_all("Sec-WebSocket-Extensions").iter().filter_map(|value| value.to_str().ok());
    Ok(deflate::agreed(offered, extensions).map_err(refused)?)
}

impl<R: AsyncRead + Unpin> Reader<R> {
    /// The server's answer to the opening request, read through this
    /// reader's buffer: what follows the answer stays in it, as frames.
    async fn response(&mut self) -> Result<Response> {
        loop {
            if let Some((size, response)) = Response::try_parse(&self.buf[self.start..self.end])? {
                self.start += size;
                return Ok(response);
            }
            if self.end - self.start == self.buf.len() {
                return Err(refused("the server's answer to the opening request is larger than 64 KiB").into());
            }
            match self.fill().await {
                Ok(()) => {}
                Err(ReadError::Io(e)) => return Err(WsError::Io(e).into()),
                Err(_) => return Err(WsError::Protocol(ProtocolError::HandshakeIncomplete).into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ws::{Event, Text};

    /// The opening against a server a harness names, over TLS when the
    /// address says so, and one message each way: what the server answers
    /// the offer with, and that a compressed message crosses the real stack.
    ///
    /// It runs only when asked for (`--ignored`) with the address in
    /// `INSTANT_SOCKET_PROBE_URL`: no test opens a socket to a server by
    /// default. It sends an `init` for an app that does not exist, so the
    /// server answers with a refusal and nothing of anyone's is read.
    #[tokio::test]
    #[ignore = "opens a socket to the server INSTANT_SOCKET_PROBE_URL names"]
    async fn a_named_server_is_opened_and_one_message_crosses_each_way() {
        let url = std::env::var("INSTANT_SOCKET_PROBE_URL").expect("INSTANT_SOCKET_PROBE_URL names the server");
        for compression in [true, false] {
            let meter = Arc::new(SocketMeter::default());
            let Opened { mut reader, mut writer, .. } =
                open(&url, 1 << 20, compression, meter.clone()).await.expect("the server opens the socket");
            let agreed = meter.totals().compressed;
            assert!(compression || !agreed, "a server compressed for a client that did not ask");

            let init = r#"{"op":"init","app-id":"00000000-0000-4000-8000-00000000dead","client-event-id":"probe","versions":{}}"#;
            writer.text(init).await.expect("a message is written");
            let answer = tokio::time::timeout(std::time::Duration::from_secs(15), async {
                loop {
                    match reader.next().await.expect("the server answers") {
                        Event::Text(Text::Lent(text)) => break text.to_owned(),
                        Event::Text(Text::Owned(text)) => break text.as_str().to_owned(),
                        Event::Close => panic!("the server closed before it answered"),
                        _ => {}
                    }
                }
            })
            .await
            .expect("an answer within 15 seconds");
            assert!(answer.starts_with('{'), "the answer is JSON: {answer}");
            let carried = meter.totals();
            println!(
                "MEASURED offered={compression} agreed={agreed} out: {} bytes of text in {} on the wire; in: {} bytes of text in {} on the wire; answer: {:.120}",
                carried.text_bytes_out, carried.wire_bytes_out, carried.text_bytes_in, carried.wire_bytes_in, answer
            );
            let _ = writer.close().await;
        }
    }
}
