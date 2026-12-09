use anyhow::{Context, Result, anyhow};
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

const HANDSHAKE_PREFIX: &str = "please relay ";
const MAX_HANDSHAKE_LEN: usize = 256;
/// Buffer between a WebSocket connection and the relay loop.
const WS_BRIDGE_BUFFER: usize = 64 * 1024;

/// A relayed connection. TCP sockets and WebSocket connections both end up as one of
/// these, so a browser peer and a native peer can be paired with each other.
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
type BoxedStream = Box<dyn Stream>;

type Pending = Arc<Mutex<HashMap<String, oneshot::Sender<BoxedStream>>>>;

pub async fn run(
    listen: SocketAddr,
    ws_listen: Option<SocketAddr>,
    wait_timeout: Duration,
) -> Result<()> {
    let pending: Pending = Arc::new(Mutex::new(HashMap::new()));

    let tcp = TcpListener::bind(listen).await?;
    info!(%listen, "transit listening (tcp)");

    match ws_listen {
        Some(ws_listen) => {
            let ws = TcpListener::bind(ws_listen).await?;
            info!(listen = %ws_listen, "transit listening (websocket)");
            tokio::try_join!(
                accept_loop(tcp, pending.clone(), wait_timeout, false),
                accept_loop(ws, pending, wait_timeout, true),
            )?;
        },
        None => accept_loop(tcp, pending, wait_timeout, false).await?,
    }
    Ok(())
}

async fn accept_loop(
    listener: TcpListener,
    pending: Pending,
    wait_timeout: Duration,
    websocket: bool,
) -> Result<()> {
    loop {
        let (sock, peer) = match listener.accept().await {
            Ok(p) => p,
            Err(e) => {
                warn!(error = %e, "accept failed");
                continue;
            },
        };
        let pending = pending.clone();
        tokio::spawn(async move {
            let _ = sock.set_nodelay(true);
            let stream: BoxedStream = if websocket {
                match accept_websocket(sock).await {
                    Ok(s) => s,
                    Err(e) => {
                        debug!(error = %e, %peer, "websocket upgrade failed");
                        return;
                    },
                }
            } else {
                Box::new(sock)
            };
            if let Err(e) = handle(stream, peer, pending, wait_timeout).await {
                debug!(error = %e, %peer, "connection ended");
            }
        });
    }
}

/// Upgrade a TCP connection to a WebSocket and expose it as a plain byte stream.
///
/// Every binary message is a chunk of the stream; message boundaries carry no meaning.
async fn accept_websocket(sock: TcpStream) -> Result<BoxedStream> {
    let ws = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::accept_async(sock),
    )
    .await
    .map_err(|_| anyhow!("websocket upgrade timed out"))??;
    let (ours, theirs) = tokio::io::duplex(WS_BRIDGE_BUFFER);

    tokio::spawn(async move {
        let (mut sink, mut source) = ws.split();
        let (mut rd, mut wr) = tokio::io::split(theirs);

        let inbound = async {
            while let Some(Ok(msg)) = source.next().await {
                let bytes = match msg {
                    Message::Binary(b) => b,
                    Message::Text(t) => t.into_bytes(),
                    Message::Close(_) => break,
                    _ => continue,
                };
                if wr.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        };
        let outbound = async {
            let mut buf = vec![0u8; 16 * 1024];
            loop {
                match rd.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if sink.send(Message::Binary(buf[..n].to_vec())).await.is_err() {
                            break;
                        }
                    },
                }
            }
        };
        // A WebSocket cannot be half closed: once either direction ends, the connection is over.
        tokio::select! {
            _ = inbound => {},
            _ = outbound => {},
        }
        let _ = sink.close().await;
    });

    Ok(Box::new(ours))
}

async fn handle(
    sock: BoxedStream,
    peer: SocketAddr,
    pending: Pending,
    wait_timeout: Duration,
) -> Result<()> {
    let mut reader = BufReader::with_capacity(512, sock);
    let token = read_handshake(&mut reader).await.context("handshake")?;
    let sock = reader.into_inner();
    debug!(%peer, %token, "handshake received");

    // Try to claim a waiting peer or register ourselves.
    let waiting_peer_tx = {
        let mut map = pending.lock().unwrap();
        map.remove(&token)
    };

    match waiting_peer_tx {
        Some(peer_sender) => {
            // Hand our socket to the waiter; they'll write ok\n to both and start the relay.
            if peer_sender.send(sock).is_err() {
                debug!(%token, "waiting peer vanished before pairing");
            }
            Ok(())
        },
        None => {
            let (tx, rx) = oneshot::channel::<BoxedStream>();
            {
                let mut map = pending.lock().unwrap();
                // If a duplicate token is already waiting, replace it (older waiter gets cancelled).
                map.insert(token.clone(), tx);
            }

            let peer_sock = match tokio::time::timeout(wait_timeout, rx).await {
                Ok(Ok(s)) => s,
                _ => {
                    pending.lock().unwrap().remove(&token);
                    return Err(anyhow!("timed out waiting for peer"));
                },
            };

            pair_and_relay(sock, peer_sock).await
        },
    }
}

async fn read_handshake(reader: &mut BufReader<BoxedStream>) -> Result<String> {
    let mut line = String::new();
    // Cap the read so a peer that never sends a newline cannot make us buffer forever.
    let read_n = reader
        .take(MAX_HANDSHAKE_LEN as u64 + 1)
        .read_line(&mut line)
        .await
        .context("read line")?;
    if read_n == 0 {
        return Err(anyhow!("EOF before handshake"));
    }
    if line.len() > MAX_HANDSHAKE_LEN {
        return Err(anyhow!("handshake line too long"));
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let rest = trimmed
        .strip_prefix(HANDSHAKE_PREFIX)
        .ok_or_else(|| anyhow!("expected handshake prefix"))?;
    // Form: "<hex-token>" or "<hex-token> for side <side-id>"
    let token = match rest.split_once(" for side ") {
        Some((tok, _side)) => tok,
        None => rest,
    };
    if token.is_empty() {
        return Err(anyhow!("empty token"));
    }
    Ok(token.to_string())
}

async fn pair_and_relay(mut a: BoxedStream, mut b: BoxedStream) -> Result<()> {
    let _ = a.write_all(b"ok\n").await;
    let _ = b.write_all(b"ok\n").await;
    let (a_to_b, b_to_a) = tokio::io::copy_bidirectional(&mut a, &mut b)
        .await
        .unwrap_or((0, 0));
    debug!(a_to_b, b_to_a, "relay finished");
    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    async fn start_server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        tokio::spawn(async move {
            loop {
                let (sock, peer) = listener.accept().await.unwrap();
                let pending = pending.clone();
                tokio::spawn(async move {
                    let _ = handle(Box::new(sock), peer, pending, Duration::from_secs(5)).await;
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn pairs_two_clients_and_relays_bytes() {
        let addr = start_server().await;
        let token = "deadbeef";

        let mut a = TcpStream::connect(addr).await.unwrap();
        a.write_all(format!("please relay {token} for side aaa\n").as_bytes())
            .await
            .unwrap();

        let mut b = TcpStream::connect(addr).await.unwrap();
        b.write_all(format!("please relay {token} for side bbb\n").as_bytes())
            .await
            .unwrap();

        // Both should get "ok\n"
        let mut buf = [0u8; 3];
        a.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ok\n");
        b.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ok\n");

        // a writes -> b reads
        a.write_all(b"hello").await.unwrap();
        let mut got = [0u8; 5];
        b.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"hello");

        // b writes -> a reads
        b.write_all(b"world!").await.unwrap();
        let mut got = [0u8; 6];
        a.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"world!");
    }

    #[tokio::test]
    async fn rejects_garbage_handshake() {
        let addr = start_server().await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"hello there\n").await.unwrap();
        // Server should drop the connection. Reading should give EOF.
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), s.read(&mut buf))
            .await
            .expect("server should close")
            .unwrap_or(0);
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn handshake_without_side_id_works() {
        let addr = start_server().await;
        let token = "cafebabe";

        let mut a = TcpStream::connect(addr).await.unwrap();
        a.write_all(format!("please relay {token}\n").as_bytes())
            .await
            .unwrap();
        let mut b = TcpStream::connect(addr).await.unwrap();
        b.write_all(format!("please relay {token}\n").as_bytes())
            .await
            .unwrap();

        let mut buf = [0u8; 3];
        a.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ok\n");
        b.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ok\n");
    }

    async fn start_server_with_timeout(timeout: Duration) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        tokio::spawn(async move {
            loop {
                let (sock, peer) = listener.accept().await.unwrap();
                let pending = pending.clone();
                tokio::spawn(async move {
                    let _ = handle(Box::new(sock), peer, pending, timeout).await;
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn waiter_times_out_when_peer_never_arrives() {
        let addr = start_server_with_timeout(Duration::from_millis(150)).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"please relay loner for side a\n")
            .await
            .unwrap();
        // Server holds, then drops. EOF.
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), s.read(&mut buf))
            .await
            .expect("server should drop after timeout")
            .unwrap_or(0);
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn multiple_independent_pairs_dont_cross_streams() {
        let addr = start_server().await;

        let mut a1 = TcpStream::connect(addr).await.unwrap();
        a1.write_all(b"please relay token-aaa for side x\n")
            .await
            .unwrap();
        let mut b1 = TcpStream::connect(addr).await.unwrap();
        b1.write_all(b"please relay token-aaa for side y\n")
            .await
            .unwrap();

        let mut a2 = TcpStream::connect(addr).await.unwrap();
        a2.write_all(b"please relay token-bbb for side x\n")
            .await
            .unwrap();
        let mut b2 = TcpStream::connect(addr).await.unwrap();
        b2.write_all(b"please relay token-bbb for side y\n")
            .await
            .unwrap();

        // Drain ok\n on all four
        for s in [&mut a1, &mut b1, &mut a2, &mut b2] {
            let mut buf = [0u8; 3];
            s.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"ok\n");
        }

        // Pair 1 chats
        a1.write_all(b"hello-from-a1").await.unwrap();
        let mut got = [0u8; 13];
        b1.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"hello-from-a1");

        // Pair 2 chats independently
        b2.write_all(b"hello-from-b2").await.unwrap();
        let mut got = [0u8; 13];
        a2.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"hello-from-b2");
    }

    #[tokio::test]
    async fn peer_close_propagates_through_relay() {
        let addr = start_server().await;
        let mut a = TcpStream::connect(addr).await.unwrap();
        a.write_all(b"please relay token-c for side a\n")
            .await
            .unwrap();
        let mut b = TcpStream::connect(addr).await.unwrap();
        b.write_all(b"please relay token-c for side b\n")
            .await
            .unwrap();

        // Drain ok
        let mut buf = [0u8; 3];
        a.read_exact(&mut buf).await.unwrap();
        b.read_exact(&mut buf).await.unwrap();

        // a closes; b should see EOF.
        drop(a);
        let mut byte = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), b.read(&mut byte))
            .await
            .expect("relay should propagate EOF")
            .unwrap_or(0);
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn large_bidirectional_transfer_preserves_bytes() {
        let addr = start_server().await;
        let mut a = TcpStream::connect(addr).await.unwrap();
        a.write_all(b"please relay big for side a\n").await.unwrap();
        let mut b = TcpStream::connect(addr).await.unwrap();
        b.write_all(b"please relay big for side b\n").await.unwrap();

        let mut buf = [0u8; 3];
        a.read_exact(&mut buf).await.unwrap();
        b.read_exact(&mut buf).await.unwrap();

        let payload: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();

        let payload_a = payload.clone();
        let send_a = tokio::spawn(async move {
            a.write_all(&payload_a).await.unwrap();
            a
        });

        let mut got = vec![0u8; payload.len()];
        b.read_exact(&mut got).await.unwrap();
        assert_eq!(got, payload);

        let _ = send_a.await.unwrap();
    }

    /// Start a relay with both a TCP and a WebSocket listener sharing one pairing table.
    async fn start_dual_server() -> (SocketAddr, SocketAddr) {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (tcp_addr, ws_addr) = (tcp.local_addr().unwrap(), ws.local_addr().unwrap());
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        tokio::spawn(accept_loop(
            tcp,
            pending.clone(),
            Duration::from_secs(5),
            false,
        ));
        tokio::spawn(accept_loop(ws, pending, Duration::from_secs(5), true));
        (tcp_addr, ws_addr)
    }

    async fn ws_read(
        ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
        len: usize,
    ) -> Vec<u8> {
        let mut got = Vec::new();
        while got.len() < len {
            match ws.next().await.unwrap().unwrap() {
                Message::Binary(b) => got.extend_from_slice(&b),
                other => panic!("unexpected message {other:?}"),
            }
        }
        got
    }

    #[tokio::test]
    async fn websocket_peer_pairs_with_tcp_peer() {
        let (tcp_addr, ws_addr) = start_dual_server().await;

        let (mut browser, _) = tokio_tungstenite::connect_async(format!("ws://{ws_addr}"))
            .await
            .unwrap();
        browser
            .send(Message::Binary(
                b"please relay mixed for side web\n".to_vec(),
            ))
            .await
            .unwrap();

        let mut native = TcpStream::connect(tcp_addr).await.unwrap();
        native
            .write_all(b"please relay mixed for side cli\n")
            .await
            .unwrap();

        assert_eq!(ws_read(&mut browser, 3).await, b"ok\n");
        let mut buf = [0u8; 3];
        native.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ok\n");

        // browser -> native
        let payload: Vec<u8> = (0..200 * 1024).map(|i| (i % 251) as u8).collect();
        browser
            .send(Message::Binary(payload.clone()))
            .await
            .unwrap();
        let mut got = vec![0u8; payload.len()];
        native.read_exact(&mut got).await.unwrap();
        assert_eq!(got, payload);

        // native -> browser
        native.write_all(&payload).await.unwrap();
        assert_eq!(ws_read(&mut browser, payload.len()).await, payload);
    }

    #[tokio::test]
    async fn two_websocket_peers_pair() {
        let (_tcp_addr, ws_addr) = start_dual_server().await;
        let url = format!("ws://{ws_addr}");
        let (mut a, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        let (mut b, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        a.send(Message::Binary(
            b"please relay webweb for side a\n".to_vec(),
        ))
        .await
        .unwrap();
        b.send(Message::Binary(
            b"please relay webweb for side b\n".to_vec(),
        ))
        .await
        .unwrap();
        assert_eq!(ws_read(&mut a, 3).await, b"ok\n");
        assert_eq!(ws_read(&mut b, 3).await, b"ok\n");

        a.send(Message::Binary(b"hello".to_vec())).await.unwrap();
        assert_eq!(ws_read(&mut b, 5).await, b"hello");
    }

    #[tokio::test]
    async fn websocket_close_reaches_tcp_peer() {
        let (tcp_addr, ws_addr) = start_dual_server().await;
        let (mut browser, _) = tokio_tungstenite::connect_async(format!("ws://{ws_addr}"))
            .await
            .unwrap();
        browser
            .send(Message::Binary(
                b"please relay closing for side web\n".to_vec(),
            ))
            .await
            .unwrap();
        let mut native = TcpStream::connect(tcp_addr).await.unwrap();
        native
            .write_all(b"please relay closing for side cli\n")
            .await
            .unwrap();
        let mut buf = [0u8; 3];
        native.read_exact(&mut buf).await.unwrap();

        browser.close(None).await.unwrap();
        let mut byte = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(2), native.read(&mut byte))
            .await
            .expect("relay should propagate the close")
            .unwrap_or(0);
        assert_eq!(n, 0);
    }
}
