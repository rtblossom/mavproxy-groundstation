use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::metrics::Metrics;

pub struct Datagram {
    pub bytes: Vec<u8>,
    pub addr: SocketAddr,
    pub ts_ingest: time::OffsetDateTime,
}

const MAX_DATAGRAM: usize = 2 * 1024; // MAVLink v2 max ~280 bytes; 2 KiB is plenty

pub async fn run(
    socket: UdpSocket,
    tx: mpsc::Sender<Datagram>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) {
    let mut buf = vec![0u8; MAX_DATAGRAM];
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("udp_rx: shutdown signaled");
                return;
            }
            res = socket.recv_from(&mut buf) => {
                match res {
                    Ok((n, addr)) => {
                        metrics.packets_received.fetch_add(1, Ordering::Relaxed);
                        let dg = Datagram {
                            bytes: buf[..n].to_vec(),
                            addr,
                            ts_ingest: time::OffsetDateTime::now_utc(),
                        };
                        match tx.try_send(dg) {
                            Ok(()) => {
                                let depth = (tx.max_capacity() - tx.capacity()) as u64;
                                metrics.channel_depth_udp.store(depth, Ordering::Relaxed);
                            }
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                metrics.dropped_rows_udp.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(addr = %addr, "decoder channel full — dropped datagram");
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                tracing::error!("decoder channel closed — exiting udp_rx");
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "udp recv_from error");
                    }
                }
            }
        }
    }
}
