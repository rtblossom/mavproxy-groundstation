use tokio::signal::unix::{signal, SignalKind};
use tokio_util::sync::CancellationToken;

pub fn signal_listener(token: CancellationToken) {
    tokio::spawn(async move {
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "failed to register SIGTERM handler");
                return;
            }
        };
        let mut sigint = match signal(SignalKind::interrupt()) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "failed to register SIGINT handler");
                return;
            }
        };
        tokio::select! {
            _ = sigterm.recv() => tracing::info!("received SIGTERM — initiating graceful shutdown"),
            _ = sigint.recv() => tracing::info!("received SIGINT — initiating graceful shutdown"),
        }
        token.cancel();
    });
}
