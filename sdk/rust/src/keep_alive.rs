use futures::StreamExt;
use std::time::Duration;
use tokio::task::JoinHandle;
use tonic::Streaming;

/// Background keep-alive task that periodically sends requests over a bidi stream.
pub struct KeepAliveHandle {
    stop_tx: tokio::sync::watch::Sender<bool>,
    handle: Option<JoinHandle<()>>,
}

impl KeepAliveHandle {
    /// Stop the keep-alive task and wait for it to finish.
    pub async fn stop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(h) = self.handle.take()
            && let Err(e) = h.await
        {
            eprintln!("keep-alive task panicked: {e}");
        }
    }
}

impl Drop for KeepAliveHandle {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

/// Spawn a background keep-alive loop that sends `make_req()` every `interval`
/// and drains `inbound` for acks / errors.
pub(crate) fn spawn<Req: Send + 'static, Resp: Send + 'static>(
    tx: tokio::sync::mpsc::Sender<Req>,
    mut inbound: Streaming<Resp>,
    interval: Duration,
    make_req: impl Fn() -> Req + Send + 'static,
    on_error: Option<Box<dyn Fn(crate::Error) + Send + 'static>>,
) -> KeepAliveHandle {
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);

    let handle: JoinHandle<()> = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = stop_rx.changed() => break,
                _ = ticker.tick() => {
                    if tx.send(make_req()).await.is_err() {
                        if let Some(ref cb) = on_error {
                            cb(crate::Error::Grpc(tonic::Status::internal("keep-alive stream closed")));
                        }
                        break;
                    }
                }
                resp = inbound.next() => {
                    match resp {
                        Some(Ok(_)) => {}
                        Some(Err(e)) => {
                            if let Some(ref cb) = on_error {
                                cb(crate::Error::Grpc(e));
                            }
                            break;
                        }
                        None => break,
                    }
                }
            }
        }
    });

    KeepAliveHandle {
        stop_tx,
        handle: Some(handle),
    }
}
