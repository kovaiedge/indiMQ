//! Append payloads to a file, one per line, with batched writes.

use std::{
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
};

use serde::Deserialize;
use tokio::{fs::OpenOptions, io::AsyncWriteExt, sync::mpsc};
use tracing::error;

use crate::{ConnectorStats, Outgoing};

/// Settings for `type = "file"`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, PartialEq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct FileConfig {
    /// File to append to (created if missing).
    pub path: PathBuf,
}

pub(crate) async fn run(name: String, cfg: FileConfig, mut rx: mpsc::Receiver<Outgoing>, stats: Arc<ConnectorStats>) {
    let mut f = match OpenOptions::new().create(true).append(true).open(&cfg.path).await {
        Ok(f) => f,
        Err(e) => {
            error!(connector = %name, path = %cfg.path.display(), "cannot open file: {e}");
            return;
        }
    };
    let mut buf = Vec::with_capacity(64 * 1024);
    while let Some(m) = rx.recv().await {
        let mut n = 1;
        buf.extend_from_slice(&m.payload);
        buf.push(b'\n');
        // Batch whatever else is already queued into one write.
        while buf.len() < 1 << 20 {
            match rx.try_recv() {
                Ok(m) => {
                    buf.extend_from_slice(&m.payload);
                    buf.push(b'\n');
                    n += 1;
                }
                Err(_) => break,
            }
        }
        match f.write_all(&buf).await.and(f.flush().await) {
            Ok(()) => stats.sent.fetch_add(n, Ordering::Relaxed),
            Err(e) => {
                error!(connector = %name, "write failed: {e}");
                stats.failed.fetch_add(n, Ordering::Relaxed)
            }
        };
        buf.clear();
    }
}
