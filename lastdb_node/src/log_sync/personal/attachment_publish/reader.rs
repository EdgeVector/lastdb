//! Read the file rows of a pinned cut one at a time.

use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use zeroize::Zeroizing;

use super::{Ctx, Position};

pub(super) struct Reader {
    pub(super) rx: tokio::sync::mpsc::Receiver<(String, Vec<u8>, Option<Position>)>,
    task: tokio::task::JoinHandle<Result<DatabaseSnapshot, String>>,
}

impl Reader {
    pub(super) fn start(ctx: &Ctx<'_>, cut: DatabaseSnapshot, named: bool) -> Self {
        let key = Zeroizing::new(*ctx.sealer.content_key());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let task = tokio::task::spawn_blocking(move || {
            let forward = |path: &str, sealed: &[u8], position| {
                tx.blocking_send((path.to_owned(), sealed.to_vec(), position))
                    .map_err(|_| "snapshot upload stopped".to_owned())
            };
            if named {
                cut.visit_versioned_file_rows(&key, |path, sealed, stamp| {
                    let position = stamp.map(|s| Position {
                        signer: s.signer,
                        stream: s.stream,
                        seq: s.seq,
                    });
                    forward(path, sealed, position)
                })?;
            } else {
                cut.visit_file_rows(&key, |path, sealed| forward(path, sealed, None))?;
            }
            Ok(cut)
        });
        Self { rx, task }
    }

    pub(super) async fn finish(self) -> Result<DatabaseSnapshot, String> {
        self.task
            .await
            .map_err(|_| "snapshot file inventory stopped")?
    }
}
