//! Phase 1 signed-history DEV scenarios (proofs).

mod blob;
mod converge;
mod fixture;
mod forge;
mod grant_end;
mod nongrantee;
mod restore;
mod shared_trim;

use std::path::Path;

use crate::relay::RelayHandle;
use crate::report::{ScenarioResult, ScenarioRun};

/// Run every scenario against the grant-gating reference relay.
pub async fn run_all(relay: &RelayHandle, blob_bytes: u64, work: &Path) -> Vec<ScenarioResult> {
    let mut out = Vec::with_capacity(7);
    out.push(run_named("forge_reject", forge::run(relay)).await);
    out.push(run_named("grant_end", grant_end::run(relay)).await);
    out.push(
        run_named(
            "converge",
            converge::run(relay, &work.join("converge-stores")),
        )
        .await,
    );
    out.push(
        run_named(
            "restore_replay",
            restore::run(relay, &work.join("restore-store")),
        )
        .await,
    );
    out.push(run_named("nongrantee_reject", nongrantee::run(relay)).await);
    out.push(run_named("blob_perf", blob::run(relay, blob_bytes)).await);
    out.push(
        run_named(
            "shared_trim",
            shared_trim::run(relay, &work.join("shared-trim-relay")),
        )
        .await,
    );
    out
}

async fn run_named(
    name: &'static str,
    fut: impl std::future::Future<Output = Result<String, String>>,
) -> ScenarioResult {
    let run = ScenarioRun::start(name);
    run.finish(fut.await)
}
