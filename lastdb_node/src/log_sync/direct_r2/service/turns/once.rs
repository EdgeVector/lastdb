//! One sync that an app asked for.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use futures::StreamExt;

use super::{
    finish, start_due, start_upload, DevSupervisor, Running, Uploads, CONFLICT, DISCONNECTED,
};
use crate::host::Host;
use crate::log_sync::publish_state;
use crate::log_sync::sync_report::Ended as Report;

/// Give every database one turn, and one that finds more further turns until `until`. A turn that
/// started, and the snapshot it cut, run to their end: a turn may be replacing a store.
pub(in super::super) async fn sync(
    host: &Host,
    supervisor: &mut DevSupervisor,
    until: Instant,
) -> BTreeMap<String, Report> {
    supervisor.refresh(host);
    supervisor.reset_all();
    let mut running = Running::new();
    let mut uploads = Uploads::new();
    let mut done = BTreeSet::new();
    let mut report: BTreeMap<String, Report> = BTreeMap::new();
    start_due(host, supervisor, &mut running, &done);
    while let Some(mut ended) = running.next().await {
        start_upload(host, supervisor, &mut ended, &uploads);
        let id = ended.id.clone();
        let mut one = match &ended.result {
            Ok(step) if step.clone_conflict => Report::failed(CONFLICT),
            // The turn read what it could, but the grants of this node hold its writes back.
            Ok(step) => match publish_state::grant_refusal(&id) {
                Some(reason) => Report::held(reason, step.wait.is_zero(), step.bundles > 0),
                None => Report::clean(step.wait.is_zero(), step.bundles > 0),
            },
            Err(error) => Report::of_admission(error),
        };
        if !one.more {
            done.insert(id.clone());
        }
        if let Some(before) = report.get(&id) {
            one.moved |= before.moved;
        }
        report.insert(id, one);
        finish(host, supervisor, ended);
        if Instant::now() >= until {
            done.extend(report.keys().cloned());
        }
        start_due(host, supervisor, &mut running, &done);
    }
    while uploads.next().await.is_some() {}
    // A database gets no turn only when the cloud connection ended while the sync ran.
    for id in supervisor.ids() {
        report
            .entry(id)
            .or_insert_with(|| Report::failed(DISCONNECTED));
    }
    report
}
