//! The installed apps still work on the new build (step 7b of the switch).
//!
//! Before the drain, on the old build, the upgrade records what each installed
//! app can do now: which of its reads through an alternate key the node
//! serves, and whether its own probe passes. After the new build verifies,
//! every one of those must still hold, or the upgrade rolls back. What already
//! failed on the old build is not held against the new one.
//!
//! The reads are read-only (`via`, limit 1, keys only) and the probe is the
//! app's own `probe` step, the one `lastdb app status --check` runs. Nothing
//! writes to the owner's data.

use std::path::Path;
use std::time::{Duration, Instant};

use crate::app_registry_index::key_reads::{self, Installed, KeyRead};
use crate::app_registry_index::managed;

use super::switch::{note, poll};

/// A key the new build still builds is refused for a moment after the start.
const SETTLE: Duration = Duration::from_secs(30);

struct Before {
    app: Installed,
    /// Reads through an alternate key that the old build served.
    served: Vec<KeyRead>,
    /// The app's own probe passed on the old build.
    probe_ok: bool,
}

/// What the installed apps could do on the old build.
pub(super) struct AppsBefore {
    apps: Vec<Before>,
}

/// Record what works now. Never fails: an app that does not work on the old
/// build is noted and is not checked on the new one.
pub(super) fn before(home: &Path) -> AppsBefore {
    let started = Instant::now();
    let mut apps = Vec::new();
    let (mut keys, mut probes) = (0, 0);
    for app in key_reads::installed() {
        let served = match served_now(home, &app) {
            Ok(served) => served,
            Err(e) => {
                note(&format!(
                    "{}: its reads are not checked after the switch: {e}",
                    app.app
                ));
                Vec::new()
            }
        };
        let probe_ok = match managed::verify(&app.root, Some(home), &app.receipt) {
            Ok(()) => true,
            Err(e) => {
                note(&format!(
                    "{}: its probe fails on the old build and is not checked after the switch: {e}",
                    app.app
                ));
                false
            }
        };
        keys += served.len();
        probes += usize::from(probe_ok);
        apps.push(Before {
            app,
            served,
            probe_ok,
        });
    }
    note(&format!(
        "apps before the switch: {} installed, {keys} reads through an alternate key served, {probes} probes pass ({} ms)",
        apps.len(),
        started.elapsed().as_millis()
    ));
    AppsBefore { apps }
}

/// The declared keys the node serves now. A refused key is noted.
fn served_now(home: &Path, app: &Installed) -> Result<Vec<KeyRead>, String> {
    let keys = key_reads::declared(&app.root, &app.receipt)?;
    if keys.is_empty() {
        return Ok(keys);
    }
    let answers = key_reads::read_each(home, &app.app, &keys)?;
    let mut served = Vec::new();
    for (key, answer) in keys.into_iter().zip(answers) {
        if let Some(refusal) = answer {
            note(&format!(
                "{}: {} through {} is refused on the old build and is not checked after the switch: {refusal}",
                app.app, key.schema, key.key
            ));
        } else {
            served.push(key);
        }
    }
    Ok(served)
}

/// Every read the old build served is served by the new one, and every probe
/// that passed still passes. The error names the app, the schema and the key.
pub(super) fn still_work(home: &Path, before: &AppsBefore) -> Result<(), String> {
    let started = Instant::now();
    for app in &before.apps {
        if app.served.is_empty() {
            continue;
        }
        poll(SETTLE, Duration::from_secs(2), || {
            let refused = key_reads::refused(home, &app.app.app, &app.served)?;
            if refused.is_empty() {
                Ok(())
            } else {
                Err(key_reads::describe(&app.app.app, &refused))
            }
        })?;
    }
    for app in before.apps.iter().filter(|app| app.probe_ok) {
        managed::verify(&app.app.root, Some(home), &app.app.receipt)
            .map_err(|e| format!("{}: its probe fails on the new build: {e}", app.app.app))?;
    }
    note(&format!(
        "apps after the switch: {} installed apps still work ({} ms)",
        before.apps.len(),
        started.elapsed().as_millis()
    ));
    Ok(())
}
