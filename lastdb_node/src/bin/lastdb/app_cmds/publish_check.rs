//! `lastdb app publish --check`: every local step of a publish, with no registry write.

use super::interface_publish::{plan_publish, PlanKey};
use super::publish_credentials;
use super::publish_tarball::prepare_tarball;
use super::{print_pretty_json, PublishArgs};
use serde_json::{json, Value};
use std::path::Path;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    Pass,
    Fail,
    Skip,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Status::Pass => "pass",
            Status::Fail => "fail",
            Status::Skip => "skip",
        }
    }
}

struct Step {
    name: &'static str,
    status: Status,
    detail: String,
}

/// The record of the stages of a publish. A real publish builds one and drops it;
/// `--check` prints it.
#[derive(Default)]
pub(super) struct Steps(Vec<Step>);

impl Steps {
    /// Record the outcome of one stage and hand the result back unchanged.
    pub(super) fn step<T>(
        &mut self,
        name: &'static str,
        result: Result<T, String>,
        pass_detail: impl FnOnce(&T) -> String,
    ) -> Result<T, String> {
        let (status, detail) = match &result {
            Ok(value) => (Status::Pass, pass_detail(value)),
            Err(error) => (Status::Fail, error.clone()),
        };
        self.0.push(Step {
            name,
            status,
            detail,
        });
        result
    }

    fn skip(&mut self, name: &'static str, detail: impl Into<String>) {
        self.0.push(Step {
            name,
            status: Status::Skip,
            detail: detail.into(),
        });
    }

    fn count(&self, status: Status) -> usize {
        self.0.iter().filter(|s| s.status == status).count()
    }
}

/// The registry has no typed "not found" error for the owner read; it names the status.
fn is_not_found(error: &str) -> bool {
    error.contains("HTTP status 404") || error.contains("(HTTP 404")
}

/// The ownership check: a read of the owner endpoint, never the publish endpoint.
fn check_ownership(
    steps: &mut Steps,
    plan: &super::interface_publish::PublishPlan<'_>,
    api_key: &str,
    key_source: &str,
) {
    let app_id = plan.payload["app_id"].as_str().unwrap_or_default();
    let ours = plan.key.publisher_key();
    let owned = crate::block_on(
        "app owner read",
        publish_credentials::get_owned_app(&plan.target.url, api_key, key_source, app_id),
    );
    let result = match owned {
        Ok((owned, _)) => {
            let meta = &owned.metadata;
            if meta.publisher_key == ours {
                Ok(format!(
                    "{app_id} is registered to this publisher key (account {}, status {})",
                    meta.account, meta.status
                ))
            } else {
                Err(format!(
                    "{app_id} is registered to a different publisher key {}; this publish would be signed by {ours}",
                    meta.publisher_key
                ))
            }
        }
        Err(error) if is_not_found(&error) => Ok(format!(
            "{app_id} is not registered yet; a publish would create it"
        )),
        Err(error) => Err(error),
    };
    let _ = steps.step("ownership", result, |detail| detail.clone());
}

pub(super) fn run(home: &Path, args: &PublishArgs) -> Result<(), String> {
    let mut steps = Steps::default();
    let plan = plan_publish(home, args, &mut steps);
    let mut listing = Value::Null;
    let mut canonical = String::new();
    let mut listing_sig = String::new();
    let mut tarball_sig = String::new();
    match &plan {
        Ok(plan) => {
            canonical = String::from_utf8_lossy(&plan.statement).into_owned();
            listing = serde_json::from_slice(&plan.statement).unwrap_or(Value::Null);
            listing_sig = plan.payload["publisher_sig"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let tarball = steps.step(
                "source_tarball",
                prepare_tarball(&args.manifest, &plan.payload),
                |t| {
                    format!(
                        "{} bytes, sha256 {}, registry preflight passed",
                        t.size, t.sha256
                    )
                },
            );
            if let Ok(tarball) = &tarball {
                if let Ok(sig) = tarball.sign(plan.tarball_signing_key()) {
                    tarball_sig = sig;
                }
            }
            let credential: Result<Option<(String, String)>, String> = match &plan.key {
                PlanKey::Ci(ci, source) => steps
                    .step("account", Ok(()), |_| {
                        format!("delegated CI publish key from {source} for {}", ci.env)
                    })
                    .map(|()| Some((ci.api_key.as_str().to_owned(), (*source).to_owned()))),
                PlanKey::Root(_) => steps
                    .step(
                        "account",
                        publish_credentials::check_registry_credential(
                            home,
                            &plan.auth(),
                            &plan.target,
                        ),
                        |c| match &c.account {
                            Some(account) => format!("{} ({account})", c.source),
                            None => format!("API key from {}", c.source),
                        },
                    )
                    .map(|c| {
                        let source = c.source;
                        c.api_key.map(|k| (k.as_str().to_owned(), source))
                    }),
            };
            match credential {
                Ok(Some((api_key, source))) => check_ownership(&mut steps, plan, &api_key, &source),
                Ok(None) => steps.skip(
                    "ownership",
                    "a publish uses a temporary key issued from the connected account; --check issues no key, so the registry owner read is skipped (pass --api-key to run it)",
                ),
                Err(_) => {}
            }
        }
        Err(error) => {
            if steps.count(Status::Fail) == 0 {
                let _ = steps.step("publish", Err::<(), _>(error.clone()), |_| String::new());
            }
        }
    }
    let failed = steps.count(Status::Fail);
    if args.json {
        print_pretty_json(&json!({
            "ok": failed == 0,
            "sent": false,
            "checks": steps.0.iter().map(|s| json!({
                "name": s.name, "status": s.status.as_str(), "detail": s.detail,
            })).collect::<Vec<_>>(),
            "listing": listing,
            "listing_canonical": canonical,
            "publisher_sig": listing_sig,
            "tarball_sig": tarball_sig,
        }));
    } else {
        println!("Publish check (nothing is sent to the registry)");
        for s in &steps.0 {
            println!("  [{}] {}: {}", s.status.as_str(), s.name, s.detail);
        }
        if !canonical.is_empty() {
            println!("Listing that would be signed (canonical JSON):\n{canonical}");
            println!("Listing signature (base64): {listing_sig}");
            if !tarball_sig.is_empty() {
                println!("Tarball signature (base64): {tarball_sig}");
            }
        }
        println!(
            "{} passed, {failed} failed, {} skipped",
            steps.count(Status::Pass),
            steps.count(Status::Skip)
        );
    }
    if failed == 0 {
        Ok(())
    } else {
        Err(format!(
            "publish check failed: {failed} check(s) did not pass"
        ))
    }
}
