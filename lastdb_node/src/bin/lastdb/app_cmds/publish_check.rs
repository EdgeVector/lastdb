//! `lastdb app publish --check`: every local step of a publish, with no registry write.

use super::publish_credentials::{self, RegistryAuth, RegistryTarget};
use super::publish_plan::{plan_publish, PlanKey, PublishPlan};
use super::publish_tarball::prepare_tarball;
use super::{print_pretty_json, PublishArgs};
use serde::Serialize;
use serde_json::value::RawValue;
use std::path::Path;
use zeroize::Zeroizing;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Pass,
    Fail,
    Skip,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Skip => "skip",
        }
    }
}

/// One stage of a publish. Fields are in sorted order, the key order of the `--json` output.
#[derive(Serialize)]
struct Step {
    detail: String,
    name: &'static str,
    status: Status,
}

/// What `lastdb app publish --check --json` prints. Fields are in sorted order, the key
/// order the output had when it was built as a JSON object.
#[derive(Serialize)]
struct PublishCheckSummary<'a> {
    checks: &'a [Step],
    /// The exact canonical listing bytes that were signed; null when planning failed.
    listing: Option<Box<RawValue>>,
    listing_canonical: &'a str,
    ok: bool,
    publisher_sig: &'a str,
    sent: bool,
    tarball_sig: &'a str,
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

/// The owner read found no app of this account. A registry that sends the `app_not_found`
/// code gives the typed message. An older registry gives only the status, which is matched.
fn is_not_found(error: &str) -> bool {
    error.starts_with(super::APP_NOT_FOUND_PREFIX)
        || error.contains("HTTP status 404")
        || error.contains("(HTTP 404")
}

/// The credential a publish would use, resolved by the same rules as
/// `with_registry_credential` but without issuing a key.
pub(super) struct CheckedCredential {
    /// Where the key comes from, for the report.
    pub(super) source: String,
    /// The key itself when one exists locally. `None` means a publish issues a
    /// temporary key from the connected account, which `--check` does not do.
    pub(super) api_key: Option<Zeroizing<String>>,
    /// The connected account, when the credential is the connected account.
    pub(super) account: Option<String>,
}

pub(super) fn check_registry_credential(
    home: &Path,
    auth: &RegistryAuth<'_>,
    target: &RegistryTarget,
) -> Result<CheckedCredential, String> {
    match publish_credentials::resolve_publish_api_key(home, auth, target)? {
        Some((api_key, source)) => Ok(CheckedCredential {
            source,
            api_key: Some(api_key),
            account: None,
        }),
        None => Ok(CheckedCredential {
            source: "connected LastDB Cloud account".to_owned(),
            api_key: None,
            account: Some(crate::cloud_cmds::check_publishing_account(
                home,
                target.target_env,
            )?),
        }),
    }
}

/// The ownership check: a read of the owner endpoint, never the publish endpoint.
fn check_ownership(steps: &mut Steps, plan: &PublishPlan<'_>, api_key: &str, key_source: &str) {
    let app_id = plan.payload.app_id.as_str();
    let version = plan.payload.app_version.as_str();
    let sha = plan.payload.sha.as_str();
    let ours = plan.key.publisher_key();
    let owned = crate::block_on(
        "app owner read",
        publish_credentials::get_owned_app(&plan.target.url, api_key, key_source, app_id),
    );
    let result = match owned {
        Ok(owned) => {
            let meta = &owned.metadata;
            if meta.publisher_key != ours {
                Err(format!(
                    "{app_id} is registered to a different publisher key {}; this publish would be signed by {ours}",
                    meta.publisher_key
                ))
            } else if owned
                .interfaces
                .iter()
                .any(|row| row.app_version == version && row.sha != sha)
            {
                Err(format!(
                    "{app_id} {version} already identifies another commit; choose a new version in lastdb-app.json"
                ))
            } else {
                Ok(format!(
                    "{app_id} is registered to this publisher key (account {}, status {})",
                    meta.account, meta.status
                ))
            }
        }
        Err(error) if is_not_found(&error) => {
            steps.skip(
                "ownership",
                format!("no listing for {app_id} is owned by this account; the registry decides name availability when publishing"),
            );
            return;
        }
        Err(error) => Err(error),
    };
    let _ = steps.step("ownership", result, Clone::clone);
}

/// The account and ownership checks. Neither writes to the registry.
fn check_account(steps: &mut Steps, home: &Path, plan: &PublishPlan<'_>) {
    let credential: Result<Option<(Zeroizing<String>, String)>, String> = match &plan.key {
        PlanKey::Ci(ci, source) => steps
            .step("account", Ok(()), |_| {
                format!("delegated CI publish key from {source} for {}", ci.env)
            })
            .map(|()| {
                Some((
                    Zeroizing::new(ci.api_key.as_str().to_owned()),
                    (*source).to_owned(),
                ))
            }),
        PlanKey::Root(_) => steps
            .step(
                "account",
                check_registry_credential(home, &plan.auth(), &plan.target),
                |c| match &c.account {
                    Some(account) => format!("{} ({account})", c.source),
                    None => format!("API key from {}", c.source),
                },
            )
            .map(|c| {
                let source = c.source;
                c.api_key.map(|key| (key, source))
            }),
    };
    match credential {
        Ok(Some((api_key, source))) => check_ownership(steps, plan, &api_key, &source),
        Ok(None) => {
            steps.skip("eligibility", "the saved Cloud session was found; live publishing eligibility is checked when publishing");
            steps.skip("ownership", "ownership and name availability are checked when publishing; the preflight does not mint a developer credential");
        }
        Err(_) => {}
    }
}

pub(super) fn run(home: &Path, args: &PublishArgs) -> Result<(), String> {
    let mut steps = Steps::default();
    let plan = plan_publish(home, args, &mut steps);
    let mut listing: Option<Box<RawValue>> = None;
    let mut canonical = String::new();
    let mut listing_sig = String::new();
    let mut tarball_sig = String::new();
    match &plan {
        Ok(plan) => {
            canonical = String::from_utf8_lossy(&plan.statement).into_owned();
            listing = RawValue::from_string(canonical.clone()).ok();
            listing_sig = plan.payload.publisher_sig.clone();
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
            check_account(&mut steps, home, plan);
        }
        Err(error) => {
            if steps.count(Status::Fail) == 0 {
                let _ = steps.step("publish", Err::<(), _>(error.clone()), |_| String::new());
            }
        }
    }
    let failed = steps.count(Status::Fail);
    if args.json {
        print_pretty_json(&PublishCheckSummary {
            checks: &steps.0,
            listing,
            listing_canonical: &canonical,
            ok: failed == 0,
            publisher_sig: &listing_sig,
            sent: false,
            tarball_sig: &tarball_sig,
        });
    } else {
        println!("Publish check (no release uploaded or submitted)");
        if let Ok(plan) = &plan {
            println!(
                "  {} {} @ {} ({}/{})",
                plan.payload.app_id,
                plan.payload.app_version,
                plan.payload.sha,
                plan.target.target_env,
                plan.payload.channel
            );
        }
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
