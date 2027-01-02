//! Resolve only catalogues needed by a requested dependency plan.

use crate::app_registry_index::managed::ReceiptExt;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use lastdb_node::profile::endpoints::Environment;

use super::{
    dependency_resolve, load_catalog_for, parse_catalog_env, saved_private_locators, Catalog,
    CatalogSource,
};
use crate::app_registry_index::{self as registry, managed::InstallReceipt, Resolution};

#[path = "rollback_hold.rs"]
mod rollback_hold;
#[path = "dependency_catalog.rs"]
mod verify;

pub(super) use rollback_hold::retry_command;
use verify::is_private_receipt;
pub(super) use verify::revalidate;

pub(super) struct ResolveRequest<'a> {
    pub source: &'a CatalogSource,
    pub requested: &'a [String],
    pub root_channels: &'a BTreeMap<String, String>,
    pub root_indexes: &'a BTreeMap<String, String>,
    pub flexible_roots: bool,
    pub excluded: &'a BTreeSet<String>,
}

pub(super) fn resolve(
    home: &Path,
    req: &ResolveRequest<'_>,
    installed: &BTreeMap<String, InstallReceipt>,
    trust_out: &mut super::revocation_enforce::TrustLinks,
    held_back_out: Option<&mut BTreeMap<String, super::lifecycle::HeldBack>>,
) -> Result<Vec<Resolution>, String> {
    let mut scope = Scope::new(home, req.source)?;
    let outcome = resolve_in_scope(&mut scope, req, installed, held_back_out);
    *trust_out = (scope.revocations, scope.key_rotations);
    outcome
}

fn include_initial(scope: &mut Scope<'_>, req: &ResolveRequest<'_>) -> Result<(), String> {
    if req.root_channels.is_empty() && req.root_indexes.is_empty() {
        scope.include(req.source.index.as_deref(), &scope.channel.clone(), true)?;
        return Ok(());
    }
    let single = req.requested.len() == 1;
    for app in req.requested {
        let ch = req
            .root_channels
            .get(app)
            .map_or(scope.channel.as_str(), String::as_str)
            .to_owned();
        let idx = req
            .root_indexes
            .get(app)
            .map(String::as_str)
            .or(req.source.index.as_deref());
        if let Some(reason) = scope.include(idx, &ch, single)? {
            scope.unavailable.insert(app.clone(), reason.to_owned());
        }
    }
    Ok(())
}

fn resolve_in_scope(
    scope: &mut Scope<'_>,
    req: &ResolveRequest<'_>,
    installed: &BTreeMap<String, InstallReceipt>,
    held_back_out: Option<&mut BTreeMap<String, super::lifecycle::HeldBack>>,
) -> Result<Vec<Resolution>, String> {
    include_initial(scope, req)?;
    let default_channel = scope.channel.clone();
    let mut searched = BTreeSet::new();
    let mut allow_root_fallback = false;
    loop {
        if let Some(app) =
            scope
                .compat
                .incompatible_requested(req.requested, req.root_channels, &default_channel)
        {
            return Err(super::incompatible_app_error(app));
        }
        let revoked_installed: BTreeSet<String> = installed
            .iter()
            .filter(|(_, r)| {
                registry::is_entry_revoked_with_rotations(
                    &r.entry(),
                    &scope.revocations,
                    &scope.key_rotations,
                )
            })
            .map(|(app, _)| app.clone())
            .collect();
        let opts = dependency_resolve::ResolveOptions {
            channel: &default_channel,
            root_channels: req.root_channels,
            flexible_roots: req.flexible_roots && allow_root_fallback,
            revoked_installed: &revoked_installed,
        };
        let mut missing = BTreeSet::new();
        let result = dependency_resolve::resolve(
            installed,
            rollback_hold::candidates(&scope.rows, installed, req.flexible_roots),
            req.requested,
            &opts,
            req.excluded,
            &mut missing,
        );
        let blocked: Vec<_> = missing.intersection(req.excluded).cloned().collect();
        let mut attempted = false;
        if result.is_err() || allow_root_fallback {
            for app in missing.difference(req.excluded) {
                if searched.insert(app.clone()) {
                    attempted = true;
                    scope.discover(
                        app,
                        installed.get(app),
                        req.requested.contains(app),
                        req.root_channels,
                    )?;
                }
            }
        }
        if attempted {
            continue;
        }
        match result {
            Ok(selected) => {
                if let Some(app) = scope.compat.incompatible_selected(&selected, installed)? {
                    return Err(super::incompatible_app_error(&app));
                }
                if let Some(out) = held_back_out {
                    *out = verify::collect_held_back(
                        req,
                        &default_channel,
                        &selected,
                        &scope.rows,
                        installed,
                    );
                }
                return Ok(selected);
            }
            Err(error) => {
                if req.flexible_roots && !allow_root_fallback {
                    allow_root_fallback = true;
                    continue;
                }
                if !blocked.is_empty() {
                    return Err(format!(
                        "{error}; app(s) excluded by --exclude-app: {}",
                        blocked.join(", ")
                    ));
                }
                return Err(verify::explain(
                    &scope.unavailable,
                    &scope.compat,
                    &missing,
                    scope.env,
                    error,
                ));
            }
        }
    }
}

pub(super) struct Scope<'a> {
    home: &'a Path,
    pub(super) node: registry::RunningNode,
    source: &'a CatalogSource,
    env: Option<Environment>,
    channel: String,
    pub(super) rows: Vec<Resolution>,
    pub(super) revocations: Vec<registry::SignedAppRevocation>,
    pub(super) key_rotations: Vec<registry::SignedAppKeyRotation>,
    loaded: BTreeSet<(Option<String>, String)>,
    unavailable: BTreeMap<String, String>,
    pub(super) compat: verify::CompatibilityTracker,
    pub(super) fresh: bool,
}

impl<'a> Scope<'a> {
    pub(super) fn new(home: &'a Path, source: &'a CatalogSource) -> Result<Self, String> {
        if source.trust_key.is_some() || std::env::var_os(registry::TRUST_KEY_ENV).is_some() {
            return Err("managed installs require the pinned registry key".into());
        }
        let node = registry::running_node(home)?;
        Ok(Self {
            home,
            node,
            source,
            env: parse_catalog_env(source.env.as_deref())?,
            channel: source
                .channel
                .as_deref()
                .unwrap_or(registry::DEFAULT_CHANNEL)
                .to_owned(),
            rows: Vec::new(),
            revocations: Vec::new(),
            key_rotations: Vec::new(),
            loaded: BTreeSet::new(),
            unavailable: BTreeMap::new(),
            compat: verify::CompatibilityTracker::default(),
            fresh: false,
        })
    }

    /// Unavailable discovery sources are remembered without exposing their URLs.
    /// A verified immutable-release disagreement remains a hard error.
    pub(super) fn include(
        &mut self,
        index: Option<&str>,
        channel: &str,
        required: bool,
    ) -> Result<Option<&'static str>, String> {
        if !self
            .loaded
            .insert((index.map(str::to_owned), channel.to_owned()))
        {
            return Ok(None);
        }
        let location = match registry::IndexLocation::resolve(index, self.env) {
            Ok(location) => location,
            Err(error) if required => return Err(error),
            Err(_) => return Ok(Some("the saved source configuration is unsupported")),
        };
        let target = self.env.unwrap_or_else(Environment::from_env_or_prod);
        if location
            .raw_url_base()
            .and_then(lastdb_node::profile::endpoints::environment_for_registry_index_url)
            .is_some_and(|env| env != target)
        {
            return Ok(Some("the saved source belongs to another environment"));
        }
        let catalog =
            match load_catalog_for(&self.node, Some(channel), index, self.env, None, self.fresh) {
                Ok(catalog) => catalog,
                Err(error) if error.starts_with(registry::NO_LIST_PREFIX) => {
                    return Ok(Some("no eligible signed catalogue is available"));
                }
                Err(error) if required => return Err(error),
                Err(_) => return Ok(Some("the saved catalogue could not be read or verified")),
            };
        verify::ingest_catalog(self, catalog)?;
        Ok(None)
    }

    fn is_private_source(&self) -> bool {
        matches!(
            registry::IndexLocation::resolve(self.source.index.as_deref(), self.env),
            Ok(registry::IndexLocation::Url {
                ref base,
                ref locator,
            }) if locator.is_some()
                || lastdb_node::profile::endpoints::private_list_prefix_for(base).is_some()
        )
    }

    fn has_candidate(&self, app: &str, listing: &registry::ListEntry) -> bool {
        self.rows
            .iter()
            .any(|row| row.entry.app_id == app && row.entry == *listing)
    }

    fn discover(
        &mut self,
        app: &str,
        receipt: Option<&InstallReceipt>,
        requested: bool,
        root_channels: &BTreeMap<String, String>,
    ) -> Result<(), String> {
        let reason = if registry::IndexLocation::has_explicit_source(self.source.index.as_deref()) {
            self.discover_explicit(app, receipt, requested)?
        } else if let Some(receipt) = receipt {
            self.discover_installed(receipt)?
        } else if requested {
            self.discover_saved_private()?
        } else if !root_channels.is_empty() {
            let channels: BTreeSet<&str> = root_channels.values().map(String::as_str).collect();
            let mut reason = None;
            for ch in channels {
                reason = self.include(None, ch, false)?.or(reason);
            }
            reason
        } else {
            None
        };
        if let Some(reason) = reason {
            self.unavailable.insert(app.to_owned(), reason.to_owned());
        }
        Ok(())
    }

    fn discover_explicit(
        &mut self,
        app: &str,
        receipt: Option<&InstallReceipt>,
        requested: bool,
    ) -> Result<Option<&'static str>, String> {
        if self.is_private_source() {
            let target = self.env.unwrap_or_else(Environment::from_env_or_prod);
            let public = lastdb_node::profile::endpoints::registry_index_url_for(target);
            let Some(receipt) = receipt else {
                if !requested {
                    let ch = self.channel.clone();
                    return self.include(Some(public), &ch, false);
                }
                return Ok(None);
            };
            let source_index = self.source.index.as_deref();
            let mut reason = if requested || is_private_receipt(receipt) {
                self.include(source_index, receipt.channel.name(), false)?
            } else {
                self.include(Some(public), receipt.channel.name(), false)?
            };
            if !requested && !self.has_candidate(app, &receipt.entry()) {
                reason = verify::retain_installed(self, receipt)?.or(reason);
            }
            return Ok(reason);
        }
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        let source = self.source;
        let mut reason = self.include(source.index.as_deref(), receipt.channel.name(), false)?;
        if !requested {
            reason = verify::retain_installed(self, receipt)?;
        }
        Ok(reason)
    }

    fn discover_installed(
        &mut self,
        receipt: &InstallReceipt,
    ) -> Result<Option<&'static str>, String> {
        let mut reason = self.include(Some(&receipt.index), receipt.channel.name(), false)?;
        if !is_private_receipt(receipt) {
            return Ok(reason);
        }
        // A broken unrelated private store must not hide a readable public
        // receipt source already loaded above.
        let target = self.env.unwrap_or_else(Environment::from_env_or_prod);
        let Ok(native) = registry::private_lists::saved_locator_for_app(
            target,
            &receipt.listing.publisher_account,
            &receipt.app_id,
        ) else {
            return Ok(Some("the saved owner-locator metadata could not be read"));
        };
        if let Some(native) = native {
            reason = self
                .include(Some(&native), receipt.channel.name(), false)?
                .or(reason);
        }
        Ok(reason)
    }

    fn discover_saved_private(&mut self) -> Result<Option<&'static str>, String> {
        let mut reason = None;
        let ch = self.channel.clone();
        match saved_private_locators(self.home, self.env) {
            Ok(indexes) => {
                for index in indexes {
                    reason = self.include(Some(&index), &ch, false)?.or(reason);
                }
            }
            Err(_) => reason = Some("the saved owner-locator metadata could not be read"),
        }
        Ok(reason)
    }
}
