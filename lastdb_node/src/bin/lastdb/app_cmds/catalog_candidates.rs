//! Resolve only catalogues needed by a requested dependency plan.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use lastdb_node::profile::endpoints::Environment;

use super::{
    dependency_resolve, load_catalog, parse_catalog_env, saved_private_locators, Catalog,
    CatalogSource,
};
use crate::app_registry_index::{self as registry, managed::ManagedReceipt, Resolution};

#[path = "dependency_catalog.rs"]
mod verify;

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
    installed: &BTreeMap<String, ManagedReceipt>,
) -> Result<Vec<Resolution>, String> {
    let mut scope = Scope::new(home, req.source)?;
    if req.root_channels.is_empty() && req.root_indexes.is_empty() {
        scope.include(req.source.index.as_deref(), &scope.channel.clone(), true)?;
    } else {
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
    }
    let default_channel = scope.channel.clone();
    let opts = dependency_resolve::ResolveOptions {
        channel: &default_channel,
        root_channels: req.root_channels,
        flexible_roots: req.flexible_roots,
    };
    let mut searched = BTreeSet::new();
    loop {
        let mut missing = BTreeSet::new();
        match dependency_resolve::resolve(
            installed,
            scope.rows.clone(),
            req.requested,
            &opts,
            req.excluded,
            &mut missing,
        ) {
            Ok(selected) => return Ok(selected),
            Err(error) => {
                let mut attempted = false;
                let blocked: Vec<_> = missing.intersection(req.excluded).cloned().collect();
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
                if !attempted {
                    if !blocked.is_empty() {
                        return Err(format!(
                            "{error}; app(s) excluded by --exclude-app: {}",
                            blocked.join(", ")
                        ));
                    }
                    return Err(scope.explain(error));
                }
            }
        }
    }
}

pub(super) struct Scope<'a> {
    home: &'a Path,
    source: &'a CatalogSource,
    env: Option<Environment>,
    channel: String,
    outbox: u32,
    pub(super) rows: Vec<Resolution>,
    loaded: BTreeSet<(Option<String>, String)>,
    unavailable: BTreeMap<String, String>,
    pub(super) fresh: bool,
}

impl<'a> Scope<'a> {
    pub(super) fn new(home: &'a Path, source: &'a CatalogSource) -> Result<Self, String> {
        if source.trust_key.is_some() || std::env::var_os(registry::TRUST_KEY_ENV).is_some() {
            return Err("managed installs require the pinned registry key".into());
        }
        let (_, _, _, outbox, _) = registry::running_node(home)?;
        Ok(Self {
            home,
            source,
            env: parse_catalog_env(source.env.as_deref())?,
            channel: source
                .channel
                .as_deref()
                .unwrap_or(registry::DEFAULT_CHANNEL)
                .to_owned(),
            outbox,
            rows: Vec::new(),
            loaded: BTreeSet::new(),
            unavailable: BTreeMap::new(),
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
            match load_catalog(self.home, Some(channel), index, self.env, None, self.fresh) {
                Ok(catalog) => catalog,
                Err(error) if error.starts_with(registry::NO_LIST_PREFIX) => {
                    return Ok(Some("no eligible signed catalogue is available"))
                }
                Err(error) if required => return Err(error),
                Err(_) => return Ok(Some("the saved catalogue could not be read or verified")),
            };
        verify::append_candidates(&mut self.rows, catalog, self.outbox)?;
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
        receipt: Option<&ManagedReceipt>,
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
        receipt: Option<&ManagedReceipt>,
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
                self.include(source_index, &receipt.channel, false)?
            } else {
                self.include(Some(public), &receipt.channel, false)?
            };
            if !requested && !self.has_candidate(app, &receipt.listing) {
                reason = self.retain_installed(receipt)?.or(reason);
            }
            return Ok(reason);
        }
        let Some(receipt) = receipt else {
            return Ok(None);
        };
        let source = self.source;
        let mut reason = self.include(source.index.as_deref(), &receipt.channel, false)?;
        if !requested {
            reason = self.retain_installed(receipt)?;
        }
        Ok(reason)
    }

    fn discover_installed(
        &mut self,
        receipt: &ManagedReceipt,
    ) -> Result<Option<&'static str>, String> {
        let retired = receipt.index.trim().starts_with("lastsecrets://");
        let mut reason = if retired {
            None
        } else {
            self.include(Some(&receipt.index), &receipt.channel, false)?
        };
        if !is_private_receipt(receipt) {
            return Ok(reason);
        }
        // A broken unrelated private store must not hide a readable public
        // receipt source already loaded above.
        let target = self.env.unwrap_or_else(Environment::from_env_or_prod);
        let Ok(native) = registry::private_lists::saved_locator_for_account(
            target,
            &receipt.listing.publisher_account,
        ) else {
            return Ok(Some("the saved owner-locator metadata could not be read"));
        };
        if retired && native.is_none() {
            return Ok(Some(
                "the retired LastSecrets locator has no saved native owner locator",
            ));
        }
        if let Some(native) = native {
            reason = self
                .include(Some(&native), &receipt.channel, false)?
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

    /// An explicit index permits retaining an installed dependency, not discovering
    /// replacements at its source. Admit only the freshly eligible exact declaration.
    fn retain_installed(
        &mut self,
        receipt: &ManagedReceipt,
    ) -> Result<Option<&'static str>, String> {
        if receipt.app_id != receipt.listing.app_id
            || receipt.sha != receipt.listing.sha
            || receipt.version != receipt.listing.app_version
            || receipt.channel != receipt.listing.channel
            || receipt.publisher != receipt.listing.publisher_key
        {
            return Err(
                "the installed dependency receipt has inconsistent release identity".into(),
            );
        }
        let Ok(location) = registry::IndexLocation::resolve(Some(&receipt.index), self.env) else {
            return Ok(Some(
                "the installed dependency source configuration is unsupported",
            ));
        };
        let target = self.env.unwrap_or_else(Environment::from_env_or_prod);
        if location
            .raw_url_base()
            .and_then(lastdb_node::profile::endpoints::environment_for_registry_index_url)
            .is_some_and(|env| env != target)
        {
            return Ok(Some(
                "the installed dependency source belongs to another environment",
            ));
        }
        let Ok(mut catalog) = load_catalog(
            self.home,
            Some(&receipt.channel),
            Some(&receipt.index),
            self.env,
            None,
            true,
        ) else {
            return Ok(Some(
                "the installed dependency source could not be freshly read or verified",
            ));
        };
        if catalog.trust != receipt.trust || !catalog.trust.starts_with("pinned:") {
            return Ok(Some(
                "the installed dependency source no longer has the recorded pinned trust",
            ));
        }
        catalog.list.apps.retain(|entry| entry == &receipt.listing);
        catalog
            .list
            .releases
            .retain(|entry| entry == &receipt.listing);
        if catalog.list.apps.is_empty() && catalog.list.releases.is_empty() {
            return Ok(Some(
                "the exact installed dependency is no longer eligible at its recorded source",
            ));
        }
        verify::append_candidates(&mut self.rows, catalog, self.outbox)?;
        Ok(None)
    }

    fn explain(&self, error: String) -> String {
        let env = self.env.unwrap_or_else(Environment::from_env_or_prod);
        let details = self.unavailable.iter().map(|(app, reason)| {
            format!("Catalogue for '{app}' is unavailable: {reason}. As its owner, run 'lastdb app show {app} --env {env} --save' to save a supported locator; the installed app was retained.")
        }).collect::<Vec<_>>();
        if details.is_empty() {
            error
        } else {
            format!("{error}\n{}", details.join("\n"))
        }
    }
}

fn is_private_receipt(receipt: &ManagedReceipt) -> bool {
    let idx = receipt.index.trim();
    idx.starts_with("lastsecrets://")
        || idx == "private"
        || idx.starts_with("private:")
        || lastdb_node::profile::endpoints::private_list_prefix_for(idx).is_some()
        || receipt.listing.audience.as_deref() == Some("private")
}
