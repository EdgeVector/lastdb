//! Resolve only catalogues needed by a requested dependency plan.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use app_identity_crypto::DependencyDeclaration;
use lastdb_node::profile::endpoints::Environment;

use super::{
    dependency_resolve, load_catalog, parse_catalog_env, saved_private_locators, Catalog,
    CatalogSource,
};
use crate::app_registry_index::{self as registry, managed::ManagedReceipt, Resolution};

pub(super) fn resolve(
    home: &Path,
    source: &CatalogSource,
    requested: &[String],
    installed: &BTreeMap<String, ManagedReceipt>,
    excluded: &BTreeSet<String>,
) -> Result<Vec<Resolution>, String> {
    let mut scope = Scope::new(home, source)?;
    scope.include(source.index.as_deref(), &scope.channel.clone(), true)?;
    let mut searched = BTreeSet::new();
    loop {
        let mut missing = BTreeSet::new();
        match dependency_resolve::resolve(
            installed,
            scope.rows.clone(),
            requested,
            &scope.channel,
            excluded,
            &mut missing,
        ) {
            Ok(selected) => return Ok(selected),
            Err(error) => {
                let mut attempted = false;
                let blocked: Vec<_> = missing.intersection(excluded).cloned().collect();
                for app in missing.difference(excluded) {
                    if searched.insert(app.clone()) {
                        attempted = true;
                        scope.discover(app, installed.get(app), requested.contains(app))?;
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

struct Scope<'a> {
    home: &'a Path,
    source: &'a CatalogSource,
    env: Option<Environment>,
    channel: String,
    outbox: u32,
    rows: Vec<Resolution>,
    loaded: BTreeSet<(Option<String>, String)>,
    unavailable: BTreeMap<String, String>,
    fresh: bool,
}

impl<'a> Scope<'a> {
    fn new(home: &'a Path, source: &'a CatalogSource) -> Result<Self, String> {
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
    fn include(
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
        append_candidates(&mut self.rows, catalog, self.outbox)?;
        Ok(None)
    }

    fn discover(
        &mut self,
        app: &str,
        receipt: Option<&ManagedReceipt>,
        requested: bool,
    ) -> Result<(), String> {
        let mut reason = None;
        if registry::IndexLocation::has_explicit_source(self.source.index.as_deref()) {
            if let Some(receipt) = receipt {
                let source = self.source;
                reason = self.include(source.index.as_deref(), &receipt.channel, false)?;
                if !requested {
                    reason = self.retain_installed(receipt)?;
                }
            }
        } else if let Some(receipt) = receipt {
            let retired = receipt.index.trim().starts_with("lastsecrets://");
            if !retired {
                reason = self.include(Some(&receipt.index), &receipt.channel, false)?;
            }
            // A broken unrelated private store must not hide a readable public
            // receipt source already loaded above.
            let target = self.env.unwrap_or_else(Environment::from_env_or_prod);
            let native = registry::private_lists::saved_locator_for_account(
                target,
                &receipt.listing.publisher_account,
            );
            let Ok(native) = native else {
                self.unavailable.insert(
                    app.to_owned(),
                    "the saved owner-locator metadata could not be read".into(),
                );
                return Ok(());
            };
            if retired && native.is_none() {
                self.unavailable.insert(
                    app.to_owned(),
                    "the retired LastSecrets locator has no saved native owner locator".into(),
                );
                return Ok(());
            }
            if let Some(native) = native {
                reason = self
                    .include(Some(&native), &receipt.channel, false)?
                    .or(reason);
            }
        } else {
            match saved_private_locators(self.home, self.env) {
                Ok(indexes) => {
                    for index in indexes {
                        reason = self
                            .include(Some(&index), &self.channel.clone(), false)?
                            .or(reason);
                    }
                }
                Err(_) => reason = Some("the saved owner-locator metadata could not be read"),
            }
        }
        if let Some(reason) = reason {
            self.unavailable.insert(app.to_owned(), reason.to_owned());
        }
        Ok(())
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
        let location = match registry::IndexLocation::resolve(Some(&receipt.index), self.env) {
            Ok(location) => location,
            Err(_) => {
                return Ok(Some(
                    "the installed dependency source configuration is unsupported",
                ))
            }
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
        let mut catalog = match load_catalog(
            self.home,
            Some(&receipt.channel),
            Some(&receipt.index),
            self.env,
            None,
            true,
        ) {
            Ok(catalog) => catalog,
            Err(_) => {
                return Ok(Some(
                    "the installed dependency source could not be freshly read or verified",
                ))
            }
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
        append_candidates(&mut self.rows, catalog, self.outbox)?;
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

/// Recheck only the exact selected catalogue sources after plan approval.
pub(super) fn revalidate(
    home: &Path,
    source: &CatalogSource,
    selected: &[Resolution],
) -> Result<(), String> {
    let mut scope = Scope::new(home, source)?;
    scope.fresh = true;
    for row in selected {
        let suffix = format!("/{}/api/{}.json", row.entry.channel, row.entry.api_version);
        let index = row
            .raw_base
            .clone()
            .unwrap_or_else(|| row.index.trim_end_matches(&suffix).to_owned());
        if scope
            .include(Some(&index), &row.entry.channel, false)?
            .is_some()
        {
            return Err(format!(
                "selected catalogue for '{}' could not be read or verified; nothing was changed",
                row.entry.app_id
            ));
        }
    }
    if selected.iter().any(|row| {
        !scope
            .rows
            .iter()
            .any(|fresh| fresh.entry == row.entry && same_source(fresh, row))
    }) {
        return Err("registry release eligibility changed after approval; resolve and approve the new plan; nothing was changed".into());
    }
    Ok(())
}

fn same_source(left: &Resolution, right: &Resolution) -> bool {
    left.trust == right.trust
        && match (&left.raw_base, &right.raw_base) {
            (Some(left), Some(right)) => left == right,
            (None, None) => left.index == right.index,
            _ => false,
        }
}

fn append_candidates(
    rows: &mut Vec<Resolution>,
    catalog: Catalog,
    outbox: u32,
) -> Result<(), String> {
    let Catalog {
        list,
        location,
        trust,
        ..
    } = catalog;
    let raw_base = location.raw_url_base().map(str::to_owned);
    for entry in list.apps.into_iter().chain(list.releases) {
        if entry
            .outbox_format_version
            .is_some_and(|version| version != outbox)
        {
            continue;
        }
        let versioned = entry
            .dependencies
            .as_ref()
            .is_some_and(app_identity_crypto::Dependencies::is_versioned);
        let same_version = rows.iter().find(|row| {
            row.entry.app_id == entry.app_id && row.entry.app_version == entry.app_version
        });
        if same_version.is_some_and(|old| {
            versioned
                && (old.entry.source != entry.source
                    || old.entry.sha != entry.sha
                    || old.entry.publisher_key != entry.publisher_key)
        }) {
            return Err(format!(
                "registry disagrees on immutable release {} {}",
                entry.app_id, entry.app_version
            ));
        }
        let index = location.describe_interface(&entry.channel, entry.api_version);
        if rows.iter().any(|row| {
            row.entry == entry
                && row.index == index
                && row.raw_base == raw_base
                && row.trust == trust
        }) {
            continue;
        }
        rows.push(Resolution {
            index,
            raw_base: raw_base.clone(),
            entry,
            trust: trust.clone(),
        });
    }
    Ok(())
}
