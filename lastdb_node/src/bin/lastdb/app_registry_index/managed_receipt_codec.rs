//! The installed app receipt is `portable_formats::install_receipt::InstallReceipt`. This
//! module maps its embedded listing to and from the signed registry `ListEntry`.

use app_identity_crypto::{Access, Dependencies, ListEntry, PublisherDelegation, SchemaSet};
use portable_formats::install_receipt::{
    InstallAccess, InstallListing, InstallPublisherDelegation, InstallReceipt, InstallSchemaSet,
};

fn schema_set_to_disk(set: &SchemaSet) -> InstallSchemaSet {
    match set {
        SchemaSet::Named(map) => InstallSchemaSet::Named(map.clone()),
        SchemaSet::All(all) => InstallSchemaSet::All(all.clone()),
    }
}

fn schema_set_from_disk(set: InstallSchemaSet) -> SchemaSet {
    match set {
        InstallSchemaSet::Named(map) => SchemaSet::Named(map),
        InstallSchemaSet::All(all) => SchemaSet::All(all),
    }
}

fn access_to_disk(access: &Access) -> InstallAccess {
    let Access {
        read,
        write,
        extensions,
    } = access;
    InstallAccess {
        read: schema_set_to_disk(read),
        write: schema_set_to_disk(write),
        extensions: extensions.clone(),
    }
}

fn access_from_disk(access: InstallAccess) -> Access {
    let InstallAccess {
        read,
        write,
        extensions,
    } = access;
    Access {
        read: schema_set_from_disk(read),
        write: schema_set_from_disk(write),
        extensions,
    }
}

fn deps_to_disk(deps: &Dependencies) -> std::collections::BTreeMap<String, String> {
    let Dependencies::Ranges(map) = deps;
    map.clone()
}

fn deps_from_disk(deps: std::collections::BTreeMap<String, String>) -> Dependencies {
    Dependencies::Ranges(deps)
}

fn delegation_to_disk(delegation: &PublisherDelegation) -> InstallPublisherDelegation {
    let PublisherDelegation {
        delegate_key,
        app_id,
        root_sig,
    } = delegation;
    InstallPublisherDelegation {
        delegate_key: delegate_key.clone(),
        app_id: app_id.clone(),
        root_sig: root_sig.clone(),
    }
}

fn delegation_from_disk(delegation: InstallPublisherDelegation) -> PublisherDelegation {
    let InstallPublisherDelegation {
        delegate_key,
        app_id,
        root_sig,
    } = delegation;
    PublisherDelegation {
        delegate_key,
        app_id,
        root_sig,
    }
}

pub(super) fn listing_to_disk(entry: &ListEntry) -> InstallListing {
    let ListEntry {
        app_id,
        channel,
        app_version,
        source,
        sha,
        api_version,
        lastdb_build,
        publisher_account,
        publisher_key,
        publisher_sig,
        publisher_delegation,
        status,
        published_at,
        audience,
        access,
        dependencies,
        indexers,
        indexer,
        description: _,
    } = entry;
    InstallListing {
        app_id: app_id.clone(),
        channel: channel.clone(),
        app_version: app_version.clone(),
        source: source.clone(),
        sha: sha.clone(),
        api_version: *api_version,
        lastdb_build: lastdb_build.clone(),
        publisher_account: publisher_account.clone(),
        publisher_key: publisher_key.clone(),
        publisher_sig: publisher_sig.clone(),
        publisher_delegation: publisher_delegation.as_ref().map(delegation_to_disk),
        status: status.clone(),
        published_at: published_at.clone(),
        audience: audience.clone(),
        access: access.as_ref().map(access_to_disk),
        dependencies: dependencies.as_ref().map(deps_to_disk),
        indexers: indexers.clone(),
        indexer: *indexer,
    }
}

pub(crate) fn listing_from_disk(file: InstallListing) -> ListEntry {
    let InstallListing {
        app_id,
        channel,
        app_version,
        source,
        sha,
        api_version,
        lastdb_build,
        publisher_account,
        publisher_key,
        publisher_sig,
        publisher_delegation,
        status,
        published_at,
        audience,
        access,
        dependencies,
        indexers,
        indexer,
    } = file;
    ListEntry {
        app_id,
        channel,
        app_version,
        source,
        sha,
        api_version,
        lastdb_build,
        publisher_account,
        publisher_key,
        publisher_sig,
        publisher_delegation: publisher_delegation.map(delegation_from_disk),
        status,
        published_at,
        audience,
        access: access.map(access_from_disk),
        dependencies: dependencies.map(deps_from_disk),
        indexers,
        indexer,
        description: None,
    }
}

/// Receipt helpers that need the signed listing type or the private locator rules.
pub(crate) trait ReceiptExt {
    /// The signed registry listing this receipt installed.
    fn entry(&self) -> ListEntry;
    /// A copy for output: the private registry locator is redacted, and `owner` names the
    /// publisher key beside `publisher`.
    #[must_use]
    fn redacted(&self) -> Self;
}

impl ReceiptExt for InstallReceipt {
    fn entry(&self) -> ListEntry {
        listing_from_disk(self.listing.clone())
    }

    fn redacted(&self) -> Self {
        let mut out = self.clone();
        out.index = super::private_lists::redact_locator(&out.index);
        out.owner = Some(out.publisher.clone());
        out
    }
}

pub(crate) fn same_installed_state(
    left: &std::collections::BTreeMap<String, InstallReceipt>,
    right: &std::collections::BTreeMap<String, InstallReceipt>,
) -> bool {
    left == right
}

#[derive(Clone, Copy)]
pub(super) struct StageOptions<'a> {
    pub accept_install: bool,
    pub inactive: bool,
    pub expected_install_hash: Option<&'a str>,
    pub allow_local_checkout: bool,
}

/// The `receipt.index` value that staging `resolution` will persist, without disk I/O.
pub(crate) fn expected_receipt_index(resolution: &super::Resolution) -> String {
    let entry = &resolution.entry;
    if let Some((env, _)) = resolution
        .raw_base
        .as_deref()
        .and_then(lastdb_node::profile::endpoints::private_list_prefix_for)
    {
        format!("private:{env}:{}:{}", entry.publisher_account, entry.app_id)
    } else {
        super::strip_interface_suffix(&resolution.index, &entry.channel, entry.api_version)
            .unwrap_or(&resolution.index)
            .to_string()
    }
}

pub(super) fn persist_receipt_index(resolution: &super::Resolution) -> Result<String, String> {
    if let Some((env, prefix)) = resolution
        .raw_base
        .as_deref()
        .and_then(lastdb_node::profile::endpoints::private_list_prefix_for)
    {
        return super::private_lists::save_for_app(
            env,
            &resolution.entry.publisher_account,
            &resolution.entry.app_id,
            prefix,
        );
    }
    Ok(expected_receipt_index(resolution))
}
