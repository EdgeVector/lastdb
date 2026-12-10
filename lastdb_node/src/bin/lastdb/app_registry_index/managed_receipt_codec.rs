//! Exhaustive codec mapping `ManagedReceipt` (and its embedded `ListEntry`)
//! to and from canonical `disk_format::dto_home::ManagedAppReceiptFile`.

use app_identity_crypto::{Access, Dependencies, ListEntry, PublisherDelegation, SchemaSet};
use disk_format::dto_home::{
    ManagedAccessFile, ManagedAppReceiptFile, ManagedDependenciesFile, ManagedListingFile,
    ManagedPublisherDelegationFile, ManagedSchemaSetFile,
};

use super::managed::ManagedReceipt;

fn schema_set_to_disk(set: &SchemaSet) -> ManagedSchemaSetFile {
    match set {
        SchemaSet::Named(map) => ManagedSchemaSetFile::Named(map.clone()),
        SchemaSet::All(all) => ManagedSchemaSetFile::All(all.clone()),
    }
}

fn schema_set_from_disk(set: ManagedSchemaSetFile) -> SchemaSet {
    match set {
        ManagedSchemaSetFile::Named(map) => SchemaSet::Named(map),
        ManagedSchemaSetFile::All(all) => SchemaSet::All(all),
    }
}

fn access_to_disk(access: &Access) -> ManagedAccessFile {
    let Access {
        read,
        write,
        extensions,
    } = access;
    ManagedAccessFile {
        read: schema_set_to_disk(read),
        write: schema_set_to_disk(write),
        extensions: extensions.clone(),
    }
}

fn access_from_disk(access: ManagedAccessFile) -> Access {
    let ManagedAccessFile {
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

fn deps_to_disk(deps: &Dependencies) -> ManagedDependenciesFile {
    match deps {
        Dependencies::Legacy(ids) => ManagedDependenciesFile::Legacy(ids.clone()),
        Dependencies::Ranges(map) => ManagedDependenciesFile::Ranges(map.clone()),
    }
}

fn deps_from_disk(deps: ManagedDependenciesFile) -> Dependencies {
    match deps {
        ManagedDependenciesFile::Legacy(ids) => Dependencies::Legacy(ids),
        ManagedDependenciesFile::Ranges(map) => Dependencies::Ranges(map),
    }
}

fn delegation_to_disk(delegation: &PublisherDelegation) -> ManagedPublisherDelegationFile {
    let PublisherDelegation {
        delegate_key,
        app_id,
        root_sig,
    } = delegation;
    ManagedPublisherDelegationFile {
        delegate_key: delegate_key.clone(),
        app_id: app_id.clone(),
        root_sig: root_sig.clone(),
    }
}

fn delegation_from_disk(delegation: ManagedPublisherDelegationFile) -> PublisherDelegation {
    let ManagedPublisherDelegationFile {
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

fn listing_to_disk(entry: &ListEntry) -> ManagedListingFile {
    let ListEntry {
        app_id,
        channel,
        app_version,
        source,
        sha,
        api_version,
        lastdb_build,
        outbox_format_version,
        publisher_account,
        publisher_key,
        publisher_sig,
        publisher_delegation,
        ci_run: _,
        status,
        published_at,
        audience,
        access,
        dependencies,
        indexers,
        indexer,
    } = entry;
    ManagedListingFile {
        app_id: app_id.clone(),
        channel: channel.clone(),
        app_version: app_version.clone(),
        source: source.clone(),
        sha: sha.clone(),
        api_version: *api_version,
        lastdb_build: lastdb_build.clone(),
        outbox_format_version: *outbox_format_version,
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

fn listing_from_disk(file: ManagedListingFile) -> ListEntry {
    let ManagedListingFile {
        app_id,
        channel,
        app_version,
        source,
        sha,
        api_version,
        lastdb_build,
        outbox_format_version,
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
        outbox_format_version,
        publisher_account,
        publisher_key,
        publisher_sig,
        publisher_delegation: publisher_delegation.map(delegation_from_disk),
        ci_run: None,
        status,
        published_at,
        audience,
        access: access.map(access_from_disk),
        dependencies: dependencies.map(deps_from_disk),
        indexers,
        indexer,
    }
}

pub(super) fn to_disk(receipt: &ManagedReceipt) -> ManagedAppReceiptFile {
    let ManagedReceipt {
        app_id,
        sha,
        version,
        channel,
        index,
        trust,
        publisher,
        consent_hash,
        inactive,
        installed_at,
        listing,
    } = receipt;
    ManagedAppReceiptFile {
        app_id: app_id.clone(),
        sha: sha.clone(),
        version: version.clone(),
        channel: channel.clone(),
        index: index.clone(),
        trust: trust.clone(),
        publisher: publisher.clone(),
        consent_hash: consent_hash.clone(),
        inactive: *inactive,
        installed_at: installed_at.clone(),
        listing: listing_to_disk(listing),
    }
}

pub(super) fn from_disk(file: ManagedAppReceiptFile) -> ManagedReceipt {
    let ManagedAppReceiptFile {
        app_id,
        sha,
        version,
        channel,
        index,
        trust,
        publisher,
        consent_hash,
        inactive,
        installed_at,
        listing,
    } = file;
    ManagedReceipt {
        app_id,
        sha,
        version,
        channel,
        index,
        trust,
        publisher,
        consent_hash,
        inactive,
        installed_at,
        listing: listing_from_disk(listing),
    }
}

impl ManagedReceipt {
    #[must_use]
    pub(crate) fn redacted(&self) -> Self {
        let mut out = self.clone();
        out.index = super::private_lists::redact_locator(&out.index);
        out
    }
}

impl serde::Serialize for ManagedReceipt {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        to_disk(&self.redacted()).serialize(serializer)
    }
}

pub(crate) fn same_installed_state(
    left: &std::collections::BTreeMap<String, ManagedReceipt>,
    right: &std::collections::BTreeMap<String, ManagedReceipt>,
) -> Result<bool, String> {
    let left_wire: std::collections::BTreeMap<&String, ManagedAppReceiptFile> =
        left.iter().map(|(k, v)| (k, to_disk(v))).collect();
    let right_wire: std::collections::BTreeMap<&String, ManagedAppReceiptFile> =
        right.iter().map(|(k, v)| (k, to_disk(v))).collect();
    let lv = serde_json::to_value(left_wire).map_err(|e| e.to_string())?;
    let rv = serde_json::to_value(right_wire).map_err(|e| e.to_string())?;
    Ok(lv == rv)
}

#[derive(Clone, Copy)]
pub(super) struct StageOptions<'a> {
    pub accept_install: bool,
    pub inactive: bool,
    pub expected_consent_hash: Option<&'a str>,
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
            Some(&resolution.entry.app_id),
            prefix,
        );
    }
    Ok(expected_receipt_index(resolution))
}
