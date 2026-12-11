//! Manifest `access` expansion.

use std::collections::BTreeMap;

use app_identity_crypto::{Access, SchemaSet};
use lastdb_api::access::{ManifestAccess, ManifestSchemaSide};

use super::ListedSchema;

/// Turn the manifest's access block into the listing's: each schema name gains
/// the definition ID of the manifest's own declaration of it, the id the node
/// reports once it stores that schema. `"*"` stays `"*"`.
pub(in crate::app_cmds) fn declared_access(
    listed: &[ListedSchema],
    decl: &ManifestAccess,
) -> Result<Access, String> {
    let access = Access {
        read: side_value(&decl.read, listed)?,
        write: side_value(&decl.write, listed)?,
        extensions: decl.extensions.0.clone(),
    };
    app_identity_crypto::access_well_formed(&access)
        .then_some(access)
        .ok_or_else(|| "manifest `access` has an invalid schema name or extension name".into())
}

fn side_value(side: &ManifestSchemaSide, listed: &[ListedSchema]) -> Result<SchemaSet, String> {
    let ManifestSchemaSide::Names(names) = side else {
        return Ok(SchemaSet::All(app_identity_crypto::ALL_SCHEMAS.to_owned()));
    };
    names
        .0
        .iter()
        .map(|name| {
            listed
                .iter()
                .find_map(|l| (l.name == *name).then(|| (name.clone(), l.definition_id.clone())))
                .ok_or_else(|| {
                    format!("access names schema '{name}', but the manifest does not declare it")
                })
        })
        .collect::<Result<BTreeMap<String, String>, String>>()
        .map(SchemaSet::Named)
}
