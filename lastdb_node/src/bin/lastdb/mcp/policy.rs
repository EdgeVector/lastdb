//! Gate each database/schema pair before sending a record batch. Never
//! project individual fields out of sensitive records: keys can leak too.
use crate::uds_client::Client;
use lastdb_api::{DatabaseName, DatabaseScopeQuery, ManifestSchemaSide};
use std::collections::BTreeMap;

pub(super) struct Policy<'a> {
    client: &'a Client,
    checked: BTreeMap<(Option<String>, String), bool>,
}

impl<'a> Policy<'a> {
    pub(super) fn new(client: &'a Client) -> Self {
        Self {
            client,
            checked: BTreeMap::new(),
        }
    }

    pub(super) fn allows(&mut self, database: Option<&DatabaseName>, name: &str) -> bool {
        let database = database.map(|d| d.0.clone());
        *self
            .checked
            .entry((database.clone(), name.to_owned()))
            .or_insert_with(|| {
                self.client
                    .get_schema(name, &DatabaseScopeQuery { database })
                    .is_ok_and(|detail| {
                        // An alias must not acquire another meaning between calls.
                        detail.schema.name == name
                            && !detail
                                .schema
                                .field_classifications
                                .values()
                                .flatten()
                                .any(|tag| tag.trim().eq_ignore_ascii_case("secret"))
                    })
            })
    }

    pub(super) fn require(
        &mut self,
        database: Option<&DatabaseName>,
        name: &str,
    ) -> Result<(), String> {
        if self.allows(database, name) {
            Ok(())
        } else {
            Err("MCP requires an exact, accessible schema without secret fields".into())
        }
    }

    pub(super) fn grants(
        &mut self,
        database: Option<&DatabaseName>,
        side: &ManifestSchemaSide,
    ) -> Result<(), String> {
        let ManifestSchemaSide::Names(names) = side else {
            return Err("MCP cannot capture wildcard app access".into());
        };
        for name in &names.0 {
            self.require(database, name)?;
        }
        Ok(())
    }
}
