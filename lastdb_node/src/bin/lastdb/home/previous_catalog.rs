//! Only the explicit home copier reads catalogs with the original PascalCase field types.
//! Project those types from the same bytes as the typed listing. The domain enum still
//! has the original spellings and its conversion covers nested types and primary ranges.
use std::collections::BTreeMap;

use lastdb_api::route::ListSchemasRoute;
use lastdb_api::{
    Method, Route, RouteInfo, SchemaFieldValueType, SchemaRecordKeys, SchemasListReply,
};
use schema_types::FieldValueType;
use serde::Deserialize;

#[derive(Deserialize)]
struct PreviousKeys {
    primary: PreviousPrimary,
}

#[derive(Deserialize)]
struct PreviousPrimary {
    range_type: Option<FieldValueType>,
}

#[derive(Deserialize)]
struct PreviousTypes {
    #[serde(default)]
    field_types: BTreeMap<String, FieldValueType>,
    record_keys: Option<PreviousKeys>,
}

impl PreviousTypes {
    fn apply(
        self,
        fields: &mut BTreeMap<String, SchemaFieldValueType>,
        keys: &mut Option<SchemaRecordKeys>,
    ) {
        *fields = self
            .field_types
            .into_iter()
            .map(|(name, ty)| (name, (&ty).into()))
            .collect();
        if let (Some(keys), Some(previous)) = (keys, self.record_keys) {
            keys.primary.range_type = previous.primary.range_type.as_ref().map(Into::into);
        }
    }
}

#[derive(Deserialize)]
struct PreviousRow {
    #[serde(flatten)]
    types: PreviousTypes,
    definition: Option<PreviousTypes>,
}

#[derive(Deserialize)]
struct PreviousListing {
    schemas: Vec<PreviousRow>,
}

pub(super) struct PreviousCatalog;

impl Route for PreviousCatalog {
    const METHOD: Method = ListSchemasRoute::METHOD;
    const PATH: &'static str = ListSchemasRoute::PATH;
    const INFO: RouteInfo = ListSchemasRoute::INFO;
    type Request = <ListSchemasRoute as Route>::Request;
    type Reply = SchemasListReply;

    fn decode_success(status: u16, payload: &[u8]) -> Option<serde_json::Result<Self::Reply>> {
        Some(
            ListSchemasRoute::decode_success(status, payload)?.and_then(|mut reply| {
                let previous: PreviousListing = serde_json::from_slice(payload)?;
                for (row, old) in reply.schemas.iter_mut().zip(previous.schemas) {
                    old.types.apply(&mut row.field_types, &mut row.record_keys);
                    if let (Some(Some(def)), Some(types)) = (&mut row.definition, old.definition) {
                        types.apply(&mut def.field_types, &mut def.record_keys);
                    }
                }
                Ok(reply)
            }),
        )
    }
}
