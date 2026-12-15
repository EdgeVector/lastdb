//! Portable definition id: the value a listing signs and
//! `GET /api/v2/schemas?include_definition_ids=true` reports.
//!
//! It is the schema id (`schema_types::schema_id`), the same value as the
//! catalog `identity_hash`. `PortableSchemaId::from_catalog` recomputes it from
//! the definition and refuses a definition whose stored id differs. A
//! normalized manifest entry goes through that same function here, without the
//! node. Field hashes, descriptions and marks are not part of it.

use fold_db::schema::types::DeclarativeSchemaDefinition;

pub(crate) fn portable_id(schema: &DeclarativeSchemaDefinition) -> Result<String, String> {
    let catalog = schema
        .identity_hash
        .as_deref()
        .ok_or_else(|| "definition has no catalog identity".to_owned())?;
    let portable = schema_types::PortableSchemaId::from_catalog(catalog, schema.to_wire())?;
    Ok(portable.as_str().to_owned())
}
