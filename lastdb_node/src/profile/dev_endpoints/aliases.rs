//! Keep the earlier explicit endpoint spelling without choosing between conflicting values.

pub(super) fn normalize(entry: &mut serde_json::Value) -> Result<(), &'static str> {
    let Some(fields) = entry.as_object_mut() else {
        return Ok(());
    };
    if let (Some(current), Some(legacy)) = (fields.get("cloud_api"), fields.get("exemem_api")) {
        if current != legacy {
            return Err("cloud_api conflicting_legacy_alias");
        }
        // Serde's alias accepts a legacy-only document. A matching pair is one value,
        // while leaving both names would make serde reject it as a duplicate field.
        fields.remove("exemem_api");
    }
    Ok(())
}
