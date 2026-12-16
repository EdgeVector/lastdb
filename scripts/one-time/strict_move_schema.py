"""Declare-form conversion for the one-time home move: listing definition -> DatabasesSchema."""

# Members a pre-map listing definition may carry. A current declare takes a `fields` map only
# (`DatabasesSchema` in contracts/lastdb_api/src/schema_def.rs); side maps become DeclaredField
# members (#2591).
LISTING_DEFINITION = {
    "name", "descriptive_name", "purpose_statement", "schema_type", "record_keys", "file_required",
    "fields", "field_classifications", "field_descriptions", "field_interest_categories",
    "field_types", "field_keys", "field_hashes", "field_versions", "field_declarations",
}
# What an old listing definition also carries and a declaration does not: the node computes the
# identity and takes the owner app from the request.
COMPUTED = {"identity_hash", "identity_hash_algo_version", "owner_app_id"}
# Old list-form side map -> DeclaredField member.
FIELD_SIDE = {
    "field_types": "type", "field_keys": "key", "field_descriptions": "description",
    "field_classifications": "classifications", "field_interest_categories": "interest_category",
    "field_versions": "version",
}


def fields_map(name, old, fields):
    """Build the DeclaredField map from a listing's fields list and side maps."""
    field_map = {}
    for field in fields or []:
        entry = {}
        for side, member in FIELD_SIDE.items():
            values = old.get(side) or {}
            if field in values:
                entry[member] = values[field]
        if "type" not in entry:
            raise RuntimeError(f"{name}: field {field!r} has no type in the listing")
        field_map[field] = entry
    return field_map


def strict_definition(name, old):
    """The current declare form of one old listing definition.

    The old form carried `record_keys.alternates`, always empty on a pre-strict home (named
    alternate keys are declared as field marks in `field_keys`); anything else with no strict
    form is refused, never dropped. A `fields` list plus side maps becomes a `fields` map.
    """
    unknown = sorted(set(old) - LISTING_DEFINITION - COMPUTED)
    if unknown:
        raise RuntimeError(f"{name}: the definition has members with no strict form: {unknown}")
    keys = dict(old.get("record_keys") or {})
    alternates = keys.pop("alternates", None)
    if alternates:
        raise RuntimeError(
            f"{name}: record_keys.alternates is not empty ({sorted(alternates)}); it has no strict form"
        )
    if set(keys) != {"primary"}:
        raise RuntimeError(
            f"{name}: record_keys has members with no strict form: {sorted(set(keys) - {'primary'})}"
        )
    fields = old.get("fields")
    field_map = fields if isinstance(fields, dict) else fields_map(name, old, fields)
    new = {"name": old["name"], "record_keys": keys, "fields": field_map}
    for opt in ("descriptive_name", "purpose_statement"):
        if old.get(opt):
            new[opt] = old[opt]
    if old.get("file_required"):
        new["file_required"] = True
    return new
