"""Identify additive actions before comparing two OpenAPI documents."""


def _members(schema):
    for kind in ("oneOf", "anyOf"):
        if set(schema) == {kind}:
            return schema[kind]
    return []


def _new_members(old, new, refs):
    """Keep old variants in order. Every added member must serve a new action."""
    before, after = _members(old), _members(new)
    if not before or old.keys() != new.keys():
        return False
    if [item for item in after if item in before] != before:
        return False
    extra = [item for item in after if item not in before]
    return (all(item in after for item in refs)
            and all(item in refs and extra.count(item) == 1 for item in extra))


def _extensions(old, new, prior, schemas):
    """Return the exact action tables and unions that can grow together."""
    requests, replies = "x-lastdb-action-requests", "x-lastdb-action-replies"
    if not old.get(requests) or not old.get(replies):
        return None
    keys = set(old[requests])
    added = set(new.get(requests, {})) - keys
    if not added or set(new.get(replies, {})) != keys | added:
        return None
    unions = []
    for table, field in ((requests, "x-lastdb-request"), (replies, "x-lastdb-reply")):
        if any(new[table].get(k) != v for k, v in old[table].items()):
            return None
        union = old[field]
        refs = [new[table][action] for action in added]
        if not _new_members(prior.get(union, {}), schemas.get(union, {}), refs):
            return None
        for action in added:
            ref = new[table][action]
            name = ref.get("$ref", "").rsplit("/", 1)[-1]
            if ref != {"$ref": f"#/components/schemas/{name}"} or name not in schemas:
                return None
            if table == requests:
                if schemas[name].get("type") != "object" or schemas[name].get("additionalProperties") is not False:
                    return None
                tag = schemas[name].get("properties", {}).get("action", {})
                if name in prior or tag.get("const") != action or "action" not in schemas[name].get("required", []):
                    return None
        unions.append(union)
    return unions


def normalize_action_additions(before, after):
    """Strip only linked additions from the private comparison copy of the head."""
    prior = before.get("components", {}).get("schemas", {})
    schemas = after.get("components", {}).get("schemas", {})
    for path, item in before.get("paths", {}).items():
        for method, old in item.items():
            new = after.get("paths", {}).get(path, {}).get(method)
            if not isinstance(old, dict) or not isinstance(new, dict):
                continue
            unions = _extensions(old, new, prior, schemas)
            if unions:
                for table in ("x-lastdb-action-requests", "x-lastdb-action-replies"):
                    new[table] = old[table]
                for union in unions:
                    schemas[union] = prior[union]
