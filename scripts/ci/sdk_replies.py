"""Every object an SDK reads in a reply is open (additionalProperties true)."""


def _refs(node, out):
    if isinstance(node, dict):
        ref = node.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/components/schemas/"):
            out.add(ref.rsplit("/", 1)[1])
        for value in node.values():
            _refs(value, out)
    elif isinstance(node, list):
        for value in node:
            _refs(value, out)


def _closed_objects(schema, where, found):
    if not isinstance(schema, dict):
        return
    if schema.get("x-lastdb-open"):
        # An open enum: the SDK accepts any string or one-key object it does not name.
        return
    if "properties" in schema and schema.get("additionalProperties") is False:
        found.append(where)
    for name, field in schema.get("properties", {}).items():
        _closed_objects(field, f"{where}.{name}", found)
    for key in ("items", "additionalProperties"):
        _closed_objects(schema.get(key), f"{where}.{key}", found)
    for key in ("oneOf", "anyOf", "allOf", "prefixItems"):
        for i, variant in enumerate(schema.get(key, [])):
            _closed_objects(variant, f"{where}.{key}[{i}]", found)


def check_tolerant_replies(doc, label, fail):
    """Old readers ignore unknown fields (decision-2026-12-14-lastdb-freeze-once-additive-only-tolerant-readers).

    Every object a success reply or a refusal reaches is open, so a newer node may add a member
    and an older SDK still reads the reply. A request may stay closed.
    """
    schemas = (doc.get("components") or {}).get("schemas") or {}
    reached, todo = set(), set()
    for item in (doc.get("paths") or {}).values():
        for operation in item.values():
            if isinstance(operation, dict):
                _refs(operation.get("responses"), todo)
    _refs((doc.get("components") or {}).get("responses"), todo)
    while todo:
        name = todo.pop()
        if name in reached:
            continue
        reached.add(name)
        _refs(schemas.get(name), todo)
    found = []
    for name in sorted(reached):
        _closed_objects(schemas.get(name), name, found)
    if found:
        fail(label, "a reply object must be open (additionalProperties true): " + ", ".join(found))
