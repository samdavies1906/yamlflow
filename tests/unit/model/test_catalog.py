"""The catalog behind the designer and docs: complete, documented, plain."""


def test_no_stage_option_clashes_with_common_stage_keys():
    """Options sit inline next to name/type/input/..., so they must not share a name."""
    from yamlflow.model.catalog import option_key_clashes

    assert option_key_clashes() == []


def test_every_stage_and_option_is_documented():
    """The designer shows these docs; an undocumented stage or option fails CI."""
    from yamlflow.model.catalog import stage_catalog

    missing = []
    for category, entries in stage_catalog().items():
        for e in entries:
            if not e["title"] or e["title"] == e["type"]:
                missing.append(f"{category}.{e['type']} (class docstring)")
            for prop, spec in e["schema"].get("properties", {}).items():
                if not spec.get("description"):
                    missing.append(f"{category}.{e['type']}.{prop}")
    assert missing == []


def test_input_limits_published_for_designer():
    from yamlflow.model.catalog import stage_catalog

    cat = {(c, e["type"]): e["inputs"] for c, es in stage_catalog().items() for e in es}
    assert cat[("transform", "rename")] == {"min": 1, "max": 1, "text": "takes exactly 1 input"}
    assert cat[("transform", "union")]["text"] == "takes 2 or more inputs"
    assert cat[("transform", "python")]["max"] is None
    assert cat[("load", "s3")]["max"] == 1


def test_designer_texts_are_plain_and_complete():
    """Every text the designer and docs site show is plain (neither renders markdown/RST)
    and present."""
    from yamlflow.model.catalog import designer_catalog

    problems = []

    def plain(text, where):
        if isinstance(text, str) and "`" in text:
            problems.append(f"{where}: {text!r}")

    def walk(schema, where):
        if not isinstance(schema, dict):
            return
        plain(schema.get("description"), where)
        for prop, spec in (schema.get("properties") or {}).items():
            if prop != "type" and not (isinstance(spec, dict) and spec.get("description")):
                problems.append(f"{where}.{prop}: no description")
            walk(spec, f"{where}.{prop}")
        for name, sub in (schema.get("$defs") or {}).items():
            walk(sub, f"{where}<{name}>")
        for key in ("anyOf", "oneOf", "allOf"):
            for i, sub in enumerate(schema.get(key) or []):
                walk(sub, f"{where}.{key}[{i}]")
        walk(schema.get("items"), f"{where}[]")

    cat = designer_catalog()
    for category, entries in cat["stages"].items():
        for e in entries:
            where = f"{category}.{e['type']}"
            plain(e["title"], where)
            plain(e["description"], where)
            walk(e["schema"], where)
    for key in ("stage_fields", "job_fields", "workflow_fields"):
        walk(cat[key], key)
    for key, schema in cat["structure"].items():  # the docs site's file-structure pages
        walk(schema, f"structure.{key}")
    assert problems == []
