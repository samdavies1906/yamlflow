"""Declarative cross-field rules for option models.

A model lists its rules once, in ``rules``. The same declaration is

* **enforced** by validation (the engine rejects a config that breaks one), and
* **published** in the model's JSON Schema as ``x-rules``. The designer reads that to
  show and hide fields as you type, so the web app holds no per-stage logic.

Rules:

``OneOf(("url",), ("host", "port", "database"), required=True)``
    The groups are mutually exclusive: fields from at most one group may be given.
    With ``required=True``, exactly one group must be used. Add ``when={...}`` to make
    that requirement conditional, e.g. ``OneOf(("user", "password"), ("secret",),
    required=True, when={"type": ["basic"]})``.
``AnyOf("min", "max")``
    At least one of the fields must be given.
``OnlyWhen(("merge_keys",), when={"mode": ["merge"]})``
    The fields are only allowed when the condition holds.
``RequiredWhen(("merge_keys",), when={"mode": ["merge"]})``
    The fields must be given when the condition holds.

A condition maps a field to the values that satisfy it, to ``GIVEN``, which means
any value is set: ``{"partition_column": GIVEN}``, or to ``NOT_GIVEN``, which means it
is not set. A field counts as *given* when it
is set explicitly in the config and is not empty. A condition on values uses the
field's effective value, so defaults count.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from pydantic import BaseModel, ConfigDict, model_validator


class _Given:
    def __repr__(self) -> str:
        return "GIVEN"


GIVEN = _Given()
"""Condition value: "this field has any value"."""


class _NotGiven:
    def __repr__(self) -> str:
        return "NOT_GIVEN"


NOT_GIVEN = _NotGiven()
"""Condition value: "this field is not set"."""


def _fmt(names: Iterable[str]) -> str:
    return "/".join(f"`{n}`" for n in names)


def _holds(m: RuledModel, when: Mapping[str, Any]) -> bool:
    for name, allowed in when.items():
        if allowed is GIVEN:
            if not m.is_given(name):
                return False
        elif allowed is NOT_GIVEN:
            if m.is_given(name):
                return False
        elif getattr(m, name) not in allowed:
            return False
    return True


def _describe(when: Mapping[str, Any]) -> str:
    parts = []
    for name, allowed in when.items():
        if allowed is GIVEN:
            parts.append(f"`{name}` is set")
        elif allowed is NOT_GIVEN:
            parts.append(f"`{name}` is not set")
        else:
            vals = " or ".join(repr(v) if not isinstance(v, str) else v for v in allowed)
            parts.append(f"`{name}` is {vals}")
    return " and ".join(parts)


def _when_json(when: Mapping[str, Any]) -> dict[str, Any]:
    def one(v: Any) -> Any:
        if v is GIVEN or v is NOT_GIVEN:
            return {"given": v is GIVEN}
        return list(v)

    return {k: one(v) for k, v in when.items()}


@dataclass(frozen=True)
class OneOf:
    groups: tuple[tuple[str, ...], ...]
    required: bool = False
    when: Mapping[str, Any] | None = None

    def __init__(
        self,
        *groups: tuple[str, ...] | str,
        required: bool = False,
        when: Mapping[str, Any] | None = None,
    ):
        object.__setattr__(
            self, "groups", tuple((g,) if isinstance(g, str) else tuple(g) for g in groups)
        )
        object.__setattr__(self, "required", required)
        object.__setattr__(self, "when", dict(when) if when else None)

    def fields(self) -> set[str]:
        return {f for g in self.groups for f in g} | set(self.when or {})

    def check(self, m: RuledModel) -> str | None:
        used = [g for g in self.groups if any(m.is_given(f) for f in g)]
        names = " or ".join(_fmt(g) for g in self.groups)
        if len(used) > 1:
            return f"give either {names}, not more than one"
        if self.required and not used and (not self.when or _holds(m, self.when)):
            suffix = f" when {_describe(self.when)}" if self.when else ""
            return f"give {names}{suffix}"
        return None

    def to_json(self) -> dict[str, Any]:
        out = {
            "kind": "one_of",
            "groups": [list(g) for g in self.groups],
            "required": self.required,
        }
        if self.when:
            out["when"] = _when_json(self.when)
        return out


@dataclass(frozen=True)
class AnyOf:
    names: tuple[str, ...]

    def __init__(self, *names: str):
        object.__setattr__(self, "names", tuple(names))

    def fields(self) -> set[str]:
        return set(self.names)

    def check(self, m: RuledModel) -> str | None:
        if not any(m.is_given(f) for f in self.names):
            return f"give at least one of {_fmt(self.names)}"
        return None

    def to_json(self) -> dict[str, Any]:
        return {"kind": "any_of", "fields": list(self.names)}


@dataclass(frozen=True)
class _Conditional:
    names: tuple[str, ...]
    when: Mapping[str, Any]

    def __init__(self, names: Iterable[str] | str, when: Mapping[str, Any]):
        object.__setattr__(self, "names", (names,) if isinstance(names, str) else tuple(names))
        object.__setattr__(self, "when", dict(when))

    def fields(self) -> set[str]:
        return set(self.names) | set(self.when)

    def holds(self, m: RuledModel) -> bool:
        return _holds(m, self.when)

    def describe_when(self) -> str:
        return _describe(self.when)

    def when_json(self) -> dict[str, Any]:
        return _when_json(self.when)


class OnlyWhen(_Conditional):
    def check(self, m: RuledModel) -> str | None:
        if self.holds(m):
            return None
        extra = [f for f in self.names if m.is_given(f)]
        if extra:
            return f"{_fmt(extra)} only applies when {self.describe_when()}"
        return None

    def to_json(self) -> dict[str, Any]:
        return {"kind": "only_when", "fields": list(self.names), "when": self.when_json()}


class RequiredWhen(_Conditional):
    def check(self, m: RuledModel) -> str | None:
        if not self.holds(m):
            return None
        missing = [f for f in self.names if not m.is_given(f)]
        if missing:
            return f"{_fmt(missing)} is required when {self.describe_when()}"
        return None

    def to_json(self) -> dict[str, Any]:
        return {"kind": "required_when", "fields": list(self.names), "when": self.when_json()}


Rule = OneOf | AnyOf | OnlyWhen | RequiredWhen


def _rename(obj: Any, names: Mapping[str, str]) -> Any:
    """Swap Python field names for their YAML aliases in a rule's JSON."""
    if isinstance(obj, list):
        return [_rename(x, names) for x in obj]
    if isinstance(obj, dict):
        return {names.get(k, k): _rename(v, names) for k, v in obj.items()}
    return names.get(obj, obj) if isinstance(obj, str) else obj


def _schema_extra(schema: dict[str, Any], cls: type[RuledModel]) -> None:
    rules = cls.all_rules()
    if rules:
        names = {k: f.alias for k, f in cls.model_fields.items() if f.alias}
        schema["x-rules"] = [
            {
                "kind": r.to_json()["kind"],
                **_rename({k: v for k, v in r.to_json().items() if k != "kind"}, names),
            }
            for r in rules
        ]


class RuledModel(BaseModel):
    """Base for models with cross-field ``rules`` (see module docs)."""

    model_config = ConfigDict(json_schema_extra=_schema_extra)
    rules: ClassVar[tuple[Rule, ...]] = ()

    @classmethod
    def all_rules(cls) -> list[Rule]:
        """Rules declared on this class and its bases."""
        out: list[Rule] = []
        for klass in reversed(cls.__mro__):
            for rule in klass.__dict__.get("rules", ()):
                if rule not in out:
                    out.append(rule)
        return out

    def is_given(self, name: str) -> bool:
        if name not in self.model_fields_set:
            return False
        return getattr(self, name) not in (None, "", [], {})

    @model_validator(mode="after")
    def _apply_rules(self):
        problems = [p for r in self.all_rules() if (p := r.check(self))]
        if problems:
            raise ValueError("; ".join(problems))
        return self

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        # Catch typos in rule declarations at import time, not at config time.
        known = set(cls.model_fields)
        for rule in cls.all_rules():
            unknown = rule.fields() - known
            if unknown:
                raise TypeError(f"{cls.__name__}.rules refers to unknown field(s) {unknown}")
