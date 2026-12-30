"""Load workflow YAML from a local path or S3 URI and resolve ``${...}`` variables.

Variable resolution order (first hit wins):
    1. ``variables`` passed to :func:`start_workflow` / ``--var`` on the CLI
    2. the ``variables:`` block of the YAML file
    3. environment variables
    4. an inline default: ``${NAME:-default}``

Use ``$${...}`` to emit a literal ``${...}`` (e.g. for Spark SQL variables).
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yaml
from pydantic import ValidationError

from yamlflow.errors import ConfigError, describe_validation_error
from yamlflow.model.workflow import WorkflowConfig

_VAR = re.compile(r"(\$?)\$\{([A-Za-z_][A-Za-z0-9_.]*)(?::-(.*?))?\}")


_S3_SCHEMES = {"s3", "s3a", "s3n"}


class _Yaml12Loader(yaml.SafeLoader):
    """SafeLoader with YAML 1.2 booleans: only true/false (any case) are booleans.

    YAML 1.1 also treats on/off/yes/no as booleans, which silently turns
    ``join: {on: [id]}`` into ``{True: [id]}`` and ``country: NO`` into False.
    """


_Yaml12Loader.yaml_implicit_resolvers = {
    ch: [(tag, rx) for tag, rx in resolvers if tag != "tag:yaml.org,2002:bool"]
    for ch, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_Yaml12Loader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)


def read_text(location: str | os.PathLike[str]) -> str:
    """Return the contents of a local file or an ``s3://bucket/key`` object."""
    loc = str(location)
    parsed = urlparse(loc)
    if parsed.scheme in _S3_SCHEMES:
        return _read_s3(parsed.netloc, parsed.path.lstrip("/"))
    if parsed.scheme not in ("", "file"):
        raise ConfigError(f"unsupported config location scheme {parsed.scheme!r}: {loc}")
    path = Path(parsed.path if parsed.scheme == "file" else loc).expanduser()
    if not path.is_file():
        raise ConfigError(f"workflow file not found: {path}")
    return path.read_text(encoding="utf-8")


def _read_s3(bucket: str, key: str) -> str:
    import boto3  # imported lazily: only needed for S3 configs

    # boto3 honours AWS_ENDPOINT_URL, so this works against local S3 mocks too.
    client = boto3.client("s3")
    try:
        obj = client.get_object(Bucket=bucket, Key=key)
    except Exception as exc:  # botocore raises a zoo of exception types
        raise ConfigError(f"could not read s3://{bucket}/{key}: {exc}") from exc
    return obj["Body"].read().decode("utf-8")


def interpolate(
    value: Any, lookup: Mapping[str, Any], *, where: str = "", strict: bool = True
) -> Any:
    """Recursively substitute ``${VAR}`` references inside strings, lists and dicts.

    With ``strict=False`` an undefined variable that has no default is left as written,
    so the designer can validate a file without the runtime environment.
    """
    if isinstance(value, dict):
        return {
            k: interpolate(v, lookup, where=f"{where}.{k}" if where else k, strict=strict)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            interpolate(v, lookup, where=f"{where}[{i}]", strict=strict)
            for i, v in enumerate(value)
        ]
    if not isinstance(value, str):
        return value

    # A string that is exactly one reference keeps the variable's type (int, bool, list...).
    whole = _VAR.fullmatch(value)
    if whole and not whole.group(1):
        return _resolve(whole, lookup, where, strict)

    def repl(m: re.Match[str]) -> str:
        if m.group(1):  # escaped: $${X} -> ${X}
            return m.group(0)[1:]
        return str(_resolve(m, lookup, where, strict))

    return _VAR.sub(repl, value)


def _resolve(m: re.Match[str], lookup: Mapping[str, Any], where: str, strict: bool) -> Any:
    name, default = m.group(2), m.group(3)
    if name in lookup:
        return lookup[name]
    if default is not None:
        return default
    if not strict:
        return m.group(0)
    raise ConfigError(f"undefined variable ${{{name}}} at {where or '<root>'}")


def load_yaml(text: str) -> dict[str, Any]:
    """Parse workflow YAML (YAML 1.2 booleans) without interpolating or validating it."""
    try:
        raw = yaml.load(text, Loader=_Yaml12Loader)  # noqa: S506 (safe loader)
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("workflow YAML must be a mapping at the top level")
    return raw


def parse_workflow(
    text: str, variables: Mapping[str, Any] | None = None, *, strict: bool = True
) -> WorkflowConfig:
    """Interpolate ``${NAME:-default}`` from ``variables`` (e.g. ``--var``) then the
    environment, and validate. With ``strict=False`` unresolved references stay as
    written and the environment is ignored (the designer)."""
    raw = load_yaml(text)
    env = dict(os.environ) if strict else {}
    lookup: dict[str, Any] = {**env, **dict(variables or {})}
    resolved = interpolate(raw, lookup, strict=strict)

    try:
        return WorkflowConfig.model_validate(resolved)
    except ValidationError as exc:
        raise ConfigError.of(describe_validation_error(exc)) from exc


def load_workflow(
    location: str | os.PathLike[str], variables: Mapping[str, Any] | None = None
) -> WorkflowConfig:
    """Read, interpolate and validate a workflow file."""
    return parse_workflow(read_text(location), variables)
