from __future__ import annotations


class YamlflowError(Exception):
    """Base class for all framework errors."""


class ConfigError(YamlflowError):
    """The workflow YAML is missing, malformed or fails validation.

    ``problems`` lists each issue as one short line (the designer shows them separately).
    """

    def __init__(self, message: str, problems: list[str] | None = None):
        super().__init__(message)
        self.problems = problems or [message]

    @classmethod
    def of(cls, problems: list[str]) -> ConfigError:
        return cls("\n".join(problems), problems)


def describe_validation_error(exc) -> list[str]:
    """Pydantic ValidationError -> ``["field.path: message", ...]`` without the noise."""
    out = []
    for err in exc.errors():
        loc = ""
        for part in err.get("loc", ()):
            loc += f"[{part}]" if isinstance(part, int) else (f".{part}" if loc else str(part))
        msg = err.get("msg", "").removeprefix("Value error, ")
        out.append(f"{loc}: {msg}" if loc else msg)
    return out


class StageError(YamlflowError):
    """A stage failed while running."""

    def __init__(self, stage: str, message: str):
        self.stage = stage
        super().__init__(f"stage {stage!r} failed: {message}")


class ValidationFailed(YamlflowError):
    """A data-quality check in a ``validate`` stage did not pass."""
