"""Base class every stage type derives from."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Any, ClassVar

from pydantic import BeforeValidator, ConfigDict, ValidationError

from yamlflow.errors import ConfigError, describe_validation_error
from yamlflow.rules import RuledModel


def _listify(v: Any) -> Any:
    return [v] if isinstance(v, str) else v


Names = Annotated[list[str], BeforeValidator(_listify)]
"""A list of names, e.g. columns. One name can be written on its own: `by: id`."""

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from yamlflow.engine.context import PipelineContext
    from yamlflow.model.workflow import StageConfig, WorkflowConfig


class StageOptions(RuledModel):
    """Base for stage option models. Unknown keys are rejected to catch typos early.

    Cross-field rules (mutually exclusive groups, options that only apply in some modes)
    go in ``rules``; see :mod:`yamlflow.rules`. They are enforced here and shown live in
    the designer.
    """

    # Docstrings under fields become their descriptions (shown in the designer UI).
    model_config = ConfigDict(extra="forbid", populate_by_name=True, use_attribute_docstrings=True)


class Stage:
    """A pipeline step: takes zero or more DataFrames and returns one DataFrame.

    Subclass :class:`Extract`, :class:`Transform` or :class:`Load`, set ``Options``
    (a :class:`StageOptions` model validating the stage's YAML options) and implement
    :meth:`run`. Transforms may override ``min_inputs`` / ``max_inputs`` (``None`` =
    unbounded). Loads return the DataFrame they wrote.
    """

    category: ClassVar[str] = ""
    type_name: ClassVar[str] = ""
    Options: ClassVar[type[StageOptions]] = StageOptions
    min_inputs: ClassVar[int] = 1
    max_inputs: ClassVar[int | None] = 1

    def __init__(self, config: StageConfig, options: StageOptions):
        self.config = config
        self.options = options

    @property
    def name(self) -> str:
        return self.config.name

    # -- construction -----------------------------------------------------------------
    @classmethod
    def prepare_options(cls, raw: dict[str, Any], workflow: WorkflowConfig) -> dict[str, Any]:
        """Hook to rewrite raw options before validation (e.g. expand a named connection)."""
        return raw

    @classmethod
    def from_config(cls, config: StageConfig, workflow: WorkflowConfig) -> Stage:
        where = f"{cls.category} {config.name!r} ({config.type})"
        # Report every problem with the stage at once, not just the first one found.
        problems = []
        if (count := cls.check_input_count(config.inputs)) is not None:
            problems.append(f"{where}: {count}")
        raw = cls.prepare_options(dict(config.options), workflow)
        try:
            options = cls.Options.model_validate(raw)
        except ValidationError as exc:
            problems += [f"{where}: {p}" for p in describe_validation_error(exc)]
            raise ConfigError.of(problems) from exc
        if problems:
            raise ConfigError.of(problems)
        return cls(config, options)

    @classmethod
    def describe_inputs(cls) -> str:
        """How many inputs this type takes, in words."""
        lo, hi = cls.min_inputs, cls.max_inputs
        if hi == 0:
            return "takes no input"
        if hi is None:
            return "takes any number of inputs" if lo == 0 else f"takes {lo} or more inputs"
        if lo == hi:
            return f"takes exactly {lo} input{'s' if lo != 1 else ''}"
        return f"takes {lo} to {hi} inputs"

    @classmethod
    def check_input_count(cls, inputs: list[str] | None) -> str | None:
        """Problem with an explicit ``input:`` list's length, or None."""
        if inputs is None or cls.max_inputs == 0:
            return None
        n = len(inputs)
        if n < cls.min_inputs or (cls.max_inputs is not None and n > cls.max_inputs):
            hint = ""
            if cls.category == "transform" and cls.max_inputs == 1 and n > 1:
                hint = "; to combine stages use join, union or sql first"
            if cls.category == "load" and n > 1:
                hint = "; a load writes one DataFrame, so add one load per stage"
            return f"{cls.describe_inputs()}, got {n}{hint}"
        return None

    takes_previous: ClassVar[bool | None] = None
    """With no ``input:``, does this stage receive the previous stage's output?
    ``None`` (the default) means: yes if it needs at least one input."""

    @classmethod
    def reads_previous(cls) -> bool:
        """``takes_previous`` resolved; a class-level question, so no instance needed."""
        return cls.min_inputs > 0 if cls.takes_previous is None else cls.takes_previous

    def session_conf(self) -> dict[str, str]:
        """Spark settings this stage needs on the session (e.g. an inline Iceberg catalog).

        Applied when yamlflow builds the session, and set at run time on a session it was
        given (where static settings must already be configured).
        """
        return {}

    # -- execution --------------------------------------------------------------------
    def run(self, ctx: PipelineContext, inputs: list[DataFrame]) -> DataFrame:
        raise NotImplementedError

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.name!r}>"


class Extract(Stage):
    """Reads data from somewhere. Takes no inputs."""

    min_inputs = 0
    max_inputs = 0
    takes_previous = False


class Transform(Stage):
    """Turns one (or more) DataFrames into another."""


class Load(Stage):
    """Writes its input somewhere and returns it unchanged."""

    min_inputs = 1
    max_inputs = 1

    def destination(self, ctx: PipelineContext) -> str | None:
        """Where this load writes, in a few words, for the log."""
        return None

    def counts_rows(self) -> bool:
        """
        True if run() always writes its input in exactly one Spark action (or fails), so
        the runner can count the rows as they are written, at no extra cost. A load that
        may skip writing must say False: the count would wait for a write that never comes.
        """
        return False
