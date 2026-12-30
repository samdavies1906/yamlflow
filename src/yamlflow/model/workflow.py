"""Pydantic models describing a workflow YAML file.

A workflow is one or more **jobs**. Each job is a complete pipeline with explicit
``extract``, ``transform`` (optional) and ``load`` sections. Jobs run in parallel unless
something orders them. A job hands data to others by loading it into a temp table
(``load: {type: temp}``), and they read it with ``extract: {type: temp}``, which also
makes them wait for the writer.

For a single job you can put ``extract/transform/load`` at the top level instead of
``jobs:``. That becomes one job named ``main``.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Discriminator,
    Field,
    Tag,
    field_validator,
    model_validator,
)

from yamlflow.actions import PostAction  # noqa: TC001 (pydantic needs it at runtime)

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


Category = Literal["extract", "transform", "load"]


CATEGORIES: tuple[Category, ...] = ("extract", "transform", "load")


def _check_identifier(v: str, what: str) -> str:
    if not _IDENTIFIER.match(v):
        raise ValueError(
            f"{what} name {v!r} must be a valid identifier (letters, digits, underscore) "
            "because it is also registered as a SQL temp view"
        )
    return v


_STAGE_KEYS = {
    "name",
    "type",
    "description",
    "input",
    "options",
    "cache",
    "log_count",
    "log_schema",
}


class StageConfig(BaseModel):
    """One stage of a job.

    A stage has a type and that type's options. The options can sit next to type, or
    under options.
    """

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    name: str | None = None
    """
    How later stages and SQL refer to this stage's data. Required for extracts; others
    default to transform_1, load_1 and so on.
    """
    type: str
    """The stage type, for example s3 or sql. Each section lists the types it accepts."""
    description: str | None = None
    """A note on what this stage does."""
    input: str | list[str] | None = None
    """
    Earlier stage(s) of this job that this stage reads. Leave empty for the default: a
    transform reads the previous stage, and a load reads the job's last transform.
    """
    options: dict[str, Any] = Field(default_factory=dict)
    """
    The stage's options, if you prefer them in their own block rather than next to type.
    """
    cache: bool = False
    """Keep this stage's output in Spark's cache, for when several later stages read it."""
    log_count: bool = False
    """Log the number of rows after this stage. Costs an extra pass over the data."""
    log_schema: bool = False
    """Log the columns and their types after this stage. Free: it reads no data."""

    @model_validator(mode="before")
    @classmethod
    def _gather_options(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        extras = {k: v for k, v in data.items() if k not in _STAGE_KEYS}
        if not extras:
            return data
        nested = data.get("options") or {}
        clash = set(extras) & set(nested)
        if clash:
            raise ValueError(f"option(s) {sorted(clash)} given both inline and under `options:`")
        base = {k: v for k, v in data.items() if k in _STAGE_KEYS}
        return {**base, "options": {**nested, **extras}}

    @field_validator("name")
    @classmethod
    def _valid_name(cls, v: str | None) -> str | None:
        return None if v is None else _check_identifier(v, "stage")

    @property
    def inputs(self) -> list[str] | None:
        if self.input is None:
            return None
        return [self.input] if isinstance(self.input, str) else list(self.input)


class JobConfig(BaseModel):
    """A job: one complete extract, transform and load pipeline.

    Every job extracts something and loads something. To hand data to a job in a later
    step, load it into a temp table and read it there with a temp extract.
    """

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    name: str
    """Name of the job (letters, digits and underscores)."""
    description: str | None = None
    """A note on what this job does."""
    cache: bool | Literal["auto"] = "auto"
    """
    Keep the job's output in Spark's cache so its transforms run once rather than once
    per load. auto does this when two or more loads read it.
    """
    parallel_loads: bool = True
    """Run the job's loads at the same time instead of one after another."""
    extract: list[StageConfig]
    """Where the data comes from. Each extract needs a name."""
    transform: list[StageConfig] = Field(default_factory=list)
    """Steps that reshape the data, in order. Optional."""
    load: list[StageConfig]
    """Where the result goes. Every load gets the job's output unless it names an input."""

    @field_validator("name")
    @classmethod
    def _valid_name(cls, v: str) -> str:
        return _check_identifier(v, "job")

    @field_validator("extract", "load")
    @classmethod
    def _not_empty(cls, v: list[StageConfig], info) -> list[StageConfig]:
        if not v:
            raise ValueError(
                f"a job needs at least one {info.field_name} stage (a job is a complete "
                "extract -> transform -> load pipeline)"
            )
        return v

    @model_validator(mode="after")
    def _check_stages(self) -> JobConfig:
        for i, s in enumerate(self.extract, 1):
            if s.name is None:
                raise ValueError(
                    f"job {self.name!r}: extract #{i} ({s.type}) needs a `name`; it is how "
                    "transforms, loads and SQL refer to the data"
                )
        for category in ("transform", "load"):
            for i, s in enumerate(getattr(self, category), 1):
                if s.name is None:
                    s.name = f"{category}_{i}"

        seen: set[str] = set()
        for category, stage in self.stages():
            if stage.name in seen:
                raise ValueError(f"job {self.name!r}: stage name {stage.name!r} is used twice")
            if category == "extract" and stage.input is not None:
                raise ValueError(
                    f"job {self.name!r}: extract {stage.name!r} cannot have `input:`; to read "
                    "another job's data, load it there with `type: temp` and extract it here "
                    "with `type: temp`"
                )
            for ref in stage.inputs or []:
                if ref not in seen:
                    later = any(s.name == ref for _, s in self.stages())
                    raise ValueError(
                        f"job {self.name!r}: stage {stage.name!r} reads {ref!r}, which "
                        + ("comes later in the job" if later else "is not a stage of this job")
                    )
            seen.add(stage.name)
        return self

    def stages(self) -> list[tuple[Category, StageConfig]]:
        return [(c, s) for c in CATEGORIES for s in getattr(self, c)]

    def input_plan(self, takes_previous: Callable[[str, str], bool]) -> dict[str, list[str]]:
        """What every transform and load reads, with defaults filled in.

        This is the single definition of input wiring: the engine runs it and the
        designer shows it. ``takes_previous(category, type)`` says whether a stage type
        with no ``input:`` reads the previous stage (``Stage.reads_previous``).
        An empty list means the stage gets no input.
        """
        plan: dict[str, list[str]] = {}
        last = self.extract[0].name if len(self.extract) == 1 else None
        for s in self.transform:
            if s.inputs is not None:
                plan[s.name] = s.inputs
            elif takes_previous("transform", s.type) and last is not None:
                plan[s.name] = [last]
            else:
                plan[s.name] = []
            last = s.name
        output = self.output_stage
        for s in self.load:
            plan[s.name] = s.inputs if s.inputs is not None else ([output] if output else [])
        return plan

    @property
    def output_stage(self) -> str | None:
        """The stage whose DataFrame loads receive by default: the last transform,
        or the only extract when there are no transforms."""
        if self.transform:
            return self.transform[-1].name
        return self.extract[0].name if len(self.extract) == 1 else None

    def temp_tables(self, category: Category) -> list[str]:
        """Temp tables this job writes (``load``) or reads (``extract``)."""
        return [
            s.options["table"]
            for s in getattr(self, category)
            if s.type == "temp" and isinstance(s.options.get("table"), str)
        ]


class ParallelJobs(BaseModel):
    """A step whose jobs start together; the next step waits until all of them finish."""

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    parallel: list[JobConfig] = Field(min_length=1)
    """Jobs that run at the same time, sharing the cluster."""


def _step_kind(v: Any) -> str:
    if isinstance(v, ParallelJobs) or (isinstance(v, dict) and "parallel" in v):
        return "parallel"
    return "job"


Step = Annotated[
    Annotated[JobConfig, Tag("job")] | Annotated[ParallelJobs, Tag("parallel")],
    Discriminator(_step_kind),
]


class WorkflowConfig(BaseModel):
    """A workflow: jobs that run in the order they are written.

    Each item under jobs is a step: one job, or a parallel group of jobs that start
    together. A step starts when the one before it has finished.
    """

    model_config = ConfigDict(extra="forbid", use_attribute_docstrings=True)

    name: str
    """Name of the workflow. Also the Spark application name when yamlflow starts Spark."""
    description: str | None = None
    """A note on what the workflow does."""
    engine: str | None = None
    """The yamlflow version this file was written for, e.g. 1.4.0. The designer sets it.
    Running or validating with a different version gives a warning, not an error."""
    steps: list[Step] = Field(alias="jobs", min_length=1)
    """Steps, run top to bottom. Each step is one job, or a parallel group of jobs that
    start together; a step starts when the one above has finished."""
    post_actions: list[PostAction] = Field(default_factory=list)
    """
    Run in order once every job has succeeded, e.g. a message to an SNS topic or an
    email. They don't run when a job fails: report failures around the call that
    starts the workflow (see yamlflow run --alert-topic). If one fails, the others
    still run and the run then fails.
    """

    def engine_warning(self) -> str | None:
        """A warning when the file was written for another yamlflow version, else None."""
        from yamlflow import __version__

        if self.engine is None or self.engine.strip().lstrip("v") == __version__:
            return None
        return (
            f"this workflow was written for yamlflow {self.engine}, but this is yamlflow "
            f"{__version__}; options may differ between versions"
        )

    @property
    def jobs(self) -> list[JobConfig]:
        """Every job, in file order."""
        return [j for step in self.step_jobs() for j in step]

    def step_jobs(self) -> list[list[JobConfig]]:
        """The jobs of each step, in run order."""
        return [s.parallel if isinstance(s, ParallelJobs) else [s] for s in self.steps]

    def step_of(self, name: str) -> int:
        for i, step in enumerate(self.step_jobs()):
            if any(j.name == name for j in step):
                return i
        raise KeyError(name)

    @model_validator(mode="before")
    @classmethod
    def _single_job_shorthand(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        top = {c: data[c] for c in CATEGORIES if c in data}
        if not top:
            return data
        if "jobs" in data:
            raise ValueError("use either top-level extract/transform/load or `jobs:`, not both")
        rest = {k: v for k, v in data.items() if k not in CATEGORIES}
        return {**rest, "jobs": [{"name": "main", **top}]}

    @field_validator("post_actions")
    @classmethod
    def _unique_action_names(cls, v: list[PostAction]) -> list[PostAction]:
        seen: set[str] = set()
        for a in v:
            if a.name in seen:
                raise ValueError(f"post action name {a.name!r} is used twice")
            seen.add(a.name)
        return v

    @model_validator(mode="after")
    def _check_graph(self) -> WorkflowConfig:
        jobs = self.jobs
        if len({j.name for j in jobs}) != len(jobs):
            raise ValueError("job names must be unique")

        writers: dict[str, str] = {}
        for job in jobs:
            for table in job.temp_tables("load"):
                _check_identifier(table, "temp table")
                if table in writers:
                    raise ValueError(
                        f"temp table {table!r} is loaded by both {writers[table]!r} and "
                        f"{job.name!r}; each temp table has exactly one writer"
                    )
                writers[table] = job.name

        for job in jobs:
            for table in job.temp_tables("extract"):
                writer = writers.get(table)
                if writer is None:
                    known = ", ".join(sorted(writers)) or "none"
                    raise ValueError(
                        f"job {job.name!r} extracts temp table {table!r}, but no job loads "
                        f"it (temp tables: {known})"
                    )
                if writer == job.name:
                    raise ValueError(f"job {job.name!r} reads its own temp table {table!r}")
                ws, rs = self.step_of(writer), self.step_of(job.name)
                if ws >= rs:
                    where = "the same step as" if ws == rs else "a later step than"
                    raise ValueError(
                        f"job {job.name!r} reads temp table {table!r}, but {writer!r} (which "
                        f"loads it) is in {where} {job.name!r}; move {writer!r} to an earlier step"
                    )
        return self

    def writer(self, table: str) -> str | None:
        """The job that loads temp table ``table``."""
        return next((j.name for j in self.jobs if table in j.temp_tables("load")), None)

    def temp_readers(self, table: str) -> list[str]:
        return [j.name for j in self.jobs if table in j.temp_tables("extract")]

    def job(self, name: str) -> JobConfig:
        for j in self.jobs:
            if j.name == name:
                return j
        raise KeyError(name)

    def upstream(self, names: list[str]) -> list[str]:
        """``names`` plus every job whose temp tables they (transitively) read."""
        wanted: set[str] = set()
        stack = list(names)
        while stack:
            n = stack.pop()
            if n in wanted:
                continue
            wanted.add(n)
            stack.extend(w for t in self.job(n).temp_tables("extract") if (w := self.writer(t)))
        return [j.name for j in self.jobs if j.name in wanted]
