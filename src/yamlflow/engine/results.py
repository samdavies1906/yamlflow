"""What a run returns: per-stage timings, per-job status and every output."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from yamlflow.model.workflow import WorkflowConfig

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


JobStatus = Literal["succeeded", "failed", "skipped"]


@dataclass
class StageRun:
    job: str
    name: str
    category: str
    type: str
    seconds: float
    rows: int | None = None


@dataclass
class JobRun:
    name: str
    status: JobStatus
    seconds: float = 0.0
    error: BaseException | None = None


@dataclass
class PostActionRun:
    name: str
    type: str
    status: Literal["succeeded", "failed"]
    seconds: float = 0.0
    error: BaseException | None = None


@dataclass
class WorkflowResult:
    workflow: WorkflowConfig
    # "job.stage" -> DataFrame for every stage that ran
    outputs: dict[str, DataFrame] = field(default_factory=dict)
    temp_tables: dict[str, DataFrame] = field(default_factory=dict)
    runs: list[StageRun] = field(default_factory=list)
    jobs: dict[str, JobRun] = field(default_factory=dict)
    post_actions: list[PostActionRun] = field(default_factory=list)
    spark: SparkSession | None = None

    def summary(self, post_actions: bool = True) -> str:
        """Each job's status and time, with a line per stage (rows where counted), then
        each post action's (unless ``post_actions`` is False)."""
        lines = []
        for job in self.workflow.jobs:
            run = self.jobs.get(job.name)
            if run is None:
                continue
            lines.append(f"{job.name}  [{run.status}]  {run.seconds:.2f}s")
            for r in (r for r in self.runs if r.job == job.name):
                rows = f"{r.rows:>12,}" if r.rows is not None else " " * 12
                lines.append(f"  {r.category:9} {r.name:30} {r.type:12} {rows}  {r.seconds:7.2f}s")
        if post_actions and self.post_actions:
            lines.append("post actions")
            for a in self.post_actions:
                lines.append(f"  {a.name:40} {a.type:12} [{a.status}]  {a.seconds:7.2f}s")
        return "\n".join(lines)

    def output(self, job: str) -> DataFrame:
        """A job's output: what its loads received (its last transform)."""
        stage = self.workflow.job(job).output_stage
        if stage is None:
            raise KeyError(f"job {job!r} has no single output stage")
        return self.outputs[f"{job}.{stage}"]

    @property
    def final(self) -> DataFrame | None:
        """Output of the last job (in file order) that ran."""
        for job in reversed(self.workflow.jobs):
            if self.jobs.get(job.name) and self.jobs[job.name].status == "succeeded":
                try:
                    return self.output(job.name)
                except KeyError:
                    return None
        return None

    def __getitem__(self, key: str) -> DataFrame:
        """``result["job.stage"]`` or ``result["temp_table"]``."""
        if key in self.outputs:
            return self.outputs[key]
        if key in self.temp_tables:
            return self.temp_tables[key]
        raise KeyError(f"no stage output or temp table {key!r} (use 'job.stage' for stages)")
