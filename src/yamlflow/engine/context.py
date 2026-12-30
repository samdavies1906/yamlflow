from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from yamlflow.errors import YamlflowError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from yamlflow.model.workflow import WorkflowConfig


@dataclass
class RunState:
    """Shared by every job in one workflow run."""

    workflow: WorkflowConfig
    # One timestamp per run (UTC) so every `{ts}` placeholder in the run agrees.
    run_ts: datetime = field(default_factory=lambda: datetime.now(UTC))
    temp_tables: dict[str, DataFrame] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)


@dataclass
class PipelineContext:
    """What a stage sees: its job's SparkSession, the job's stage outputs, run state.

    Each job runs in its own Spark session (same cluster and cache, separate temp
    views), so stage names only need to be unique within a job and jobs cannot read
    each other's stages except through temp tables.
    """

    spark: SparkSession
    run: RunState
    job: str = "main"
    outputs: dict[str, DataFrame] = field(default_factory=dict)
    cached: list[DataFrame] = field(default_factory=list)
    """What the runner cached for this job, released when the job ends."""

    @property
    def workflow(self) -> WorkflowConfig:
        return self.run.workflow

    @property
    def run_ts(self) -> datetime:
        return self.run.run_ts

    def get(self, name: str) -> DataFrame:
        """Return the DataFrame produced by an earlier stage of this job."""
        try:
            return self.outputs[name]
        except KeyError:
            done = ", ".join(self.outputs) or "none yet"
            raise YamlflowError(
                f"job {self.job!r} has no output for stage {name!r} (completed: {done})"
            ) from None

    def publish_temp(self, table: str, df: DataFrame) -> None:
        with self.run.lock:
            self.run.temp_tables[table] = df
