"""Execute a workflow.

Each job is a full extract -> transform -> load pipeline. Jobs run in the steps the file
lists them in: each item under ``jobs:`` is one job, or a ``parallel:`` group whose jobs
start together, and a step starts when the previous one has finished. Each job has its
own Spark session (``newSession()``): the same SparkContext, executors and cache, but
separate temp views. Spark runs parallel jobs' actions concurrently under the FAIR
scheduler.

Inside a job: extracts run in order, transforms chain (each takes the previous stage's
output unless ``input:`` says otherwise), and loads all take the job's output (its last
transform) and run in parallel.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any

from yamlflow.engine.context import PipelineContext, RunState
from yamlflow.errors import StageError, YamlflowError
from yamlflow.model.loader import load_workflow
from yamlflow.model.workflow import WorkflowConfig
from yamlflow.stages.base import Load, Stage

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
from yamlflow.engine.build import BuiltJob, build_jobs, stage_conf
from yamlflow.engine.results import JobRun, StageRun, WorkflowResult

log = logging.getLogger("yamlflow")


# --------------------------------------------------------------------------- run
class _Runner:
    def __init__(
        self,
        workflow: WorkflowConfig,
        jobs: list[BuiltJob],
        spark: SparkSession,
        conf: dict[str, str] | None = None,
    ):
        self.workflow = workflow
        self.conf = conf or {}
        self.jobs = {j.config.name: j for j in jobs}
        self.spark = spark
        self.state = RunState(workflow=workflow)
        self.result = WorkflowResult(
            workflow=workflow, temp_tables=self.state.temp_tables, spark=spark
        )
        self._lock = threading.Lock()
        # Reader jobs still to finish, per temp table; the cache is released at zero.
        self.readers_left = {
            t: len([r for r in workflow.temp_readers(t) if r in self.jobs])
            for j in jobs
            for t in j.config.temp_tables("load")
        }

    # -- scheduling ----------------------------------------------------------------
    def run(self) -> WorkflowResult:
        """Run the steps in order; the jobs of a step all start at once."""
        steps = [
            [self.jobs[j.name] for j in step if j.name in self.jobs]
            for step in self.workflow.step_jobs()
        ]
        steps = [s for s in steps if s]
        log.info(
            "workflow %r: %d job(s) in %d step(s)", self.workflow.name, len(self.jobs), len(steps)
        )
        failed: list[tuple[str, BaseException]] = []
        skipped: list[str] = []
        width = max(len(s) for s in steps)
        with ThreadPoolExecutor(max_workers=width, thread_name_prefix="yamlflow-job") as pool:
            for n, step in enumerate(steps, 1):
                if failed:  # a failed step stops the workflow; later steps don't start
                    skipped += [j.config.name for j in step]
                    continue
                names = ", ".join(j.config.name for j in step)
                log.info("step %d/%d: %s", n, len(steps), names)
                futures = {pool.submit(self._run_job, j): j.config.name for j in step}
                for fut, name in futures.items():
                    exc = fut.exception()  # waits; the other jobs of the step keep running
                    if exc is not None:
                        failed.append((name, exc))
                        log.error("job %r failed: %s", name, exc)

        for name in skipped:
            self.result.jobs[name] = JobRun(name, "skipped")
        if failed:
            if skipped:
                log.error("skipped job(s) after failure: %s", ", ".join(skipped))
            exc = failed[0][1]
            # Keep the original error type; attach what did run so callers can inspect
            # job statuses and the outputs of jobs that succeeded.
            exc.result = self.result  # type: ignore[attr-defined]
            raise exc
        return self.result

    # -- one job ---------------------------------------------------------------------
    def _label_thread(self, job: str, what: str) -> None:
        sc = self.spark.sparkContext
        sc.setJobGroup(job, what, interruptOnCancel=True)  # groups actions in the Spark UI
        sc.setLocalProperty("spark.scheduler.pool", job)

    def _job_session(self) -> SparkSession:
        from yamlflow.engine.session import apply_runtime_conf

        session = self.spark.newSession()
        # Runtime SQL settings (e.g. inline catalogs) are per session, so set them again.
        apply_runtime_conf(session, self.conf)
        return session

    def _run_job(self, job: BuiltJob) -> None:
        name = job.config.name
        self._label_thread(name, f"yamlflow job {name}")
        ctx = PipelineContext(spark=self._job_session(), run=self.state, job=name)
        start = time.perf_counter()
        log.info("job %r started", name)
        try:
            for stage in job.extract:
                self._run_stage(ctx, stage, [])
            plan = job.input_plan()
            for stage in job.transform:
                self._run_stage(ctx, stage, [ctx.get(n) for n in plan[stage.name]])

            output = job.config.output_stage
            if output is not None and self._should_cache(job):
                log.info("job %r: caching output for its %d loads", name, len(job.load))
                ctx.outputs[output] = self._cache(ctx, ctx.get(output))
            self._run_loads(ctx, job, plan)
        except BaseException as exc:
            with self._lock:
                self.result.jobs[name] = JobRun(name, "failed", time.perf_counter() - start, exc)
            raise
        finally:
            self._release_job_cache(ctx)
        elapsed = time.perf_counter() - start
        with self._lock:
            self.result.jobs[name] = JobRun(name, "succeeded", elapsed)
        self._release_temp_tables(job)
        log.info("job %r finished in %.2fs", name, elapsed)

    @staticmethod
    def _cache(ctx: PipelineContext, df: DataFrame) -> DataFrame:
        if not df.is_cached:
            df = df.cache()
            ctx.cached.append(df)
        return df

    def _release_job_cache(self, ctx: PipelineContext) -> None:
        """Unpersist what this job cached, unless it is a temp table other jobs read."""
        with self._lock:
            published = {id(df) for df in self.state.temp_tables.values()}
        for df in ctx.cached:
            if id(df) not in published:
                df.unpersist()

    def _should_cache(self, job: BuiltJob) -> bool:
        if job.config.cache != "auto":
            return bool(job.config.cache)
        return sum(1 for ld in job.load if ld.config.inputs is None) >= 2

    def _release_temp_tables(self, job: BuiltJob) -> None:
        """Unpersist temp tables once no job still to run will read them."""
        done: list[str] = []
        with self._lock:
            for table in job.config.temp_tables("extract"):
                if table in self.readers_left:
                    self.readers_left[table] -= 1
            for table in [*job.config.temp_tables("extract"), *job.config.temp_tables("load")]:
                if self.readers_left.get(table) == 0 and table in self.state.temp_tables:
                    self.readers_left.pop(table)
                    done.append(table)
        for table in done:
            df = self.state.temp_tables[table]
            if df.is_cached:
                log.info("temp table %r: all readers done, releasing cache", table)
                df.unpersist()

    def _run_loads(self, ctx: PipelineContext, job: BuiltJob, plan: dict[str, list[str]]) -> None:
        name = job.config.name

        def run_one(stage: Stage) -> None:
            self._label_thread(name, f"yamlflow load {stage.name}")
            # Wiring was checked at build time, so every load has its input.
            self._run_stage(ctx, stage, [ctx.get(n) for n in plan[stage.name]])

        if len(job.load) <= 1 or not job.config.parallel_loads:
            for stage in job.load:
                run_one(stage)
            return
        with ThreadPoolExecutor(len(job.load), thread_name_prefix=f"yamlflow-{name}") as pool:
            futures = [pool.submit(run_one, s) for s in job.load]
        errors = [f.exception() for f in futures if f.exception() is not None]
        if errors:
            raise errors[0]

    def _run_stage(self, ctx: PipelineContext, stage: Stage, inputs: list[DataFrame]) -> None:
        job = ctx.job
        label = f"{job}.{stage.category}.{stage.name}"
        is_load = isinstance(stage, Load)
        where = stage.destination(ctx) if is_load else None
        log.info("  %s (%s)%s ...", label, stage.config.type, f" -> {where}" if where else "")
        start = time.perf_counter()
        written = None
        try:
            if is_load and stage.counts_rows():
                # Counted while the rows are written: no extra pass over the data.
                from pyspark.sql import Observation
                from pyspark.sql import functions as F

                written = Observation(f"yamlflow_{job}_{stage.name}")
                inputs = [inputs[0].observe(written, F.count(F.lit(1)).alias("rows"))]
            df = stage.run(ctx, inputs)
            if df is None:
                raise StageError(stage.name, "stage returned None instead of a DataFrame")
            if stage.config.cache:
                df = self._cache(ctx, df)
            if written is not None:
                rows = written.get["rows"]
            else:
                rows = df.count() if stage.config.log_count else None
        except YamlflowError:
            raise
        except Exception as exc:
            raise StageError(stage.name, f"{type(exc).__name__}: {exc}") from exc

        elapsed = time.perf_counter() - start
        ctx.outputs[stage.name] = df
        with self._lock:
            self.result.outputs[f"{job}.{stage.name}"] = df
            self.result.runs.append(
                StageRun(job, stage.name, stage.category, stage.config.type, elapsed, rows)
            )
        if not is_load:
            df.createOrReplaceTempView(stage.name)
        if rows is None:
            note = ""
        elif is_load:
            note = f" - wrote {rows:,} rows" + (f" to {where}" if where else "")
        else:
            note = f" - {rows:,} rows"
        log.info("  %s done in %.2fs%s", label, elapsed, note)
        if stage.config.log_schema:
            log.info("  %s schema:\n%s", label, df.schema.treeString().rstrip())


def run_workflow(
    workflow: WorkflowConfig,
    spark: SparkSession | None = None,
    jobs: Iterable[str] | None = None,
    spark_conf: Mapping[str, Any] | None = None,
    post_actions: bool = True,
) -> WorkflowResult:
    from yamlflow.actions import run_post_actions
    from yamlflow.engine.session import apply_runtime_conf, get_spark

    if warning := workflow.engine_warning():
        log.warning(warning)
    built = build_jobs(workflow, jobs)
    needs = stage_conf(built)
    if spark is None:
        spark = get_spark(workflow, {**needs, **(spark_conf or {})})
    else:
        apply_runtime_conf(spark, needs)
    runner = _Runner(workflow, built, spark, needs)
    started = time.perf_counter()
    result = runner.run()
    if post_actions:
        run_post_actions(result, runner.state.run_ts, time.perf_counter() - started)
    elif workflow.post_actions:
        log.info("post actions skipped (%d)", len(workflow.post_actions))
    return result


def start_workflow(
    config: str | os.PathLike[str],
    variables: Mapping[str, Any] | None = None,
    spark: SparkSession | None = None,
    jobs: Iterable[str] | None = None,
    spark_conf: Mapping[str, Any] | None = None,
    post_actions: bool = True,
) -> WorkflowResult:
    """Load a workflow YAML (local path or ``s3://`` URI) and run it.

    Args:
        config: path or S3 URI of the workflow YAML.
        variables: values for ``${NAME}`` references (before the environment).
        spark: an existing SparkSession (e.g. on EMR/Databricks). If omitted one is
            built and left running so the returned DataFrames stay usable; call
            ``result.spark.stop()`` when finished.
        jobs: run only these jobs (plus whatever they depend on).
        spark_conf: Spark settings for the session yamlflow builds, like spark-submit
            ``--conf`` (ignored when ``spark`` is given: configure that session).
        post_actions: run the workflow's post actions once every job has succeeded.
            Pass False for test and development runs.
    """
    workflow = load_workflow(config, variables)
    return run_workflow(
        workflow, spark=spark, jobs=jobs, spark_conf=spark_conf, post_actions=post_actions
    )
