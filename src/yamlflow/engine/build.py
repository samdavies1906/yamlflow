"""Turn a validated workflow into stages, before Spark starts.

Every stage's options are checked here, along with each job's wiring (what each
transform and load reads) and the Spark settings the stages need, so a bad file fails
in a second with every problem listed.
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from yamlflow.errors import ConfigError
from yamlflow.model.loader import load_workflow
from yamlflow.model.workflow import JobConfig, WorkflowConfig
from yamlflow.stages.base import Stage
from yamlflow.stages.registry import get_stage_class


# --------------------------------------------------------------------------- build
@dataclass
class BuiltJob:
    config: JobConfig
    extract: list[Stage]
    transform: list[Stage]
    load: list[Stage]

    def input_plan(self) -> dict[str, list[str]]:
        return self.config.input_plan(takes_previous)


def build_jobs(workflow: WorkflowConfig, only: Iterable[str] | None = None) -> list[BuiltJob]:
    """Validate every stage's options up front, before Spark starts."""
    selected: set[str] | None = None
    if only:
        only = list(only)
        unknown = set(only) - {j.name for j in workflow.jobs}
        if unknown:
            raise ConfigError(f"unknown job(s): {', '.join(sorted(unknown))}")
        selected = set(workflow.upstream(only))

    errors: list[str] = []
    built: list[BuiltJob] = []
    for job in workflow.jobs:
        if selected is not None and job.name not in selected:
            continue
        parts: dict[str, list[Stage]] = {"extract": [], "transform": [], "load": []}
        broken = False
        for category, cfg in job.stages():
            try:
                stage = get_stage_class(category, cfg.type).from_config(cfg, workflow)
                parts[category].append(stage)
            except ConfigError as exc:
                broken = True
                errors += [f"job {job.name!r}: {p}" for p in exc.problems]
        built_job = BuiltJob(job, parts["extract"], parts["transform"], parts["load"])
        # Wiring checks look at the built stages; with some missing they'd report nonsense.
        if not broken:
            errors += _check_wiring(built_job)
        built.append(built_job)
    if errors:
        raise ConfigError.of(errors)
    return built


def takes_previous(category: str, type_name: str) -> bool:
    """Whether a stage type with no ``input:`` reads the previous stage."""
    try:
        return get_stage_class(category, type_name).reads_previous()
    except ConfigError:  # unknown type; reported elsewhere
        return True


def _check_wiring(job: BuiltJob) -> list[str]:
    """Catch stages that would have no input, at config time."""
    name = job.config.name
    plan = job.input_plan()
    n = len(job.extract)
    errors = [
        f"job {name!r}: transform {st.name!r} is first but the job has {n} extracts; "
        "set `input:` to pick one"
        for st in job.transform
        if st.config.inputs is None and st.min_inputs > 0 and not plan[st.name]
    ]
    errors += [
        f"job {name!r}: load {ld.name!r} has no input; the job has no transforms and "
        f"{n} extracts, so set `input:`"
        for ld in job.load
        if not plan[ld.name]
    ]
    return errors


def stage_conf(jobs: list[BuiltJob]) -> dict[str, str]:
    """Spark settings the stages need (``Stage.session_conf``); conflicts are config errors,
    e.g. two stages defining catalog ``glue`` differently."""
    conf: dict[str, str] = {}
    owner: dict[str, str] = {}
    errors = []
    for job in jobs:
        for stage in [*job.extract, *job.transform, *job.load]:
            for k, v in stage.session_conf().items():
                where = f"{job.config.name}.{stage.name}"
                if k in conf and conf[k] != v:
                    errors.append(f"{where} sets {k}={v!r} but {owner[k]} sets {conf[k]!r}")
                conf.setdefault(k, v)
                owner.setdefault(k, where)
    if errors:
        raise ConfigError.of(
            [
                f"stages disagree on a Spark setting (define each catalog the same way): {e}"
                for e in errors
            ]
        )
    return conf


def validate_workflow(
    config: str | os.PathLike[str], variables: Mapping[str, Any] | None = None
) -> WorkflowConfig:
    """Load and validate a workflow (including stage options) without starting Spark."""
    workflow = load_workflow(config, variables)
    build_jobs(workflow)
    return workflow
