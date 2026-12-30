"""Workflow files as the designer edits them.

normalize() shapes a parsed file for the forms, to_document() and dump_yaml() turn the
forms back into tidy YAML, and validate_text() checks it with the engine's own code.
"""

from __future__ import annotations

import re
from typing import Any

import yaml

from yamlflow.engine.build import build_jobs, takes_previous
from yamlflow.errors import ConfigError, YamlflowError
from yamlflow.model.loader import parse_workflow
from yamlflow.model.workflow import CATEGORIES
from yamlflow.stages.python import CHECK_IMPORTS

# Key order in generated YAML.
_WORKFLOW_ORDER = [
    "name",
    "description",
    "engine",
    "jobs",
    "post_actions",
]


_JOB_ORDER = [
    "name",
    "description",
    "cache",
    "parallel_loads",
    *CATEGORIES,
]


_STAGE_HEAD = ["name", "type", "input", "description"]


_STAGE_TAIL = ["cache", "log_count", "log_schema"]


# ----------------------------------------------------------------- YAML conversion
def normalize(raw: dict[str, Any]) -> dict[str, Any]:
    """Shape a parsed file the way the designer edits it: always `jobs:`, flat options."""
    wf = dict(raw)
    top = {c: wf.pop(c) for c in CATEGORIES if c in wf}
    if top:
        wf["jobs"] = [{"name": "main", **top}]

    def flat_options(job: dict[str, Any]) -> dict[str, Any]:
        job = dict(job)
        for c in CATEGORIES:
            stages = []
            for st in job.get(c) or []:
                st = dict(st)
                nested = st.pop("options", None) or {}
                stages.append({**st, **nested})
            job[c] = stages
        return job

    jobs = []
    for step in wf.get("jobs") or []:
        if isinstance(step, dict) and "parallel" in step:
            jobs.append({**step, "parallel": [flat_options(j) for j in step["parallel"] or []]})
        else:
            jobs.append(flat_options(step))
    wf["jobs"] = jobs
    return wf


def _ordered(d: dict[str, Any], head: list[str], tail: list[str] = ()) -> dict[str, Any]:
    out = {k: d[k] for k in head if k in d}
    out.update({k: v for k, v in d.items() if k not in head and k not in tail})
    out.update({k: d[k] for k in tail if k in d})
    return out


def _prune(v: Any) -> Any:
    """Drop empty values the form left behind: None, "", {}, []."""
    if isinstance(v, dict):
        out = {k: _prune(x) for k, x in v.items()}
        return {k: x for k, x in out.items() if x not in (None, "", {}, [])}
    if isinstance(v, list):
        return [_prune(x) for x in v if _prune(x) not in (None, "")]
    return v


def to_document(wf: dict[str, Any]) -> dict[str, Any]:
    wf = _prune(wf)

    def order_job(job: dict[str, Any]) -> dict[str, Any]:
        job = _ordered(job, _JOB_ORDER)
        for c in CATEGORIES:
            if c in job:
                job[c] = [_ordered(st, _STAGE_HEAD, _STAGE_TAIL) for st in job[c]]
        return job

    if "post_actions" in wf:
        wf["post_actions"] = [_ordered(a, ["name", "type"], ["kwargs"]) for a in wf["post_actions"]]
    steps = []
    for step in wf.get("jobs", []):
        if "parallel" in step:
            steps.append({"parallel": [order_job(j) for j in step["parallel"]]})
        else:
            steps.append(order_job(step))
    if steps:
        wf["jobs"] = steps
    return _ordered(wf, _WORKFLOW_ORDER)


class _Dumper(yaml.SafeDumper):
    def increase_indent(self, flow: bool = False, indentless: bool = False):
        return super().increase_indent(flow, False)  # indent lists under their key


def _str(dumper: yaml.SafeDumper, s: str):
    style = "|" if "\n" in s else None
    return dumper.represent_scalar(
        "tag:yaml.org,2002:str", s.rstrip() + "\n" if style else s, style=style
    )


def _list(dumper: yaml.SafeDumper, items: list):
    flow = (
        bool(items)
        and all(isinstance(i, (str, int, float, bool)) and "\n" not in str(i) for i in items)
        and len(str(items)) < 70
    )
    return dumper.represent_sequence("tag:yaml.org,2002:seq", items, flow_style=flow)


_Dumper.add_representer(str, _str)
_Dumper.add_representer(list, _list)


def dump_yaml(doc: dict[str, Any]) -> str:
    text = yaml.dump(doc, Dumper=_Dumper, sort_keys=False, allow_unicode=True, width=4096)
    # Blank line between steps, between the jobs of a parallel step, and before the
    # post actions.
    out: list[str] = []
    in_parallel = False
    section = None
    for line in text.splitlines():
        if line and not line.startswith(" "):  # a top-level key
            section = line.split(":", 1)[0]
            if section == "post_actions" and out:
                out.append("")
        elif section != "jobs":
            pass
        elif line.startswith("  - "):  # a step
            if out and out[-1] != "jobs:":
                out.append("")
            in_parallel = line == "  - parallel:"
        elif in_parallel and line.startswith("      - ") and out[-1] != "  - parallel:":
            out.append("")  # the next job of a parallel step
        out.append(line)
    return "\n".join(out) + "\n"


# ----------------------------------------------------------------- validation
def validate_text(text: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
    token = CHECK_IMPORTS.set(False)  # user code isn't installed on the designer server
    try:
        try:
            workflow = parse_workflow(text, variables, strict=False)
        except YamlflowError as exc:
            problems = exc.problems if isinstance(exc, ConfigError) else [str(exc)]
            return {"ok": False, "errors": problems, "graph": None, "inputs": None, "warnings": []}
        plan = input_plans(workflow)
        warnings = [w for w in [workflow.engine_warning()] if w]
        try:
            build_jobs(workflow)
        except YamlflowError as exc:
            problems = exc.problems if isinstance(exc, ConfigError) else [str(exc)]
            return {
                "ok": False,
                "errors": problems,
                "graph": None,
                "inputs": plan,
                "warnings": warnings,
            }
    finally:
        CHECK_IMPORTS.reset(token)
    return {
        "ok": True,
        "errors": [],
        "graph": graph(workflow),
        "inputs": plan,
        "warnings": warnings,
    }


def input_plans(workflow) -> list[dict[str, list]]:
    """Per job (in file order), what each transform and load actually reads.

    ``{"transform": [[...], ...], "load": [...]}`` aligned with the job's stage lists;
    Computed by the engine's own wiring
    (:meth:`JobConfig.input_plan`), so the designer never re-implements it.
    """
    out = []
    for job in workflow.jobs:
        plan = job.input_plan(takes_previous)
        out.append({c: [plan.get(s.name) for s in getattr(job, c)] for c in ("transform", "load")})
    return out


def graph(workflow) -> dict[str, Any]:
    """The run plan: the steps in order, who writes/reads each temp table, and the DAG.

    ``dag`` has a node per stage, grouped by job and step, with an edge for everything a
    stage reads: its input (the engine's own wiring), a join's ``right``, stages a SQL
    query names, and temp tables passed from one job's load to a later job's extract.
    """
    steps = [[j.name for j in step] for step in workflow.step_jobs()]
    temp = {
        t: {"writer": j.name, "readers": workflow.temp_readers(t)}
        for j in workflow.jobs
        for t in j.temp_tables("load")
    }
    return {"waves": [s for s in steps if s], "temp_tables": temp, "dag": _dag(workflow)}


_DETAIL_KEYS = ("table", "path", "url", "callable", "condition", "query")


def _detail(stage) -> str:
    """One line saying what a stage touches: its table, path, url or query."""
    for key in _DETAIL_KEYS:
        value = stage.options.get(key)
        if isinstance(value, str) and value:
            line = " ".join(value.split())
            return line if len(line) <= 48 else line[:47] + "…"
    return ""


def _dag(workflow) -> dict[str, Any]:
    steps, edges = [], []
    writers: dict[str, str] = {}  # temp table -> id of the load writing it
    for step in workflow.step_jobs():
        jobs = []
        for job in step:
            prefix = f"{job.name}."
            plan = job.input_plan(takes_previous)
            names = [s.name for _, s in job.stages()]
            nodes = []
            for cat, st in job.stages():
                nodes.append(
                    {
                        "id": prefix + st.name,
                        "name": st.name,
                        "category": cat,
                        "type": st.type,
                        "detail": _detail(st),
                    }
                )
                for src in plan.get(st.name, []):
                    edges.append({"from": prefix + src, "to": prefix + st.name, "kind": "input"})
                right = st.options.get("right") if st.type == "join" else None
                if isinstance(right, str) and right in names:
                    edges.append({"from": prefix + right, "to": prefix + st.name, "kind": "join"})
                query = st.options.get("query") if cat == "transform" else None
                if isinstance(query, str):
                    earlier = names[: names.index(st.name)]
                    read = set(plan.get(st.name, []))
                    for name in earlier:
                        if name not in read and re.search(
                            rf"(?<![\w.`]){re.escape(name)}\b", query
                        ):
                            edges.append(
                                {"from": prefix + name, "to": prefix + st.name, "kind": "view"}
                            )
                if cat == "extract" and st.type == "temp" and st.options.get("table") in writers:
                    edges.append(
                        {
                            "from": writers[st.options["table"]],
                            "to": prefix + st.name,
                            "kind": "temp",
                            "label": st.options["table"],
                        }
                    )
            jobs.append({"name": job.name, "nodes": nodes})
        for job in step:  # a later step reads what this one wrote, never the same step
            for st in job.load:
                if st.type == "temp" and isinstance(st.options.get("table"), str):
                    writers[st.options["table"]] = f"{job.name}.{st.name}"
        steps.append({"jobs": jobs})
    return {"steps": steps, "edges": edges}
