"""Command line: ``yamlflow run|validate|stages``."""

from __future__ import annotations

import argparse
import logging
import os
import sys

from yamlflow.errors import YamlflowError
from yamlflow.logs import configure


def _parse_vars(pairs: list[str], flag: str = "--var") -> dict[str, str]:
    out = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep:
            raise SystemExit(f"{flag} expects KEY=VALUE, got {pair!r}")
        out[key] = value
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="yamlflow", description=__doc__)
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="cmd", required=True)

    for name, help_ in (("run", "run a workflow"), ("validate", "validate without running")):
        p = sub.add_parser(name, help=help_)
        p.add_argument("config", help="workflow YAML: local path or s3:// URI")
        p.add_argument("--var", action="append", default=[], metavar="KEY=VALUE")
        if name == "run":
            p.add_argument(
                "--job",
                action="append",
                default=[],
                metavar="NAME",
                help="run only this job (and the jobs it depends on); repeatable",
            )
            p.add_argument("--show", type=int, metavar="N", help="print N rows of the result")
            p.add_argument(
                "--conf",
                action="append",
                default=[],
                metavar="KEY=VALUE",
                help="Spark setting, as with spark-submit --conf; repeatable",
            )
            p.add_argument(
                "--alert-topic",
                metavar="ARN",
                default=os.environ.get("YAMLFLOW_ALERT_TOPIC"),
                help="if the run fails, publish the error and stack trace to this SNS "
                "topic, e.g. one feeding OpsGenie (default: $YAMLFLOW_ALERT_TOPIC)",
            )
            p.add_argument(
                "--skip-post-actions",
                action="store_true",
                help="don't run the workflow's post actions (for test runs)",
            )

    sub.add_parser("stages", help="list available stage types")
    p = sub.add_parser("designer", help="serve the web UI for building workflow YAML")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--reload", action="store_true", help="restart on code changes (dev)")
    p.add_argument(
        "--engine",
        action="append",
        default=[],
        metavar="LABEL=URL",
        help="offer this engine version in the picker (repeatable; URL of another "
        "`yamlflow designer`, or 'self'). Default: $YAMLFLOW_ENGINES, else just this one",
    )
    p.add_argument("--default-engine", metavar="LABEL", help="version the picker starts on")
    sub.add_parser("schema", help="print the stage catalog / option schemas as JSON")
    p = sub.add_parser("docs", help="write the docs site (every stage and option) as static files")
    p.add_argument("--out", default="site", help="output folder (default: site)")

    args = parser.parse_args(argv)
    configure(logging.DEBUG if args.verbose else logging.INFO)

    try:
        if args.cmd == "designer":
            try:
                import uvicorn
            except ImportError:
                print(
                    "error: install the designer extra: uv sync --extra designer", file=sys.stderr
                )
                return 1
            # The app factory reads these, so they also reach --reload workers.
            if args.engine:
                os.environ["YAMLFLOW_ENGINES"] = ",".join(args.engine)
            if args.default_engine:
                os.environ["YAMLFLOW_DEFAULT_ENGINE"] = args.default_engine
            if os.environ.get("YAMLFLOW_ENGINES"):
                from yamlflow.designer.engines import parse_engines

                parse_engines(os.environ["YAMLFLOW_ENGINES"])  # fail fast on a typo
            uvicorn.run(
                "yamlflow.designer.app:create_app",
                factory=True,
                host=args.host,
                port=args.port,
                reload=args.reload,
            )
            return 0

        if args.cmd == "docs":
            from pathlib import Path

            from yamlflow.designer.site import export_docs

            files = export_docs(Path(args.out))
            print(f"wrote {len(files)} files to {args.out}/ (open {args.out}/index.html)")
            return 0

        if args.cmd == "schema":
            import json

            from yamlflow.model.catalog import designer_catalog

            print(json.dumps(designer_catalog(), indent=2))
            return 0

        if args.cmd == "stages":
            from yamlflow.stages.registry import available_stages

            for category, stages in available_stages().items():
                print(f"{category}:")
                for type_name, cls in stages.items():
                    doc = (cls.__doc__ or "").strip().splitlines()
                    print(f"  {type_name:16} {doc[0] if doc else ''}")
            return 0

        variables = _parse_vars(args.var)
        if args.cmd == "validate":
            from yamlflow.engine.build import validate_workflow

            wf = validate_workflow(args.config, variables)
            if warning := wf.engine_warning():
                print(f"warning: {warning}", file=sys.stderr)
            for n, step in enumerate(wf.step_jobs(), 1):
                together = " (in parallel)" if len(step) > 1 else ""
                print(f"  step {n}{together}:")
                for job in step:
                    counts = ", ".join(
                        f"{len(getattr(job, c))} {c}" for c in ("extract", "transform", "load")
                    )
                    print(f"    job {job.name}: {counts}")
            print(f"OK: {wf.name} ({len(wf.jobs)} jobs in {len(wf.steps)} steps)")
            return 0

        from yamlflow.engine.run import start_workflow

        try:
            result = start_workflow(
                args.config,
                variables,
                jobs=args.job or None,
                spark_conf=_parse_vars(args.conf, "--conf"),
                post_actions=not args.skip_post_actions,
            )
        except Exception as exc:
            if args.alert_topic:
                from pathlib import Path

                from yamlflow.actions import notify_failure

                has_result = getattr(exc, "result", None) is not None
                name = None if has_result else Path(args.config).stem
                notify_failure(args.alert_topic, exc, workflow=name)
            raise
        try:
            if args.show and result.final is not None:
                result.final.show(args.show, truncate=False)
            print(result.summary())
        finally:
            if result.spark is not None:
                result.spark.stop()
        return 0
    except YamlflowError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
