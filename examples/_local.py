"""Shared by the run_*.py examples: run a workflow from source, with logs in .run_local/.

Where things go (all under .run_local/ in the project, visible on your machine):

    logs/yamlflow.log   Python logs: steps, jobs, stages, timings, row counts
    logs/spark.log      Spark's own (JVM) logs, at INFO (see local/spark/log4j2.properties)
    spark-events/       Spark event logs (local/spark/spark-defaults.conf), for the
                        history server: make spark-history, then http://localhost:18080
"""

from __future__ import annotations

import logging
import os
import sys
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN_DIR = ROOT / ".run_local"
sys.path.insert(0, str(ROOT / "src"))  # import yamlflow from source, ahead of any install

import yamlflow  # noqa: E402
from yamlflow import start_workflow  # noqa: E402
from yamlflow.logs import configure  # noqa: E402


def add_log_args(parser) -> None:
    parser.add_argument("-v", "--verbose", action="store_true", help="debug-level Python logs")
    parser.add_argument("-q", "--quiet", action="store_true", help="only warnings and errors")


def run_example(workflow: Path, args, show: Callable[[yamlflow.WorkflowResult], None]) -> int:
    """Run ``workflow`` from the project folder, print its summary, then ``show(result)``."""
    os.chdir(ROOT)  # the workflow's relative paths start from the project folder
    logs = RUN_DIR / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    level = logging.DEBUG if args.verbose else logging.WARNING if args.quiet else logging.INFO
    configure(level, log_file=logs / "yamlflow.log")
    print(f"yamlflow {yamlflow.__version__} from {Path(yamlflow.__file__).parent}\n")

    result = start_workflow(workflow, spark_conf={"spark.ui.showConsoleProgress": "false"})
    try:
        print("\n" + result.summary() + "\n")
        show(result)
        print("\nlogs:")
        print(f"  python  {(logs / 'yamlflow.log').relative_to(ROOT)}")
        print(f"  spark   {(logs / 'spark.log').relative_to(ROOT)}")
        print("  spark UI of finished runs: make spark-history, then http://localhost:18080")
    finally:
        result.spark.stop()
    return 0 if all(j.status == "succeeded" for j in result.jobs.values()) else 1


def print_files(folder: Path) -> None:
    print("files written:")
    for path in sorted(folder.rglob("*")):
        if path.is_file() and not path.name.startswith((".", "_")):
            print(f"  {path.relative_to(ROOT)}")
