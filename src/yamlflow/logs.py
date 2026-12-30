"""Logging setup shared by the yamlflow command and scripts that run workflows."""

from __future__ import annotations

import logging
from pathlib import Path

FORMAT = "%(asctime)s %(levelname)-7s %(threadName)-12s %(name)s: %(message)s"


def configure(level: int = logging.INFO, log_file: str | Path | None = None) -> None:
    """Log to the console at ``level``, and to ``log_file`` (if given) at INFO or lower.

    The file always has the full story, even when the console is kept quiet.
    """
    console = logging.StreamHandler()
    console.setLevel(level)
    handlers: list[logging.Handler] = [console]
    if log_file is not None:
        to_file = logging.FileHandler(log_file)
        to_file.setLevel(min(level, logging.INFO))
        handlers.append(to_file)
    logging.basicConfig(level=min(level, logging.INFO), format=FORMAT, handlers=handlers)
    logging.getLogger("py4j").setLevel(logging.WARNING)  # Spark's Python-JVM bridge
