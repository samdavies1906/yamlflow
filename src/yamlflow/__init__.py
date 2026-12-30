"""yamlflow: YAML-driven ETL/ELT pipelines on PySpark."""

from yamlflow.engine.build import validate_workflow
from yamlflow.engine.results import WorkflowResult
from yamlflow.engine.run import start_workflow
from yamlflow.errors import ConfigError, StageError, ValidationFailed, YamlflowError
from yamlflow.stages.base import Stage, StageOptions
from yamlflow.stages.registry import available_stages, register_stage

__all__ = [
    "ConfigError",
    "Stage",
    "StageError",
    "StageOptions",
    "ValidationFailed",
    "WorkflowResult",
    "YamlflowError",
    "available_stages",
    "register_stage",
    "start_workflow",
    "validate_workflow",
]
__version__ = "0.1.0"
