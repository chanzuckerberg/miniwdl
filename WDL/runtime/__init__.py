"""
The recommended way to run a WDL workflow programmatically is to invoke ``miniwdl run`` as a
subprocess, capturing its JSON standard output. This leverages its logging, configuration, and
flexible input loading features; and avoids conflicting with the runtime's thread pools and signal
handlers. Alternatively, it's possible to call ``WDL.runtime.run()`` directly if needed.
"""

import warnings
from copy import deepcopy
from typing import Any

from .. import Env, Tree, Value
from . import (
    config,
    task,  # noqa: F401
    workflow,  # noqa: F401
)
from .error import (  # noqa: F401
    CommandFailed,
    DownloadFailed,
    Interrupted,
    OutputError,
    RunFailed,
    Terminated,
    error_json,
)
from .task import run_local_task
from .workflow import run_local_workflow


def run(
    cfg: config.Loader,
    exe: Tree.Task | Tree.Workflow,
    inputs: Env.Bindings[Value.Base],
    **run_kwargs: Any,
) -> tuple[str, Env.Bindings[Value.Base]]:
    """
    Run the task or workflow given the inputs environment and configuration, returning the run
    directory and the outputs environment. ``inputs`` may be parsed from a JSON dict using
    :func:`~WDL.values_from_json`, which can also validate them; see example below.

    :param run_id: a run identifier used in logs and filenames; defaults to executable name
    :param run_dir: directory under which to create a timestamp-named subdirectory for this run
                    (defaults to current working directory).
                    If the final path component is ``.`` then operate in run_dir directly.
    :param max_tasks: deprecated; use the ``[scheduler] task_concurrency`` configuration option
                      instead. Retained as a per-run concurrency override for workflows.
    :return: ``(run_dir, outputs_env)``

    Typical usage:

    .. code-block:: python

       import logging
       import WDL
       import WDL.runtime

       # Convert JSON-like inputs dict to WDL environment, validating them against exe's available
       # and required inputs. The dict keys should NOT be namespaced by the executable name;
       # if namespaces are present, then add namespace=exe.name to effectively remove them.
       inputs_env = WDL.values_from_json(inputs_dict, exe.available_inputs, exe.required_inputs)
       # Load configuration (see below)
       cfg = WDL.runtime.config.Loader(logging.getLogger(__name__))
       # Run executable
       run_subdir, outputs_env = WDL.runtime.run(cfg, exe, inputs_env, run_dir="/tmp")
       # Generate JSON-like outputs dict, with keys namespaced by the executable name
       outputs_dict = WDL.values_to_json(outputs_env, exe.name)
    """
    if "max_tasks" in run_kwargs:
        max_tasks = run_kwargs.pop("max_tasks")
        warnings.warn(
            "max_tasks is deprecated; use [scheduler] task_concurrency instead",
            DeprecationWarning,
            stacklevel=2,
        )
        if isinstance(exe, Tree.Workflow) and max_tasks is not None:
            # Keep this legacy argument local to the workflow run.
            cfg = deepcopy(cfg)
            cfg.override({"scheduler": {"task_concurrency": max_tasks}})
    entrypoint = run_local_task if isinstance(exe, Tree.Task) else run_local_workflow
    return entrypoint(cfg, exe, inputs, **run_kwargs)  # type: ignore
