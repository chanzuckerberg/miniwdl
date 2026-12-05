"""
Local task runner
"""

import json
import logging
import os
import threading
import traceback
from collections import Counter
from collections.abc import Callable, Generator, Iterable
from contextlib import ExitStack, suppress
from typing import (
    TYPE_CHECKING,
    Any,
)

import regex

from .. import (
    Env,
    Error,
    Expr,
    StdLib,
    Tree,
    Type,
    Value,
    _find_override_namespace,
    _reject_dotted_hint_override,
    _util,
    _validate_override_name,
)
from .._util import (
    LoggingFileHandler,
    TerminationSignalFlag,
    WDLVersion,
    chmod_R_plus,
    compose_coroutines,
    path_really_within,
    pathsize,
    provision_run_dir,
    rmtree_atomic,
    wdl_version_geq,
    write_atomic,
    write_values_json,
)
from .._util import StructuredLogMessage as _
from . import _statusbar, config
from ._io_helpers import (
    _add_downloadable_defaults,
    _fspaths,
    _warn_output_basename_collisions,
    _warn_struct_extra,
    link_outputs,
    resolve_source_relative_path,
)
from ._stdlib import TaskInputStdLib, TaskOutputStdLib
from .cache import CallCache, CallCacheAddPaths, call_cache_key
from .cache import new as new_call_cache
from .download import able as downloadable
from .download import run_cached as download
from .error import Interrupted, OutputError, RunFailed, Terminated, error_json

if TYPE_CHECKING:  # otherwise-delayed heavy imports
    from .task_container import TaskContainer


class _TaskDeclPathMissing(Exception):
    error: Error.RuntimeError

    def __init__(self, error: Error.RuntimeError) -> None:
        super().__init__(str(error))
        self.error = error


TaskPluginCoroutine = Generator[dict[str, Any], dict[str, Any], None]


def run_local_task(  # type: ignore[return]
    cfg: config.Loader,
    task: Tree.Task,
    inputs: Env.Bindings[Value.Base],
    run_id: str | None = None,
    run_dir: str | None = None,
    logger_prefix: list[str] | None = None,
    _run_id_stack: list[str] | None = None,
    _cache: CallCache | None = None,
    _plugins: list[Callable[..., Any]] | None = None,
) -> tuple[str, Env.Bindings[Value.Base]]:
    """
    Run a task locally.

    Inputs shall have been typechecked already. File inputs are presumed to be local POSIX file
    paths that can be mounted into a container.

    :param run_id: unique ID for the run, defaults to task name
    :param run_dir: directory under which to create a timestamp-named subdirectory for this run
                    (defaults to current working directory).
                    If the final path component is ".", then operate in run_dir directly.
    """
    from .task_container import new as new_task_container  # delay heavy import

    _run_id_stack = _run_id_stack or []
    run_id = run_id or task.name
    logger_prefix = (logger_prefix or ["wdl"]) + ["t:" + run_id]
    logger = logging.getLogger(".".join(logger_prefix))
    with ExitStack() as cleanup:
        terminating = cleanup.enter_context(TerminationSignalFlag(logger))
        if terminating():
            raise Terminated(quiet=True)

        # provision run directory and log file
        run_dir = provision_run_dir(task.name, run_dir, last_link=not _run_id_stack)
        logfile = os.path.join(run_dir, "task.log")
        cleanup.enter_context(
            LoggingFileHandler(
                logger,
                logfile,
            )
        )
        if cfg.has_option("logging", "json") and cfg["logging"].get_bool("json"):
            cleanup.enter_context(
                LoggingFileHandler(
                    logger,
                    logfile + ".json",
                    json=True,
                )
            )
        logger.notice(
            _(
                "task setup",
                name=task.name,
                source=task.pos.uri,
                line=task.pos.line,
                column=task.pos.column,
                dir=run_dir,
                thread=threading.get_ident(),
            )
        )
        write_values_json(inputs, os.path.join(run_dir, "inputs.json"))

        if not _run_id_stack:
            cache = _cache or cleanup.enter_context(new_call_cache(cfg, logger))
            cache.flock(logfile, exclusive=True)  # no containing workflow; flock task.log
        else:
            cache = _cache
        assert cache

        cleanup.enter_context(_statusbar.task_slotted())
        maybe_container = None
        try:
            # reject invalid hint/runtime overrides up front, before the
            # call cache lookup, so a cache hit cannot bypass the rejection
            # (workflow runs validate them at startup likewise); inputs the
            # plugins substitute below are validated again on receipt
            _validate_hint_override_names(
                task.hints, [b.name for b in inputs.enter_namespace("hints")]
            )
            _validate_runtime_override_names(inputs)
            cache_inputs = _without_hint_overrides(task.available_inputs, inputs)
            cache_key = call_cache_key(task.name, task.digest, cache_inputs)
            cached = cache.get(cache_key, cache_inputs, task.effective_outputs)
            if cached is not None:
                for decl in task.outputs:
                    v = cached[decl.name]
                    vj = json.dumps(v.json)
                    logger.info(
                        _(
                            "cached output",
                            name=decl.name,
                            value=(v.json if len(vj) < 4096 else "(((large)))"),
                        )
                    )
                # create out/ and outputs.json
                _outputs = link_outputs(
                    cache,
                    cached,
                    run_dir,
                    hardlinks=cfg["file_io"].get_bool("output_hardlinks"),
                    use_relative_output_paths=cfg["file_io"].get_bool("use_relative_output_paths"),
                )
                write_values_json(
                    cached, os.path.join(run_dir, "outputs.json"), namespace=task.name
                )
                logger.notice("done (cached)")
                # returning `cached`, not the rewritten `_outputs`, to retain opportunity to find
                # cached downstream inputs
                return (run_dir, cached)
            # start plugin coroutines and process inputs through them
            task_plugin_cors = [cor2 for _, cor2 in sorted(config.load_plugins(cfg, "task"))] + (
                _plugins or []
            )
            with compose_coroutines(
                [
                    (
                        lambda kwargs, cor=cor: cor(  # type: ignore
                            cfg, logger, _run_id_stack + [run_id], run_dir, task, **kwargs
                        )
                    )
                    for cor in task_plugin_cors
                ],
                {"inputs": inputs},
            ) as plugins:
                recv = next(plugins)
                inputs = recv["inputs"]
                # the plugins may have substituted the inputs; validate the
                # substitutes' override names as the originals were above
                _validate_hint_override_names(
                    task.hints, [b.name for b in inputs.enter_namespace("hints")]
                )
                _validate_runtime_override_names(inputs)

                # download input files, if needed
                posix_inputs = _download_task_input_files(
                    cfg,
                    logger,
                    logger_prefix,
                    run_dir,
                    _add_downloadable_defaults(cfg, task.available_inputs, inputs),
                    cache,
                )

                # create TaskContainer according to configuration
                container = new_task_container(cfg, logger, run_id, run_dir)
                maybe_container = container
                # Record source-relative paths observed while evaluating task expressions
                # (excluding outputs, in which relative paths resolve in the task working
                # directory). This is for cache coherence, separate from TaskContainer's
                # localized input map.
                cache_add_paths = CallCacheAddPaths()

                # evaluate input/postinput declarations, including mapping from host to
                # in-container file paths
                container_env = _eval_task_inputs(
                    logger, task, posix_inputs, container, cache_add_paths
                )

                is_wdl13 = wdl_version_geq(task.effective_wdl_version, WDLVersion.V1_3)
                runtime_env_base = container_env
                attempt_dependent_runtime_values = _attempt_dependent_runtime_value_names(
                    task, inputs, is_wdl13
                )
                # runtime_values entries edited by the plugins on the first
                # attempt, for prepare_attempt to reapply on each retry;
                # _try_task fills this in at the first attempt's plugin stage
                plugin_runtime_patch: dict[str, Any] = {}

                def prepare_attempt(
                    container: "TaskContainer",
                    attempt: int,
                ) -> Env.Bindings[Value.Base]:
                    # (Re)evaluate the requirements/runtime and hints expressions
                    # for the given attempt and deliver them to the container --
                    # process_runtime(), then process_hints(), which may use or
                    # ignore the hints -- then (re)build the task runtime info
                    # struct from the fresh values, and return the environment
                    # for evaluating the attempt's command (the task input
                    # environment with the rebuilt struct bound as `task`).
                    # In WDL 1.3 the section expressions may use the
                    # pre-evaluation subset of `task`, reflecting this attempt
                    # and the previous attempt's computed requirements; it's
                    # bound into the evaluation environment here, once, for
                    # both evaluators. The plugins that process the task's
                    # inputs, command, and outputs process the command and
                    # container only on the first attempt (see _try_task);
                    # on a retry, their edits to attempt-invariant runtime
                    # values are reapplied here from plugin_runtime_patch,
                    # while attempt-dependent values come from the fresh
                    # evaluation alone.
                    stdlib = TaskInputStdLib(
                        task.effective_wdl_version,
                        logger,
                        container,
                        source_dir=task.source_dir,
                        cache_add_paths=cache_add_paths,
                    )
                    eval_env = runtime_env_base
                    if is_wdl13:
                        eval_env = eval_env.bind(
                            "task",
                            container.task_runtime_info_subset_struct(run_id, task, attempt),
                        )
                    _eval_task_runtime(
                        cfg, logger, run_id, task, posix_inputs, container, eval_env, stdlib
                    )
                    hints_values = _eval_task_hints(task, posix_inputs, eval_env, stdlib)
                    container.process_hints(logger, hints_values)
                    # reapply the plugin edits captured on the first attempt
                    # (empty until then): the refresh above rebuilt
                    # runtime_values from the re-evaluated expressions alone,
                    # so restore the edited attempt-invariant entries before
                    # the task runtime info struct is built from them
                    for key, value in plugin_runtime_patch.items():
                        if value is _REMOVED_RUNTIME_VALUE:
                            container.runtime_values.pop(key, None)
                        else:
                            container.runtime_values[key] = value
                    ans_env = runtime_env_base
                    if wdl_version_geq(task.effective_wdl_version, WDLVersion.V1_2):
                        container.build_task_runtime_info_struct(logger, run_id, task)
                        assert container.task_runtime_info_struct is not None
                        if container.task_runtime_info_struct.value["attempt"].value != attempt:
                            # the builder contract allows a backend to supply
                            # the struct with a placeholder attempt; the runner
                            # sets the counter for the attempt being prepared
                            container.update_task_runtime_info_struct(attempt=Value.Int(attempt))
                        ans_env = ans_env.bind("task", container.task_runtime_info_struct)
                    return ans_env

                container_env = prepare_attempt(container, 0)

                # start container & run command (and retry if needed)
                container = _try_task(
                    cfg,
                    task,
                    logger,
                    plugins,
                    container,
                    container_env,
                    terminating,
                    cache_add_paths,
                    prepare_attempt=prepare_attempt,
                    has_task_plugins=bool(task_plugin_cors),
                    attempt_dependent_runtime_values=attempt_dependent_runtime_values,
                    plugin_runtime_patch=plugin_runtime_patch,
                )

                # bind output declarations to task runtime info with the final return code
                if wdl_version_geq(task.effective_wdl_version, WDLVersion.V1_2):
                    assert container.try_counter >= 1
                    assert container.last_exit_code is not None
                    container.update_task_runtime_info_struct(
                        task,
                        output_section=True,
                        attempt=Value.Int(container.try_counter - 1),
                        return_code=Value.Int(container.last_exit_code),
                    )
                    assert container.task_runtime_info_struct is not None
                    container_env = container_env.bind("task", container.task_runtime_info_struct)

                # evaluate output declarations
                outputs = _eval_task_outputs(logger, run_id, task, container_env, container)

                # create output_links
                outputs = link_outputs(
                    cache,
                    outputs,
                    run_dir,
                    hardlinks=cfg["file_io"].get_bool("output_hardlinks"),
                    use_relative_output_paths=cfg["file_io"].get_bool("use_relative_output_paths"),
                )

                # process outputs through plugins
                recv = plugins.send({"outputs": outputs})
                outputs = recv["outputs"]

                # clean up, if so configured, and make sure output files will be accessible to
                # downstream tasks
                _delete_work(cfg, logger, container, True)
                chmod_R_plus(run_dir, file_bits=0o660, dir_bits=0o770)
                _warn_output_basename_collisions(logger, outputs)

                # write outputs.json
                write_values_json(
                    outputs, os.path.join(run_dir, "outputs.json"), namespace=task.name
                )
                logger.notice("done")
                if not run_id.startswith("download-"):
                    cache.put(
                        cache_key,
                        outputs,
                        run_dir=run_dir,
                        inputs=cache_inputs,
                        add_paths=cache_add_paths,
                    )
                return (run_dir, outputs)
        except Exception as exn:
            tbtxt = traceback.format_exc()
            logger.debug(tbtxt)
            wrapper = RunFailed(task, run_id, run_dir)
            logmsg = _(
                str(wrapper),
                dir=run_dir,
                **error_json(
                    exn, traceback=tbtxt if not isinstance(exn, Error.RuntimeError) else None
                ),
            )
            if isinstance(exn, Terminated) and getattr(exn, "quiet", False):
                logger.debug(logmsg)
            else:
                logger.error(logmsg)
            try:
                write_atomic(
                    json.dumps(
                        error_json(
                            wrapper,
                            cause=exn,
                            traceback=tbtxt if not isinstance(exn, Error.RuntimeError) else None,
                        ),
                        indent=2,
                    ),
                    os.path.join(run_dir, "error.json"),
                )
            except Exception as exn2:
                logger.debug(traceback.format_exc())
                logger.critical(_("failed to write error.json", dir=run_dir, message=str(exn2)))
            try:
                if maybe_container:
                    _delete_work(cfg, logger, maybe_container, False)
            except Exception as exn2:
                logger.debug(traceback.format_exc())
                logger.error(_("delete_work also failed", exception=str(exn2)))
            raise wrapper from exn


def _eval_task_inputs(
    logger: logging.Logger,
    task: Tree.Task,
    posix_inputs: Env.Bindings[Value.Base],
    container: "TaskContainer",
    cache_add_paths: CallCacheAddPaths,
) -> Env.Bindings[Value.Base]:
    # Preprocess inputs: if None value is supplied for an input declared with a default but without
    # the ? type quantifier, remove the binding entirely so that the default will be used. In
    # contrast, if the input declaration has an -explicitly- optional type, then we'll allow the
    # supplied None to override any default.
    input_decls = task.available_inputs
    posix_inputs = posix_inputs.filter(
        lambda b: (
            not (
                isinstance(b.value, Value.Null)
                and b.name in input_decls
                and input_decls[b.name].expr
                and not input_decls[b.name].type.optional
            )
        )
    )

    # Map all the provided input File & Directory paths to in-container paths
    container.add_paths(_fspaths(posix_inputs))
    _warn_input_basename_collisions(logger, container)

    # copy posix_inputs with all File & Directory values mapped to their in-container paths
    def map_paths(fn: Value.File | Value.Directory) -> str:
        p = fn.value.rstrip("/")
        if isinstance(fn, Value.Directory):
            p += "/"
        return container.input_path_map[p]

    container_inputs = Value.rewrite_env_paths(posix_inputs, map_paths)

    # initialize value environment with the inputs
    container_env: Env.Bindings[Value.Base] = Env.Bindings()
    for b in container_inputs:
        assert isinstance(b, Env.Binding)
        v = b.value
        assert isinstance(v, Value.Base)
        container_env = container_env.bind(b.name, v)
        vj = json.dumps(v.json)
        logger.info(_("input", name=b.name, value=(v.json if len(vj) < 4096 else "(((large)))")))

    # collect remaining declarations requiring evaluation.
    decls_to_eval = _task_decl_eval_order(
        decl
        for decl in (task.inputs or []) + task.postinputs
        if not container_env.has_binding(decl.name)
    )

    # evaluate each declaration in that order
    # note: the write_* functions call container.add_paths as a side-effect
    stdlib = TaskInputStdLib(
        task.effective_wdl_version,
        logger,
        container,
        source_dir=task.source_dir,
        cache_add_paths=cache_add_paths,
    )
    for decl in decls_to_eval:
        assert isinstance(decl, Tree.Decl)

        def postprocess_decl(value: Value.Base, decl: Tree.Decl = decl) -> Value.Base:
            return _postprocess_task_decl_paths(
                decl,
                value,
                lambda w: _resolve_task_decl_path_into_container(
                    task, decl.name, w, container, cache_add_paths
                ),
            )

        v = _eval_task_decl(logger, decl, container_env, stdlib, postprocess_decl)
        vj = json.dumps(v.json)
        logger.info(_("eval", name=decl.name, value=(v.json if len(vj) < 4096 else "(((large)))")))
        container_env = container_env.bind(decl.name, v)

    return container_env


def _download_task_input_files(
    cfg: config.Loader,
    logger: logging.Logger,
    logger_prefix: list[str],
    run_dir: str,
    inputs: Env.Bindings[Value.Base],
    cache: CallCache,
) -> Env.Bindings[Value.Base]:
    """
    Find all File & Directory input values that are downloadable URIs (including any nested within
    compound values). Download them to some location under run_dir and return a copy of the inputs
    with the URI values replaced by the downloaded paths.
    """

    downloads = 0
    download_bytes = 0
    cached_hits = 0

    def rewriter(v: Value.Directory | Value.File) -> str:
        nonlocal downloads, download_bytes, cached_hits
        directory = isinstance(v, Value.Directory)
        uri = v.value
        if downloadable(cfg, uri, directory=directory):
            logger.info(_(f"download input {'directory' if directory else 'file'}", uri=uri))
            cached, filename = download(
                cfg,
                logger,
                cache,
                uri,
                directory=directory,
                run_dir=os.path.join(run_dir, "download", str(downloads), "."),
                logger_prefix=logger_prefix + [f"download{downloads}"],
            )
            if cached:
                cached_hits += 1
            else:
                sz = pathsize(filename)
                logger.info(_("downloaded input", uri=uri, path=filename, bytes=sz))
                downloads += 1
                download_bytes += sz
            return filename
        return uri

    ans = Value.rewrite_env_paths(inputs, rewriter)
    if downloads or cached_hits:
        logger.notice(
            _(
                "processed input URIs",
                downloaded=downloads,
                downloaded_bytes=download_bytes,
                cached=cached_hits,
            )
        )
    return ans


def _task_decl_eval_order(decls: Iterable[Tree.Decl]) -> list[Tree.Decl]:
    """
    Topologically sort task declarations for evaluation.
    """
    decls_by_id, decls_adj = Tree._decl_dependency_matrix(list(decls))
    ans = [decls_by_id[did] for did in _util.topsort(decls_adj)]
    # NOTE: _util.topsort() throws on cycles, but those should have been rejected in static
    # typechecking prior to this.
    assert len(decls_by_id) == len(ans)
    return ans


def _eval_task_decl(
    logger: logging.Logger,
    decl: Tree.Decl,
    env: Env.Bindings[Value.Base],
    stdlib: StdLib.Base,
    postprocess_paths: Callable[[Value.Base], Value.Base],
) -> Value.Base:
    """
    Evaluate one task declaration and apply File/Directory path rewriting logic (which differs
    between input/private and output declarations).
    """
    try:
        value = decl.expr.eval(env, stdlib=stdlib).coerce(decl.type) if decl.expr else Value.Null()
        _warn_struct_extra(logger, decl.name, value)
        return postprocess_paths(value)
    except Error.RuntimeError as exn:
        setattr(exn, "job_id", decl.workflow_node_id)
        raise
    except Exception as exn:
        exn2 = Error.EvalError(decl, str(exn))
        setattr(exn2, "job_id", decl.workflow_node_id)
        raise exn2 from exn


def _postprocess_task_decl_paths(
    decl: Tree.Decl,
    value: Value.Base,
    resolve_path: Callable[[Value.File | Value.Directory], str],
) -> Value.Base:
    """
    Replace non-existent File/Directory paths with None (Value.Null), then coerce to the
    declaration type (which may raise if the declaration is non-optional).
    """
    first_missing_error: Error.RuntimeError | None = None

    def rewrite_missing_path(v: Value.File | Value.Directory) -> str | None:
        nonlocal first_missing_error
        try:
            return resolve_path(v)
        except _TaskDeclPathMissing as exn:
            if not first_missing_error:
                first_missing_error = exn.error
            return None

    value = Value.rewrite_paths(value, rewrite_missing_path)
    try:
        return value.coerce(decl.type)
    except FileNotFoundError:  # from Value.Null.coerce(File|Directory)
        err = first_missing_error or Error.InputError(
            f"File/Directory path not found in task declaration {decl.name}"
        )
        setattr(err, "job_id", decl.workflow_node_id)
        raise err


def _task_decl_path_value(v: Value.File | Value.Directory) -> str:
    return v.value.rstrip("/") + ("/" if isinstance(v, Value.Directory) else "")


def _resolve_task_decl_path_into_container(
    task: Tree.Task,
    decl_name: str,
    v: Value.File | Value.Directory,
    container: "TaskContainer",
    cache_add_paths: CallCacheAddPaths,
) -> str:
    """
    Resolve a task input/private declaration File/Directory path into the task container.

    Paths built from already-localized input Directories are checked against their host backing
    directories. Other relative paths are WDL 1.2 source-relative paths: resolve them under the WDL
    source directory, record them in ``cache_add_paths``, mount them into the task container, and
    return the container path.
    """
    ans = _task_decl_input_directory_child_path(decl_name, v, container)
    if ans is None:
        raise _TaskDeclPathMissing(
            Error.InputError(
                f"File/Directory path not found in task declaration {decl_name}: "
                + _task_decl_path_value(v)
            )
        )
    if ans != v.value:
        return ans

    if not wdl_version_geq(task.effective_wdl_version, WDLVersion.V1_2):
        return v.value

    result = resolve_source_relative_path(
        container.cfg, task.source_dir, f"task declaration {decl_name}", v
    )
    if result.absent_path:
        cache_add_paths.add(result.absent_path, absent=True)
        raise _TaskDeclPathMissing(
            Error.InputError(
                f"File/Directory path not found in task declaration {decl_name}: "
                + result.absent_path
            )
        )
    assert result.value is not None
    if not result.source_path:
        return result.value

    cache_add_paths.add(result.source_path)
    container.add_paths({result.source_path})
    return container.input_path_map[result.source_path]


def _task_decl_input_directory_child_path(
    decl_name: str, v: Value.File | Value.Directory, container: "TaskContainer"
) -> str | None:
    """
    Check a task File/Directory path formulated by path logic from another input Directory.

    input {
        Directory d
    }
    File f = join_paths(d, "file.txt")
    Directory? maybe = join_paths(d, "maybe/")

    Existing children must match the declared File/Directory kind. Directory children are returned
    with the trailing slash expected by TaskContainer. Missing children return None so optional
    declarations can become Null.
    """
    isdir = isinstance(v, Value.Directory)
    container_path = v.value.rstrip("/") + ("/" if isdir else "")
    found_input, host_path = container._input_host_path(container_path)
    if not found_input:
        return v.value
    assert host_path is not None
    if not os.path.exists(host_path.rstrip("/")):
        return None  # induces to Value.Null()
    if os.path.isdir(host_path) if isdir else os.path.isfile(host_path):
        return container_path if isdir else v.value
    raise Error.InputError(
        f"task declaration {decl_name} uses file/directory with the wrong type: " + v.value
    )


def _warn_input_basename_collisions(logger: logging.Logger, container: "TaskContainer") -> None:
    basenames = Counter(
        [os.path.basename(p.removesuffix("/")) for p in container.input_path_map_rev]
    )
    collisions = [nm for nm, n in basenames.items() if n > 1]
    if collisions:
        logger.warning(
            _(
                "mounting input files with colliding basenames in separate container directories",
                basenames=collisions,
            )
        )


def _eval_task_runtime(
    cfg: config.Loader,
    logger: logging.Logger,
    run_id: str,
    task: Tree.Task,
    inputs: Env.Bindings[Value.Base],
    container: "TaskContainer",
    env: Env.Bindings[Value.Base],
    stdlib: StdLib.Base,
) -> None:
    # evaluate runtime{} expressions (merged with any configured defaults), in
    # the given environment (the caller binds the pre-evaluation `task` struct
    # for the attempt, in WDL 1.3)
    runtime_defaults = cfg.get_dict("task_runtime", "defaults")
    if run_id.startswith("download-"):
        runtime_defaults.update(cfg.get_dict("task_runtime", "download_defaults"))
    runtime_values = {}
    for key, v in runtime_defaults.items():
        runtime_values[key] = Value.from_json(Type.Any(), v)
    for key, expr in task.runtime.items():  # evaluate expressions in source code
        runtime_values[key] = expr.eval(env, stdlib)
    for b in inputs.enter_namespace("runtime"):
        runtime_values[b.name] = b.value  # input overrides
    for b in inputs.enter_namespace("requirements"):
        runtime_values[b.name] = b.value
    if "return_codes" in runtime_values and wdl_version_geq(
        task.effective_wdl_version, WDLVersion.V1_2
    ):
        runtime_values["returnCodes"] = runtime_values.pop("return_codes")
    if "max_retries" in runtime_values and wdl_version_geq(
        task.effective_wdl_version, WDLVersion.V1_2
    ):
        runtime_values["maxRetries"] = runtime_values.pop("max_retries")
    logger.debug(_("runtime values", **{key: str(v) for key, v in runtime_values.items()}))

    # have container implementation validate & postprocess into container.runtime_values;
    # clear it here, before dispatch, so each attempt rebuilds it from scratch while
    # still keeping anything the implementation populates before invoking the base
    # process_runtime()
    container.runtime_values = {}
    container.process_runtime(logger, runtime_values)

    if container.runtime_values:
        logger.info(_("effective runtime", **container.runtime_values))

    # add any configured overrides for in-container environment variables
    container.runtime_values.setdefault("env", {})
    env_vars_override = {}
    env_vars_skipped = []
    for ev_name, ev_value in cfg["task_runtime"].get_dict("env").items():
        if ev_value is None:
            try:
                env_vars_override[ev_name] = os.environ[ev_name]
            except KeyError:
                env_vars_skipped.append(ev_name)
        else:
            env_vars_override[ev_name] = str(ev_value)
    if env_vars_skipped:
        logger.warning(
            _("skipping pass-through of undefined environment variable(s)", names=env_vars_skipped)
        )
    if cfg.get_bool("file_io", "mount_tmpdir") or task.name in cfg.get_list(
        "file_io", "mount_tmpdir_for"
    ):
        env_vars_override["TMPDIR"] = os.path.join(
            container.container_dir, "work", "_miniwdl_tmpdir"
        )
    if env_vars_override:
        # usually don't dump values into log, as they may often be auth tokens
        logger.notice(
            _(
                "overriding environment variables (portability warning)",
                names=list(env_vars_override.keys()),
            )
        )
        logger.debug(
            _("overriding environment variables (portability warning)", **env_vars_override)
        )
        container.runtime_values["env"].update(env_vars_override)

    # process decls with "env" decorator
    env_decls: dict[str, Value.Base] = {}
    for decl in (task.inputs or []) + task.postinputs:
        if decl.decor.get("env", False) is True:
            v = env[decl.name]
            if isinstance(v, (Value.String, Value.File, Value.Directory)):
                v = v.value
            else:
                v = json.dumps(v.json)
            env_decls[decl.name] = v
    container.runtime_values["env"].update(env_decls)

    unused_keys = [
        key
        for key in runtime_values
        if key not in ("memory", "docker", "container") and key not in container.runtime_values
    ]
    if unused_keys:
        logger.warning(_("ignored runtime settings", keys=unused_keys))


def _eval_hint_value(
    v: Tree.HintValue, env: Env.Bindings[Value.Base], stdlib: StdLib.Base
) -> Value.Base:
    # recursively evaluate a task hints value: expressions evaluate to their
    # WDL.Value; nested hints{...} objects and input{...}/output{...} blocks
    # become Value.Struct of Type.Object (the input/output block kind follows
    # from the key the block is stored under, so it isn't retained in the
    # evaluated value)
    if isinstance(v, Expr.Base):
        return v.eval(env, stdlib)
    members: dict[str, Value.Base] = {}
    member_types: dict[str, Type.Base] = {}
    for k, vv in v.values.items():
        # a hints object's reserved keys are normalized like the top-level ones; an
        # input/output block's keys are input/output names
        if isinstance(v, Tree.HintsObject):
            k = Tree._TASK_HINT_ALIASES.get(k, k)
        members[k] = _eval_hint_value(vv, env, stdlib)
        member_types[k] = members[k].type
    return Value.Struct(Type.Object(member_types), members)


def _without_hint_overrides(
    available: Env.Bindings[Tree.Decl], inputs: Env.Bindings[Value.Base]
) -> Env.Bindings[Value.Base]:
    # Remove task hint overrides (e.g. "hints.max_cpu", or "call.hints.max_cpu" in
    # workflow inputs) from the inputs used for call caching: hints mustn't affect
    # results (WDL 1.2 spec, Hints section), so changing one shouldn't force a re-run.
    def is_hint_override(b: Env.Binding[Value.Base]) -> bool:
        found = _find_override_namespace(b.name.split("."), lambda p: p in available)
        return found is not None and found[0] == "hints"

    return inputs.filter(lambda b: not is_hint_override(b))


def _validate_runtime_override_names(inputs: Env.Bindings[Value.Base]) -> None:
    # Validate launch-input runtime/requirements override names arriving as
    # raw bindings (the Python-API path, bypassing launch-input parsing):
    # each name must be an identifier, as a source-declared key must be (see
    # WDL._validate_override_name, applied during launch-input parsing).
    for namespace in ("runtime", "requirements"):
        for b in inputs.enter_namespace(namespace):
            _validate_override_name(namespace, b.name)


def _validate_hint_override_names(
    task_hints: dict[str, Tree.HintValue], override_names: Iterable[str]
) -> None:
    # Every route to task execution validates hint override names here
    # (workflow startup, and in run_local_task both before the call cache
    # lookup and on plugin-substituted inputs) -- including bindings built
    # through the Python API, which bypass launch-input parsing. Each name
    # must be an identifier addressing a top-level hint key, and it may not
    # target a key declared with a hints{...}/input{...}/output{...} block.
    seen: dict[str, str] = {}
    for name in override_names:
        _reject_dotted_hint_override(name)
        canonical = Tree._TASK_HINT_ALIASES.get(name, name)
        if canonical in seen:
            raise Error.InputError(
                f"hint overrides '{seen[canonical]}' and '{name}' name the same hint;"
                " supply only one"
            )
        _validate_override_name("hints", name)
        seen[canonical] = name
        declared = task_hints.get(name)
        if isinstance(declared, (Tree.HintsObject, Tree.IOHints)):
            kind = "hints" if isinstance(declared, Tree.HintsObject) else declared.kind
            raise Error.InputError(
                f"unsupported hint override '{name}': the '{name}' hint is declared"
                f" with a {kind} {{ ... }} block, which cannot be overridden yet"
                " (see chanzuckerberg/miniwdl#967)"
            )


def _eval_task_hints(
    task: Tree.Task,
    inputs: Env.Bindings[Value.Base],
    env: Env.Bindings[Value.Base],
    stdlib: StdLib.Base,
) -> dict[str, Value.Base]:
    """
    Evaluate a task's ``hints{}`` section to ``dict[str, Value.Base]`` for
    :meth:`WDL.runtime.task_container.TaskContainer.process_hints`.

    Like :func:`_eval_task_runtime`, evaluate hint expressions in the task input
    environment ``env`` (the caller binds the pre-evaluation ``task`` struct for
    the attempt, in WDL 1.3). Overrides in the ``hints`` namespace of
    ``inputs`` replace top-level keys without evaluating superseded expressions.
    They may also supply hint keys the task doesn't declare; their values are
    scalars or arrays (structured override values are rejected). Nested
    ``hints{...}`` objects and ``input{...}``/``output{...}`` blocks declared in
    the source evaluate to :class:`WDL.Value.Struct` of :class:`WDL.Type.Object`.
    As with ``requirements{}``, an evaluation error propagates (failing the
    task); overriding a hint avoids evaluating its expression.
    """
    hint_bindings = list(inputs.enter_namespace("hints"))
    # reserved hints' camelCase aliases are normalized (in declared hints and
    # overrides alike), so an override given as maxMemory supersedes a declared
    # max_memory, and consumers need check only one name
    # _validate_hint_override_names has already excluded alias conflicts
    overrides = {Tree._TASK_HINT_ALIASES.get(b.name, b.name): b.value for b in hint_bindings}

    ans: dict[str, Value.Base] = {}
    for key, v in task.hints.items():
        key = Tree._TASK_HINT_ALIASES.get(key, key)
        if key not in overrides:
            ans[key] = _eval_hint_value(v, env, stdlib)
    ans.update(overrides)
    return ans


def _edited_runtime_value_names(before: dict[str, Any], after: dict[str, Any]) -> set[str]:
    """
    Names of top-level entries added to, removed from, or changed in a
    runtime_values dict between two shallow snapshots of it (e.g. around
    _try_task's consultation of the plugins that process the task's inputs,
    command, and outputs). Scalars compare by value and any other value by
    identity, so a rebinding counts as a change, an in-place edit to a
    nested value goes undetected, and no non-scalar value's own equality
    -- which might recurse or raise -- is ever invoked.
    """
    ans = set(before.keys() ^ after.keys())
    for key in before.keys() & after.keys():
        b, a = before[key], after[key]
        if b is a:
            continue
        b_type = type(b)
        # identity checks only: even classifying a value by its type must
        # not invoke equality, which a custom metaclass could override
        if (b_type is bool or b_type is int or b_type is float or b_type is str) and type(
            a
        ) is b_type:
            if b != a:
                ans.add(key)
        else:
            ans.add(key)
    return ans


# runtime_values entries that the base process_runtime() derives from a
# requirements/runtime section entry of another name (likewise counting the
# renames _eval_task_runtime applies to the evaluated values); a runtime_values
# entry produced by any other section entry keeps the entry's name
_RUNTIME_VALUE_DERIVED_NAMES: dict[str, tuple[str, ...]] = {
    "memory": ("memory_reservation", "memory_limit"),
    "container": ("docker",),
    "max_retries": ("maxRetries",),
    "return_codes": ("returnCodes",),
}


def _runtime_value_names_from_source(key: str) -> set[str]:
    # the runtime_values entries a requirements/runtime section entry can produce
    return {key, *_RUNTIME_VALUE_DERIVED_NAMES.get(key, ())}


def _attempt_dependent_runtime_value_names(
    task: Tree.Task, inputs: Env.Bindings[Value.Base], wdl13: bool
) -> set[str]:
    """
    Names of container.runtime_values entries whose producing requirements/
    runtime expression references the attempt context (a retry-varying `task`
    member), so the entries are re-evaluated for each attempt. A section entry
    superseded by a launch-input override isn't attempt-dependent: the override
    value, not the expression, produces its entries, identically on every
    attempt. Only the section expressions themselves need examining -- input
    and private declarations are typechecked and evaluated without the
    pre-evaluation `task` struct, so a declaration an expression references
    cannot carry an attempt reference into it.
    """
    overridden: set[str] = set()
    for namespace in ("runtime", "requirements"):
        for b in inputs.enter_namespace(namespace):
            overridden |= _runtime_value_names_from_source(b.name)
    ans: set[str] = set()
    for key, expr in task.runtime.items():
        if _first_retry_varying_task_member([expr], wdl13=wdl13) is not None:
            ans |= _runtime_value_names_from_source(key)
    return ans - overridden


# plugin_runtime_patch entry marking a runtime_values entry the plugin
# removed on the first attempt: prepare_attempt removes it again on each
# retry refresh
_REMOVED_RUNTIME_VALUE = object()


def _try_task(
    cfg: config.Loader,
    task: Tree.Task,
    logger: logging.Logger,
    plugins: TaskPluginCoroutine,
    container: "TaskContainer",
    container_env: Env.Bindings[Value.Base],
    terminating: Callable[[], bool],
    cache_add_paths: CallCacheAddPaths,
    prepare_attempt: Callable[["TaskContainer", int], Env.Bindings[Value.Base]],
    has_task_plugins: bool,
    attempt_dependent_runtime_values: set[str],
    plugin_runtime_patch: dict[str, Any],
) -> "TaskContainer":
    """
    Run the task command in the container, retrying up to runtime.preemptible occurrences of
    Interrupted errors, plus up to runtime.maxRetries occurrences of any error.

    The retry budgets come from the first attempt's process_runtime() results. Before
    each retry, prepare_attempt re-evaluates the requirements and hints for the new
    attempt and returns the environment to evaluate the command in; the budgets are
    not re-read from the refreshed values. The plugins' first-attempt edits to
    attempt-invariant runtime values are captured into plugin_runtime_patch for
    prepare_attempt to reapply on each retry; if they edited an attempt-dependent
    runtime value, a retry fails instead (see below).
    """
    from docker.errors import BuildError as DockerBuildError  # delay heavy import

    max_retries = container.runtime_values.get("maxRetries", 0)
    max_interruptions = container.runtime_values.get("preemptible", 0)
    retries = 0
    interruptions = 0

    command = None
    plugin_changed_command = False
    # names of attempt-dependent container.runtime_values entries edited on
    # the first attempt by the plugin that processed the task's inputs,
    # command, and outputs (detected at the plugin stage below); a retry
    # cannot proceed with such an edit, so it fails instead (see the retry
    # path below). The plugin's other runtime-value edits are captured into
    # plugin_runtime_patch at the same point.
    plugin_attempt_dependent_edits: set[str] = set()
    assert isinstance(task.command, Expr.TaskCommand)
    # Most task.* values can change from one attempt to the next (task.attempt,
    # and in WDL 1.3 also task.previous and the computed requirements, which are
    # re-evaluated per attempt), so a command referencing any of them must be
    # re-evaluated on retry. Commands referencing only invariant members
    # (task.name and the like) needn't be.
    is_wdl13 = wdl_version_geq(task.effective_wdl_version, WDLVersion.V1_3)
    command_task_member = _task_command_retry_varying_member(task.command, wdl13=is_wdl13)

    while True:
        if terminating():
            raise Terminated()

        if command is None or command_task_member is not None:
            command = _eval_task_command(
                cfg,
                task,
                logger,
                container,
                container_env,
                cache_add_paths=cache_add_paths,
            )
            if container.try_counter == 1:
                assert retries == 0 and interruptions == 0 and not plugin_changed_command
                # let plugin(s) process command & container. These plugins
                # (the coroutine plugins that process the task's inputs,
                # command, and outputs -- not container backends) process
                # the command and container only on this first attempt;
                # when a retry is possible, copy runtime_values (shallowly)
                # beforehand so their edits to it can be detected
                # afterwards: edits to attempt-invariant entries go into
                # plugin_runtime_patch, for prepare_attempt to reapply on
                # each retry, while an edit to an attempt-dependent entry
                # makes a retry fail (see the retry path below).
                runtime_values_before_plugins = (
                    dict(container.runtime_values)
                    if has_task_plugins and (max_retries > 0 or max_interruptions > 0)
                    else None
                )
                recv = plugins.send({"command": command, "container": container})
                plugin_command, container = (recv[k] for k in ("command", "container"))
                if plugin_command != command:
                    plugin_changed_command = True
                    command = plugin_command
                if runtime_values_before_plugins is not None:
                    plugin_edits = _edited_runtime_value_names(
                        runtime_values_before_plugins, container.runtime_values
                    )
                    plugin_attempt_dependent_edits = plugin_edits & attempt_dependent_runtime_values
                    for key in plugin_edits - attempt_dependent_runtime_values:
                        plugin_runtime_patch[key] = container.runtime_values.get(
                            key, _REMOVED_RUNTIME_VALUE
                        )
        assert isinstance(command, str)
        logger.debug(_("command", command=command.strip()))

        if cfg.get_bool("file_io", "copy_input_files") or task.name in cfg.get_list(
            "file_io", "copy_input_files_for"
        ):
            # must follow command interpolation, which can add new input files via write_*
            container.copy_input_files(logger)
        host_tmpdir = (
            os.path.join(container.host_work_dir(), "_miniwdl_tmpdir")
            if cfg.get_bool("file_io", "mount_tmpdir")
            or task.name in cfg.get_list("file_io", "mount_tmpdir_for")
            else None
        )

        try:
            # start container & run command
            if host_tmpdir:
                logger.debug(_("creating task temp directory", TMPDIR=host_tmpdir))
                os.mkdir(host_tmpdir, mode=0o770)
            try:
                container.run(logger, command)
                return container
            finally:
                if host_tmpdir:
                    logger.info(_("deleting task temp directory", TMPDIR=host_tmpdir))
                    rmtree_atomic(host_tmpdir)
                if (
                    "preemptible" in container.runtime_values
                    and cfg.has_option("task_runtime", "_mock_interruptions")
                    and interruptions < cfg["task_runtime"].get_int("_mock_interruptions")
                ):
                    raise Interrupted("mock interruption") from None
        except Exception as exn:
            if isinstance(exn, Interrupted) and interruptions < max_interruptions:
                logger.error(
                    _(
                        "interrupted task will be retried",
                        error=exn.__class__.__name__,
                        message=str(exn),
                        prev_interruptions=interruptions,
                        max_interruptions=max_interruptions,
                    )
                )
                interruptions += 1
            elif (
                not isinstance(exn, (Terminated, DockerBuildError))
                and retries < max_retries
                and not terminating()
            ):
                logger.error(
                    _(
                        "failed task will be retried",
                        error=exn.__class__.__name__,
                        message=str(exn),
                        prev_retries=retries,
                        max_retries=max_retries,
                    )
                )
                retries += 1
            else:
                raise
            if command_task_member is not None and plugin_changed_command:
                # Our plugin API, designed well before the addition of `task.attempt`
                # in WDL 1.2, doesn't allow for reprocessing the command after a
                # retry; to be safe, we fail if the command uses a task.* value
                # that can change on retry and the plugin changed the (first-try)
                # command.
                member_ref = f"task.{command_task_member}" if command_task_member else "task"
                raise Error.RuntimeError(
                    f"Cannot retry with an updated {member_ref} value: a plugin that "
                    f"processes the task's inputs, command, and outputs changed the "
                    f"command"
                ) from exn
            if plugin_attempt_dependent_edits:
                # A plugin changed a runtime value whose expression references
                # the attempt context: the retry would re-evaluate the
                # expression, discarding the change, and the changed value
                # cannot be carried into the re-evaluation -- fail instead of
                # proceeding with either value silently substituted.
                raise Error.RuntimeError(
                    "Cannot retry: runtime value(s) "
                    + ", ".join(sorted(plugin_attempt_dependent_edits))
                    + " were changed by a plugin that processes the task's inputs, "
                    "command, and outputs, and their expressions reference the "
                    "attempt context (task.attempt/task.previous), so the changed "
                    "values cannot be carried into the retry"
                ) from exn
            if is_wdl13:
                # Snapshot the outgoing attempt's computed requirements; the next
                # attempt exposes them as task.previous (in requirements, hints,
                # command, and outputs).
                container.snapshot_task_previous(task)
            _delete_work(cfg, logger, container, False)
            container.reset(logger)
            container_env = prepare_attempt(container, container.try_counter - 1)


def _eval_task_command(
    cfg: config.Loader,
    task: Tree.Task,
    logger: logging.Logger,
    container: "TaskContainer",
    container_env: Env.Bindings[Value.Base],
    cache_add_paths: CallCacheAddPaths,
) -> str:
    """
    Evaluate the task command expression, in the attempt's prepared
    environment (already binding the task runtime info struct for the
    attempt; see prepare_attempt in run_local_task). In WDL 1.2, this may
    occur multiple times if retrying and the command uses `task.attempt`.
    """
    old_command_dedent = cfg["task_runtime"].get_bool("old_command_dedent")
    # pylint: disable=E1101
    placeholder_re = regex.compile(cfg["task_runtime"]["placeholder_regex"], flags=regex.POSIX)
    command_stdlib = TaskInputStdLib(
        task.effective_wdl_version,
        logger,
        container,
        source_dir=task.source_dir,
        cache_add_paths=cache_add_paths,
        eval_context=StdLib.EvalContext(placeholder_regex=placeholder_re),
    )
    assert isinstance(task.command, Expr.TaskCommand)
    ans = task.command.eval(container_env, command_stdlib, dedent=not old_command_dedent).value
    if old_command_dedent:  # see issue #674
        ans = _util.strip_leading_whitespace(ans)[1]
    return ans


# members of the `task` runtime info struct whose values are fixed for the
# duration of a task run; all other members reflect the current attempt (the
# attempt counter, the previous attempt's computed requirements, and the
# requirements as re-evaluated for this attempt)
_TASK_INVARIANT_MEMBERS = frozenset(["name", "id", "meta", "parameter_meta"])


def _task_command_retry_varying_member(command: Expr.TaskCommand, wdl13: bool) -> str | None:
    """
    If the task command references a member of the `task` runtime info struct whose
    value can change from one attempt to the next, return the name of the first such
    member accessed (e.g. "attempt" or "previous"; "" for a bare `task` reference,
    which captures the whole struct). Return None if the command references only
    members that cannot change between attempts, or doesn't reference `task`.
    """
    return _first_retry_varying_task_member(
        [part.expr for part in command.parts if isinstance(part, Expr.Placeholder)],
        wdl13=wdl13,
    )


def _first_retry_varying_task_member(exprs: Iterable[Expr.Base], wdl13: bool) -> str | None:
    """
    Like :func:`_task_command_retry_varying_member`, but over an arbitrary set of
    expressions (e.g. a requirements/runtime section entry).

    In WDL 1.3 the requirements/hints expressions may themselves use task.attempt
    and task.previous, so every non-invariant member can vary. In WDL 1.2 they
    cannot, so only `attempt` (and a bare `task`, which includes it) can vary.
    """

    def varies(member: str) -> bool:
        if member == "":
            return True  # a bare `task` reference captures the attempt member too
        return member == "attempt" if not wdl13 else member not in _TASK_INVARIANT_MEMBERS

    exprs = list(exprs)
    while exprs:
        expr = exprs.pop()
        member: str | None = None
        task_rooted = False
        if isinstance(expr, Expr.Ident):
            if expr.name == "task":
                member = ""
                task_rooted = True
            elif expr.name.startswith("task."):
                member = expr.name.split(".")[1]
                task_rooted = True
        elif isinstance(expr, Expr.Get):
            # descend to the root of the member-access chain; the member accessed
            # directly on `task` is the last non-None member seen before reaching
            # the root identifier
            node: Expr.Base = expr
            while isinstance(node, Expr.Get):
                if node.member is not None:
                    member = node.member
                node = node.expr
            if isinstance(node, Expr.Ident) and node.name == "task":
                task_rooted = True
                if member is None:
                    member = ""
            else:
                member = None
        if member is not None and varies(member):
            return member
        if not task_rooted:
            # a task-rooted access is fully accounted above; don't descend into
            # it, lest its root identifier be misread as a bare `task` reference
            exprs.extend(child for child in expr.children if isinstance(child, Expr.Base))
    return None


def _eval_task_outputs(
    logger: logging.Logger,
    run_id: str,
    task: Tree.Task,
    env: Env.Bindings[Value.Base],
    container: "TaskContainer",
) -> Env.Bindings[Value.Base]:
    stdout_file = os.path.join(container.host_dir, "stdout.txt")
    with suppress(FileNotFoundError):
        if os.path.getsize(stdout_file) > 0 and not run_id.startswith("download-"):
            # If the task produced nonempty stdout that isn't used in the WDL outputs, generate a
            # courtesy log message directing user where to find it
            stdout_used = False
            expr_stack = [outp.expr for outp in task.outputs]
            while expr_stack:
                expr = expr_stack.pop()
                assert isinstance(expr, Expr.Base)
                if isinstance(expr, Expr.Apply) and expr.function_name == "stdout":
                    stdout_used = True
                else:
                    expr_stack.extend(expr.children)  # type: ignore[arg-type]
            if not stdout_used:
                logger.info(
                    _(
                        "command stdout unused; consider output `File cmd_out = stdout()`"
                        " or redirect command to stderr log >&2",
                        stdout_file=stdout_file,
                    )
                )

    stdlib = TaskOutputStdLib(task.effective_wdl_version, logger, container)
    outputs: Env.Bindings[Value.Base] = Env.Bindings()

    # evaluate output declarations in dependency order
    for decl in _task_decl_eval_order(task.outputs):
        assert decl.expr

        def postprocess_output_decl(value: Value.Base, decl: Tree.Decl = decl) -> Value.Base:
            return _postprocess_task_output_decl_paths(logger, decl, value, container)

        def output_host_path(v: Value.File | Value.Directory, decl: Tree.Decl = decl) -> str | None:
            return _task_output_host_path(logger, decl.name, v, container)

        # evaluate and check existence of in-container File/Directory output paths (tolerating
        # non-existence for optional outputs); bind to env for subsequent decls
        v = _eval_task_decl(logger, decl, env, stdlib, postprocess_output_decl)
        env = env.bind(decl.name, v)

        # rewrite in-container File/Directory paths to host paths, bind in outputs env
        try:
            v = Value.rewrite_paths(v, output_host_path)
        except Error.RuntimeError as exn:
            setattr(exn, "job_id", decl.workflow_node_id)
            raise
        outputs = outputs.bind(decl.name, v)

    return outputs


def _postprocess_task_output_decl_paths(
    logger: logging.Logger,
    decl: Tree.Decl,
    value: Value.Base,
    container: "TaskContainer",
) -> Value.Base:
    """
    Log a task output value, then resolve missing File/Directory paths.
    """
    vj = json.dumps(value.json)
    logger.info(
        _("output", name=decl.name, value=(value.json if len(vj) < 4096 else "(((large)))"))
    )
    return _postprocess_task_decl_paths(
        decl,
        value,
        lambda v: _resolve_task_output_decl_path(decl.name, v, container),
    )


def _resolve_task_output_decl_path(
    output_name: str,
    v: Value.File | Value.Directory,
    container: "TaskContainer",
) -> str:
    ans = _task_output_missing_path(output_name, v, container)
    if ans is None:
        raise _TaskDeclPathMissing(
            OutputError(
                f"File/Directory path not found in task output {output_name}: "
                + _task_decl_path_value(v)
            )
        )
    return ans


def _task_output_missing_path(
    output_name: str,
    v: Value.File | Value.Directory,
    container: "TaskContainer",
) -> str | None:
    """
    Return None for a task output File/Directory path missing from the container.

    A present path of the wrong kind is an output error, even for optional outputs.
    """
    container_path = v.value
    if isinstance(v, Value.Directory):
        if not container_path.endswith("/"):
            container_path += "/"
        if container.host_path(container_path) is not None:
            return v.value
        file_path = v.value.rstrip("/")
        if file_path and container.host_path(file_path) is not None:
            raise OutputError(f"Directory task output {output_name} is not a directory: {v.value}")
        return None

    if container.host_path(container_path) is not None:
        return v.value
    if container.host_path(container_path + "/") is not None:
        raise OutputError(f"File task output {output_name} is not a file: {v.value}")
    return None


def _task_output_host_path(
    logger: logging.Logger,
    output_name: str,
    v: Value.File | Value.Directory,
    container: "TaskContainer",
) -> str | None:
    """
    Rewrite an existing task output File/Directory path from container path to host path.
    """
    container_path = v.value
    if isinstance(v, Value.Directory) and not container_path.endswith("/"):
        container_path += "/"
    host_path = container.host_path(container_path)
    assert host_path is not None
    if isinstance(v, Value.Directory):
        host_path = host_path.removesuffix("/")
        _check_directory(host_path, output_name)
        logger.debug(_("output dir", container=container_path, host=host_path))
    else:
        logger.debug(_("output file", container=container_path, host=host_path))
    return host_path


def _check_directory(host_path: str, output_name: str) -> None:
    """
    Traverse an output directory to check that all symlinks are relative & resolve inside the dir.
    """
    if not os.path.isdir(host_path):
        raise OutputError(f"Directory task output {output_name} is not a directory: {host_path}")

    def raiser(exc: OSError):
        raise exc

    for root, subdirs, files in os.walk(host_path, onerror=raiser, followlinks=False):
        for fn in files:
            fn = os.path.join(root, fn)
            if os.path.islink(fn) and (
                not os.path.exists(fn)
                or os.path.isabs(os.readlink(fn))
                or not path_really_within(fn, host_path)
            ):
                raise OutputError(f"Directory in output {output_name} contains unusable symlink")


def _delete_work(
    cfg: config.Loader,
    logger: logging.Logger,
    container: "TaskContainer | None",
    success: bool,
) -> None:
    opt = cfg["file_io"]["delete_work"].strip().lower()
    if container and (
        opt == "always" or (success and opt == "success") or (not success and opt == "failure")
    ):
        if success and not cfg["file_io"].get_bool("output_hardlinks"):
            logger.warning(
                "ignoring configuration [file_io] delete_work because it requires also output_hardlinks = true"
            )
            return
        container.delete_work(logger, delete_streams=not success)
