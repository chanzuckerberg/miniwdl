"""
`miniwdl <https://github.com/chanzuckerberg/miniwdl/>`_ is a developer toolkit and local runner for
the bioinformatics-focused `Workflow Description Language (WDL) <https://openwdl.org/>`_. This
documentation covers the Python ``WDL`` package, which provides parsing, static analysis, and
execution of WDL documents. Simply ``import WDL`` once miniwdl has been installed.

* `GitHub repo <https://github.com/chanzuckerberg/miniwdl/>`_ for installation and further background
* `Codelabs <https://miniwdl.readthedocs.io/en/latest/WDL.html#python-codelabs>`_ on using this package
"""

import os  # noqa: I001 (import block order is load-bearing; see note at the . import below)
from collections.abc import Awaitable, Callable

from typing import Any

import regex

# NOTE: submodule import order is load-bearing for this package's circular imports
# (importing _parser early triggers Tree to fully initialize before _parser's own
# module-level annotations are evaluated); do not sort.
from . import _util, _parser, Error, Type, Value, Env, Expr, Tree, Walker
from .Tree import (  # noqa: F401
    Call,
    CallTry,
    Conditional,
    Decl,
    Document,
    Gather,
    HintsObject,
    IOHints,
    ReadSourceResult,
    Scatter,
    SourceComment,
    StructTypeDef,
    Task,
    Workflow,
    WorkflowNode,
    WorkflowSection,
)

SourcePosition = Error.SourcePosition
SourceNode = Error.SourceNode


def load(
    uri: str,
    path: list[str] | None = None,
    check_quant: bool = True,
    read_source: Callable[[str, list[str], Document | None], Awaitable["ReadSourceResult"]]
    | None = None,
    import_max_depth: int = 10,
) -> Document:
    """
    Parse a WDL document given filename/URI, recursively descend into imported documents, then typecheck the tasks and
    workflow.

    :param uri: filename/URI of the WDL document to load

    :param path: local filesystem directories to search for imports, in addition to the current working directory

    :param check_quant:
        set to ``False`` to relax static typechecking of the optional (?) and nonempty (+) type quantifiers. This is
        discouraged, but may be useful for older WDL workflows which assume less-rigorous static validation of these
        annotations.

    :param read_source:
        async routine to read the WDL source code from filename/URI; see :func:`read_source_default` below for details

    :param import_max_depth:
        to prevent recursive import infinite loops, fail when there are too many import nesting levels (default 10)

    :raises WDL.Error.SyntaxError: when the document is syntactically invalid under the WDL grammar
    :raises WDL.Error.ValidationError:
        when the document is syntactically OK, but fails typechecking or other static validity checks
    :raises WDL.Error.MultipleValidationErrors:
        when multiple validation errors are detected in one pass, listed in the ``exceptions`` attribute
    :raises WDL.Error.ImportError:
        when an imported sub-document can't be loaded; the ``__cause__`` attribute has the specific error
    """
    doc = Tree._load(
        uri,
        path=path,
        check_quant=check_quant,
        read_source=read_source,
        import_max_depth=import_max_depth,
    )
    Walker.SetParents()(doc)
    return doc


async def load_async(
    uri: str,
    path: list[str] | None = None,
    check_quant: bool = True,
    read_source: Callable[[str, list[str], Document | None], Awaitable["ReadSourceResult"]]
    | None = None,
    import_max_depth: int = 10,
) -> Document:
    """
    Async version of :func:`load`, with all the same arguments
    """
    doc = await Tree._load_async(
        uri,
        path=path,
        check_quant=check_quant,
        read_source=read_source,
        import_max_depth=import_max_depth,
    )
    Walker.SetParents()(doc)
    return doc


async def read_source_default(
    uri: str, path: list[str], importer: Document | None
) -> "ReadSourceResult":
    """
    Default async routine for the ``read_source`` parameter to :func:`load` and :func:`load_async`,
    which they use to read the desired WDL document and its imports. This default routine handles
    local files only, supplying the search path logic to resolve relative filenames; it fails with
    network URIs.

    :param uri: Filename/URI to read, as provided to :func:`load` or the WDL import statement; may
                be relative
    :param path: Local directories to search for relative imports
    :param importer: The document importing the one here requested, if any; the
                     ``importer.pos.uri`` and ``importer.pos.abspath`` fields may be relevant to
                     resolve relative imports.
    :returns: ``WDL.ReadSourceResult(source_text="...", abspath="...")``

    The returned ``NamedTuple`` provides the WDL source code and the absolute filename/URI from
    which the source was read (e.g. after resolving a relative path).

    Callers may wish to override ``read_source`` with logic to download source code from network
    URIs, and for local filenames fall back to ``return await WDL.read_source_default(...)``.

    Note: the synchronous :func:`load` merely runs :func:`load_async` in a new event loop (via
    ``asyncio.run()``) and returns the result.
    """
    return await Tree.read_source_default(uri, path, importer)


async def resolve_file_import(uri: str, path: list[str], importer: Document | None) -> str:
    """
    Exposes the logic by which :func:`read_source_default` resolves ``uri`` to the absolute path of
    an extant file. If ``uri`` is already an absolute path, it's normalized and returned. A
    relative ``uri`` is resolved by first joining it to either the directory of the importer
    document (if any), or the process current working directory (otherwise). Failing that, it's
    searched in the ``path`` directories (in reverse order).

    Security-focused applications may wish to override ``read_source`` with logic to restrict
    allowable results of ``resolve_file_import``, to prevent WDL source code from triggering access
    to arbitrary filesystem paths. No such restrictions are applied by default.
    """
    return await Tree.resolve_file_import(uri, path, importer)


def copy_source(doc: Document, dir: str) -> str:
    """"""
    """
    Copy the original WDL document source, and any imports, into the specified directory. Ignores
    any imports using absolute file paths or URIs.

    Returns the path to the copy of the given document, which possibly could be nested in a
    subdirectory if it uses .. relative imports.
    """
    # make list of all docs to save
    docs = []
    queue = [doc]
    while queue:
        a_doc = queue.pop()
        docs.append(a_doc)
        for imp in a_doc.imports:
            if (
                not imp.uri.startswith("http:")
                and not imp.uri.startswith("https:")
                and not os.path.isabs(imp.uri)
            ):
                assert imp.doc
                queue.append(imp.doc)
    # find longest common prefix (up to a '/') among docs' pos.abspath (note these could be URIs!)
    lcp = os.path.dirname(os.path.commonprefix([a_doc.pos.abspath for a_doc in docs]))
    # write each doc text out under dir, its abspath without lcp
    ans = None
    for a_doc in docs:
        assert a_doc.pos.abspath.startswith(lcp)
        rp = a_doc.pos.abspath[len(lcp) :].lstrip("/")
        fn = os.path.join(dir, rp)
        os.makedirs(os.path.dirname(fn), exist_ok=True)
        _util.write_atomic(a_doc.source_text, fn, end="")
        if a_doc is doc:
            assert not ans
            ans = fn
    assert ans
    return ans


def parse_document(txt: str, version: str | None = None, uri: str = "") -> Document:
    """"""
    """
    Parse WDL document text into an abstract syntax tree. Doesn't descend into
    imported documents nor typecheck the AST.

    :param version:
        Override the WDL language version, such as "1.0" or "draft-2". (By default, detects from the "version" string
        at the beginning of the document, per the WDL spec.)

    :param uri: filename/URI for error reporting (not otherwise used)
    """
    doc = _parser.parse_document(txt, version, uri)
    Walker.SetParents()(doc)
    return doc


def parse_expr(txt: str, version: str | None = None) -> Expr.Base:
    """"""
    """
    Parse an isolated WDL expression text into an abstract syntax tree
    """
    return _parser.parse_expr(txt, version)


def parse_tasks(txt: str, version: str | None = None) -> list[Task]:
    return _parser.parse_tasks(txt, version)


# Override values arrive as untyped JSON, with no declared WDL type to coerce a
# structured value to. Without a fixed target type, its downstream behavior can't
# be made predictable. Map literals make this worse by unifying member types
# (coercing to String when members disagree) instead of preserving them. Reject
# structured overrides until they can be given predictable semantics; see
# chanzuckerberg/miniwdl#967.
def _reject_override_objects(key: str, value_json: Any) -> None:
    """
    Reject an override value containing a JSON object at any depth.
    """
    stack = [value_json]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            raise Error.InputError(
                f"override {key} contains a JSON object; overrides with objects as "
                "values or nested in arrays aren't yet supported "
                "(see chanzuckerberg/miniwdl#967). Declare compound values in the WDL "
                "source instead."
            )
        if isinstance(item, list):
            stack.extend(item)


def values_from_json(
    values_json: dict[str, Any],
    available: Env.Bindings[Tree.Decl] | Env.Bindings[Type.Base],
    required: Env.Bindings[Tree.Decl] | Env.Bindings[Type.Base] | None = None,
    namespace: str = "",
) -> Env.Bindings[Value.Base]:
    """
    Given a dict parsed from Cromwell-style JSON and the available input (or
    output) declarations of a task or workflow, create a
    ``WDL.Env.Bindings[Value.Base]``.

    :param required: raise an error if any of these required inputs aren't
                     present
    :param namespace: expect each key to start with this namespace prefixed to
                      the input/output names (e.g. the workflow name)
    """
    if namespace and not namespace.endswith("."):
        namespace += "."
    ans: Env.Bindings[Value.Base] = Env.Bindings()
    for key, value_json in values_json.items():
        if not key.startswith("#"):  # ignore "comments"
            key2 = key
            if namespace and key.startswith(namespace):
                key2 = key[len(namespace) :]

            ty = None
            is_override = False
            if key2 in available:
                ty = available[key2]
            else:
                key2parts = key2.split(".")

                if _find_override_namespace(
                    key2parts, lambda placeholder: placeholder in available
                ):
                    # allow arbitrary keys under the override namespace
                    ty = Type.Any()
                    is_override = True

                if (
                    not ty
                    and len(key2parts) == 3
                    and key2parts[0]
                    and key2parts[1]
                    and key2parts[2]
                ):
                    # attempt to simplify <call>.<subworkflow>.<input> from old Cromwell JSON
                    key2 = ".".join([key2parts[0], key2parts[2]])
                    if key2 in available:
                        ty = available[key2]
            if not ty:
                raise Error.InputError("unknown input/output: " + key) from None
            if isinstance(ty, Tree.Decl):
                # treat input with default as optional, with or without the ? type quantifier
                ty = ty.type.copy(optional=True) if ty.expr else ty.type

            assert isinstance(ty, Type.Base)
            if is_override:
                _reject_override_objects(key, value_json)
            try:
                v = Value.from_json(ty, value_json)
                try:
                    v.type.check(ty)
                except Exception:
                    assert False  # just a sanity test of Value.from_json
                ans = ans.bind(key2, v)
            except Error.InputError as exn:
                # note the input this value came from, as the root of any path noted within it
                Error._extend_value_path(exn, key)
                raise
    if required:
        missing = required.subtract(ans)
        if missing:
            raise Error.InputError(
                "missing required inputs/outputs: " + ", ".join(values_to_json(missing))  # type: ignore
            )
    return ans


def _validate_override_name(namespace: str, name: str) -> None:
    # Override names stand in for keys of the requirements/runtime/hints
    # section, which the grammar constrains to CNAME
    # (/[a-zA-Z][a-zA-Z0-9_]*/, see WDL._grammar); require the same of names
    # supplied through launch inputs or the Python API. Among other
    # meaningless names, this excludes "_message", which would collide with
    # the structured-logging constructor when the assembled runtime/hint
    # values are logged by ** expansion.
    if not regex.fullmatch("[a-zA-Z][a-zA-Z0-9_]*", name):
        raise Error.InputError(
            f"invalid {namespace} override name '{name}': override names must be"
            " identifiers (a letter, followed by letters, digits, and underscores)"
        )


def _reject_dotted_hint_override(name: str) -> None:
    # The WDL specification doesn't settle how an override of a value within a
    # hint combines with the declared hint, so miniwdl doesn't commit to a
    # reading yet; see chanzuckerberg/miniwdl#967.
    if "." in name:
        raise Error.InputError(
            f"unsupported hint override '{name}': hint overrides address"
            " top-level hint keys only; overriding a value within a hint is"
            " not supported yet (see chanzuckerberg/miniwdl#967)"
        )


def _find_override_namespace(
    key_parts: list[str], placeholder_exists: Callable[[str], bool]
) -> tuple[str, int] | None:
    # Find a requirements/runtime/hints override namespace within a dotted
    # input key (e.g. "hints" in "wf.task.hints.max_cpu"): return the
    # namespace and its index in key_parts, provided the key prefix before
    # it, suffixed with the corresponding placeholder name ("_requirements",
    # "_runtime", or "_hints"), names an available input (see
    # Task.available_inputs). Used when parsing launch inputs, which may
    # supply arbitrary keys under these namespaces.
    for override in ("requirements", "runtime", "hints"):
        idx = next((i for i, term in enumerate(key_parts) if term == override), -1)
        if (
            idx >= 0
            and len(key_parts) > idx + 1
            and placeholder_exists(".".join(key_parts[:idx] + ["_" + override]))
        ):
            name = ".".join(key_parts[idx + 1 :])
            if override == "hints":
                _reject_dotted_hint_override(name)
            _validate_override_name(override, name)
            return (override, idx)
    return None


def values_to_json(
    values_env: Env.Bindings[Value.Base] | Env.Bindings[Tree.Decl] | Env.Bindings[Type.Base],
    namespace: str = "",
) -> dict[str, Any]:
    """
    Convert a ``WDL.Env.Bindings[WDL.Value.Base]`` to a dict which ``json.dumps`` to
    Cromwell-style JSON.

    :param namespace: prefix this namespace to each key (e.g. workflow name)
    """
    # also can be used on Env.Bindings[Tree.Decl] or Env.Types, then the right-hand side of
    # each entry will be the type string.
    if namespace and not namespace.endswith("."):
        namespace += "."
    ans = {}
    for item in values_env:
        v = item.value
        if isinstance(v, Value.Base):
            j = v.json
        elif isinstance(item.value, Tree.Decl):
            j = str(item.value.type)
        else:
            assert isinstance(item.value, Type.Base)
            j = str(item.value)
        ans[(namespace if not item.name.startswith("_") else "") + item.name] = j
    return ans
