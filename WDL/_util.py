# misc utility functions...

import codecs
import decimal
import fcntl
import json
import logging
import os
import re
import shutil
import signal
import sys
import threading
import time
import uuid
from collections.abc import Callable, Generator, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from datetime import datetime
from enum import IntEnum
from time import sleep
from types import FrameType
from typing import (
    TYPE_CHECKING,
    Any,
    BinaryIO,
    Generic,
    NamedTuple,
    TypeVar,
)

from pythonjsonlogger import json as jsonlogger

if TYPE_CHECKING:
    from . import Env, Value

T = TypeVar("T")

__all__: list[str] = []


def export(obj: T) -> T:
    __all__.append(obj.__name__)  # type: ignore
    return obj


@export
class WDLVersion(IntEnum):
    DRAFT_2 = 0
    V1_0 = 1
    V1_1 = 2
    V1_2 = 3
    V1_3 = 4
    DEVELOPMENT = 9999


_WDL_VERSIONS = {
    "draft-2": WDLVersion.DRAFT_2,
    "1.0": WDLVersion.V1_0,
    "1.1": WDLVersion.V1_1,
    "1.2": WDLVersion.V1_2,
    "development": WDLVersion.DEVELOPMENT,
}


@export
def wdl_version_ord(version: str) -> WDLVersion:
    assert version in _WDL_VERSIONS, f"unknown WDL version: {version}"
    return _WDL_VERSIONS[version]


@export
def wdl_version_geq(version: str, minimum: WDLVersion) -> bool:
    return wdl_version_ord(version) >= minimum


@export
def strip_leading_whitespace(txt: str) -> tuple[int, str]:
    # Given a multi-line string, determine the largest w such that each line
    # begins with at least w whitespace characters. Return w and the string
    # with w characters removed from the beginning of each line.
    lines = txt.split("\n")

    to_strip = None
    for line in lines:
        lsl = len(line.lstrip())
        if lsl:
            c = len(line) - lsl
            assert c >= 0
            if to_strip is None or to_strip > c:
                to_strip = c
            # TODO: do something about mixed tabs & spaces

    if not to_strip:
        return (0, txt)

    for i, line_i in enumerate(lines):
        if line_i.lstrip():
            lines[i] = line_i[to_strip:]

    return (to_strip, "\n".join(lines))


@export
class AdjM(Generic[T]):
    # A sparse adjacency matrix for topological sorting
    # which we should not have implemented ourselves
    _forward: dict[T, set[T]]
    _reverse: dict[T, set[T]]
    _unconstrained: set[T]

    def __init__(self) -> None:
        self._forward = {}
        self._reverse = {}
        self._unconstrained = set()

    def sinks(self, source: T) -> Iterator[T]:
        yield from self._forward.get(source, [])

    def sources(self, sink: T) -> Iterator[T]:
        yield from self._reverse.get(sink, [])

    @property
    def nodes(self) -> Iterator[T]:
        yield from self._forward

    @property
    def unconstrained(self) -> Iterator[T]:
        for n in self._unconstrained:
            assert not self._reverse[n]
            yield n

    def add_node(self, node: T) -> None:
        if node not in self._forward:
            assert node not in self._reverse
            self._forward[node] = set()
            self._reverse[node] = set()
            self._unconstrained.add(node)
        else:
            assert node in self._reverse

    def add_edge(self, source: T, sink: T) -> None:
        self.add_node(source)
        self.add_node(sink)
        if sink not in self._forward[source]:
            self._forward[source].add(sink)
            self._reverse[sink].add(source)
            if sink in self._unconstrained:
                self._unconstrained.remove(sink)
        else:
            assert source in self._reverse[sink]
            assert sink not in self._unconstrained

    def remove_edge(self, source: T, sink: T) -> None:
        if source in self._forward and sink in self._forward[source]:
            self._forward[source].remove(sink)
            self._reverse[sink].remove(source)
            if not self._reverse[sink]:
                self._unconstrained.add(sink)
        else:
            assert not (sink in self._reverse and source in self._reverse[sink])

    def remove_node(self, node: T) -> None:
        for source in list(self.sources(node)):
            self.remove_edge(source, node)
        for sink in list(self.sinks(node)):
            self.remove_edge(node, sink)
        del self._forward[node]
        del self._reverse[node]
        self._unconstrained.remove(node)


@export
def topsort(adj: AdjM[T]) -> list[T]:
    # topsort node IDs in adj (destroys adj)
    # if there's a cycle, raises err: StopIteration with err.node = ID of a
    # node involved in a cycle.
    ans = []
    node = next(adj.unconstrained, None)
    while node:
        adj.remove_node(node)
        ans.append(node)
        node = next(adj.unconstrained, None)
    node = next(adj.nodes, None)
    if node:
        err = StopIteration()
        setattr(err, "node", node)
        raise err
    return ans


@export
def write_atomic(contents: str, filename: str, end: str = "\n") -> None:
    # 04-JUN-2021 changed to use UUID filename instead of relying on open(tn, "x") in case network
    # filesystem is wonky with O_EXCL.
    tn = filename + ".tmp." + str(uuid.uuid1())
    with open(tn, "w") as outfile:
        print(contents, file=outfile, end=end)
    os.rename(tn, filename)


@export
def rmtree_atomic(path: str) -> None:
    """
    Recursively delete a directory (or single file) after first renaming it to a temporary name in
    the same parent directory. The atomic rename step ensures a "partial" directory won't be left
    behind in its original location, should anything go wrong whilst deleting its contents.
    """
    path = os.path.abspath(path)
    assert path and path.strip("/")
    tmp_path = os.path.join(os.path.dirname(path), ".rmtree_atomic." + str(uuid.uuid1()))
    os.renames(path, tmp_path)
    shutil.rmtree(tmp_path)


@export
def symlink_force(src: str, dst: str, hard: bool = False) -> None:
    """
    Create a symbolic pointing to src named dst, atomically replacing any existing symbolic or
    hard link at dst.
    """
    assert not dst.endswith("/")
    tn = dst + ".tmp." + str(uuid.uuid1())
    if hard:
        os.link(src, tn)
    else:
        os.symlink(src, tn)
    os.rename(tn, dst)


@export
def link_force(src: str, dst: str) -> None:
    """
    Create a hard link pointing to src named dst, atomically replacing any existing symbolic or hard
    link at dst.
    """
    symlink_force(src, dst, hard=True)


@export
def write_values_json(
    values_env: "Env.Bindings[Value.Base]", filename: str, namespace: str = ""
) -> None:
    from . import values_to_json

    write_atomic(
        json.dumps(
            values_to_json(values_env, namespace=namespace),
            indent=2,
            sort_keys=True,
        ),
        filename,
    )


@export
def provision_run_dir(name: str, parent_dir: str | None, last_link: bool = False) -> str:
    here = (
        (parent_dir in [".", "./"] or parent_dir.endswith(("/.", "/./"))) if parent_dir else False
    )
    parent_dir = os.path.abspath(parent_dir or os.getcwd())

    run_dir = None
    if here:
        # user wants to use parent_dir exactly
        run_dir = parent_dir
        os.makedirs(run_dir, exist_ok=True)
        parent_dir = os.path.dirname(parent_dir)
    else:
        # create timestamp-named directory
        while not run_dir:
            run_dir = os.path.join(
                parent_dir, datetime.now().astimezone().strftime("%Y%m%d_%H%M%S") + "_" + name
            )
            try:
                os.makedirs(run_dir, exist_ok=False)
            except FileExistsError:
                run_dir = None
                sleep(0.5)
    assert run_dir

    # update the _LAST link
    if last_link and run_dir != parent_dir:
        last_link_name = os.path.join(parent_dir, "_LAST")
        if os.path.islink(last_link_name) or not (here or os.path.lexists(last_link_name)):
            symlink_force(os.path.basename(run_dir), last_link_name)

    return run_dir


@export
class StructuredLogMessage:
    message: str
    kwargs: dict[str, Any]

    # from https://docs.python.org/3/howto/logging-cookbook.html#implementing-structured-logging
    # _message (and self) are positional-only so that structured fields named
    # "self" or "_message" can be supplied as keyword arguments
    def __init__(self, _message: str, /, **kwargs) -> None:
        self.message = _message
        self.kwargs = kwargs

    def __str__(self) -> str:
        return f"{self.message} :: {', '.join(k + ': ' + json.dumps(v) for k, v in self.kwargs.items())}"


class StructuredLogMessageJSONFormatter(jsonlogger.JsonFormatter):
    "JSON formatter for StructuredLogMessages"

    def format(self, rec: logging.LogRecord) -> str:
        if isinstance(rec.msg, StructuredLogMessage):
            ans = {"level": rec.levelname, "message": rec.msg.message}
            for k, v in rec.msg.kwargs.items():
                if k not in ans:
                    ans[k] = v
            rec.msg = ans
        return super().format(rec)

    def add_fields(
        self, log_record: dict[str, Any], record: logging.LogRecord, message_dict: dict[str, Any]
    ) -> None:
        super().add_fields(log_record, record, message_dict)
        log_record["timestamp"] = round(record.created, 3)
        log_record["source"] = record.name
        log_record["level"] = record.levelname
        log_record["levelno"] = record.levelno


VERBOSE_LEVEL = 15
__all__.append("VERBOSE_LEVEL")
logging.addLevelName(VERBOSE_LEVEL, "VERBOSE")


def verbose(self, message, *args, **kws):
    if self.isEnabledFor(VERBOSE_LEVEL):
        self._log(VERBOSE_LEVEL, message, args, **kws)


logging.Logger.verbose = verbose  # type: ignore
NOTICE_LEVEL = 25
__all__.append("NOTICE_LEVEL")
logging.addLevelName(NOTICE_LEVEL, "NOTICE")


def notice(self, message, *args, **kws):
    if self.isEnabledFor(NOTICE_LEVEL):
        self._log(NOTICE_LEVEL, message, args, **kws)


logging.Logger.notice = notice  # type: ignore


@export
class ANSI:
    # https://gist.github.com/RabaDabaDoba/145049536f815903c79944599c6f952a
    # https://espterm.github.io/docs/VT100%20escape%20codes.html
    CLEAR: str = "\x1b[2K\r"
    RESET: str = "\x1b[0m"
    BOLD: str = "\x1b[1m"

    RED: str = "\x1b[0;31m"
    BRED: str = "\x1b[1;31m"
    HRED: str = "\x1b[0;91m"
    BHRED: str = "\x1b[1;91m"

    HIDE_CURSOR: str = "\x1b[?25l"
    SHOW_CURSOR: str = "\x1b[?25h"


def _ansilen(parts: list[str]) -> int:
    return sum([len(s) for s in parts if s[0] != "\x1b"])


LOGGING_FORMAT = "%(asctime)s.%(msecs)03d %(name)s %(levelname)s %(message)s"
COLORED_LOGGING_FORMAT = "%(asctime)s.%(msecs)03d %(name)s %(message)s"  # colors obviate levelname
__all__.append("LOGGING_FORMAT")


@export
@contextmanager
def configure_logger(
    force_tty: bool = False, json: bool = False
) -> Iterator[Callable[[list[str]], None]]:
    """
    contextmanager to set up the root/stderr logger; yields a function to set the status line at
    the bottom of the screen (if stderr isatty, else it does nothing)
    """
    import coloredlogs  # delayed heavy import

    class _StatusLineStandardErrorHandler(coloredlogs.StandardErrorHandler):
        """
        This subclass augments coloredlogs.StandardErrorHandler to maintain a "status line" which
        remains in place at the bottom of the screen as log records scroll by. The content of the
        status line can be set at any time. It will be truncated to the terminal width.
        """

        _singleton: "_StatusLineStandardErrorHandler | None" = None
        _status: str = ""

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            assert not self.__class__._singleton, (
                "status-line log handler already active in this process: at most one "
                "configure_logger() status-line context may be live at a time"
            )
            self.__class__._singleton = self

        def emit(self, record: logging.LogRecord) -> None:
            self.acquire()
            try:
                sys.stderr.write(ANSI.CLEAR)
                super().emit(record)
                self.emit_status()
            finally:
                self.release()

        def emit_status(self) -> None:
            self.acquire()
            try:
                sys.stderr.write(ANSI.CLEAR + self._status + ANSI.RESET)
                self.flush()
            finally:
                self.release()

        def set_status(self, new_status: list[str]) -> None:
            cols = shutil.get_terminal_size().columns
            if _ansilen(new_status) > cols:
                new_status = new_status.copy()
                while new_status and (_ansilen(new_status) > cols or new_status[-1][0] == "\x1b"):
                    new_status.pop()
            self._status = "".join(new_status)
            self.emit_status()

    logger = logging.getLogger()

    if json:
        logger.handlers[0].setFormatter(StructuredLogMessageJSONFormatter())
        yield (lambda ignore: None)
    else:
        level_styles = {}
        field_styles = {}
        fmt = LOGGING_FORMAT
        tty = force_tty or (sys.stderr.isatty() and "NO_COLOR" not in os.environ)

        if tty:
            level_styles = dict(coloredlogs.DEFAULT_LEVEL_STYLES)
            level_styles["debug"]["color"] = 242
            level_styles["notice"] = {"color": "green", "bold": True}
            level_styles["error"]["bold"] = True
            level_styles["warning"]["bold"] = True
            level_styles["info"] = {}
            field_styles = dict(coloredlogs.DEFAULT_FIELD_STYLES)
            field_styles["asctime"] = {"color": "blue"}
            field_styles["name"] = {"color": "magenta"}
            fmt = COLORED_LOGGING_FORMAT

            # monkey-patch _StatusLineStandardErrorHandler over coloredlogs.StandardErrorHandler for
            # coloredlogs.install() to instantiate (undone on exit below; the handler
            # is a process-wide singleton)
            coloredlogs.StandardErrorHandler = _StatusLineStandardErrorHandler  # type: ignore
            sys.stderr.write(ANSI.HIDE_CURSOR)  # hide cursor

        try:
            coloredlogs.install(
                level=logger.getEffectiveLevel(),
                logger=logger,
                level_styles=level_styles,
                field_styles=field_styles,
                fmt=fmt,
            )
            yield (
                lambda status: (
                    _StatusLineStandardErrorHandler._singleton.set_status(status)
                    if _StatusLineStandardErrorHandler._singleton
                    else None
                )
            )
        finally:
            if tty:
                sys.stderr.write(ANSI.CLEAR)  # wipe the status line
                sys.stderr.write(ANSI.SHOW_CURSOR)  # un-hide cursor
                # undo the monkey-patch & singleton asserted above: otherwise they
                # leak into any later configure_logger() in this process, whose
                # coloredlogs.install() would re-instantiate this class and trip
                # the singleton assertion
                coloredlogs.StandardErrorHandler = _StatusLineStandardErrorHandler.__base__  # type: ignore
                _StatusLineStandardErrorHandler._singleton = None


_TAIL_CHUNK_BYTES = 65536
_TAIL_MAX_LINE = 4096

# Line terminators recognized when tailing a log file. As with python's universal newlines (which
# the previous implementation got for free by reading the file in text mode), a lone \r also
# terminates a line -- otherwise a CLI tool's \r-delimited progress bar would read as one
# ever-growing line, and trip the oversized-line guard below.
_TAIL_EOL = re.compile(r"\r\n|\r|\n")


class _TailStream(NamedTuple):
    """The open log file, its incremental UTF-8 decoder, and the partial trailing line to carry
    into the next poll."""

    fh: BinaryIO
    decoder: codecs.IncrementalDecoder
    leftover: str = ""


class _TailStopped:
    """We gave up on the file after an error, closed it, and won't read it again."""


_TAIL_STOPPED = _TailStopped()

# Tailing is in one of three states: not opened yet (None -- each poll retries, since the writer
# may not have created the file), streaming, or stopped.
_TailState = None | _TailStream | _TailStopped


def _tail_close(state: _TailState) -> _TailStopped:
    """Close the file if it's open and return the terminal state. The only way to stop."""
    if isinstance(state, _TailStream):
        with suppress(Exception):  # a failure closing a read handle isn't actionable
            state.fh.close()
    return _TAIL_STOPPED


def _tail_emit_lines(buf: str, final: bool, emit: Callable[[str], None]) -> str:
    r"""
    Feed each complete line in ``buf`` to ``emit``, normalized to a single trailing \n, and return
    the leftover partial line for the caller to carry into the next call. Holds no state of its
    own, and emits as it scans rather than accumulating. Raises if a line exceeds _TAIL_MAX_LINE.

    Unless ``final``, a \r at the very end of ``buf`` is left in the leftover rather than taken as
    a terminator, since the writer may yet complete it into \r\n.
    """
    start = 0
    while True:
        eol = _TAIL_EOL.search(buf, start)
        if not eol or (not final and eol.group() == "\r" and eol.end() == len(buf)):
            return buf[start:]
        if eol.start() - start >= _TAIL_MAX_LINE:
            raise RuntimeError(f"log line exceeds {_TAIL_MAX_LINE} characters")
        emit(buf[start : eol.start()] + "\n")
        start = eol.end()


@export
@contextmanager
def TailLogger(
    logger: logging.Logger,
    filename: str,
    callback: Callable[[str], None] | None = None,
    level: int = VERBOSE_LEVEL,
) -> Iterator[Callable[[], None]]:
    r"""
    Helper for streaming an append-only log file (e.g. task stderr.txt) into a logger. Context
    manager yielding a function which reads any newly-appended complete lines from the file and
    passes each to ``callback`` (default: log at ``level``). The function is also called
    automatically on context exit. It isn't thread-safe: call it from one thread only.

    Only whole terminated lines are emitted; a trailing partial line is buffered until the writer
    completes it. Lines may be terminated by \n, \r\n, or \r, and are passed to ``callback``
    normalized to a single trailing \n. Stops (with a warning) if an unterminated line exceeds
    4 KiB, in case the writer goes haywire.

    The file is read in binary and decoded incrementally as UTF-8 (invalid bytes are replaced with
    U+FFFD). This correctly handles a multi-byte character whose bytes are only partially written
    (or partially read) at poll time: the incomplete tail is held by the decoder and completed on a
    later poll, rather than being corrupted by decoding a torn byte sequence. A multi-byte sequence
    that is never completed (e.g. because the writer died) is simply dropped along with the rest of
    its unterminated line, consistent with how any other trailing partial line is handled.

    Each poll reads the file in bounded chunks, emitting the complete lines from each chunk before
    reading the next, so that a large backlog (a task that wrote a lot of stderr since the previous
    poll) streams through in constant memory instead of being buffered whole.
    """
    logger2 = logger.getChild("stderr")

    def default_callback(line: str) -> None:
        logger2.log(level, line.rstrip())

    cb = callback or default_callback
    enabled = logger.isEnabledFor(level)

    state: _TailState = None

    def drain(final: bool) -> None:
        nonlocal state
        if isinstance(state, _TailStopped) or not enabled:
            return
        try:
            if state is None:
                try:
                    state = _TailStream(
                        # handle owned by _TailStream state; closed by _tail_close()
                        open(filename, "rb"),  # noqa: SIM115
                        codecs.getincrementaldecoder("utf-8")(errors="replace"),
                    )
                except FileNotFoundError:
                    return  # writer hasn't created it (yet); try again on the next poll
            fh, decoder, leftover = state
            for chunk in iter(lambda: fh.read(_TAIL_CHUNK_BYTES), b""):
                leftover = _tail_emit_lines(leftover + decoder.decode(chunk), False, cb)
                if len(leftover) > _TAIL_MAX_LINE:
                    raise RuntimeError(f"unterminated log line exceeds {_TAIL_MAX_LINE} characters")
            if final:
                leftover = _tail_emit_lines(leftover, True, cb)
            state = state._replace(leftover=leftover)
        except Exception as exn:
            logger.warning(
                StructuredLogMessage("log stream is incomplete", filename=filename, error=str(exn))
            )
            state = _tail_close(state)

    def poll() -> None:
        drain(False)

    try:
        yield poll
    finally:
        try:
            drain(True)
        finally:
            state = _tail_close(state)


# Deprecated alias for the name used before miniwdl v1.16; out-of-tree container backends import
# it from here.
PygtailLogger = TailLogger
__all__.append("PygtailLogger")


_terminating: bool | None = None
_terminating_lock: threading.Lock = threading.Lock()


@export
@contextmanager
def TerminationSignalFlag(logger: logging.Logger) -> Iterator[Callable[[], bool]]:
    """
    Context manager installing termination signal handlers (SIGTERM, SIGQUIT, SIGINT, SIGHUP) which
    set a global flag indicating whether such a signal has been received. Yields a function which
    returns this flag.

    Should be opened on the main thread wrapping all the desired operations. Once this is so, more
    instances can be opened on any thread without interfering with each other, as long as they're
    nested within the main one.
    """
    signals = [
        signal.SIGTERM,
        signal.SIGQUIT,
        signal.SIGINT,
        signal.SIGHUP,
        signal.SIGUSR1,
        signal.SIGALRM,  # used in unit test
        # don't trap SIGPIPE -- Python has a default handler to generate BrokenPipeError
    ]

    def handle_signal(sig: int, frame: FrameType | None) -> None:
        global _terminating
        if not _terminating:
            if sig != signal.SIGUSR1:
                logger.critical(StructuredLogMessage("aborting workflow", signal=sig))
            else:
                # SIGUSR1 comes from ourselves, as the signal to abort after something else has
                # already gone wrong
                logger.notice("aborting workflow")
        _terminating = True

    global _terminating
    restore_signal_handlers = None
    with _terminating_lock:
        if _terminating is None:
            restore_signal_handlers = {sig: signal.signal(sig, handle_signal) for sig in signals}
            _terminating = False
    try:
        yield lambda: _terminating or False
    finally:
        if restore_signal_handlers:
            with _terminating_lock:
                for sig, handler in restore_signal_handlers.items():
                    signal.signal(sig, handler)
                _terminating = None


byte_size_units = {
    "B": 1,
    "K": 1000,
    "KB": 1000,
    "Ki": 1024,
    "KiB": 1024,
    "M": 1000000,
    "MB": 1000000,
    "Mi": 1048576,
    "MiB": 1048576,
    "G": 1000000000,
    "GB": 1000000000,
    "Gi": 1073741824,
    "GiB": 1073741824,
    "T": 1000000000000,
    "TB": 1000000000000,
    "Ti": 1099511627776,
    "TiB": 1099511627776,
}


@export
def parse_byte_size(s: str) -> int:
    """
    convert strings like "2000", "4G", "1.5 TiB" to a positive number of bytes
    """

    s = s.strip()
    N = None
    unit = None
    for i in range(len(s)):
        if s[i].isdigit() or s[i] == ".":
            N = float(s[: i + 1])
            unit = s[i + 1 :].lstrip()
        else:
            break
    if N and unit:
        if unit in byte_size_units:
            N *= byte_size_units[unit]
        else:
            N = None
    if N is None or N < 0:
        raise ValueError("invalid byte size string, " + s)
    return int(N)


@export
def pathsize(path: str) -> int:
    """
    get byte size of file, or total size of all files under directory & subdirectories (symlinks
    excluded)
    """

    if not os.path.isdir(path):
        return os.path.getsize(path)

    def raiser(exc: OSError):
        raise exc

    ans = 0
    for root, subdirs, files in os.walk(path, onerror=raiser, followlinks=False):
        for fn in files:
            fn = os.path.join(root, fn)
            if not os.path.islink(fn):
                ans += os.path.getsize(fn)

    return ans


def splitall(path: str) -> list[str]:
    """
    https://www.oreilly.com/library/view/python-cookbook/0596001673/ch04s16.html
    """
    allparts: list[str] = []
    while True:
        parts = os.path.split(path)
        if parts[0] == path:  # sentinel for absolute paths
            allparts.insert(0, parts[0])
            break
        elif parts[1] == path:  # sentinel for relative paths
            allparts.insert(0, parts[1])
            break
        else:
            path = parts[0]
            allparts.insert(0, parts[1])
    return allparts


@export
def path_really_within(lhs: str, rhs: str) -> bool:
    """
    After resolving symlinks, is path lhs either equal to or nested within path rhs?
    """
    lhs_cmp = splitall(os.path.realpath(lhs))
    rhs_cmp = splitall(os.path.realpath(rhs))
    return len(lhs_cmp) >= len(rhs_cmp) and lhs_cmp[: len(rhs_cmp)] == rhs_cmp


@export
def chmod_R_plus(path: str, file_bits: int = 0, dir_bits: int = 0) -> None:
    """
    recursive chmod to add permission bits (possibly different for files and subdirectiores)
    does not follow symlinks
    """

    def do1(path1: str, bits: int) -> None:
        assert 0 <= bits < 0o10000
        if not os.path.islink(path1) and path_really_within(path1, path):
            os.chmod(path1, (os.stat(path1).st_mode & 0o7777) | bits)

    def raiser(exc: OSError):
        raise exc

    if os.path.isdir(path):
        do1(path, dir_bits)
        for root, subdirs, files in os.walk(path, onerror=raiser, followlinks=False):
            for dn in subdirs:
                do1(os.path.join(root, dn), dir_bits)
            for fn in files:
                do1(os.path.join(root, fn), file_bits)
    else:
        do1(path, file_bits)


@export
@contextmanager
def LoggingFileHandler(
    logger: logging.Logger, filename: str, json: bool = False
) -> Iterator[logging.FileHandler]:
    """
    Context manager which opens a logging.FileHandler and adds it to the logger; on exit, closes
    the log file and removes the handler.
    """
    fh = logging.FileHandler(filename)
    fh.setFormatter(
        StructuredLogMessageJSONFormatter()
        if json
        else logging.Formatter(LOGGING_FORMAT, datefmt="%Y-%m-%d %H:%M:%S")
    )
    try:
        logger.addHandler(fh)
        yield fh
    finally:
        fh.flush()
        fh.close()
        logger.removeHandler(fh)


@export
@contextmanager
def compose_coroutines(
    generators: list[Callable[[Any], Generator[Any, Any, None]]], x: Any
) -> Iterator[Generator[Any, Any, None]]:
    """
    Coroutine (generator) which composes several other coroutines to run in lockstep for one or
    more "rounds." On each round, caller sends a value, which is sent to the first coroutine; the
    value it yields is sent to the second coroutine; and so on until finally the value yielded by
    the last coroutine is yielded back to the caller. Exceptions propagate in the same way, so a
    coroutine can catch and manipulate (but not suppress) an exception raised by the caller or by
    one of the other coroutines.
    """

    def _impl() -> Generator[Any, Any, None]:
        # start the coroutines by invoking each generator and taking the first value it yields
        nonlocal x
        cors = []
        try:
            for gen in generators:
                cor = gen(x)
                x = next(cor)
                cors.append(cor)
            while True:  # GeneratorExit will break
                # yield to caller and get updated value back
                try:
                    x = yield x
                except Exception as exn:
                    cur_exn = exn
                    for cor in cors:
                        try:
                            cor.throw(cur_exn)
                        except Exception as exn2:
                            cur_exn = exn2
                    raise cur_exn
                # pass value through coroutines
                cor_exn = None
                for cor in cors:
                    try:
                        if not cor_exn:
                            x = cor.send(x)
                        else:
                            cor.throw(cor_exn)
                    except Exception as exn2:
                        cor_exn = exn2
                if cor_exn:
                    raise cor_exn
        finally:
            close_exn = None
            for cor in cors:
                try:
                    cor.close()
                except Exception as exn2:
                    close_exn = close_exn or exn2
            if close_exn:
                raise close_exn

    # this outer contextmanager is for closing the coroutines promptly and propagating any caller
    # exceptions back through them. see: https://stackoverflow.com/a/58854646
    chain = _impl()
    try:
        yield chain
    except Exception as exn:
        chain.throw(exn)
        raise
    finally:
        chain.close()


@export
class FlockHolder(AbstractContextManager):
    """
    Context manager exposing a method to take an advisory lock on a file (flock) and hold it until
    context exit. The context manager is reentrant; locks are released upon exit of the outermost
    nested context.
    """

    _lock: threading.Lock
    _flocks: dict[str, tuple[int, bool]]
    _entries: int
    _logger: logging.Logger

    def __init__(self, logger: logging.Logger | None = None) -> None:
        self._lock = threading.Lock()
        self._flocks = {}
        self._entries = 0
        self._logger = (
            logger.getChild("FlockHolder") if logger else logging.getLogger("FlockHolder")
        )

    def __enter__(self) -> "FlockHolder":
        assert self._entries > 0 or not self._flocks
        self._entries += 1
        return self

    def __exit__(self, *exc_details) -> None:
        assert self._entries > 0, "FlockHolder context exited prematurely"
        self._entries -= 1
        if self._entries == 0:
            exn = None
            with self._lock:
                for fn, (fd, exclusive) in self._flocks.items():
                    self._logger.debug(StructuredLogMessage("close", file=fn, exclusive=exclusive))
                    try:
                        os.close(fd)
                    except Exception as exn2:
                        exn = exn or exn2
                self._flocks = {}
            if exn:
                raise exn

    def __del__(self) -> None:
        assert self._entries == 0 and not self._flocks, "FlockHolder context was not exited"

    def flock(
        self,
        filename: str,
        mode: int | None = None,
        exclusive: bool = False,
        wait: bool = False,
    ) -> int:
        """
        Open a file and an advisory lock on it. The file is closed and the lock released upon exit
        of the outermost context. Returns the open file descriptor, which the caller shouldn't
        close (managed by the object).

        :param filename: file to open & lock
        :param mode: os.open() mode flags, default: OS.O_RDWR if exclusive else os.O_RDONLY
        :param exclusive: True to open an exclusive lock (default: shared lock)
        :param wait: True to wait as long as needed to obtain the lock, otherwise (default) raise
                     OSError if the lock isn't available immediately. Self-deadlock is possible;
                     see Python fcntl.flock docs for further details.
        """
        assert self._entries, "FlockHolder.flock() used out of context"
        while True:
            realfilename = os.path.realpath(filename)
            with self._lock:  # only needed to synchronize self._flocks
                if realfilename in self._flocks and not exclusive:
                    self._logger.debug(
                        StructuredLogMessage(
                            "reuse prior flock",
                            filename=filename,
                            realpath=realfilename,
                            exclusive=self._flocks[realfilename][1],
                        )
                    )
                    return self._flocks[realfilename][0]
                openfile = os.open(
                    realfilename,
                    mode if mode is not None else (os.O_RDWR if exclusive else os.O_RDONLY),
                )
                try:
                    op = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
                    if not wait:
                        op |= fcntl.LOCK_NB
                    self._logger.debug(
                        StructuredLogMessage(
                            "flock",
                            file=filename,
                            realpath=realfilename,
                            exclusive=exclusive,
                            wait=wait,
                        )
                    )
                    fcntl.flock(openfile, op)
                    # the flock will release whenever we ultimately openfile.close()

                    file_st = os.stat(openfile)

                    # Even if all concurrent processes obey the advisory flocks, the filename link
                    # could have been replaced or removed in the duration between our open() and
                    # fcntl() syscalls.
                    # - if it was removed, the following os.stat will trigger FileNotFoundError,
                    #   which is reasonable to propagate.
                    # - if it was replaced, the subsequent condition won't hold, and we'll loop
                    #   around to try again on the replacement file.
                    filename_st = os.stat(realfilename)
                    self._logger.debug(
                        StructuredLogMessage(
                            "flocked",
                            file=filename,
                            realpath=realfilename,
                            exclusive=exclusive,
                            name_inode=filename_st.st_ino,
                            fd_inode=file_st.st_ino,
                        )
                    )
                    if (
                        filename_st.st_dev == file_st.st_dev
                        and filename_st.st_ino == file_st.st_ino
                    ):
                        assert realfilename not in self._flocks
                        self._flocks[realfilename] = (openfile, exclusive)
                        return openfile
                except:
                    os.close(openfile)
                    raise
                os.close(openfile)  # NOT finally -- for next while-loop iteration


def bump_atime(filename: str) -> None:
    fd = os.open(os.path.realpath(filename), os.O_RDONLY)
    try:
        file_st = os.stat(fd)
        os.utime(fd, ns=(int(time.time() * 1e9), file_st.st_mtime_ns))
    finally:
        os.close(fd)


@export
class RepeatTimer(threading.Timer):
    def run(self) -> None:
        while not self.finished.wait(self.interval):
            self.function(*self.args, **self.kwargs)


def currently_in_container() -> bool:
    # https://github.com/containers/podman/issues/3586#issuecomment-512191693
    try:
        with open(f"/proc/{os.getpid()}/mounts") as infile:
            return " / overlay" in infile.read()
    except Exception:
        return False


@export
def round_half_up(x: float) -> int:
    """
    Round a float to the nearest integer, rounding half up.
    """
    return int(decimal.Decimal(x).to_integral_value(rounding=decimal.ROUND_HALF_UP))
