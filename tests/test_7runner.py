import unittest
import logging
import io
import json
import tempfile
import random
import os
import shutil
import sys
import time
import multiprocessing
import docker
import platform
import textwrap
from testfixtures import LogCapture, log_capture
from .context import WDL
from WDL import Env, StdLib, Value
from WDL.runtime import task as runtime_task
from WDL.runtime.task import _eval_task_hints
from WDL.runtime import _io_helpers as runtime_io_helpers
from WDL.runtime import download as runtime_download
from WDL.runtime.cache import CallCacheAddPaths
from unittest.mock import patch
from contextlib import ExitStack, redirect_stdout


class RunnerTestCase(unittest.TestCase):
    """
    Base class for new runner test cases
    """

    @classmethod
    def setUpClass(cls):
        logging.basicConfig(level=logging.DEBUG, format="%(name)s %(levelname)s %(message)s")
        logger = logging.getLogger(cls.__name__)
        cfg = WDL.runtime.config.Loader(logger, [])

    def setUp(self):
        """
        initialize docker & provision temporary directory for a test (self._dir)
        """
        self._dir = tempfile.mkdtemp(prefix=f"miniwdl_test_{self.id()}_")

    def tearDown(self):
        if not getattr(self, "_keep_dir", False):
            shutil.rmtree(self._dir)

    def _run(
        self, wdl: str, inputs=None, task=None, expected_exception: Exception = None, cfg=None
    ):
        """
        run workflow/task & return outputs dict
        """
        logger = logging.getLogger(self.id())
        cfg = cfg or WDL.runtime.config.Loader(logger, [])
        try:
            with tempfile.NamedTemporaryFile(dir=self._dir, suffix=".wdl", delete=False) as outfile:
                outfile.write(wdl.encode("utf-8"))
                wdlfn = outfile.name
            doc = WDL.load(wdlfn)
            target = doc.workflow or doc.tasks[0]
            if task:
                target = next((t for t in doc.tasks if t.name == task), None)
            assert target
            if isinstance(inputs, dict):
                inputs = WDL.values_from_json(
                    inputs, target.available_inputs, target.required_inputs
                )
            rundir, outputs = WDL.runtime.run(
                cfg, target, (inputs or WDL.Env.Bindings()), run_dir=self._dir
            )
            self._rundir = rundir
        except Exception as exn:
            while isinstance(exn, WDL.runtime.RunFailed):
                exn = exn.__context__
            if expected_exception:
                self.assertIsInstance(exn, expected_exception)
                return exn
            raise
        self.assertIsNone(expected_exception, str(expected_exception) + " not raised")
        return WDL.values_to_json(outputs)


class TestRunSelfTest(unittest.TestCase):
    def test_validates_runner_outputs(self):
        with tempfile.TemporaryDirectory() as dn:
            with patch.object(
                WDL.CLI,
                "runner",
                return_value={"outputs": {"hello_caller.messages": []}},
            ) as runner_mock, patch.object(WDL.CLI.atexit, "register"):
                with self.assertRaises(AssertionError):
                    WDL.CLI.run_self_test(dir=dn, as_me=False, cfg=None, log_json=False)
            runner_mock.assert_called_once()


def _run_error_json_request(exn, kwargs, conn):
    try:
        conn.send(WDL.runtime.error_json(exn, **kwargs))
    finally:
        conn.close()


class TestErrorJson(unittest.TestCase):
    def _task(self, second=False):
        doc = WDL.parse_document(
            "version 1.0\n"
            "task t {\n command {\n  echo hi\n }\n}\n"
            "task t2 {\n command {\n  echo hi\n }\n}\n"
        )
        return doc.tasks[1] if second else doc.tasks[0]

    def _run_failed(self, run_id="TEST_RUN", run_dir="/tmp/test_run_dir", second_task=False):
        return WDL.runtime.RunFailed(self._task(second_task), run_id, run_dir)

    def _error_json_no_hang(self, exn, **kwargs):
        # use a process rather than a thread so a hung call can be terminated
        ctx = multiprocessing.get_context("fork")
        parent_conn, child_conn = ctx.Pipe(duplex=False)
        proc = ctx.Process(
            target=_run_error_json_request, args=(exn, kwargs, child_conn), daemon=True
        )
        proc.start()
        child_conn.close()
        try:
            if parent_conn.poll(timeout=10):
                try:
                    return parent_conn.recv()
                except EOFError:
                    self.fail("error_json() crashed in the child process")
            proc.terminate()
            self.fail("error_json() did not return within 10 seconds")
        finally:
            parent_conn.close()
            proc.join(timeout=5)
            if proc.is_alive():
                proc.kill()
                proc.join()

    def test_unchained_run_failed(self):
        info = self._error_json_no_hang(self._run_failed())
        self.assertEqual(info["error"], "RunFailed")
        self.assertEqual(info["task"], "t")
        self.assertEqual(info["run"], "TEST_RUN")
        self.assertNotIn("cause", info)

    def test_chained_run_failed(self):
        exn = self._run_failed()
        leaf = ValueError("boom")
        leaf.pos = self._task(second=True).pos
        exn.__cause__ = leaf
        info = WDL.runtime.error_json(exn)
        self.assertEqual(info["cause"]["error"], "ValueError")
        self.assertEqual(info["cause"]["message"], "boom")
        self.assertEqual(info["cause"]["run"], "TEST_RUN")
        self.assertEqual(info["cause"]["dir"], "/tmp/test_run_dir")
        self.assertEqual(info["cause"]["pos"]["line"], leaf.pos.line)

    def test_chained_run_failed_leaf_without_pos(self):
        # a leaf with pos=None must preserve the wrapper's source position
        exn = self._run_failed()
        leaf = ValueError("boom")
        leaf.pos = None
        exn.__cause__ = leaf
        info = WDL.runtime.error_json(exn)
        self.assertEqual(info["cause"]["error"], "ValueError")
        self.assertEqual(info["cause"]["message"], "boom")
        self.assertEqual(info["cause"]["pos"]["line"], self._task().pos.line)

    def test_nested_run_failed(self):
        inner = self._run_failed(run_id="INNER_RUN", run_dir="/tmp/inner_dir", second_task=True)
        inner.__cause__ = ValueError("boom")
        outer = self._run_failed(run_id="OUTER_RUN", run_dir="/tmp/outer_dir")
        outer.__cause__ = inner
        info = WDL.runtime.error_json(outer)
        self.assertEqual(info["run"], "OUTER_RUN")
        self.assertEqual(info["dir"], "/tmp/outer_dir")
        self.assertEqual(info["pos"]["line"], self._task().pos.line)
        self.assertEqual(info["cause"]["error"], "ValueError")
        self.assertEqual(info["cause"]["run"], "INNER_RUN")
        self.assertEqual(info["cause"]["dir"], "/tmp/inner_dir")
        self.assertEqual(info["cause"]["pos"]["line"], self._task(second=True).pos.line)

    def test_nested_unchained_terminal_run_failed(self):
        inner = self._run_failed(run_id="INNER_RUN")
        outer = self._run_failed(run_id="OUTER_RUN")
        outer.__cause__ = inner
        info = WDL.runtime.error_json(outer)
        self.assertEqual(info["cause"]["error"], "RunFailed")
        self.assertEqual(info["cause"]["run"], "INNER_RUN")
        self.assertNotIn("cause", info["cause"])

    def test_self_chained_terminal_run_failed(self):
        inner = self._run_failed(run_id="INNER_RUN")
        inner.__cause__ = inner
        outer = self._run_failed(run_id="OUTER_RUN")
        outer.__cause__ = inner
        info = WDL.runtime.error_json(outer)
        self.assertEqual(info["cause"]["error"], "RunFailed")
        self.assertEqual(info["cause"]["run"], "INNER_RUN")
        self.assertNotIn("cause", info["cause"])

    def test_cause_override(self):
        # the cause argument supersedes the outer exception's own __cause__ for
        # the first hop only; the override's own chain is followed afterwards
        mid = self._run_failed(run_id="MID_RUN", run_dir="/tmp/mid_dir")
        mid.__cause__ = ValueError("deep")
        outer = self._run_failed(run_id="OUTER_RUN")
        outer.__cause__ = ValueError("native")
        info = WDL.runtime.error_json(outer, cause=mid)
        self.assertEqual(info["cause"]["error"], "ValueError")
        self.assertEqual(info["cause"]["message"], "deep")
        self.assertEqual(info["cause"]["run"], "MID_RUN")
        self.assertEqual(info["cause"]["dir"], "/tmp/mid_dir")

    def test_cause_override_revisit(self):
        # revisiting the outer exception after consuming the override need not
        # indicate a cycle
        mid = self._run_failed(run_id="MID_RUN", run_dir="/tmp/mid_dir")
        outer = self._run_failed(run_id="OUTER_RUN", run_dir="/tmp/outer_dir")
        mid.__cause__ = outer
        outer.__cause__ = ValueError("boom")
        info = WDL.runtime.error_json(outer, cause=mid)
        self.assertEqual(info["cause"]["error"], "ValueError")
        self.assertEqual(info["cause"]["message"], "boom")
        self.assertEqual(info["cause"]["run"], "OUTER_RUN")
        self.assertEqual(info["cause"]["dir"], "/tmp/outer_dir")

    def test_cyclic_run_failed(self):
        a = self._run_failed(run_id="A_RUN")
        b = self._run_failed(run_id="B_RUN")
        a.__cause__ = b
        b.__cause__ = a
        info = self._error_json_no_hang(a)
        self.assertEqual(info["error"], "RunFailed")
        self.assertEqual(info["run"], "A_RUN")
        self.assertNotIn("cause", info)

    def test_prefix_into_cyclic_run_failed(self):
        a = self._run_failed(run_id="A_RUN")
        b = self._run_failed(run_id="B_RUN")
        a.__cause__ = b
        b.__cause__ = a
        outer = self._run_failed(run_id="OUTER_RUN")
        outer.__cause__ = a
        info = self._error_json_no_hang(outer)
        self.assertEqual(info["error"], "RunFailed")
        self.assertEqual(info["run"], "OUTER_RUN")
        self.assertNotIn("cause", info)


class TestConfigLoader(unittest.TestCase):
    def test_percent_in_config_file_values(self):
        # config values containing % must load literally; configparser's default
        # interpolation used to raise InterpolationSyntaxError on them
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".cfg", delete=False
        ) as cfgfile:
            cfgfile.write('[task_runtime]\nenv = {"GREETING": "100%"}\n')
            cfgfile.write("[file_io]\nnote = 100% coverage\n")
            cfgfn = cfgfile.name
        try:
            cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [cfgfn])
            self.assertEqual(cfg["task_runtime"].get_dict("env"), {"GREETING": "100%"})
            self.assertEqual(cfg["file_io"].get("note"), "100% coverage")
        finally:
            os.unlink(cfgfn)

    def test_percent_in_override_values(self):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"task_runtime": {"env": {"GREETING": "100%"}}})
        self.assertEqual(cfg["task_runtime"].get_dict("env"), {"GREETING": "100%"})


class TestLocalize(unittest.TestCase):
    def test_uses_cfg_and_no_cache(self):
        # localize must run its dummy workflow with the config loaded from --cfg,
        # including the --no-cache override, not a fresh default config
        with tempfile.TemporaryDirectory() as dn:
            cache_dir = os.path.join(dn, "download_cache")
            cfgfn = os.path.join(dn, "miniwdl.cfg")
            with open(cfgfn, mode="w") as cfgfile:
                cfgfile.write(
                    textwrap.dedent(
                        f"""\
                        [download_cache]
                        put = true
                        get = true
                        dir = {cache_dir}
                        """
                    )
                )

            captured = {}

            def fake_run(cfg, target, inputs, run_dir=None):
                captured["cfg"] = cfg
                return (run_dir, WDL.Env.Bindings())

            with patch.object(WDL.runtime, "run", side_effect=fake_run):
                WDL.CLI.localize(
                    file=["https://example.org/file.txt"],
                    cfg=cfgfn,
                    no_cache=True,
                    verbose=False,
                    debug=False,
                    no_color=False,
                    log_json=False,
                )

            self.assertIn("cfg", captured)
            self.assertEqual(captured["cfg"]["download_cache"]["dir"], cache_dir)
            self.assertFalse(captured["cfg"]["download_cache"].get_bool("get"))


class TestEvalCLI(unittest.TestCase):
    def test_declaration_values_are_coerced_to_declared_type(self):
        # miniwdl eval must bind each declaration's value coerced to its declared
        # type, as the runner does, so a Float initialized from an Int literal
        # reports (and propagates) as a Float
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            WDL.CLI.eval_expr(["Float f = 1"], "f")
        self.assertEqual(json.loads(stdout.getvalue()), 1.0)
        self.assertEqual(stdout.getvalue().strip(), "1.0")

        stdout = io.StringIO()
        with redirect_stdout(stdout):
            WDL.CLI.eval_expr(["Array[Float] a = [1, 2]"], "a")
        self.assertEqual(json.loads(stdout.getvalue()), [1.0, 2.0])


class TestDirectoryIO(RunnerTestCase):
    def test_coercion(self):
        assert WDL.Type.Directory().coerces(WDL.Type.String())
        d = WDL.Value.String("foo").coerce(WDL.Type.Directory())
        assert isinstance(d, WDL.Value.Directory)
        assert d.value == "foo"

    def test_workflow_join_paths_child_of_input_directory(self):
        # Testing workflow-level use of File residing within a Directory input
        # (the File is not itself an explicit input); regression test for issue #869.
        wdl = R"""
        version 1.2
        workflow w {
            input {
                Directory d
            }
            output {
                String contents = read_string(join_paths(d, "alice.txt"))
                Directory subdir = join_paths(d, "sub")
                String subdir_contents = read_string(join_paths(subdir, "carol.txt"))
                File? missing_file = join_paths(d, "missing.txt")
                Directory? missing_dir = join_paths(d, "missing_dir")
            }
        }
        """
        os.makedirs(os.path.join(self._dir, "d/sub"))
        with open(os.path.join(self._dir, "d/alice.txt"), mode="w") as outfile:
            print("Alice", file=outfile)
        with open(os.path.join(self._dir, "d/sub/carol.txt"), mode="w") as outfile:
            print("Carol", file=outfile)
        outp = self._run(wdl, {"d": os.path.join(self._dir, "d")})
        assert outp["contents"] == "Alice"
        assert os.path.realpath(outp["subdir"]) == os.path.realpath(
            os.path.join(self._dir, "d/sub")
        )
        assert outp["subdir_contents"] == "Carol"
        assert outp["missing_file"] is None
        assert outp["missing_dir"] is None

        outp = self._run(
            R"""
        version 1.2
        task t {
            input {
                File f
                Directory sub
                File? missing_file
                Directory? missing_dir
            }
            command {}
            output {
                String contents = read_string(f)
                String subdir_contents = read_string(join_paths(sub, "carol.txt"))
                File? missing_file_out = missing_file
                Directory? missing_dir_out = missing_dir
            }
        }
        workflow w {
            input {
                Directory d
            }
            call t {
                input:
                    f = join_paths(d, "alice.txt"),
                    sub = join_paths(d, "sub"),
                    missing_file = join_paths(d, "missing.txt"),
                    missing_dir = join_paths(d, "missing_dir")
            }
            output {
                String contents = t.contents
                String subdir_contents = t.subdir_contents
                File? missing_file = t.missing_file_out
                Directory? missing_dir = t.missing_dir_out
            }
        }
        """,
            {"d": os.path.join(self._dir, "d")},
        )
        assert outp["contents"] == "Alice"
        assert outp["subdir_contents"] == "Carol"
        assert outp["missing_file"] is None
        assert outp["missing_dir"] is None

        exn = self._run(
            R"""
        version 1.2
        workflow w {
            input {
                Directory d
            }
            output {
                File missing = join_paths(d, "missing.txt")
            }
        }
        """,
            {"d": os.path.join(self._dir, "d")},
            expected_exception=WDL.Error.InputError,
        )
        assert getattr(exn, "job_id", None) == "output-missing"

        exn = self._run(
            R"""
        version 1.2
        task t {
            input {
                File missing
            }
            command {}
        }
        workflow w {
            input {
                Directory d
            }
            call t {
                input:
                    missing = join_paths(d, "missing.txt")
            }
        }
        """,
            {"d": os.path.join(self._dir, "d")},
            expected_exception=WDL.Error.InputError,
        )
        assert getattr(exn, "job_id", None) == "call-t"

        exn = self._run(
            R"""
        version 1.2
        task t {
            input {
                Directory d
            }
            File missing = join_paths(d, "missing.txt")
            command {}
        }
        workflow w {
            input {
                Directory d
            }
            call t {
                input:
                    d = d
            }
        }
        """,
            {"d": os.path.join(self._dir, "d")},
            expected_exception=WDL.Error.InputError,
        )
        assert "File/Directory path not found in task declaration missing" in str(exn)
        assert "missing.txt" in str(exn)
        assert getattr(exn, "job_id", None) == "decl-missing"

    def test_workflow_join_paths_relative_to_source_directory(self):
        wdl = R"""
        version 1.2
        workflow w {
            output {
                String path = join_paths(["subdir", "alice.txt"])
            }
        }
        """
        outp = self._run(wdl)
        assert outp["path"] == os.path.join(self._dir, "subdir", "alice.txt")

    def test_source_relative_paths_preserve_executable_bit(self):
        # Regression test: executable (chmod +x) bits on source-relative File/Directory inputs
        # should be preserved inside the task container, just like explicitly-provided inputs
        # (see tests/test_4taskrun.py::test_input_executable_bit). Source-relative resolution
        # currently feeds the same mount/copy machinery, but pin the behavior in case that changes.
        #
        # As in the sibling test, we assert on exact mode bits (stat) and real execution outcomes
        # rather than the shell `-x` test: the container runs as root by default, for which
        # `[ -x FILE ]` is true even for a non-executable regular file. execve() enforces the bit.
        os.makedirs(os.path.join(self._dir, "data/bin"))
        exec_file = os.path.join(self._dir, "data/exec.sh")
        with open(exec_file, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n executed\n")
        os.chmod(exec_file, 0o755)
        plain_file = os.path.join(self._dir, "data/plain.sh")
        with open(plain_file, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n nope\n")
        os.chmod(plain_file, 0o644)
        exec_in_dir = os.path.join(self._dir, "data/bin/exec_in_dir.sh")
        with open(exec_in_dir, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n executed_in_dir\n")
        os.chmod(exec_in_dir, 0o755)
        plain_in_dir = os.path.join(self._dir, "data/bin/plain_in_dir.sh")
        with open(plain_in_dir, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n nope\n")
        os.chmod(plain_in_dir, 0o644)

        wdl = R"""
        version 1.2
        task check_exec_bits {
            input {
                # source-relative File & Directory inputs (resolved against the WDL's directory)
                File exec_file = "data/exec.sh"
                File plain_file = "data/plain.sh"
                Directory bindir = "data/bin"
            }
            command <<<
                set -uo pipefail
                {
                    printf 'exec_file_mode\t%s\n' "$(stat -c %a "~{exec_file}")"
                    printf 'plain_file_mode\t%s\n' "$(stat -c %a "~{plain_file}")"
                    printf 'exec_in_dir_mode\t%s\n' "$(stat -c %a "~{bindir}/exec_in_dir.sh")"
                    printf 'plain_in_dir_mode\t%s\n' "$(stat -c %a "~{bindir}/plain_in_dir.sh")"
                    # positive controls: executable inputs actually run (relies on preserved +x)
                    printf 'exec_file_run\t%s\n' "$("~{exec_file}")"
                    printf 'exec_in_dir_run\t%s\n' "$("~{bindir}/exec_in_dir.sh")"
                    # negative controls: non-executable inputs must NOT be runnable
                    if "~{plain_file}" >/dev/null 2>&1; then r=RAN; else r=DENIED; fi
                    printf 'plain_file_run\t%s\n' "$r"
                    if "~{bindir}/plain_in_dir.sh" >/dev/null 2>&1; then r=RAN; else r=DENIED; fi
                    printf 'plain_in_dir_run\t%s\n' "$r"
                } > out.txt
            >>>
            output {
                Map[String,String] result = read_map("out.txt")
            }
        }
        """

        def check(result):
            # executable inputs keep their execute bits and actually execute; copy_input_files
            # additionally OR's in group rw (0o755 -> 0o775) without touching the execute bits.
            self.assertEqual(int(result["exec_file_mode"], 8) & 0o111, 0o111)
            self.assertEqual(int(result["exec_in_dir_mode"], 8) & 0o111, 0o111)
            self.assertEqual(result["exec_file_run"], "executed")
            self.assertEqual(result["exec_in_dir_run"], "executed_in_dir")
            # non-executable inputs do NOT gain +x and are not runnable (negative controls)
            self.assertEqual(int(result["plain_file_mode"], 8) & 0o111, 0)
            self.assertEqual(int(result["plain_in_dir_mode"], 8) & 0o111, 0)
            self.assertEqual(result["plain_file_run"], "DENIED")
            self.assertEqual(result["plain_in_dir_run"], "DENIED")

        # default (bind-mount) mode
        check(self._run(wdl)["result"])

        # copy_input_files mode
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"copy_input_files": True}})
        check(self._run(wdl, cfg=cfg)["result"])

    def test_task_relative_paths_relative_to_source_directory(self):
        os.makedirs(os.path.join(self._dir, "data/subdir"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)
        with open(os.path.join(self._dir, "data/private.txt"), mode="w") as outfile:
            print("private", file=outfile)
        with open(os.path.join(self._dir, "data/subdir/inside.txt"), mode="w") as outfile:
            print("directory", file=outfile)

        wdl = R"""
        version 1.2
        task t {
            input {
                File input_file = "data/input.txt"
                Directory input_dir = "data/subdir"
            }
            File private_file = "data/private.txt"
            File? missing_optional = "data/missing.txt"
            command <<<
                set -e
                cat "~{input_file}" > out.txt
                cat "~{private_file}" >> out.txt
                cat "~{input_dir}/inside.txt" >> out.txt
                if [ -n "~{missing_optional}" ]; then exit 64; fi
            >>>
            output {
                String out = read_string("out.txt")
            }
        }
        """
        outp = self._run(wdl)
        assert outp["out"] == "input\nprivate\ndirectory"

    def test_task_relative_paths_not_source_relative_before_wdl_1_2(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("source directory", file=outfile)

        wdl = R"""
        version 1.1
        task t {
            File input_file = "data/input.txt"
            command <<<
                printf "~{input_file}" > out.txt
            >>>
            output {
                String out = read_string("out.txt")
            }
        }
        """
        outp = self._run(wdl)
        assert outp["out"] == "data/input.txt"

    def test_workflow_relative_paths_relative_to_source_directory(self):
        os.makedirs(os.path.join(self._dir, "data/subdir"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)
        with open(os.path.join(self._dir, "data/private.txt"), mode="w") as outfile:
            print("private", file=outfile)
        with open(os.path.join(self._dir, "data/subdir/inside.txt"), mode="w") as outfile:
            print("directory", file=outfile)

        wdl = R"""
        version 1.2
        workflow w {
            input {
                File input_file = "data/input.txt"
            }
            File private_file = "data/private.txt"
            Directory input_dir = "data/subdir"
            File? missing_optional = "data/missing.txt"
            call t {
                input:
                    input_file = input_file,
                    private_file = private_file,
                    input_dir = input_dir,
                    missing_optional = missing_optional
            }
            output {
                String out = t.out
            }
        }
        task t {
            input {
                File input_file
                File private_file
                Directory input_dir
                File? missing_optional
            }
            command <<<
                set -e
                cat "~{input_file}" > out.txt
                cat "~{private_file}" >> out.txt
                cat "~{input_dir}/inside.txt" >> out.txt
                if [ -n "~{missing_optional}" ]; then exit 64; fi
            >>>
            output {
                String out = read_string("out.txt")
            }
        }
        """
        outp = self._run(wdl)
        assert outp["out"] == "input\nprivate\ndirectory"

    def test_workflow_call_input_relative_paths_relative_to_source_directory(self):
        os.makedirs(os.path.join(self._dir, "data/subdir"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)
        with open(os.path.join(self._dir, "data/subdir/inside.txt"), mode="w") as outfile:
            print("directory", file=outfile)

        wdl = R"""
        version 1.2
        workflow w {
            call t {
                input:
                    input_file = "data/input.txt",
                    input_dir = "data/subdir",
                    missing_optional = "data/missing.txt"
            }
            output {
                String out = t.out
            }
        }
        task t {
            input {
                File input_file
                Directory input_dir
                File? missing_optional
            }
            command <<<
                set -e
                cat "~{input_file}" > out.txt
                cat "~{input_dir}/inside.txt" >> out.txt
                if [ -n "~{missing_optional}" ]; then exit 64; fi
            >>>
            output {
                String out = read_string("out.txt")
            }
        }
        """
        outp = self._run(wdl)
        assert outp["out"] == "input\ndirectory"

    def test_workflow_call_input_relative_paths_must_stay_within_source_directory(self):
        exn = self._run(
            R"""
            version 1.2
            workflow w {
                call t {
                    input:
                        input_file = "../outside.txt"
                }
            }
            task t {
                input {
                    File input_file
                }
                command {}
            }
            """,
            expected_exception=WDL.Error.InputError,
        )
        assert "must reside within WDL source directory" in str(exn)
        assert "../outside.txt" in str(exn)

    def test_workflow_relative_paths_not_source_relative_before_wdl_1_2(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("source directory", file=outfile)

        exn = self._run(
            R"""
            version 1.1
            workflow w {
                File input_file = "data/input.txt"
                output {
                    String s = input_file
                }
            }
            """,
            expected_exception=WDL.Error.InputError,
        )
        assert "not expressly supplied" in str(exn)

    def test_workflow_pre_1_2_relative_file_map_keys_follow_allow_any_input(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"allow_any_input": True}})
        old_cwd = os.getcwd()
        try:
            os.chdir(self._dir)
            outp = self._run(
                R"""
                version 1.1
                workflow w {
                    Map[File, Array[Int]] file_to_ints = {
                        "data/input.txt": [0, 1, 2]
                    }
                    output {
                        Array[Int] ints = file_to_ints["data/input.txt"]
                    }
                }
                """,
                cfg=cfg,
            )
        finally:
            os.chdir(old_cwd)
        assert outp["ints"] == [0, 1, 2]

    def test_workflow_output_relative_paths_relative_to_source_directory(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/output.txt"), mode="w") as outfile:
            print("output", file=outfile)

        wdl = R"""
        version 1.2
        workflow w {
            output {
                File out = "data/output.txt"
                String contents = read_string(out)
            }
        }
        """
        outp = self._run(wdl)
        assert outp["contents"] == "output"

    def test_workflow_source_relative_values_resolved_at_binding(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)

        wdl = R"""
        version 1.2
        workflow w {
            File f = "data/input.txt"
            File same = "data/input.txt"
            Map[File, String] labels = { "data/input.txt": "label" }
            output {
                String file_value = f
                String map_key = keys(labels)[0]
                String lookup = labels[f]
                String lookup_relative = labels["data/input.txt"]
                Boolean equal = f == same
                Boolean equal_relative = f == "data/input.txt"
                String contents = read_string(f)
            }
        }
        """
        outp = self._run(wdl)
        assert outp["file_value"] == os.path.join(self._dir, "data/input.txt")
        assert outp["map_key"] == os.path.join(self._dir, "data/input.txt")
        assert outp["lookup"] == "label"
        assert outp["lookup_relative"] == "label"
        assert outp["equal"]
        assert outp["equal_relative"]
        assert outp["contents"] == "input"

    def test_workflow_source_relative_stdlib_path_arguments(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            outfile.write("Alice\nBob\n")
        with open(os.path.join(self._dir, "data/other.txt"), mode="w") as outfile:
            outfile.write("other\n")

        wdl = R"""
        version 1.2
        workflow w {
            Array[String] lines = read_lines("data/input.txt")
            Float file_size = size("data/input.txt")
            File f = "data/input.txt"
            Map[File, String] labels = {"data/input.txt": "label"}
            Array[File] files = ["data/input.txt"]
            output {
                Array[String] out_lines = lines
                Float out_file_size = file_size
                String lookup = labels["data/input.txt"]
                Boolean has_key = contains_key(labels, "data/input.txt")
                Boolean has_file = contains(files, "data/input.txt")
                Boolean equal = f == "data/input.txt"
                Boolean not_equal = f != "data/other.txt"
            }
        }
        """
        outp = self._run(wdl)
        assert outp["out_lines"] == ["Alice", "Bob"]
        assert outp["out_file_size"] == 10.0
        assert outp["lookup"] == "label"
        assert outp["has_key"]
        assert outp["has_file"]
        assert outp["equal"]
        assert outp["not_equal"]

    def test_workflow_source_relative_stdlib_rejects_escape(self):
        with open(os.path.join(self._dir, "outside.txt"), mode="w") as outfile:
            outfile.write("outside\n")

        exn = self._run(
            R"""
            version 1.2
            workflow w {
                output {
                    String contents = read_string("../outside.txt")
                }
            }
            """,
            expected_exception=WDL.Error.EvalError,
        )
        assert "must reside within WDL source directory" in str(exn)

    def test_workflow_source_relative_stdlib_missing_file(self):
        exn = self._run(
            R"""
            version 1.2
            workflow w {
                output {
                    String contents = read_string("data/missing.txt")
                }
            }
            """,
            expected_exception=WDL.Error.EvalError,
        )
        assert "File/Directory path not found in read_*() argument" in str(exn)
        assert "data/missing.txt" in str(exn)

    def test_workflow_source_relative_default_missing_path_message(self):
        # resolved source-relative paths preserve symlinks (no realpath), including in error messages
        missing = os.path.join(self._dir, "data", "seed.txt")
        exn = self._run(
            R"""
            version 1.2
            workflow w {
                File seed_file = "data/seed.txt"
                output {
                    String ok = "ok"
                }
            }
            """,
            expected_exception=WDL.Error.InputError,
        )
        assert "File/Directory path not found in workflow declaration seed_file" in str(exn)
        assert missing in str(exn)

    def test_imported_task_source_relative_default_missing_path_message(self):
        task_dir = os.path.join(self._dir, "tasks")
        os.makedirs(task_dir)
        with open(os.path.join(task_dir, "task.wdl"), mode="w") as outfile:
            outfile.write(
                R"""
                version 1.2
                task t {
                    File seed_file = "data/seed.txt"
                    command {}
                }
                """
            )
        # resolved source-relative paths preserve symlinks (no realpath), including in error messages
        missing = os.path.join(task_dir, "data", "seed.txt")
        exn = self._run(
            R"""
            version 1.2
            import "tasks/task.wdl" as tasks
            workflow w {
                call tasks.t
            }
            """,
            expected_exception=WDL.Error.InputError,
        )
        assert "File/Directory path not found in task declaration seed_file" in str(exn)
        assert missing in str(exn)

    def test_workflow_source_relative_stdlib_operator_rejects_escape(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            outfile.write("input\n")

        cases = [
            'labels["../outside.txt"] == "label"',
            'contains_key(labels, "../outside.txt")',
            'contains(files, "../outside.txt")',
            'f == "../outside.txt"',
        ]
        for expr in cases:
            exn = self._run(
                R"""
                version 1.2
                workflow w {
                    File f = "data/input.txt"
                    Map[File, String] labels = {"data/input.txt": "label"}
                    Array[File] files = ["data/input.txt"]
                    output {
                        Boolean bad = PLACEHOLDER
                    }
                }
                """.replace("PLACEHOLDER", expr),
                expected_exception=WDL.Error.InputError,
            )
            assert "must reside within WDL source directory" in str(exn), expr
            assert "../outside.txt" in str(exn), expr

    def test_task_relative_paths_must_stay_within_source_directory(self):
        exn = self._run(
            R"""
            version 1.2
            task t {
                File f = "../outside.txt"
                command {}
            }
            """,
            expected_exception=WDL.Error.InputError,
        )
        assert "must reside within WDL source directory" in str(exn)
        assert "../outside.txt" in str(exn)

    def test_workflow_relative_paths_must_stay_within_source_directory(self):
        exn = self._run(
            R"""
            version 1.2
            workflow w {
                File f = "../outside.txt"
                output {
                    String s = "x"
                }
            }
            """,
            expected_exception=WDL.Error.InputError,
        )
        assert "must reside within WDL source directory" in str(exn)
        assert "../outside.txt" in str(exn)

    def test_workflow_supplied_input_paths_not_source_relative(self):
        with open(os.path.join(self._dir, "data.txt"), mode="w") as outfile:
            print("source directory", file=outfile)

        wdl = R"""
        version 1.2
        workflow w {
            input {
                File f
            }
            output {
                String s = f
            }
        }
        """
        outp = self._run(wdl, {"f": "data.txt"})
        assert outp["s"] == "data.txt"

    def test_workflow_source_relative_paths_must_stay_within_file_io_root(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        root = os.path.join(self._dir, "root")
        os.makedirs(root)
        cfg.override({"file_io": {"root": root}})

        exn = self._run(
            R"""
            version 1.2
            workflow w {
                File f = "data/input.txt"
                output {
                    String s = f
                }
            }
            """,
            cfg=cfg,
            expected_exception=WDL.Error.InputError,
        )
        assert "configured `file_io.root' directory" in str(exn)
        assert "WDL source directories" in str(exn)

    def test_workflow_source_relative_paths_may_leave_file_io_root_when_copying_inputs(self):
        os.makedirs(os.path.join(self._dir, "data"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        root = os.path.join(self._dir, "root")
        os.makedirs(root)
        cfg.override({"file_io": {"root": root, "copy_input_files": True}})

        outp = self._run(
            R"""
            version 1.2
            workflow w {
                File f = "data/input.txt"
                output {
                    String s = f
                }
            }
            """,
            cfg=cfg,
        )
        assert outp["s"] == os.path.join(self._dir, "data/input.txt")

    def test_source_relative_path_resolution_branches(self):
        with open(os.path.join(self._dir, "task.wdl"), mode="w") as outfile:
            outfile.write(
                R"""
                version 1.2
                task t {
                    File f
                    Directory d
                    File? opt
                    command {}
                }
                """
            )
        task = WDL.load(os.path.join(self._dir, "task.wdl")).tasks[0]
        decls = {binding.name: binding.value for binding in task.available_inputs}
        os.makedirs(os.path.join(self._dir, "data/dir"))
        with open(os.path.join(self._dir, "data/file.txt"), mode="w") as outfile:
            print("file", file=outfile)
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))

        def resolve(decl, value):
            return runtime_io_helpers.resolve_source_relative_paths(
                cfg,
                decl.source_dir,
                value,
                decl.type,
                "Task declaration",
            )

        resolved = resolve(decls["f"], WDL.Value.File("data/file.txt"))
        assert resolved.value.value == os.path.join(self._dir, "data/file.txt")
        assert resolved.source_paths == {os.path.join(self._dir, "data/file.txt")}
        assert resolved.cache_add_paths.add_paths == {os.path.join(self._dir, "data/file.txt")}

        resolved = resolve(decls["d"], WDL.Value.Directory("data/dir"))
        assert resolved.value.value == os.path.join(self._dir, "data/dir")
        assert resolved.source_paths == {os.path.join(self._dir, "data/dir/")}
        assert resolved.cache_add_paths.add_paths == {os.path.join(self._dir, "data/dir/")}

        abs_file = os.path.join(self._dir, "data/file.txt")
        resolved = resolve(decls["f"], WDL.Value.File(abs_file))
        assert resolved.value.value == abs_file
        assert resolved.source_paths == set()
        assert resolved.cache_add_paths.add_paths == set()

        resolved = resolve(decls["f"], WDL.Value.File("https://example.com/data/file.txt"))
        assert resolved.value.value == "https://example.com/data/file.txt"
        assert resolved.source_paths == set()
        assert resolved.cache_add_paths.add_paths == set()

        resolved = resolve(decls["d"], WDL.Value.Directory("s3://example-bucket/data/dir/"))
        assert resolved.value.value == "s3://example-bucket/data/dir"
        assert resolved.source_paths == set()
        assert resolved.cache_add_paths.add_paths == set()

        resolved = runtime_io_helpers.resolve_source_relative_paths(
            cfg,
            decls["opt"].source_dir,
            WDL.Value.File("data/missing.txt"),
            decls["opt"].type,
            "Task declaration",
        )
        assert isinstance(resolved.value, WDL.Value.Null)
        assert resolved.source_paths == set()
        assert resolved.cache_add_paths.absent_paths == {
            os.path.join(self._dir, "data/missing.txt")
        }

        with self.assertRaisesRegex(WDL.Error.InputError, "path not found"):
            resolve(decls["f"], WDL.Value.File("data/missing.txt"))
        with self.assertRaisesRegex(WDL.Error.InputError, "File path is not a file"):
            resolve(decls["f"], WDL.Value.File("data/dir"))
        with self.assertRaisesRegex(WDL.Error.InputError, "Directory path is not a directory"):
            resolve(decls["d"], WDL.Value.Directory("data/file.txt"))
        with self.assertRaisesRegex(WDL.Error.InputError, "requires a local WDL source file"):
            doc = WDL.parse_document("version 1.2\ntask t { File f command {} }")
            runtime_io_helpers.resolve_source_relative_paths(
                cfg,
                doc.tasks[0].available_inputs["f"].source_dir,
                WDL.Value.File("data/file.txt"),
                doc.tasks[0].available_inputs["f"].type,
                "Task declaration",
            )
        cfg_outside_root = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        outside_root = os.path.join(self._dir, "root")
        os.makedirs(outside_root)
        cfg_outside_root.override({"file_io": {"root": outside_root}})
        with self.assertRaisesRegex(WDL.Error.InputError, "configured `file_io.root' directory"):
            runtime_io_helpers.resolve_source_relative_paths(
                cfg_outside_root,
                decls["f"].source_dir,
                WDL.Value.File("data/file.txt"),
                decls["f"].type,
                "Task declaration",
            )
        with self.assertRaisesRegex(WDL.Error.InputError, "configured `file_io.root' directory"):
            runtime_io_helpers.resolve_source_relative_paths(
                cfg_outside_root,
                decls["d"].source_dir,
                WDL.Value.Directory("data/dir"),
                decls["d"].type,
                "Task declaration",
            )
        doc = WDL.parse_document("version 1.2\ntask t { Directory d command {} }")
        resolved = runtime_io_helpers.resolve_source_relative_paths(
            cfg,
            doc.tasks[0].available_inputs["d"].source_dir,
            WDL.Value.Directory("s3://example-bucket/data/dir/"),
            doc.tasks[0].available_inputs["d"].type,
            "Task declaration",
        )
        assert resolved.value.value == "s3://example-bucket/data/dir"
        assert resolved.source_paths == set()
        assert resolved.cache_add_paths.add_paths == set()

    def test_resolve_task_decl_path_into_container_source_relative_version_gate(self):
        class FakeContainer:
            container_dir = "/mnt/miniwdl_task_container"

            def __init__(self, cfg):
                self.cfg = cfg
                self.input_path_map = {}
                self.added_paths = set()

            def _input_host_path(self, _container_path):
                return False, None

            def add_paths(self, paths):
                self.added_paths |= paths
                for path in paths:
                    self.input_path_map[path] = os.path.join(
                        self.container_dir,
                        "work/_miniwdl_inputs/0",
                        os.path.basename(path.rstrip("/")),
                    )

        with open(os.path.join(self._dir, "task.wdl"), mode="w") as outfile:
            outfile.write(
                R"""
                version 1.2
                task t {
                    File f
                    command {}
                }
                """
            )
        task = WDL.load(os.path.join(self._dir, "task.wdl")).tasks[0]
        with open(os.path.join(self._dir, "data.txt"), mode="w") as outfile:
            print("file", file=outfile)

        container = FakeContainer(WDL.runtime.config.Loader(logging.getLogger(self.id())))
        task.effective_wdl_version = "1.1"
        assert (
            runtime_task._resolve_task_decl_path_into_container(
                task, "f", WDL.Value.File("data.txt"), container, CallCacheAddPaths()
            )
            == "data.txt"
        )
        assert container.added_paths == set()

        task.effective_wdl_version = "1.2"
        cache_add_paths = CallCacheAddPaths()
        assert (
            runtime_task._resolve_task_decl_path_into_container(
                task, "f", WDL.Value.File("data.txt"), container, cache_add_paths
            )
            == "/mnt/miniwdl_task_container/work/_miniwdl_inputs/0/data.txt"
        )
        assert container.added_paths == {os.path.join(self._dir, "data.txt")}
        assert cache_add_paths.add_paths == {os.path.join(self._dir, "data.txt")}

    def test_workflow_uri_declarations_not_source_relative(self):
        wdl = R"""
        version 1.2
        workflow w {
            output {
                Array[File] downloaded_files = ["https://example.com/data/file.txt"]
                Array[Directory] downloaded_directories = ["s3://example-bucket/data/dir/"]
            }
        }
        """
        outp = self._run(wdl)
        assert outp["downloaded_files"] == ["https://example.com/data/file.txt"]
        assert outp["downloaded_directories"] == ["s3://example-bucket/data/dir"]

    def test_workflow_resolve_path_branches(self):
        os.makedirs(os.path.join(self._dir, "data/subdir"))
        with open(os.path.join(self._dir, "data/input.txt"), mode="w") as outfile:
            print("input", file=outfile)

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        file_host_path = os.path.join(self._dir, "data/input.txt")
        dir_host_path = os.path.join(self._dir, "data/subdir/")
        allowlist = {file_host_path, dir_host_path}

        assert (
            runtime_io_helpers._resolve_workflow_path(
                cfg,
                allowlist,
                "read_*() argument",
                WDL.Value.File(file_host_path),
            )
            == file_host_path
        )
        assert (
            runtime_io_helpers._resolve_workflow_path(
                cfg,
                allowlist,
                "call input",
                WDL.Value.Directory(dir_host_path),
            )
            == dir_host_path
        )

        with self.assertRaisesRegex(WDL.Error.InputError, "not expressly supplied"):
            runtime_io_helpers._resolve_workflow_path(
                cfg,
                set(),
                "read_*() argument",
                WDL.Value.File(file_host_path),
            )
        with self.assertRaisesRegex(WDL.Error.InputError, "not expressly supplied"):
            runtime_io_helpers._resolve_workflow_path(
                cfg, allowlist, "read_*() argument", WDL.Value.File("data/input.txt")
            )

    def test_basic_directory(self):
        wdl = R"""
        version development
        workflow w {
            input {
                Directory d
            }
            call t {
                input:
                    d = d
            }
            output {
                Int dsz = round(size(t.files))
            }
        }
        task t {
            input {
                Directory d
                Boolean touch = false
            }
            command {
                set -euxo pipefail
                mkdir outdir
                cp "~{d}"/* outdir/
                if [ "~{touch}" == "true" ]; then
                    touch "~{d}"/foo
                fi
                >&2 ls -Rl
            }
            output {
                Array[File] files = glob("outdir/*.txt")
            }
        }
        """
        os.makedirs(os.path.join(self._dir, "d"))
        with open(os.path.join(self._dir, "d/alice.txt"), mode="w") as outfile:
            print("Alice", file=outfile)
        with open(os.path.join(self._dir, "d/bob.txt"), mode="w") as outfile:
            print("Bob", file=outfile)
        outp = self._run(wdl, {"d": os.path.join(self._dir, "d")})
        assert outp["dsz"] == 10

        with self.assertRaises(WDL.runtime.error.RunFailed):
            self._run(wdl, {"d": os.path.join(self._dir, "d"), "t.touch": True})

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"copy_input_files": True}})
        outp = self._run(wdl, {"d": os.path.join(self._dir, "d"), "t.touch": True}, cfg=cfg)
        assert outp["dsz"] == 10

    def test_directory_output(self):
        wdl = R"""
        version development
        workflow w {
            input {
                Directory d
            }
            call t {
                input:
                    d = d
            }
            output {
                Array[Directory] d_out = t.d_out
            }
        }
        task t {
            input {
                Directory d
            }
            command {
                set -euxo pipefail
                mkdir -p outdir/foo
                cd outdir
                echo foobar > foo/bar
                ln -s foo/bar baz
                >&2 ls -Rl
            }
            output {
                Array[Directory] d_out = ["~{d}", "outdir"]
            }
        }
        """

        os.makedirs(os.path.join(self._dir, "d"))
        with open(os.path.join(self._dir, "d/alice.txt"), mode="w") as outfile:
            print("Alice", file=outfile)
        with open(os.path.join(self._dir, "d/bob.txt"), mode="w") as outfile:
            print("Bob", file=outfile)
        outp = self._run(wdl, {"d": os.path.join(self._dir, "d")})

        assert len(outp["d_out"]) == 2
        assert os.path.islink(outp["d_out"][0])
        assert os.path.realpath(outp["d_out"][0]) == os.path.realpath(os.path.join(self._dir, "d"))
        assert os.path.isdir(outp["d_out"][1])
        assert os.path.islink(outp["d_out"][1])
        assert os.path.basename(outp["d_out"][1]) == "outdir"
        assert os.path.isfile(os.path.join(outp["d_out"][1], "foo/bar"))
        assert os.path.islink(os.path.join(outp["d_out"][1], "baz"))
        assert os.path.isfile(os.path.join(outp["d_out"][1], "baz"))
        assert os.path.isfile(os.path.join(os.path.dirname(outp["d_out"][1]), ".WDL_Directory"))

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"output_hardlinks": True}})
        outp = self._run(wdl, {"d": os.path.join(self._dir, "d")}, cfg=cfg)
        assert len(outp["d_out"]) == 2
        assert not os.path.islink(outp["d_out"][0])
        assert os.path.realpath(outp["d_out"][0]) != os.path.realpath(os.path.join(self._dir, "d"))
        assert os.path.isdir(outp["d_out"][1])
        assert not os.path.islink(outp["d_out"][1])
        assert os.path.basename(outp["d_out"][1]) == "outdir"
        assert os.path.isfile(os.path.join(outp["d_out"][1], "foo/bar"))
        assert os.path.islink(os.path.join(outp["d_out"][1], "baz"))
        assert os.path.isfile(os.path.join(outp["d_out"][1], "baz"))
        assert os.path.isfile(os.path.join(outp["d_out"][1], "..", ".WDL_Directory"))

        outp = self._run(
            R"""
            version development
            task t {
                command {}
                output {
                    Directory? d_out = "bogus/dirname"
                }
            }
            """,
            {},
        )
        assert outp["d_out"] is None

    def test_output_input(self):
        # test outputting files/subdirectories inside input Directory
        wdl = R"""
        version development
        task t {
            input {
                Directory d
            }
            command {}
            output {
                Array[File] files = ["~{d}/alice.txt", "~{d}/sub/bob.txt"]
                Array[Directory] dirs = ["~{d}/sub/dir"]
            }
        }
        """
        os.makedirs(os.path.join(self._dir, "d/sub/dir"))
        with open(os.path.join(self._dir, "d/alice.txt"), mode="w") as outfile:
            print("Alice", file=outfile)
        with open(os.path.join(self._dir, "d/sub/bob.txt"), mode="w") as outfile:
            print("Bob", file=outfile)
        with open(os.path.join(self._dir, "d/sub/dir/carol.txt"), mode="w") as outfile:
            print("Carol", file=outfile)
        outp = self._run(wdl, {"d": os.path.join(self._dir, "d")})
        assert len(outp["files"]) == 2
        for fn in outp["files"]:
            assert os.path.isfile(fn)
        assert len(outp["dirs"]) == 1
        assert os.path.isdir(outp["dirs"][0])

    def test_check_directory_rejects_file(self):
        file_path = os.path.join(self._dir, "outdir")
        with open(file_path, mode="w") as outfile:
            print("not a directory", file=outfile)

        with self.assertRaisesRegex(
            WDL.runtime.error.OutputError, "Directory task output d_out is not a directory"
        ):
            runtime_task._check_directory(file_path, "d_out")

    def test_errors(self):
        self._run(
            R"""
            version development
            task t {
                command <<<
                    mkdir outdir
                    ln -s /etc/passwd outdir/owned
                >>>
                output {
                    Directory d_out = "outdir"
                }
            }
            """,
            {},
            expected_exception=WDL.runtime.error.OutputError,
        )

        self._run(
            R"""
            version development
            task t {
                command <<<
                    touch outdir
                >>>
                output {
                    Directory? d_out = "outdir"
                }
            }
            """,
            {},
            expected_exception=WDL.runtime.error.OutputError,
        )

        self._run(
            R"""
            version development
            task t {
                command <<<
                    touch secret
                    mkdir outdir
                    ln -s ../secret outdir/owned
                    >&2 ls -Rl
                >>>
                output {
                    Directory d_out = "outdir/"
                }
            }
            """,
            {},
            expected_exception=WDL.runtime.error.OutputError,
        )

        self._run(
            R"""
            version development
            task t {
                command <<<
                    mkdir outdir
                    touch outdir/secret
                    ln -s outdir/secret outdir/owned
                    rm outdir/secret
                    >&2 ls -Rl
                >>>
                output {
                    Directory d_out = "outdir"
                }
            }
            """,
            {},
            expected_exception=WDL.runtime.error.OutputError,
        )

        self._run(
            R"""
            version development
            task t {
                command <<<
                    touch outdir
                >>>
                output {
                    Directory d_out = "outdir"
                }
            }
            """,
            {},
            expected_exception=WDL.runtime.error.OutputError,
        )

        self._run(
            R"""
            version development
            task t {
                command <<<
                    mkdir outdir
                >>>
                output {
                    File f_out = "outdir"
                }
            }
            """,
            {},
            expected_exception=WDL.runtime.error.OutputError,
        )

        self._run(
            R"""
            version development
            task t {
                command <<<
                    mkdir outdir
                >>>
                output {
                    File? f_out = "outdir"
                }
            }
            """,
            {},
            expected_exception=WDL.runtime.error.OutputError,
        )

        with open(os.path.join(self._dir, "foo.txt"), mode="w") as outfile:
            print("foo", file=outfile)
        self._run(
            R"""
            version development
            task t {
                input {
                    File f
                }
                command <<<
                    echo `dirname "~{f}"` > outdir
                >>>
                output {
                    Directory d_out = read_string("outdir")
                }
            }
            """,
            {"f": os.path.join(self._dir, "foo.txt")},
            expected_exception=WDL.runtime.error.OutputError,
        )

        self._run(
            R"""
            version development
            task t {
                input {
                    File f
                }
                command <<<
                    echo $(pwd) > outdir
                >>>
                output {
                    Directory d_out = read_string("outdir")
                }
            }
            """,
            {"f": os.path.join(self._dir, "foo.txt")},
            expected_exception=WDL.runtime.error.OutputError,
        )

    def _input_json_fixture(self):
        # WDL + data files laid out under inputs/, for CLI.runner_input_json_file tests
        os.makedirs(os.path.join(self._dir, "inputs", "data", "subdir"))
        for fn in ["plain.txt", "a.txt", "b.txt", "inner.txt"]:
            with open(os.path.join(self._dir, "inputs", "data", fn), mode="w") as outfile:
                print(fn, file=outfile)
        with open(os.path.join(self._dir, "main.wdl"), mode="w") as outfile:
            outfile.write(
                R"""
                version 1.2
                struct S {
                    File f
                    String s
                }
                workflow w {
                    input {
                        File plain
                        Directory d
                        Array[File] arr
                        S st
                        File remote
                    }
                    output {
                        String o = plain
                    }
                }
                """
            )
        return WDL.load(os.path.join(self._dir, "main.wdl")).workflow

    def test_input_json_file_relative_paths(self):
        # relative File & Directory inputs in an input JSON file resolve relative to
        # the directory containing the JSON file (as the WDL spec suggests), not the
        # process working directory
        target = self._input_json_fixture()
        payload = {
            "w.plain": "data/plain.txt",
            "w.d": "data/subdir",
            "w.arr": ["data/a.txt", "data/b.txt"],
            "w.st": {"f": "data/inner.txt", "s": "x"},
            "w.remote": "s3://bucket/key.txt",
        }
        with open(os.path.join(self._dir, "inputs", "inputs.json"), mode="w") as outfile:
            json.dump(payload, outfile)
        with open(os.path.join(self._dir, "inputs", "inputs.yaml"), mode="w") as outfile:
            outfile.write('w.plain: "data/plain.txt"\n')

        # decoy working directory with a same-named data/plain.txt
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "plain.txt"), mode="w") as outfile:
            print("decoy", file=outfile)

        downloadable = lambda fn, is_dir: "://" in fn
        data_dir = os.path.join(self._dir, "inputs", "data")
        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            for input_file in ["inputs.json", "inputs.yaml"]:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", input_file),
                    downloadable,
                    "/",
                )
                got = {b.name: b.value for b in env}
                assert got["plain"].value == os.path.join(data_dir, "plain.txt")
                if input_file.endswith(".json"):
                    assert got["d"].value == os.path.join(data_dir, "subdir")
                    assert [v.value for v in got["arr"].value] == [
                        os.path.join(data_dir, "a.txt"),
                        os.path.join(data_dir, "b.txt"),
                    ]
                    # File nested inside a struct value
                    assert got["st"].value["f"].value == os.path.join(data_dir, "inner.txt")
                    # downloadable (URL) values pass through untouched
                    assert got["remote"].value == "s3://bucket/key.txt"
        finally:
            os.chdir(old_cwd)

    def _url_input_json(self, target, url, payload, downloadable):
        # Fake only the input document retrieval; exercise the actual CLI source
        # loader, JSON parsing, typed File/Directory rewriting and validation.
        def urlretrieve(uri, filename):
            assert uri == url
            with open(filename, mode="w") as outfile:
                json.dump(payload, outfile)

        with patch("urllib.request.urlretrieve", side_effect=urlretrieve):
            return WDL.CLI.runner_input_json_file(
                target.available_inputs, target.name, url, downloadable, "/"
            )

    def test_input_json_url_relative_paths(self):
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "shared"))
        with open(os.path.join(self._dir, "shared", "b.txt"), mode="w") as outfile:
            print("decoy", file=outfile)
        absolute = os.path.join(self._dir, "inputs", "data", "plain.txt")
        payload = {
            "w.plain": "data/plain.txt",
            "w.d": "data/subdir/",
            "w.arr": [
                "data/a.txt",
                "../shared/b.txt",
                absolute,
                "https://other.example/a.txt",
            ],
            "w.st": {"f": "./data/inner.txt", "s": "data/plain.txt"},
            "w.remote": "s3://bucket/key.txt",
        }

        # Same-named local files exist (including paths in nested values). A
        # remote input document must not silently select these decoys.
        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "inputs"))
            for scheme in ("http", "https"):
                with self.subTest(scheme=scheme):
                    base = f"{scheme}://example.org/proj"
                    got = self._url_input_json(
                        target,
                        base + "/params/inputs.json?version=2",
                        payload,
                        lambda fn, is_dir: "://" in fn,
                    )
                    assert got["plain"].value == base + "/params/data/plain.txt"
                    # WDL Directory values canonically remove trailing separators.
                    assert got["d"].value == base + "/params/data/subdir"
                    assert [v.value for v in got["arr"].value] == [
                        base + "/params/data/a.txt",
                        base + "/shared/b.txt",
                        absolute,
                        "https://other.example/a.txt",
                    ]
                    assert got["st"].value["f"].value == base + "/params/data/inner.txt"
                    assert got["st"].value["s"].value == "data/plain.txt"
                    assert got["remote"].value == "s3://bucket/key.txt"
        finally:
            os.chdir(old_cwd)

    def test_input_json_url_unsupported_download_does_not_fall_back(self):
        target = self._input_json_fixture()
        url = "https://example.org/proj/params/inputs.json"
        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "inputs"))
            # HTTP directories aren't supported by the built-in downloader;
            # the identically named local directory must not be used instead.
            with self.assertRaises(WDL.Error.InputError) as ctx:
                self._url_input_json(
                    target,
                    url,
                    {"w.d": "data/subdir/"},
                    lambda fn, is_dir: fn.startswith("https://") and not is_dir,
                )
            assert "https://example.org/proj/params/data/subdir" in str(ctx.exception)
        finally:
            os.chdir(old_cwd)

    def test_input_json_url_permissive_validation_still_resolves(self):
        target = self._input_json_fixture()
        # zip --input deliberately accepts any path without checking that it
        # exists. This must not disable URL rebasing of relative paths.
        got = self._url_input_json(
            target,
            "https://example.org/proj/inputs.json",
            {"w.plain": "data/plain.txt"},
            lambda fn, is_dir: True,
        )
        assert got["plain"].value == "https://example.org/proj/data/plain.txt"

    def test_input_json_url_empty_path_rejected(self):
        target = self._input_json_fixture()
        with self.assertRaises(WDL.Error.InputError) as ctx:
            self._url_input_json(
                target,
                "https://example.org/proj/inputs.json",
                {"w.d": ""},
                lambda fn, is_dir: fn.startswith("https://"),
            )
        assert "Directory not found" in str(ctx.exception)

    def test_input_json_inline_relative_paths_use_cwd(self):
        # inline JSON has no containing file, so relative inputs still resolve
        # relative to the process working directory
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "plain.txt"), mode="w") as outfile:
            print("decoy", file=outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            env = WDL.CLI.runner_input_json_file(
                target.available_inputs,
                target.name,
                '{"w.plain": "data/plain.txt"}',
                None,
                "/",
            )
        finally:
            os.chdir(old_cwd)
        got = {b.name: b.value for b in env}
        # (realpath: the process working directory may differ textually from
        # self._dir through symlinks, e.g. /var -> /private/var on macOS)
        assert os.path.realpath(got["plain"].value) == os.path.realpath(
            os.path.join(self._dir, "cwd", "data", "plain.txt")
        )

    def test_input_json_file_relative_paths_within_root(self):
        # the file_io.root containment check still applies after rebasing a relative
        # input path onto the JSON file's directory
        target = self._input_json_fixture()
        with open(os.path.join(self._dir, "outside.txt"), mode="w") as outfile:
            print("outside", file=outfile)
        with open(os.path.join(self._dir, "inputs", "escape.json"), mode="w") as outfile:
            json.dump({"w.plain": "../outside.txt"}, outfile)

        with self.assertRaises(WDL.Error.InputError) as ctx:
            WDL.CLI.runner_input_json_file(
                target.available_inputs,
                target.name,
                os.path.join(self._dir, "inputs", "escape.json"),
                None,
                os.path.join(self._dir, "inputs"),
            )
        assert "file_io.root" in str(ctx.exception)

    def test_input_json_file_relative_path_cwd_fallback(self):
        # found only relative to the working directory: resolve there (deprecated
        # fallback), with one consolidated warning giving a count and example path
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "only_cwd.txt"), mode="w") as outfile:
            print("only_cwd", file=outfile)
        with open(os.path.join(self._dir, "inputs", "fallback.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/only_cwd.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with self.assertLogs("miniwdl-run", level="WARNING") as logs:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "fallback.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert len(logs.records) == 1
        msg = logs.records[0].getMessage()
        assert "count: 1" in msg
        assert os.path.join(self._dir, "inputs", "fallback.json") in msg
        assert "resolved against the working directory" in msg
        assert "data/only_cwd.txt" in msg
        assert "deprecated" in msg
        got = {b.name: b.value for b in env}
        # (realpath: the resolved path derives from the process working directory,
        # which may differ textually from self._dir through symlinks, e.g. macOS /var)
        assert os.path.realpath(got["plain"].value) == os.path.realpath(
            os.path.join(self._dir, "cwd", "data", "only_cwd.txt")
        )

    def test_input_json_file_relative_path_cwd_fallback_consolidated(self):
        # several fallbacks in one input file: exactly one warning, with count & examples
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        fns = ["c1.txt", "c2.txt", "c3.txt"]
        for fn in fns:
            with open(os.path.join(self._dir, "cwd", "data", fn), mode="w") as outfile:
                print(fn, file=outfile)
        with open(os.path.join(self._dir, "inputs", "multi.json"), mode="w") as outfile:
            json.dump({"w.arr": ["data/" + fn for fn in fns]}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with self.assertLogs("miniwdl-run", level="WARNING") as logs:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "multi.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert len(logs.records) == 1
        msg = logs.records[0].getMessage()
        assert "count: 3" in msg
        assert "data/c1.txt" in msg and "data/c2.txt" in msg
        assert "deprecated" in msg
        got = {b.name: b.value for b in env}
        # (realpath: the resolved paths derive from the process working directory,
        # which may differ textually from self._dir through symlinks, e.g. macOS /var)
        assert [os.path.realpath(v.value) for v in got["arr"].value] == [
            os.path.realpath(os.path.join(self._dir, "cwd", "data", fn)) for fn in fns
        ]

    def test_input_json_file_relative_path_both_exist(self):
        # different files relative to both the input file and the working directory:
        # the input file's directory wins, with one consolidated warning
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "plain.txt"), mode="w") as outfile:
            print("decoy", file=outfile)
        with open(os.path.join(self._dir, "inputs", "both.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/plain.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with self.assertLogs("miniwdl-run", level="WARNING") as logs:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "both.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert len(logs.records) == 1
        msg = logs.records[0].getMessage()
        assert "count: 1" in msg
        assert os.path.join(self._dir, "inputs", "both.json") in msg
        assert "exist relative to both" in msg
        assert "using the ones relative to the input file" in msg
        assert "data/plain.txt" in msg
        got = {b.name: b.value for b in env}
        assert got["plain"].value == os.path.join(self._dir, "inputs", "data", "plain.txt")

    def test_input_json_file_relative_path_input_file_dir_only(self):
        # a relative input existing only relative to the input file's directory
        # resolves there, with no fallback (or ambiguity) warning
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "elsewhere"))
        with open(os.path.join(self._dir, "inputs", "only.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/plain.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "elsewhere"))
            with LogCapture("miniwdl-run", level=logging.WARNING) as capture:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "only.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert not any("working directory" in rec.getMessage() for rec in capture.records)
        got = {b.name: b.value for b in env}
        assert got["plain"].value == os.path.join(self._dir, "inputs", "data", "plain.txt")

    def test_input_json_file_relative_path_file_shadowed_by_directory(self):
        # a same-named *directory* relative to the input file doesn't count as a
        # candidate for a File input, so the valid file relative to the working
        # directory is used instead (with the consolidated fallback warning)
        target = self._input_json_fixture()
        os.remove(os.path.join(self._dir, "inputs", "data", "plain.txt"))
        os.makedirs(os.path.join(self._dir, "inputs", "data", "plain.txt"))
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "plain.txt"), mode="w") as outfile:
            print("real file", file=outfile)
        with open(os.path.join(self._dir, "inputs", "shadow.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/plain.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with self.assertLogs("miniwdl-run", level="WARNING") as logs:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "shadow.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert len(logs.records) == 1
        msg = logs.records[0].getMessage()
        assert "count: 1" in msg
        assert "resolved against the working directory" in msg
        assert "deprecated" in msg
        assert "data/plain.txt" in msg
        got = {b.name: b.value for b in env}
        assert os.path.realpath(got["plain"].value) == os.path.realpath(
            os.path.join(self._dir, "cwd", "data", "plain.txt")
        )

    def test_input_json_file_relative_path_directory_shadowed_by_file(self):
        # a same-named *file* relative to the input file doesn't count as a
        # candidate for a Directory input, so the valid directory relative to the
        # working directory is used instead (with the consolidated fallback warning)
        target = self._input_json_fixture()
        os.rmdir(os.path.join(self._dir, "inputs", "data", "subdir"))
        with open(os.path.join(self._dir, "inputs", "data", "subdir"), mode="w") as outfile:
            print("not a directory", file=outfile)
        os.makedirs(os.path.join(self._dir, "cwd", "data", "subdir"))
        with open(os.path.join(self._dir, "inputs", "shadow.json"), mode="w") as outfile:
            json.dump({"w.d": "data/subdir"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with self.assertLogs("miniwdl-run", level="WARNING") as logs:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "shadow.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert len(logs.records) == 1
        msg = logs.records[0].getMessage()
        assert "count: 1" in msg
        assert "resolved against the working directory" in msg
        assert "deprecated" in msg
        assert "data/subdir" in msg
        got = {b.name: b.value for b in env}
        assert os.path.realpath(got["d"].value) == os.path.realpath(
            os.path.join(self._dir, "cwd", "data", "subdir")
        )

    def test_input_json_file_relative_path_wrong_kind_not_found(self):
        # no candidate of the expected kind in either place: the not-found error
        # names both locations tried
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "inputs", "data", "missing.txt"))
        os.makedirs(os.path.join(self._dir, "elsewhere"))
        with open(os.path.join(self._dir, "inputs", "wrongkind.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/missing.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "elsewhere"))
            with self.assertRaises(WDL.Error.InputError) as ctx:
                WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "wrongkind.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        msg = str(ctx.exception)
        assert "File not found: data/missing.txt" in msg
        assert os.path.join(self._dir, "inputs", "data", "missing.txt") in msg
        assert os.path.join(os.path.realpath(self._dir), "elsewhere", "data", "missing.txt") in msg

    def test_input_json_file_relative_path_same_file(self):
        # the same file reachable relative to both the input file and the working
        # directory (here, via a hard link): the input file's directory is used,
        # with no ambiguity warning
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        os.link(
            os.path.join(self._dir, "inputs", "data", "plain.txt"),
            os.path.join(self._dir, "cwd", "data", "plain.txt"),
        )
        with open(os.path.join(self._dir, "inputs", "same.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/plain.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with LogCapture("miniwdl-run", level=logging.WARNING) as capture:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "same.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert not any("exist relative to both" in rec.getMessage() for rec in capture.records)
        assert not any("working directory" in rec.getMessage() for rec in capture.records)
        got = {b.name: b.value for b in env}
        assert got["plain"].value == os.path.join(self._dir, "inputs", "data", "plain.txt")

    def test_input_json_file_empty_path_rejected(self):
        # an empty-string Directory input raises InputError, rather than resolving to
        # the input file's own directory
        target = self._input_json_fixture()
        with open(os.path.join(self._dir, "inputs", "empty.json"), mode="w") as outfile:
            json.dump({"w.d": ""}, outfile)

        with self.assertRaises(WDL.Error.InputError) as ctx:
            WDL.CLI.runner_input_json_file(
                target.available_inputs,
                target.name,
                os.path.join(self._dir, "inputs", "empty.json"),
                None,
                "/",
            )
        assert "Directory not found" in str(ctx.exception)

    def test_input_json_file_relative_path_cwd_fallback_deduped(self):
        # the same relative path bound to multiple inputs counts once in the
        # consolidated fallback warning
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "only_cwd.txt"), mode="w") as outfile:
            print("only_cwd", file=outfile)
        with open(os.path.join(self._dir, "inputs", "dupes.json"), mode="w") as outfile:
            json.dump(
                {"w.plain": "data/only_cwd.txt", "w.arr": ["data/only_cwd.txt"]}, outfile
            )

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with self.assertLogs("miniwdl-run", level="WARNING") as logs:
                WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    os.path.join(self._dir, "inputs", "dupes.json"),
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
        assert len(logs.records) == 1
        msg = logs.records[0].getMessage()
        assert "count: 1" in msg
        assert msg.count("data/only_cwd.txt") == 1

    def test_input_json_file_pipe_uses_cwd(self):
        # a non-regular input file (e.g. shell process substitution, /dev/fd/N) has no
        # meaningful containing directory: relative paths resolve against the working
        # directory, without any fallback warning
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "piped.txt"), mode="w") as outfile:
            print("piped", file=outfile)
        read_fd, write_fd = os.pipe()
        with os.fdopen(write_fd, mode="w") as outfile:
            json.dump({"w.plain": "data/piped.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with LogCapture("miniwdl-run", level=logging.WARNING) as capture:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    f"/dev/fd/{read_fd}",
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
            os.close(read_fd)
        assert not capture.records
        got = {b.name: b.value for b in env}
        assert os.path.realpath(got["plain"].value) == os.path.realpath(
            os.path.join(self._dir, "cwd", "data", "piped.txt")
        )

    def test_input_json_file_dev_fd_regular_file_uses_cwd(self):
        # /dev/stdin and /dev/fd/N pass os.path.isfile() when redirected from a regular file
        # (e.g. --input /dev/stdin < inputs.json), but /dev isn't a meaningful containing
        # directory: relative paths resolve against the working directory, without warnings
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "piped.txt"), mode="w") as outfile:
            print("piped", file=outfile)
        with open(os.path.join(self._dir, "inputs", "devfd.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/piped.txt", "w.d": "."}, outfile)

        old_cwd = os.getcwd()
        fd = os.open(os.path.join(self._dir, "inputs", "devfd.json"), os.O_RDONLY)
        try:
            assert os.path.isfile(f"/dev/fd/{fd}")
            os.chdir(os.path.join(self._dir, "cwd"))
            with LogCapture("miniwdl-run", level=logging.WARNING) as capture:
                env = WDL.CLI.runner_input_json_file(
                    target.available_inputs,
                    target.name,
                    f"/dev/fd/{fd}",
                    None,
                    "/",
                )
        finally:
            os.chdir(old_cwd)
            os.close(fd)
        assert not capture.records
        got = {b.name: b.value for b in env}
        assert os.path.realpath(got["plain"].value) == os.path.realpath(
            os.path.join(self._dir, "cwd", "data", "piped.txt")
        )
        assert os.path.realpath(got["d"].value) == os.path.realpath(os.path.join(self._dir, "cwd"))

    @unittest.skipUnless(os.access("/dev/shm", os.W_OK), "requires writable /dev/shm")
    def test_input_json_file_dev_shm(self):
        # /dev/shm is an ordinary (in-memory) filesystem, so an input file there resolves
        # relative paths against its own directory, like anywhere else
        target = self._input_json_fixture()
        with tempfile.TemporaryDirectory(dir="/dev/shm") as shm_dir:
            os.makedirs(os.path.join(shm_dir, "data"))
            with open(os.path.join(shm_dir, "data", "plain.txt"), mode="w") as outfile:
                print("shm", file=outfile)
            with open(os.path.join(shm_dir, "inputs.json"), mode="w") as outfile:
                json.dump({"w.plain": "data/plain.txt"}, outfile)
            env = WDL.CLI.runner_input_json_file(
                target.available_inputs,
                target.name,
                os.path.join(shm_dir, "inputs.json"),
                None,
                "/",
            )
            got = {b.name: b.value for b in env}
            assert got["plain"].value == os.path.join(shm_dir, "data", "plain.txt")

    def test_input_json_file_warning_uses_caller_logger(self):
        # the consolidated warnings go to the caller-supplied logger (e.g. under
        # `miniwdl localize`), not hardcoded to miniwdl-run
        target = self._input_json_fixture()
        os.makedirs(os.path.join(self._dir, "cwd", "data"))
        with open(os.path.join(self._dir, "cwd", "data", "only_cwd.txt"), mode="w") as outfile:
            print("only_cwd", file=outfile)
        with open(os.path.join(self._dir, "inputs", "fallback2.json"), mode="w") as outfile:
            json.dump({"w.plain": "data/only_cwd.txt"}, outfile)

        old_cwd = os.getcwd()
        try:
            os.chdir(os.path.join(self._dir, "cwd"))
            with LogCapture("miniwdl-run", level=logging.WARNING) as run_capture:
                with self.assertLogs("miniwdl-localize", level="WARNING") as logs:
                    WDL.CLI.runner_input_json_file(
                        target.available_inputs,
                        target.name,
                        os.path.join(self._dir, "inputs", "fallback2.json"),
                        None,
                        "/",
                        logger=logging.getLogger("miniwdl-localize"),
                    )
        finally:
            os.chdir(old_cwd)
        assert not run_capture.records
        assert len(logs.records) == 1
        assert "deprecated" in logs.records[0].getMessage()

    def _override_fixture(self):
        # task with a declared Map input, for requirements/runtime override tests
        with open(os.path.join(self._dir, "override.wdl"), mode="w") as outfile:
            outfile.write(
                R"""
                version 1.2
                task t {
                    input {
                        Map[String, Int] m = {}
                        Int x = 1
                    }
                    command { echo "hi" }
                    output {
                        String o = "done"
                    }
                    requirements {
                        cpu: 1
                    }
                }
                """
            )
        return WDL.load(os.path.join(self._dir, "override.wdl"))

    def _assert_override_object_rejected(self, ctx, key):
        self.assertIn(
            f"override {key} contains a JSON object; overrides with objects as values "
            "or nested in arrays aren't yet supported (see chanzuckerberg/miniwdl#967). "
            "Declare compound values in the WDL source instead.",
            str(ctx.exception),
        )

    def test_input_json_override_object_rejected(self):
        # reject JSON objects at any depth
        target = self._override_fixture().tasks[0]
        for key, value in [
            ("t.requirements.custom_map", {"a": 1}),
            ("t.runtime.custom_map", {"a": 1}),
            # the array-of-maps case: object nested inside an array
            ("t.requirements.fallback_order", [{"cpu": 4, "memory": "16G"}]),
            ("t.requirements.deep", [[{"a": 1}]]),
        ]:
            with self.assertRaises(WDL.Error.InputError) as ctx:
                WDL.CLI.runner_input_json_file(
                    target.available_inputs, target.name, json.dumps({key: value}), None, "/"
                )
            self._assert_override_object_rejected(ctx, key)

    def test_input_json_override_scalars_and_arrays_ok(self):
        # scalar and (nested) array-of-scalars overrides still apply, and a declared
        # Map input in the same inputs JSON is still read against its declared type
        target = self._override_fixture().tasks[0]
        payload = {
            "t.m": {"a": 1, "b": 2},
            "t.requirements.cpu": 4,
            "t.requirements.memory": "16G",
            "t.requirements.zones": ["us-east", "us-west"],
            "t.requirements.matrix": [[1, 2], [3]],
        }
        env = WDL.CLI.runner_input_json_file(
            target.available_inputs, target.name, json.dumps(payload), None, "/"
        )
        got = {b.name: b.value.json for b in env}
        self.assertEqual(got["m"], {"a": 1, "b": 2})
        self.assertEqual(got["requirements.cpu"], 4)
        self.assertEqual(got["requirements.memory"], "16G")
        self.assertEqual(got["requirements.zones"], ["us-east", "us-west"])
        self.assertEqual(got["requirements.matrix"], [[1, 2], [3]])

    def test_command_line_override_object_rejected(self):
        # the same restriction applies to overrides supplied as name=value on the
        # command line, in JSON text form
        doc = self._override_fixture()
        for arg in [
            'requirements.custom_map={"a": 1}',
            'requirements.fallback_order=[{"cpu": 4}]',
        ]:
            with self.assertRaises(WDL.Error.InputError) as ctx:
                WDL.CLI.runner_input(doc, [arg], None, [], [])
            self._assert_override_object_rejected(ctx, arg.split("=", 1)[0])

        _target, env, _json = WDL.CLI.runner_input(
            doc, ["requirements.cpu=4", "requirements.memory=16G"], None, [], []
        )
        got = {b.name: b.value.json for b in env}
        self.assertEqual(got["requirements.cpu"], 4)
        self.assertEqual(got["requirements.memory"], "16G")

    def test_command_line_override_malformed_json_bounded(self):
        # JSON text that defeats the decoder (an integer beyond the digit
        # limit) is an input error, not a traceback or a silent fallback to
        # a string value. Deeply nested JSON text is an input error only if
        # the decoder actually hits its limits: newer Pythons parse nesting
        # that older ones reject, and the resulting value (arrays all the
        # way down, no objects) is a valid override. Either way, decoder
        # trouble must never escape as a traceback. Set the interpreter
        # limits explicitly, so the outcomes don't depend on ambient
        # configuration.
        doc = self._override_fixture()
        deep = "requirements.deep=" + "[" * 10000 + "]" * 10000
        old_recursion_limit = sys.getrecursionlimit()
        sys.setrecursionlimit(2000)
        try:
            try:
                WDL.CLI.runner_input(doc, [deep], None, [], [])
            except WDL.Error.InputError as exn:
                # the decoder hit the recursion limit
                self.assertIn("exceeds decoder limits", str(exn))
            if hasattr(sys, "set_int_max_str_digits"):
                old_digit_limit = sys.get_int_max_str_digits()
                sys.set_int_max_str_digits(1000)
                try:
                    arg = 'requirements.big={"a": ' + "1" * 5000 + "}"
                    with self.assertRaises(WDL.Error.InputError, msg=arg[:40]) as ctx:
                        WDL.CLI.runner_input(doc, [arg], None, [], [])
                    self.assertIn("exceeds decoder limits", str(ctx.exception), msg=arg[:40])
                finally:
                    sys.set_int_max_str_digits(old_digit_limit)
        finally:
            sys.setrecursionlimit(old_recursion_limit)


class TestNoneLiteral(RunnerTestCase):
    def test_none_eval(self):
        wdl = R"""
        version 1.1
        struct Car {
            String make
            String? model
        }
        workflow wf {
            input {
                Int? x = None
                Array[Car?] ac = [None]
                Array[Int?] a = [x, None]
            }
            if (x == None) {
                Boolean flag1 = true
            }
            if (defined(None)) {
                Boolean flag2 = true
            }
            output {
                Boolean b1 = defined(flag1)
                Boolean b2 = defined(flag2)
                Car c = Car {
                    make: "One",
                    model: None
                }
                Array[Int?] a2 = select_all([x, None])
            }
        }
        """
        outp = self._run(wdl, {})
        assert outp["b1"]
        assert not outp["b2"]
        assert outp["c"]["model"] is None
        assert outp["a2"] == []

        outp = self._run(wdl, {"x": 42})
        assert not outp["b1"]
        assert not outp["b2"]
        assert outp["c"]["model"] is None
        assert outp["a2"] == [42]


class TestCallAfter(RunnerTestCase):
    def test_call_after(self):
        wdl = R"""
        version 1.1
        task nop {
            input {
                Int? y = 0
            }
            command {}
            output {
                Int x = 1
            }
        }
        workflow w {
            call nop as A
            scatter (i in range(2)) {
                call nop as B
            }
            if (false) {
                call nop as C {
                    input:
                    y = 3
                }
            }
            call nop as D after A after B after C
            scatter (i in range(2)) {
                call nop after D {
                    input:
                        y = A.x
                }
            }
        }
        """
        outp = self._run(wdl, {})
        assert outp["nop.x"] == [1, 1]

        with self.assertRaises(WDL.Error.NoSuchCall):
            self._run(R"""
            version 1.1
            task nop {
                input {}
                command {}
                output {
                    Int x = 1
                }
            }
            workflow w {
                call nop as A
                call nop after B
            }
            """)

        with self.assertRaises(WDL.Error.CircularDependencies):
            self._run(R"""
            version 1.1
            task nop {
                input {}
                command {}
                output {
                    Int x = 1
                }
            }
            workflow w {
                call nop as A
                call nop after A after nop
            }
            """)


class TestDownloadDotSegmentGuard(unittest.TestCase):
    def test_run_rejects_dot_segments(self):
        # Reject a final '.'/'..' segment in the parsed path for all downloads.
        # For directory downloads, also reject one in the raw URI (possibly in a
        # query or fragment suffix), from which the directory name is derived;
        # file downloads accept those, as no name is derived from the URI.
        logger = logging.getLogger(self.id())
        cfg = WDL.runtime.config.Loader(logger, [])
        fd, downloaded = tempfile.mkstemp(prefix="miniwdl_test_download_")
        os.close(fd)
        self.addCleanup(os.unlink, downloaded)
        seen = []

        def fake_downloader(cfg2, logger2, uri, **kwargs):
            seen.append(uri)
            yield {"outputs": {"file": downloaded, "directory": tempfile.gettempdir()}}

        def run(uri, directory):
            with patch.object(runtime_download, "_downloader", return_value=fake_downloader):
                return runtime_download.run(cfg, logger, uri, directory=directory)

        # final '.'/'..' segment in the parsed path: rejected for all downloads
        for uri in ("s3://bucket/../", "s3://bucket/dir/."):
            for directory in (False, True):
                with self.subTest(uri=uri, directory=directory):
                    with self.assertRaises(WDL.runtime.DownloadFailed) as cm:
                        run(uri, directory)
                    self.assertTrue(
                        str(cm.exception).startswith("download URI path ends with '.' or '..'")
                    )
        self.assertEqual(seen, [])

        # final '.'/'..' segment only in the raw URI (query or fragment):
        # rejected for directory downloads, accepted for file downloads
        raw_only = [
            "s3://bucket/safe?x/../",
            "s3://bucket/safe?x/.",
            "s3://bucket/dir#frag/../",
            "gs://bucket/dir#frag/.",
            "https://host/download?path=data/..",
            "https://host/api/export?dir=/results/.",
            "https://host/app/file.tsv#/..",
        ]
        for uri in raw_only:
            with self.subTest(uri=uri, directory=True):
                with self.assertRaises(WDL.runtime.DownloadFailed) as cm:
                    run(uri, True)
                self.assertTrue(
                    str(cm.exception).startswith("download URI ends with '.' or '..'")
                )
            with self.subTest(uri=uri, directory=False):
                self.assertEqual(run(uri, False), downloaded)
        self.assertEqual(seen, raw_only)

        # an ordinary query string is not a rejection in either mode
        uri = "https://example.org/file.txt?versionId=abc&part=..x"
        self.assertEqual(run(uri, False), downloaded)
        self.assertEqual(run(uri, True), tempfile.gettempdir())

class TestDownload(RunnerTestCase):
    count_wdl: str = R"""
        version 1.0
        workflow count {
            input {
                Array[File] files
            }
            scatter (file in files) {
                Array[String] file_lines = read_lines(file)
            }
            output {
                Int lines = length(flatten(file_lines))
            }
        }
        """

    def test_download_input_files(self):
        self._run(
            self.count_wdl,
            {
                "files": [
                    "gs://gcp-public-data-landsat/LC08/01/044/034/LC08_L1GT_044034_20130330_20170310_01_T2/LC08_L1GT_044034_20130330_20170310_01_T2_MTL.txt",
                    "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/tests/alyssa_ben.txt",
                ]
            },
        )
        self._run(
            self.count_wdl,
            {
                "files": [
                    "gs://gcp-public-data-landsat/LC08/01/044/034/LC08_L1GT_044034_20130330_20170310_01_T2/LC08_L1GT_044034_20130330_20170310_01_T2_MTL.txt",
                    "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/nonexistent12345.txt",
                    "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/tests/alyssa_ben.txt",
                ]
            },
            expected_exception=WDL.runtime.DownloadFailed,
        )
        self._run(
            self.count_wdl,
            {"files": ["gs://8675309"]},
            expected_exception=WDL.runtime.DownloadFailed,
        )

    @log_capture()
    def test_download_cache1(self, capture):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override(
            {
                "download_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "cache"),
                    "disable_patterns": ["https://google.com/*"],
                }
            }
        )
        inp = {
            "files": [
                "https://google.com/robots.txt",
                "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/tests/alyssa_ben.txt",
            ]
        }
        self._run(self.count_wdl, inp, cfg=cfg)
        self._run(self.count_wdl, inp, cfg=cfg)
        logs = [
            str(record.msg)
            for record in capture.records
            if str(record.msg).startswith("processed input URIs")
        ]
        self.assertTrue("downloaded: 2" in logs[0])
        # alyssa_ben.txt is cached on second run through (robots.txt not due to disable_patterns)
        self.assertTrue("downloaded: 1" in logs[1])
        self.assertTrue("cached: 1" in logs[1])

    @log_capture()
    def test_download_cache2(self, capture):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override(
            {
                "download_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "cache2"),
                    "enable_patterns": ["https://raw.githubusercontent.com/chanzuckerberg/*"],
                }
            }
        )
        inp = {
            "files": [
                "https://google.com/robots.txt",
                "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/tests/alyssa_ben.txt",
            ]
        }
        self._run(self.count_wdl, inp, cfg=cfg)
        self._run(self.count_wdl, inp, cfg=cfg)
        logs = [
            str(record.msg)
            for record in capture.records
            if str(record.msg).startswith("processed input URIs")
        ]
        self.assertTrue("downloaded: 2" in logs[0])
        # alyssa_ben.txt is cached on second run through
        self.assertTrue("downloaded: 1" in logs[1])
        self.assertTrue("cached: 1" in logs[1])

    @log_capture()
    def test_download_cache3(self, capture):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override(
            {
                "download_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "cache"),
                }
            }
        )
        inp = {
            "files": [
                "s3://1000genomes/CHANGELOG",
                "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/tests/alyssa_ben.txt?xxx",
            ]
        }
        self._run(self.count_wdl, inp, cfg=cfg)
        self._run(self.count_wdl, inp, cfg=cfg)
        logs = [
            str(record.msg)
            for record in capture.records
            if str(record.msg).startswith("processed input URIs")
        ]
        # cache isn't used for alyssa_ben.txt due to presence of query string
        self.assertTrue("downloaded: 2" in logs[0])
        self.assertTrue("downloaded: 1" in logs[1])
        assert next(record for record in capture.records if "AWS credentials" in str(record.msg))

    @log_capture()
    def test_download_cache4(self, capture):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override(
            {
                "download_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "cache4"),
                    "ignore_query": True,
                },
                # test JSON logging:
                "logging": {"json": True},
            }
        )
        inp = {
            "files": [
                "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/tests/alyssa_ben.txt?xxx"
            ]
        }
        self._run(self.count_wdl, inp, cfg=cfg)
        logs = [
            str(record.msg)
            for record in capture.records
            if "processed input URIs" in str(record.msg)
        ]
        n_logs = len(logs)
        assert "'downloaded': 1" in logs[0]
        self._run(self.count_wdl, inp, cfg=cfg)
        # cache used with ignore_query
        logs = [
            str(record.msg)
            for record in capture.records
            if "processed input URIs" in str(record.msg)
        ][n_logs:]
        assert "'downloaded': 0" in logs[0], logs[0]
        assert "'cached': 1" in logs[0]

    @log_capture()
    def test_download_cache5(self, capture):
        # passing workflow-level URI inputs through to task, which should find them in the cache
        wdl5 = """
        version 1.0
        task t {
            input {
                File f1
                File f2
            }
            command {}
            output {
                Int size2 = floor(size(f1) + size(f2))
            }
        }
        task u {
            input {
                File f1
                File f2 = "https://raw.githubusercontent.com/chanzuckerberg/miniwdl/main/tests/alyssa_ben.txt"
            }
            command {}
            output {
                Int size2 = floor(size(f1) + size(f2))
            }
        }
        workflow w {
            input {
                Array[File] af1
            }
            scatter (f1 in af1) {
                call t { input: f1 = f1 }
            }
            call u
            output {
                Array[Int] sizes = t.size2
                Int size2 = u.size2
            }
        }
        """
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override(
            {
                "download_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "cache5"),
                    "disable_patterns": ["*://google.com/*"],
                },
                "logging": {"json": True},
            }
        )
        inp = {
            "af1": [
                "s3://1000genomes/CHANGELOG",
                "gs://gcp-public-data-landsat/LC08/01/044/034/LC08_L1GT_044034_20130330_20170310_01_T2/LC08_L1GT_044034_20130330_20170310_01_T2_MTL.txt",
            ],
            "t.f2": "https://google.com/robots.txt",
            "u.f1": "https://google.com/robots.txt",
        }
        self._run(wdl5, inp, cfg=cfg)
        for record in capture.records:
            msg = str(record.msg)
            if (
                "t:call-t" not in record.name
                and "t:call-u" not in record.name
                and "processed input URIs" in msg
            ):
                self.assertTrue("'downloaded': 4" in msg)
            if "t:call-t" in record.name and "processed input URIs" in msg:
                self.assertTrue("'downloaded': 0" in msg)
                self.assertTrue("'cached': 2" in msg)
            if "t:call-u" in record.name and "processed input URIs" in msg:
                self.assertTrue("'downloaded': 0" in msg)
                self.assertTrue("'cached': 2" in msg)

    @log_capture()
    def test_aws_directory(self, capture):
        wdl6 = R"""
        version development
        workflow count_dir {
            input {
                Directory dir
            }
            call directory_files {
                input:
                    dir = dir
            }
            output {
                Int file_count = length(directory_files.files)
            }
        }
        task directory_files {
            input {
                Directory dir
            }
            command {
                find "~{dir}" -type f > files.txt
                >&2 cat files.txt
            }
            output {
                Array[File] files = read_lines("files.txt")
            }
        }
        """

        # uncached
        inp = {"dir": "s3://1000genomes/phase3/integrated_sv_map/supporting/breakpoints/"}
        outp = self._run(wdl6, inp, task="directory_files")
        self.assertEqual(len(outp["files"]), 2)

        outp = self._run(wdl6, inp)
        self.assertEqual(outp["file_count"], 2)
        logs = [str(record.msg) for record in capture.records]

        # cached
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override(
            {
                "download_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "cache6"),
                },
                "logging": {"json": True},
            }
        )
        self._run(wdl6, inp, cfg=cfg)
        new_logs = [str(record.msg) for record in capture.records][len(logs) :]
        assert "'downloaded': 1" in next(
            msg for msg in new_logs if "processed input URIs" in msg
        ), str(logs)
        logs += new_logs
        self._run(wdl6, inp, cfg=cfg)
        new_logs = [str(record.msg) for record in capture.records][len(logs) :]
        assert next((msg for msg in new_logs if "found in download cache" in msg), False)
        logs += new_logs
        outp = self._run(wdl6, inp, task="directory_files", cfg=cfg)
        self.assertEqual(len(outp["files"]), 2)
        new_logs = [str(record.msg) for record in capture.records][len(logs) :]
        assert next((msg for msg in new_logs if "found in download cache" in msg), False)
        logs += new_logs

    @log_capture()
    def test_gsutil_directory(self, capture):
        wdl6 = R"""
        version development
        workflow count_dir {
            input {
                Directory dir
            }
            call directory_files {
                input:
                    dir = dir
            }
            output {
                Int file_count = length(directory_files.files)
            }
        }
        task directory_files {
            input {
                Directory dir
            }
            command {
                find "~{dir}" -type f > files.txt
                >&2 cat files.txt
            }
            output {
                Array[File] files = read_lines("files.txt")
            }
        }
        """

        # uncached
        # Use a small public gs:// directory that remains available.
        inp = {"dir": "gs://gcp-public-data--gnomad/papers/2019-flagship-lof/v1.1/misc_files"}
        outp = self._run(wdl6, inp, task="directory_files")
        self.assertEqual(len(outp["files"]), 3)

        outp = self._run(wdl6, inp)
        self.assertEqual(outp["file_count"], 3)
        logs = [str(record.msg) for record in capture.records]

        # cached
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override(
            {
                "download_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "cache6"),
                },
                "logging": {"json": True},
            }
        )
        self._run(wdl6, inp, cfg=cfg)
        new_logs = [str(record.msg) for record in capture.records][len(logs) :]
        assert "'downloaded': 1" in next(
            msg for msg in new_logs if "processed input URIs" in msg
        ), str(logs)
        logs += new_logs
        self._run(wdl6, inp, cfg=cfg)
        new_logs = [str(record.msg) for record in capture.records][len(logs) :]
        assert next((msg for msg in new_logs if "found in download cache" in msg), False)
        logs += new_logs
        outp = self._run(wdl6, inp, task="directory_files", cfg=cfg)
        self.assertEqual(len(outp["files"]), 3)
        new_logs = [str(record.msg) for record in capture.records][len(logs) :]
        assert next((msg for msg in new_logs if "found in download cache" in msg), False)
        logs += new_logs


class RuntimeOverride(RunnerTestCase):
    def test_runtime_override(self):
        wdl = """
        version development
        workflow w {
            input {
                String who
            }
            call t as tc {
                input:
                    who = who
            }
        }
        task t {
            input {
                String who
            }
            command {
                cp /etc/issue issue
                echo "Hello, ~{who}!"
            }
            output {
                String msg = read_string(stdout())
                String issue = read_string("issue")
            }
            runtime {
                docker: "ubuntu:20.04"
            }
        }
        """
        outp = self._run(wdl, {"who": "Alice", "tc.runtime.container": ["ubuntu:20.10"]})
        assert "20.10" in outp["tc.issue"]

        outp = self._run(wdl, {"who": "Alice", "tc.requirements.container": ["ubuntu:24.04"]})
        assert "24.04" in outp["tc.issue"]

    def test_task_named_requirements(self):
        # "requirements" became a keyword in WDL 1.2, so before that a task or one of its inputs
        # could be named "requirements" -- ensure that still works as expected
        wdl = """
        version 1.1
        workflow w {
            call requirements
        }
        task requirements {
            input {
                Int requirements = 21
            }
            command {}
            output {
                Int result = requirements
            }
            runtime {
                docker: "ubuntu:24.04"
            }
        }
        """
        outp = self._run(wdl, {"requirements.requirements": 42})
        assert outp["requirements.result"] == 42

        with self.assertRaises(WDL.Error.InputError):
            outp = self._run(wdl, {"requirements.requirements": "bogus"})


class TestHintsCLIInputs(unittest.TestCase):
    def test_cli_hints_parity(self):
        # command-line t.hints.k=v inputs (WDL.CLI.runner_input) are handled
        # exactly like JSON input hints overrides: accepted against the
        # task's _hints placeholder, applied identically by _eval_task_hints,
        # and rejected identically (at input-read time) when dotted
        doc = WDL.parse_document(
            """version 1.2
            task t {
                input {
                    Int n = 4
                }
                command <<< true >>>
                hints {
                    max_cpu: n * 2
                    aws: hints {
                        instance_type: "p5.48xlarge"
                    }
                }
            }
            workflow wf {
                call t
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        wf = doc.workflow
        assert wf is not None
        stdlib = StdLib.Base(task.effective_wdl_version)
        env: Env.Bindings[Value.Base] = Env.Bindings()
        env = env.bind("n", Value.Int(4))

        def json_call_inputs(key, value):
            inputs = WDL.values_from_json(
                {"wf." + key: value}, wf.available_inputs, namespace="wf"
            )
            return inputs.enter_namespace("t")

        def cli_call_inputs(arg):
            _, input_env, _ = WDL.CLI.runner_input(doc, [arg], None, None, None)
            return input_env.enter_namespace("t")

        # an ordinary top-level override: same binding, same evaluated result
        # (compared via JSON, as Struct-of-Object values have no equality)
        json_inputs = json_call_inputs("t.hints.max_cpu", 32)
        cli_inputs = cli_call_inputs("t.hints.max_cpu=32")
        self.assertEqual(cli_inputs["hints.max_cpu"], Value.Int(32))
        self.assertEqual(
            {
                k: v.json
                for k, v in _eval_task_hints(task, cli_inputs, env, stdlib).items()
            },
            {
                k: v.json
                for k, v in _eval_task_hints(task, json_inputs, env, stdlib).items()
            },
        )
        self.assertEqual(
            _eval_task_hints(task, cli_inputs, env, stdlib)["max_cpu"],
            Value.Int(32),
        )

        # a dotted (below-top-level) override is rejected identically on
        # both routes, while the inputs are being read: by values_from_json
        # for JSON, and by runner_input for the command line
        with self.assertRaises(WDL.Error.InputError) as ctx:
            json_call_inputs("t.hints.aws.instance_type", "p5.24xlarge")
        self.assertIn("chanzuckerberg/miniwdl#967", str(ctx.exception))
        with self.assertRaises(WDL.Error.InputError) as ctx:
            cli_call_inputs("t.hints.aws.instance_type=p5.24xlarge")
        self.assertIn("chanzuckerberg/miniwdl#967", str(ctx.exception))


class MiscRegressionTests(RunnerTestCase):
    def test_repeated_file_rewriting(self):
        wdl = """
        version 1.0
        task t {
            input {
                Array[File] files
            }
            command <<<
                xargs cat < ~{write_lines(files)}
                echo Bob > bob.txt
            >>>
            output {
                Array[String] out = read_lines(stdout())
                File bob = "bob.txt"
                Array[File] bob2 = [bob, bob]
            }
        }
        workflow w {
            input {
                File file
            }
            call t {
                input:
                files = [file, file]
            }
        }
        """
        with open(os.path.join(self._dir, "alice.txt"), "w") as alice:
            print("Alice", file=alice)
        outp = self._run(wdl, {"file": os.path.join(self._dir, "alice.txt")})
        self.assertEqual(outp["t.out"], ["Alice", "Alice"])

    def test_weird_filenames(self):
        chars = [c for c in (chr(i) for i in range(1, 256)) if c not in ("/")]
        filenames = []
        for c in chars:
            if c != ".":
                filenames.append(c)
            filenames.append(c + "".join(random.choices(chars, k=11)))
        assert filenames == list(sorted(filenames))
        if platform.system() == "Darwin":  # macOS is case-insensitive
            filenames = list(set(fn.lower() for fn in filenames))
        filenames.append("ThisIs{{AVeryLongFilename }}abc...}}xzy1234567890!@{{నేనుÆды.test.ext")

        inputs = {"files": []}
        for fn in filenames:
            fn = os.path.join(self._dir, fn)
            with open(fn, "w") as outfile:
                print(fn, file=outfile)
            inputs["files"].append(fn)

        wdl = """
        version development
        workflow w {
            input {
                Array[File] files
            }
            call t {
                input:
                files = files
            }
            output {
                Array[File] files_out = t.files_out
            }
            hints {
                allow_nested_inputs: true
            }
        }

        task t {
            input {
                Array[File] files
            }
            command <<<
                set -euxo pipefail
                mkdir files_out
                find _miniwdl_inputs -type f -print0 | xargs -0 -iXXX cp XXX files_out/
            >>>
            output {
                Array[File] files_out = glob("files_out/*")
            }
            requirements {
                container: ["ubuntu:20.04"]
            }
            hints {
                short_task: true
                inputs: input {
                    files: hints {
                        localization_optional: true
                    }
                }
            }
        }
        """

        outp = self._run(wdl, inputs)
        outp_filenames = list(sorted(os.path.basename(fn) for fn in outp["files_out"]))
        # glob will exclude dotfiles
        expctd_filenames = list(
            bn
            for bn in sorted(os.path.basename(fn) for fn in inputs["files"])
            if not bn.startswith(".")
        )
        self.assertEqual(outp_filenames, expctd_filenames)
        euid = os.geteuid()
        for fn in outp["files_out"]:
            assert os.stat(fn).st_uid == euid

    def test_placeholder_regex(self):
        wdl = """
        version 1.1
        task vulnerable {
            input {
                String s
            }
            command <<<
                echo 'Hello, ~{s}'
            >>>
            output {
                String out = read_string(stdout())
            }
        }
        """
        self.assertEqual(self._run(wdl, {"s": "Alice"})["out"], "Hello, Alice")
        malicious = "'; exit 42; echo '"
        self._run(wdl, {"s": malicious}, expected_exception=WDL.runtime.CommandFailed)
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"task_runtime": {"placeholder_regex": "[^']*"}})
        self._run(wdl, {"s": malicious}, cfg=cfg, expected_exception=WDL.Error.InputError)

        wdl_non_command_interpolation = """
        version 1.1
        task ordinary_interpolation {
            input {
                String s
                String t = "~{s}"
            }
            command <<<
                echo ok
            >>>
            output {
                String out = "~{t}"
            }
        }
        """
        self.assertEqual(
            self._run(wdl_non_command_interpolation, {"s": malicious}, cfg=cfg)["out"],
            malicious,
        )

        cfg.override({"task_runtime": {"placeholder_regex": "[0-9A-Za-z:/._-]*"}})
        self._run(wdl, {"s": malicious}, cfg=cfg, expected_exception=WDL.Error.InputError)

    def test_syntax_error(self):
        doc = r"""
        workflow wf {
            String s = "\uvwxyz"
        }
        """
        self._run(doc, {}, expected_exception=WDL.Error.SyntaxError)

    def test_spec_select_all_wdl(self):
        doc = r"""
        version 1.1
        workflow SelectAll {
            input {
                Int? maybe_five = 5
                Int? maybe_four_but_is_not = None
                Int? maybe_three = 3
            }
            output {
                Array[Int] fivethree = select_all([maybe_five, maybe_four_but_is_not, maybe_three])
                Boolean is_true = fivethree == [5, 3]
            }
        }
        """
        outp = self._run(doc, {})
        self.assertEqual(outp["fivethree"], [5, 3])
        self.assertEqual(outp["is_true"], True)

    def test_issue596(self):
        self._run(
            """
        task reference_prepare {
            input {
                # You need to define either this...
                File? reference_fa_file

                # Or both of these.
                File?   reference_zipped_directory
                String? reference_fa_filename_in_zipped_directory
            }

            # get the basename of the reference
            String? basename_reference = basename(reference_zipped_directory)

            command <<<
                set -eux -o pipefail

                if [[ ! "~{reference_zipped_directory}" = "" ]]
                then
                    cp ~{reference_zipped_directory} .
                    unzip ~{basename_reference}
                fi

                # do other things here
            >>>
        }""",
            {},
            expected_exception=WDL.Error.StaticTypeMismatch,
        )

    def test_issue614(self):
        wdl = r"""
        version 1.0
        task create_file_or_not {
            input {
                Boolean create_file
            }
            command <<<
                ~{true="touch" false="echo" create_file} file
            >>>
            output {
            File? out = "file"
            # This is common when there are a lot of (optional) files output by a
            # task. Just capture them in one variable as an array, so you can easily
            # delegate to workflow outputs.
            Array[File] all_output = select_all([out])
            }
        }
        workflow maybe_file {
            input {
                Boolean create_file = false
            }
            call create_file_or_not {
                input:
                create_file = create_file
            }
            output {
            Array[File] out = create_file_or_not.all_output
            }
        }
        """
        outp = self._run(wdl, {})
        self.assertEqual(outp["out"], [])
        outp = self._run(wdl, {"create_file": True})
        self.assertTrue(os.path.exists(outp["out"][0]))

    def test_issue696(self):
        wdl = r"""
        version 1.0
        task issue696 {
            command <<<
                touch file1
            >>>
            output {
                Array[File?] files = select_all(["file1","file2"])
            }
        }
        """
        outp = self._run(wdl, {})
        """
        This is a corner case of the treatment of File? outputs from tasks, where the correct
        answer isn't crystal clear. Specifically in task outputs, File? outputs referring to
        nonexistent container paths implicitly evaluate to None instead of raising. But when
        precisely should that conversion occur?
        
        Currently, the literal argument to select_all() above evaluates to an Array[String], and
        with no special File? treatment select_all() naturally passes through an equivalent
        length-2 array. THEN, we coerce it to Array[File?] and convert the second element to None.

        But are we supposed to have coerced the literal strings to File? -before- further
        evaluating the expression? If so, then we should only get a length-1 array.
        """
        self.assertEqual(len(outp["files"]), 2)

    @unittest.expectedFailure  # issue #623
    def test_output_symlink_to_input(self):
        wdl = r"""
        version 1.0
        task create_file {
            input {}
            command <<<
                echo hello > hello.txt
            >>>
            output {
                File file = "hello.txt"
            }
        }
        task use_file {
            input {
                File file_in
            }
            command <<<
                ln -s ~{file_in} hello_link.txt
                >&2 ls -lR
            >>>
            output {
                File file = "hello_link.txt"
            }
        }
        workflow maybe_file {
            input {}
            call create_file
            call use_file {
                input:
                file_in = create_file.file
            }
            output {
                Array[File] files = [create_file.file, use_file.file]
            }
        }
        """
        outp = self._run(wdl, {})

    def test_issue699(self):
        wdl = r"""
        version 1.1

        struct S1 {
            String f1
            Array[Int] f2
        }
        struct S2 {
            String f1
            Array[Int] f2
        }

        workflow wf {
            input {}
            Array[Array[Int]] a = [[1,2,3]]
            S1 s1 = S1 {
                f1: "hello",
                f2: [42]
            }
            S2 s2 = S2 {
                f1: "hello",
                f2: [42]
            }
            S2 s3 = S2 {
                f1: "hello",
                f2: []
            }
            output {
                Array[Array[Int]] a_transposed = transpose(a)
                Array[Array[Int]] a_expected = [[1],[2],[3]]
                Boolean equal = a_transposed == a_expected

                Array[Boolean] structs_equal = [
                    s1 == s1,
                    s1 == s2,
                    s2 == s1,
                    s1 == s3,
                    s3 == s2
                ]
            }
        }"""
        outp = self._run(wdl, {})
        self.assertEqual(outp["equal"], True)
        self.assertEqual(outp["structs_equal"], [True, True, True, False, False])

    def test_issue740(self):
        wdl = r"""
        version development
        task echo {
            command <<<
                echo '{}' > out.json
            >>>

            output {
                Map[String, String]? out = if true then read_json("out.json") else None
                Int? out2 = if true then None else None
                Array[Map[String,String]] out3 = [read_json("out.json")]
                Array[Int?] out4 = [None,None]
                Array[Map[String,String]?] out5 = [if true then read_json("out.json") else None]
            }
        }
        """
        outp = self._run(wdl, {})
        self.assertEqual(outp["out"], {})
        self.assertEqual(outp["out2"], None)
        self.assertEqual(outp["out3"], [{}])
        self.assertEqual(outp["out4"], [None, None])
        self.assertEqual(outp["out5"], [{}])

    @log_capture()
    def test_workflow_struct_extra_warning(self, capture):
        wdl = r"""
        version development
        struct Sample {
            String name
        }
        workflow w {
            Sample sample = read_json(write_json({"name": "Alice", "extra": "ignored"}))
            output {
                String name = sample.name
            }
        }
        """
        outp = self._run(wdl, {})
        self.assertEqual(outp["name"], "Alice")
        logs = [
            str(record.msg)
            for record in capture.records
            if "extraneous keys in struct initializer" in str(record.msg)
        ]
        self.assertEqual(len(logs), 1)
        self.assertIn("extra", logs[0])


class TestInlineDockerfile(RunnerTestCase):
    @log_capture()
    def test1(self, capture):
        wdl = """
        version development
        workflow w {
            call t
        }
        task t {
            input {
                Array[String]+ apt_pkgs
                Float timestamp
            }
            command <<<
                set -euxo pipefail
                apt list --installed | tr '/' $'\t' | sort > installed.txt
                sort "~{write_lines(apt_pkgs)}" > expected.txt
                join -j 1 -v 2 installed.txt expected.txt > missing.txt
                if [ -s missing.txt ]; then
                    >&2 cat missing.txt
                    exit 1
                fi
            >>>
            runtime {
                inlineDockerfile: <<<
                    FROM ubuntu:20.04
                    RUN apt-get -qq update && apt-get install -y ~{sep(' ', apt_pkgs)}
                    RUN touch ~{timestamp}
                >>>
                maxRetries: 1
            }
        }
        """
        t = time.time()  # to ensure the image is built anew on every test run
        self._run(wdl, {"t.apt_pkgs": ["samtools", "tabix"], "t.timestamp": t})
        self._run(wdl, {"t.apt_pkgs": ["samtools", "tabix"], "t.timestamp": t})
        logs = [
            str(record.msg)
            for record in capture.records
            if str(record.msg).startswith("docker build cached")
        ]
        self.assertEqual(len(logs), 1)
        self._run(
            wdl,
            {"t.apt_pkgs": ["bogusfake123"], "t.timestamp": t},
            expected_exception=docker.errors.BuildError,
        )


class TestAbbreviatedCallInput(RunnerTestCase):
    def test_docker(self):
        caller = R"""
        version 1.1
        workflow caller {
            input {
                String message
                String docker
            }
            call contrived as contrived1 {
                input:
                message = "~{message}1",
                docker
            }
            call contrived as contrived2 {
                input:
                message = "~{message}2",
                docker
            }
            output {
                Array[String] results = [contrived1.result, contrived2.result]
            }
        }
        task contrived {
            input {
                String message
                String docker
            }
            command <<<
                echo "~{message}"
                cat /etc/issue
            >>>
            output {
                String result = read_string(stdout())
            }
            runtime {
                docker: docker
            }
        }
        """
        outputs = self._run(caller, {"message": "hello", "docker": "ubuntu:bionic"})
        assert sum("18.04" in msg for msg in outputs["results"]) == 2
        outputs = self._run(caller, {"message": "hello", "docker": "ubuntu:focal"})
        assert sum("20.04" in msg for msg in outputs["results"]) == 2


class TestImplicitlyOptionalInputWithDefault(RunnerTestCase):
    def test_workflow(self):
        src = R"""
        version 1.1
        workflow contrived {
            input {
                String a = "Alice" + select_first([b, "Carol"])
                String? b = "Bob"
            }
            output {
                Array[String?] results = [a, b]
            }
        }
        """
        outp = self._run(src, {})
        self.assertEqual(outp["results"], ["AliceBob", "Bob"])
        outp = self._run(src, {"a": "Alyssa"})
        self.assertEqual(outp["results"], ["Alyssa", "Bob"])
        outp = self._run(src, {"b": "Bas"})
        self.assertEqual(outp["results"], ["AliceBas", "Bas"])
        outp = self._run(src, {"b": None})
        self.assertEqual(outp["results"], ["AliceCarol", None])
        outp = self._run(src, {"a": None, "b": None})
        self.assertEqual(outp["results"], ["AliceCarol", None])

    def test_task(self):
        caller = R"""
        version 1.1
        workflow caller {
            input {
                String? a
                String? b
            }
            call contrived {
                input:
                a = a, b = b
            }
            output {
                Array[String?] results = contrived.results
            }
        }
        task contrived {
            input {
                String a = "Alice" + select_first([b, "Carol"])
                String? b = "Bob"
            }
            command {}
            output {
                Array[String?] results = [a, b]
            }
        }
        """
        outp = self._run(caller, {})
        self.assertEqual(outp["results"], ["AliceCarol", None])
        outp = self._run(caller, {"a": None, "b": None})
        self.assertEqual(outp["results"], ["AliceCarol", None])
        outp = self._run(caller, {"b": "Bas"})
        self.assertEqual(outp["results"], ["AliceBas", "Bas"])
        outp = self._run(caller, {"a": "Alyssa"})
        self.assertEqual(outp["results"], ["Alyssa", None])


class TestPassthruEnv(RunnerTestCase):
    def test1(self):
        wdl = """
        version development
        task t {
            input {
                String k1
            }
            command <<<
                echo ~{k1}
                echo "$TEST_ENV_VAR"
                echo "$SET_ENV_VAR"
                echo "$NOT_PASSED_IN_VAR"
            >>>
            output {
                String out = read_string(stdout())
            }
            runtime {
                docker: "ubuntu:20.04"
            }
        }
        """
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"task_runtime": {"env": {"TEST_ENV_VAR": None, "SET_ENV_VAR": "set123"}}})
        with open(os.path.join(self._dir, "Alice"), mode="w") as outfile:
            print("Alice", file=outfile)
        out = self._run(wdl, {"k1": "stringvalue"}, cfg=cfg)
        self.assertEqual(
            out["out"],
            """stringvalue

set123""",
        )
        env = {
            "TEST_ENV_VAR": "passthru_test_success",
            "NOT_PASSED_IN_VAR": "this shouldn't be passed in",
        }
        with patch.dict("os.environ", env):
            out = self._run(wdl, {"k1": "stringvalue"}, cfg=cfg)
        self.assertEqual(
            out["out"],
            """stringvalue
passthru_test_success
set123""",
        )


class TestDockerNetwork(RunnerTestCase):
    @classmethod
    def setUpClass(self):
        super().setUpClass()
        self.subnet = "192.168.99.0/24"
        self.network_name = "miniwdl_test7_net"
        self.client = docker.from_env(version="auto")
        try:
            self.network = self.client.networks.get(self.network_name)
        except docker.errors.NotFound:
            ipam_pool = docker.types.IPAMPool(
                subnet=self.subnet,
            )
            ipam_config = docker.types.IPAMConfig(pool_configs=[ipam_pool])
            # We need a swarm-compatible docker network.
            self.network = self.client.networks.create(
                self.network_name, "overlay", ipam=ipam_config
            )

    @classmethod
    def tearDownClass(self):
        super().tearDownClass()
        self.network.remove()
        self.client.close()

    def test_network_default(self):
        wdl = """
        version development
        task t {
            command <<<
                hostname -I
            >>>
            output {
                String out = read_string(stdout())
            }
            runtime {
                docker: "ubuntu:20.04"
            }
        }
        """
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override(
            {
                "task_runtime": {"defaults": {"docker_network": self.network_name}},
                "docker_swarm": {"allow_networks": [self.network_name]},
            }
        )
        out = self._run(wdl, {}, cfg=cfg)
        self.assertEqual(out["out"][:11], "192.168.99.")

    @log_capture()
    def test_network_explicit(self, capture):
        wdl = f"""
        version development
        task t {{
            command <<<
                hostname -I
            >>>
            output {{
                String out = read_string(stdout())
            }}
            runtime {{
                docker_network: "{self.network_name}"
                docker: "ubuntu:20.04"
            }}
        }}
        """
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"docker_swarm": {"allow_networks": [self.network_name]}})
        out = self._run(wdl, {}, cfg=cfg)
        self.assertEqual(out["out"][:11], "192.168.99.")

        # make sure allowlist is effective
        out = self._run(wdl, {})
        self.assertNotEqual(out["out"][:11], "192.168.99.")
        logs = "\n".join(str(record.msg) for record in capture.records)
        assert "runtime.docker_network ignored" in logs

    def test_network_host(self):
        wdl = """
        version development
        task t {
            command <<<
                hostname -I
            >>>
            output {
                String out = read_string(stdout())
            }
            runtime {
                docker: "ubuntu:20.04"
                docker_network: "host"
            }
        }
        """
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"docker_swarm": {"allow_networks": ["host"]}})
        self._run(wdl, {}, cfg=cfg)


class TestRelativeOutputPaths(RunnerTestCase):
    """
    More tests for this feature are in runner.t. This one is for basic coverage.
    """

    wdl = """
    version development
    workflow w {
        input {
            Array[String] names
        }
        scatter (name in names) {
            call t {
                input: name
            }
        }
        output {
            Array[File] messages = t.message
        }
    }
    task t {
        input {
            String name
        }
        command <<<
            mkdir out
            echo "Hello, ~{name}]" > 'out/~{name}.txt'
        >>>
        output {
            File message = "out/~{name}.txt"
        }
    }
    """

    def test_ok(self):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"use_relative_output_paths": True}})
        outp = self._run(self.wdl, {"names": ["Alyssa", "Ben"]}, cfg=cfg)
        self.assertTrue(outp["messages"][0].endswith("/out/out/Alyssa.txt"))
        self.assertTrue(outp["messages"][1].endswith("/out/out/Ben.txt"))

    def test_collision(self):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"use_relative_output_paths": True}})
        with self.assertRaises(WDL.runtime.error.RunFailed):
            self._run(self.wdl, {"names": ["Ben", "Ben"]}, cfg=cfg)


class TestEnvDecl(RunnerTestCase):
    def test_basic(self):
        outp = self._run(
            """
            version 1.2
            workflow w {
                scatter (who in ["Alyssa", "Ben"]) {
                    call t { input: who }
                }
                output {
                    Array[String] messages = t.message
                }
            }
            task t {
                input {
                    env String who
                    String non_env = "XXX"
                }
                env String greeting = "Hello"
                String non_env2 = "YYY"
                command <<<
                    echo "${greeting}, $who!${non_env:-}${non_env2:-}" | tee /dev/stderr
                >>>
                output {
                    String message = read_string(stdout())
                }
            }
        """,
            {},
        )
        assert outp["messages"] == ["Hello, Alyssa!", "Hello, Ben!"]

    def test_more(self):
        with open(os.path.join(self._dir, "alyssa.txt"), mode="w") as outfile:
            print("Alyssa", file=outfile)
        outp = self._run(
            """
            version 1.2
            struct Person {
                File name
                Int age
            }
            task t {
                input {
                    env Person p
                }
                env File name = p.name
                command <<<
                    echo "Hello, $(cat "$name")!" | tee /dev/stderr
                    echo "$p" | tr -d ' ' | grep '"age":42' >&2
                >>>
                output {
                    String message = read_string(stdout())
                }
            }
        """,
            {"p": {"name": os.path.join(self._dir, "alyssa.txt"), "age": 42}},
        )
        assert outp["message"] == "Hello, Alyssa!"


class TestNestedInterpolations(RunnerTestCase):
    wdl = """
        workflow w {
            String a = "Alice"
            Array[String] bc = ["Bob", "Carol"]
            String sp = " "

            call t

            output {
                String message = "Hello ${a + "${sp}"}!"
                String task_out = t.out
            }
        } 
        task t {
            input {}
            String a = "Alice"
            Array[String] bc = ["Bob", "Carol"]
            String sp = " "

            command <<<
                echo 'Hello ~{a + "~{sp}~{sep=' ' bc}"}!'
            >>>

            output {
                String out = read_string(stdout())
            }
        }
    """

    def test_all(self):
        for version in ("1.1", "development"):
            outp = self._run(f"version {version}\n" + self.wdl, {})
            assert outp["message"] == "Hello Alice !"
            assert outp["task_out"].strip() == "Hello Alice Bob Carol!"


class TestTaskRuntimeInfo(RunnerTestCase):
    def test_max_retries_alias_normalization(self):
        wdl = r"""
        version 1.2

        task t {
            command <<<
            exit 1
            >>>
            output {
            }
            requirements {
                max_retries: 3
            }
        }
        """
        doc = WDL.parse_document(wdl)
        doc.typecheck()
        task = doc.tasks[0]
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        stdlib = WDL.StdLib.Base(task.effective_wdl_version)

        class FakeContainer:
            seen_runtime_values = {}
            runtime_values = {}

            def process_runtime(self, logger, runtime_values):
                self.seen_runtime_values = runtime_values
                self.runtime_values = {"maxRetries": runtime_values["maxRetries"].value}

        container = FakeContainer()
        runtime_task._eval_task_runtime(
            cfg,
            logging.getLogger(self.id()),
            "unit",
            task,
            WDL.Env.Bindings(),
            container,
            WDL.Env.Bindings(),
            stdlib,
        )
        self.assertIn("maxRetries", container.seen_runtime_values)
        self.assertNotIn("max_retries", container.seen_runtime_values)
        self.assertEqual(container.seen_runtime_values["maxRetries"].value, 3)

    def test_task_scoped_info(self):
        wdl = r"""
        version 1.2

        task t {
            input {
                File infile
            }
            meta {
                description: "Task description"
            }
            parameter_meta {
                infile: { description: "Input file" }
            }
            command <<<
            echo "name=~{task.name}"
            echo "desc=~{task.meta.description}"
            >>>
            output {
                String name = task.name
                String desc = task.meta.description
                String pdesc = task.parameter_meta.infile.description
                String? container = task.container
                Float cpu = task.cpu
                Int mem = task.memory
                Int attempt = task.attempt
                Int rc = task.return_code
            }
            requirements {
                container: "ubuntu:20.04"
                cpu: 2
                memory: "1 GiB"
                preemptible: 1
            }
        }
        """
        infile = os.path.join(self._dir, "infile.txt")
        with open(infile, "w") as outfile:
            outfile.write("hello\n")
        # task.cpu should report the effective runtime value after container postprocessing.
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"task_runtime": {"cpu_max": 1, "_mock_interruptions": 1}})
        outp = self._run(wdl, {"infile": infile}, cfg=cfg)
        assert outp["name"] == "t"
        assert outp["desc"] == "Task description"
        assert outp["pdesc"] == "Input file"
        assert outp["container"] == "ubuntu:20.04"
        assert outp["cpu"] == 1 or outp["cpu"] == 1.0
        assert outp["mem"] == 1073741824
        assert outp["attempt"] == 1
        assert outp["rc"] == 0

    def test_task_attempt_in_retry_command(self):
        wdl = r"""
        version 1.2

        task t {
            command <<<
            echo "~{task.attempt}" > attempt.txt
            if [ "~{task.attempt}" = "0" ]; then
                exit 1
            fi
            >>>
            output {
                Int command_attempt = read_int("attempt.txt")
                Int output_attempt = task.attempt
            }
            requirements {
                max_retries: 1
            }
        }
        """
        outp = self._run(wdl, {})
        assert outp["command_attempt"] == 1
        assert outp["output_attempt"] == 1


class TestAwsCredentials(unittest.TestCase):
    """
    Unit tests for prepare_aws_credentials()'s reading of the host AWS configuration: which
    credentials, region, and S3 endpoint settings it propagates into the downloader task (an
    S3-compatible endpoint on a non-AWS host shouldn't disturb the endpoint resolution awscli
    does for itself when talking to AWS S3 proper).
    """

    EXAMPLE_CREDENTIALS = """
    [default]
    aws_access_key_id = AKIAIOSFODNN7EXAMPLE
    aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
    """

    def setUp(self):
        self._dir = tempfile.mkdtemp(prefix=f"miniwdl_test_{self.id()}_")
        self._logger = logging.getLogger(self.id())

    def tearDown(self):
        shutil.rmtree(self._dir)

    def _prepare(self, config_file="", credentials_file=""):
        # write out the AWS config & credentials files the host is to appear to have, then return
        # the contents of the credentials script prepare_aws_credentials() generates for the
        # downloader task (or None if it declines to generate one)
        env = {k: v for (k, v) in os.environ.items() if not k.startswith("AWS_")}
        for name, contents in (("config", config_file), ("credentials", credentials_file)):
            fn = os.path.join(self._dir, name)
            with open(fn, "w") as outfile:
                print(textwrap.dedent(contents), file=outfile)
            env[f"AWS_{'CONFIG' if name == 'config' else 'SHARED_CREDENTIALS'}_FILE"] = fn
        env["AWS_EC2_METADATA_DISABLED"] = "true"  # keep the test off the network
        cfg = WDL.runtime.config.Loader(self._logger, [])
        cfg.override({"download_awscli": {"host_credentials": True}})
        with patch.dict(os.environ, env, clear=True), ExitStack() as cleanup:
            filename = runtime_download.prepare_aws_credentials(cfg, self._logger, cleanup)
            if not filename:
                return None
            with open(filename) as infile:
                return infile.read()

    def test_aws_endpoint(self):
        # the endpoint resolves to AWS S3, so it shouldn't be propagated to the downloader task
        script = self._prepare(
            config_file="""
            [default]
            region = us-east-2
            """,
            credentials_file=self.EXAMPLE_CREDENTIALS,
        )
        assert "export AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE" in script
        assert "AWS_ENDPOINT_URL" not in script

    def test_nonaws_endpoint(self):
        script = self._prepare(
            config_file="""
            [default]
            region = us-east-2
            endpoint_url = https://s3.example.org:9000
            """,
            credentials_file=self.EXAMPLE_CREDENTIALS,
        )
        assert "export AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE" in script
        assert "export AWS_ENDPOINT_URL_S3=https://s3.example.org:9000" in script
        # scoped to S3 rather than overriding the endpoint for every AWS service
        assert "export AWS_ENDPOINT_URL=" not in script

    def test_no_credentials(self):
        # boto3 finds no credentials at all: don't write any into the script (nor fail)
        script = self._prepare()
        assert script is None or "AWS_ACCESS_KEY_ID" not in script

    def test_nonaws_endpoint_without_credentials(self):
        # the endpoint isn't a credential: it's needed for the downloader's --no-sign-request retry
        # to reach public objects on the S3-compatible host
        script = self._prepare(
            config_file="""
            [default]
            region = us-east-2
            endpoint_url = https://s3.example.org:9000
            """
        )
        assert "export AWS_ENDPOINT_URL_S3=https://s3.example.org:9000" in script
        assert "AWS_ACCESS_KEY_ID" not in script

    def test_aws_region(self):
        # a region configured on the host session should be propagated for awscli in the
        # downloader task, which otherwise has no region configured at all
        script = self._prepare(
            config_file="""
            [default]
            region = us-west-1
            """,
            credentials_file=self.EXAMPLE_CREDENTIALS,
        )
        assert "export AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE" in script
        assert "export AWS_DEFAULT_REGION=us-west-1" in script

    def test_aws_region_without_credentials(self):
        # like the endpoint, the region isn't a credential: the downloader may still need it
        # (e.g. awscli requires a configured region even for --no-sign-request downloads)
        script = self._prepare(
            config_file="""
            [default]
            region = eu-central-1
            """
        )
        assert "export AWS_DEFAULT_REGION=eu-central-1" in script
        assert "AWS_ACCESS_KEY_ID" not in script

    def test_no_aws_region(self):
        # no region configured on the host session: nothing should be added for it
        script = self._prepare(credentials_file=self.EXAMPLE_CREDENTIALS)
        assert "export AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE" in script
        assert "AWS_DEFAULT_REGION" not in script
        assert "AWS_REGION" not in script

    def test_broken_aws_config(self):
        # a broken host AWS configuration shouldn't fail the run outright, since public S3 URIs can
        # still be downloaded with --no-sign-request; but it should be logged, not silently ignored
        with self.assertLogs(self._logger, level="WARNING") as logs:
            script = self._prepare(config_file="this is not valid ini {{{")
        assert any("unable to load host AWS credentials" in line for line in logs.output)
        assert script is None or "AWS_ACCESS_KEY_ID" not in script
