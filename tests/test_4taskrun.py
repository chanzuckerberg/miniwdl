import unittest
from unittest import mock
import copy
import logging
import tempfile
import os
import shutil
import docker
import signal
import time
import threading
import json
import platform
import multiprocessing
from .context import WDL
from WDL import Env, StdLib, Tree, Type, Value
from WDL.runtime.backend.cli_subprocess import SubprocessBase
from WDL.runtime.task import _eval_task_hints, _validate_hint_override_names
from WDL.runtime.task_container import TaskContainer
from testfixtures import log_capture

class TestTaskRunner(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        logging.basicConfig(level=logging.DEBUG, format='%(name)s %(levelname)s %(message)s')
        cls.logger = logging.getLogger(cls.__name__)

    def setUp(self):
        self._dir = tempfile.mkdtemp(prefix="miniwdl_test_taskrun_")

    def _test_task(self, wdl:str, inputs = None, expected_exception: Exception = None, cfg = None, **kwargs):
        cfg = cfg or WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        try:
            doc = WDL.parse_document(wdl)
            assert len(doc.tasks) == 1
            doc.typecheck()
            assert len(doc.tasks[0].required_inputs.subtract(doc.tasks[0].available_inputs)) == 0
            if isinstance(inputs, dict):
                inputs = WDL.values_from_json(inputs, doc.tasks[0].available_inputs, doc.tasks[0].required_inputs)
            rundir, outputs = WDL.runtime.run_local_task(cfg, doc.tasks[0], (inputs or WDL.Env.Bindings()), run_dir=self._dir, logger_prefix=[self.id()], **kwargs)
            self._rundir = rundir
        except WDL.runtime.RunFailed as exn:
            if expected_exception:
                self.assertIsInstance(exn.__context__, expected_exception)
                return exn.__context__
            raise exn.__context__
        except Exception as exn:
            if expected_exception:
                self.assertIsInstance(exn, expected_exception)
                return exn.__context__
            raise
        if expected_exception:
            self.assertTrue(False, str(expected_exception) + " not raised")
        return WDL.values_to_json(outputs)

    def test_docker(self):
        outputs = self._test_task(R"""
        version 1.0
        task hello {
            command <<<
                cat /etc/issue
            >>>
            output {
                String issue = read_string(stdout())
            }
        }
        """)
        self.assertTrue("22.04" in outputs["issue"])

        outputs = self._test_task(R"""
        version 1.0
        # issue #327
        task longname9012345678901234567890123456789012345678901234567890123456789012345678901234567890 {
            command <<<
                cat /etc/issue
            >>>
            runtime {
                docker: "ubuntu:19.10"
            }
            output {
                String issue = read_string(stdout())
            }
        }
        """)
        self.assertTrue("19.10" in outputs["issue"])

        outputs = self._test_task(R"""
        version 1.0
        task hello {
            String version
            command <<<
                cat /etc/issue
            >>>
            runtime {
                docker: "ubuntu:" + version
            }
            output {
                String issue = read_string(stdout())
            }
        }
        """, {"version": "19.10"})
        self.assertTrue("19.10" in outputs["issue"])

        self._test_task(R"""
        version 1.0
        task hello {
            command <<<
                cat /etc/issue
            >>>
            runtime {
                docker: "nonexistent:202407"
            }
        }
        """, expected_exception=WDL.Error.RuntimeError)

        # issue #232
        outputs = self._test_task(R"""
        version 1.0
        task hello {
            command <<<
                cat /etc/issue
            >>>
            output {
                String issue = read_string(stdout())
            }
            runtime {
                docker: "frolvlad/alpine-bash"
            }
        }
        """)
        self.assertTrue("Alpine Linux" in outputs["issue"])

    @log_capture()
    def test_logging_std_err(self, capture):
        self._test_task(R"""
        version 1.0
        task std_err_log_check {
            input {}
            command <<<
                >&2 echo "Start logging"
                >&2 echo "0="$(date +"%s")
                sleep 1
                >&2 echo "1="$(date +"%s")
                sleep 1
                >&2 echo "2="$(date +"%s")
                sleep 1
                >&2 echo "3="$(date +"%s")
                sleep 1
                >&2 echo "4="$(date +"%s")
                sleep 1
                >&2 echo "End logging"
            >>>
            
        }
        """)

        std_error_msgs = [record for record in capture.records if str(record.name).endswith("stderr")]

        self.assertEqual(std_error_msgs.pop(0).msg, "Start logging")
        self.assertEqual(std_error_msgs.pop().msg, "End logging")
        for record in std_error_msgs:
            line_written = int(record.msg.split('=')[1])
            self.assertGreater(record.created, line_written)
            # check line logged within 4 seconds of being written
            self.assertGreater(line_written+4, record.created)

    @log_capture()
    def test_logging_std_err_captures_full_line(self, capture):
        self._test_task(R"""
                version 1.0
                task std_err_log_check {
                    input {}
                    command <<<
                        >&2 printf "Part one"
                        sleep 2
                        >&2 echo "Part two"
                        >&2 echo "1="$(date +"%s")
                        sleep 1
                        >&2 echo "2="$(date +"%s")
                        sleep 1
                        >&2 echo "3="$(date +"%s")
                        sleep 1
                        >&2 echo "4="$(date +"%s")
                        sleep 1
                        >&2 echo "End logging"
                    >>>

                }
                """)
        std_error_msgs = [record for record in capture.records if str(record.name).endswith("stderr")]

        self.assertEqual(len(std_error_msgs), 6)
        self.assertEqual(std_error_msgs[0].msg, "Part onePart two")

    def test_hello_blank(self):
        self._test_task(R"""
        version 1.0
        task hello_blank {
            input {
                String who
            }
            command <<<
                echo "Hello, ~{who}!"
            >>>
        }
        """, {"who": "Alyssa"})

    def test_input_executable_bit(self):
        # Regression test: the executable (chmod +x) bit on host input files should be preserved
        # inside the task container -- for both top-level File inputs and files nested within a
        # Directory input -- and this should hold whether inputs are bind-mounted (default) or
        # copied (copy_input_files). Non-executable inputs must NOT gain an executable bit
        # (negative controls), ensuring we're preserving the host mode rather than blanket-chmodding.

        # top-level File inputs
        exec_file = os.path.join(self._dir, "exec_file.sh")
        with open(exec_file, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n executed\n")
        os.chmod(exec_file, 0o755)
        plain_file = os.path.join(self._dir, "plain_file.sh")
        with open(plain_file, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n nope\n")
        os.chmod(plain_file, 0o644)

        # files nested within a Directory input
        indir = os.path.join(self._dir, "indir")
        os.makedirs(indir)
        exec_in_dir = os.path.join(indir, "exec_in_dir.sh")
        with open(exec_in_dir, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n executed_in_dir\n")
        os.chmod(exec_in_dir, 0o755)
        plain_in_dir = os.path.join(indir, "plain_in_dir.sh")
        with open(plain_in_dir, "w") as outfile:
            outfile.write("#!/bin/sh\necho -n nope\n")
        os.chmod(plain_in_dir, 0o644)

        # We assert on the exact mode bits (via `stat`) and on real execution outcomes rather than
        # the shell `-x` test: the container runs as root by default, and for root `[ -x FILE ]`
        # reports true even for a non-executable regular file, so it's useless as a negative
        # control. Direct execution, on the other hand, is enforced by execve() regardless of uid --
        # an executable input runs, a non-executable one gets "Permission denied".
        wdl = R"""
        version 1.2
        task check_exec_bits {
            input {
                File exec_file
                File plain_file
                Directory indir
            }
            command <<<
                set -uo pipefail
                {
                    printf 'exec_file_mode\t%s\n' "$(stat -c %a "~{exec_file}")"
                    printf 'plain_file_mode\t%s\n' "$(stat -c %a "~{plain_file}")"
                    printf 'exec_in_dir_mode\t%s\n' "$(stat -c %a "~{indir}/exec_in_dir.sh")"
                    printf 'plain_in_dir_mode\t%s\n' "$(stat -c %a "~{indir}/plain_in_dir.sh")"
                    # positive controls: executable inputs actually run (relies on preserved +x)
                    printf 'exec_file_run\t%s\n' "$("~{exec_file}")"
                    printf 'exec_in_dir_run\t%s\n' "$("~{indir}/exec_in_dir.sh")"
                    # negative controls: non-executable inputs must NOT be runnable
                    if "~{plain_file}" >/dev/null 2>&1; then r=RAN; else r=DENIED; fi
                    printf 'plain_file_run\t%s\n' "$r"
                    if "~{indir}/plain_in_dir.sh" >/dev/null 2>&1; then r=RAN; else r=DENIED; fi
                    printf 'plain_in_dir_run\t%s\n' "$r"
                } > result.txt
            >>>
            output {
                Map[String,String] result = read_map("result.txt")
            }
        }
        """
        inputs = {"exec_file": exec_file, "plain_file": plain_file, "indir": indir}

        def check(result):
            # executable inputs keep their execute bits and actually execute. We check the execute
            # triad by mask rather than the exact mode, because copy_input_files additionally OR's
            # in group rw (0o755 -> 0o775) without touching the execute bits.
            self.assertEqual(int(result["exec_file_mode"], 8) & 0o111, 0o111)
            self.assertEqual(int(result["exec_in_dir_mode"], 8) & 0o111, 0o111)
            self.assertEqual(result["exec_file_run"], "executed")
            self.assertEqual(result["exec_in_dir_run"], "executed_in_dir")
            # non-executable inputs do NOT gain +x and are not runnable (negative controls);
            # copy_input_files may add group rw, so only assert the executable digit stays 0
            self.assertEqual(int(result["plain_file_mode"], 8) & 0o111, 0)
            self.assertEqual(int(result["plain_in_dir_mode"], 8) & 0o111, 0)
            self.assertEqual(result["plain_file_run"], "DENIED")
            self.assertEqual(result["plain_in_dir_run"], "DENIED")

        # default (bind-mount) mode
        check(self._test_task(wdl, inputs)["result"])

        # copy_input_files mode
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"copy_input_files": True}})
        check(self._test_task(wdl, inputs, cfg=cfg)["result"])

    def test_hello_file(self):
        with open(os.path.join(self._dir, "alyssa.txt"), "w") as outfile:
            outfile.write("Alyssa")
        hello = R"""
        version 1.0
        task hello_file {
            input {
                File who
            }
            command <<<
                set -e
                [ -s "~{who}" ]
                echo -n "Hello, $(cat ~{who})!" > message.txt
            >>>
            output {
                File message = "message.txt"
            }
        }
        """
        outputs = self._test_task(hello, {"who": os.path.join(self._dir, "alyssa.txt")})
        with open(outputs["message"]) as infile:
            self.assertEqual(infile.read(), "Hello, Alyssa!")

        self._test_task(hello, {"who": "/a/nonexistent/file"}, expected_exception=WDL.Error.InputError)

        # output an input file
        outputs = self._test_task(R"""
            version 1.0
            task hello_file {
                input {
                    File who
                }
                command <<<
                    echo -n "Hello, $(cat ~{who})!"
                >>>
                output {
                    File who2 = who
                }
            }
            """,
            {"who": os.path.join(self._dir, "alyssa.txt")})
        self.assertEqual(os.path.realpath(outputs["who2"]), os.path.realpath(os.path.join(self._dir, "alyssa.txt")))

        # stdout()
        outputs = self._test_task(R"""
            version 1.0
            task hello_file {
                input {
                    File who
                }
                command <<<
                    set -e
                    [ -s "~{who}" ]
                    echo -n "Hello, $(cat ~{who})!"
                >>>
                output {
                    File message = stdout()
                }
            }
            """,
            {"who": os.path.join(self._dir, "alyssa.txt")})
        self.assertEqual(os.path.basename(outputs["message"]), "stdout.txt")
        with open(outputs["message"]) as infile:
            self.assertEqual(infile.read(), "Hello, Alyssa!")

    def test_command_dedenting(self):
        task_wdl = R"""
        version 1.0
        task test_dedent {
            command <<<
                echo "Line 1"
                    # indented comment
                echo "Line 2"
            >>>
            output {}
        }
        """
        self._test_task(task_wdl)
        with open(os.path.join(self._rundir, "command"), "r") as infile:
            content = infile.read().lstrip("\n").rstrip()
        self.assertEqual(content, 'echo "Line 1"\n' + '    # indented comment\n' + 'echo "Line 2"')

        # newlines in interpolated content shouldn't affect dedenting of other lines
        # (regression test issue #674)
        task_wdl = R"""
        version 1.0
        task test_dedent {
            String x = "Interpolated\nContent"
            command <<<
                echo "Line 1"
                    # indented comment
                echo "~{x}"
            >>>
            output {}
        }
        """
        self._test_task(task_wdl)
        with open(os.path.join(self._rundir, "command"), "r") as infile:
            content = infile.read().lstrip("\n").rstrip()
        self.assertEqual(content, 'echo "Line 1"\n' + '    # indented comment\n' + 'echo "Interpolated\nContent"')

        # ..unless the old_command_dedent option is set (non-WDL-compliant; for backwards
        # compatibility with pre-#674 behavior)
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"task_runtime": {"old_command_dedent": True}})
        self._test_task(task_wdl, cfg=cfg)
        with open(os.path.join(self._rundir, "command"), "r") as infile:
            content = infile.read().lstrip("\n").rstrip()
        self.assertEqual(content,
                         '                echo "Line 1"\n' +
                         '                    # indented comment\n' +
                         '                echo "Interpolated\nContent"')
        
        # actual example from issue #674
        task_wdl = R"""
        version 1.0
        task the_task {
            input {
            }

            Array[String] lines = ["a", "b", "c"]

            command <<<
                set -ex
                cat >result.txt <<EOF2
                ~{sep="\n" lines}
                EOF2
                echo "Task ran"
            >>>

            output {
                File result = "result.txt"
            }
        }
        """
        outputs = self._test_task(task_wdl)
        with open(outputs["result"], "r") as infile:
            content = infile.read()
        self.assertEqual(content, "a\nb\nc\n")

    def test_command_escaping(self):
        # miniwdl evaluates escape sequences in WDL string constants, but in commands it should
        # leave them for the shell to deal with
        output = self._test_task(R"""
        version 1.0
        task hello {
            command {
                echo '1\n2\n3' | wc -l > count1
                echo '${"1\n2\n3"}' | wc -l > count2
            }
            output {
                Int count1 = read_int("count1")
                Int count2 = read_int("count2")
            }
        }
        """)
        self.assertEqual(output["count1"], 1)
        self.assertEqual(output["count2"], 3)

        output = self._test_task(R"""
        version 1.0
        task hello {
            command <<<
                echo '1\n2\n3' | wc -l > count1
                echo '~{"1\n2\n3"}' | wc -l > count2
            >>>
            output {
                Int count1 = read_int("count1")
                Int count2 = read_int("count2")
            }
        }
        """)
        self.assertEqual(output["count1"], 1)
        self.assertEqual(output["count2"], 3)


    def test_weird_output_files(self):
        # nonexistent output file
        with self.assertRaisesRegex(WDL.runtime.OutputError, "path not found in task output issue"):
            self._test_task(R"""
            version 1.0
            task hello {
                command {}
                output {
                    File issue = "bogus.txt"
                }
            }
            """)

        # attempt to output file which exists but we're not allowed to output
        with self.assertRaisesRegex(WDL.runtime.OutputError, "task outputs attempted to use a path outside its working directory"):
            self._test_task(R"""
            version 1.0
            task hello {
                command {}
                output {
                    File issue = "/etc/issue"
                }
            }
            """)

        self._test_task(R"""
        version 1.0
        task hello {
            String trick = "/etc"
            command {}
            output {
                File issue = trick + "/issue"
            }
        }
        """, expected_exception=WDL.runtime.OutputError)

        self._test_task(R"""
        version 1.0
        task hello {
            command {
                touch ../nono
            }
            output {
                File issue = "../nono"
            }
        }
        """, expected_exception=WDL.runtime.OutputError)

        # circuitously output a file using an absolute path
        outputs = self._test_task(R"""
        version 1.0
        task hello {
            command {
                echo -n $(pwd) > my_pwd
            }
            output {
                File issue = read_string("my_pwd") + "/my_pwd"
            }
        }
        """)
        with open(outputs["issue"]) as infile:
            pass

        # attempt to output symlink to host /etc/passwd
        outputs = self._test_task(R"""
        version 1.0
        task hacker {
            command {
                ln -s /etc/passwd host_passwords.txt
            }
            output {
                File your_passwords = "host_passwords.txt"
            }
        }
        """, expected_exception=WDL.runtime.OutputError)

        outputs = self._test_task(R"""
        version 1.0
        task hacker {
            command {
                ln -s /etc/passwd host_passwords.txt
            }
            output {
                String host_passwords = read_string("host_passwords.txt")
            }
        }
        """, expected_exception=WDL.Error.EvalError)

        outputs = self._test_task(R"""
        version 1.0
        task hacker {
            command {
                ln -s /etc your_etc
            }
            output {
                File your_passwords = "your_etc/passwd"
            }
        }
        """, expected_exception=WDL.runtime.OutputError)

        outputs = self._test_task(R"""
        version 1.0
        task hello {
            input {
                Array[String] who
            }
            File who_file = write_lines(who)
            Array[String] who0 = read_lines(who_file)
            command {
                echo ~{who_file}
            }
            output {
                Array[String] who1 = who0
                Array[String] who2 = read_lines(read_string(stdout()))
            }
        }
        """, {"who": ["Alyssa", "Ben"]})
        self.assertEqual(outputs["who1"], ["Alyssa", "Ben"])
        self.assertEqual(outputs["who2"], ["Alyssa", "Ben"])

    def test_command_failure(self):
        self._test_task(R"""
        version 1.0
        task hello {
            command {
                exit 1
            }
        }
        """, expected_exception=WDL.runtime.CommandFailed)

    def test_write_lines(self):
        outputs = self._test_task(R"""
            version 1.0
            task hello_friends {
                input {
                    Array[String] friends
                }
                command <<<
                    awk '{printf(" Hello, %s!",$0)}' ~{write_lines(friends)}
                >>>
                output {
                    String messages = read_string(stdout())
                }
            }
            """,
            {"friends": ["Alyssa", "Ben"]})
        self.assertEqual(outputs["messages"], " Hello, Alyssa! Hello, Ben!")

        outputs = self._test_task(R"""
            version 1.0
            task hello_friends2 {
                input {
                    Array[String] friends
                }
                File friends_txt = write_lines(friends)
                command <<<
                    awk '{printf(" Hello, %s!",$0)}' ~{friends_txt}
                >>>
                output {
                    String messages = read_string(stdout())
                }
            }
            """,
            {"friends": ["Alyssa", "Ben"]})
        self.assertEqual(outputs["messages"], " Hello, Alyssa! Hello, Ben!")

    def test_compound_files(self):
        # tests filename mappings when Files are embedded in compound types
        with open(os.path.join(self._dir, "alyssa.txt"), "w") as outfile:
            outfile.write("Alyssa\n")
        with open(os.path.join(self._dir, "ben.txt"), "w") as outfile:
            outfile.write("Ben\n")
        outputs = self._test_task(R"""
        version 1.0
        task hello {
            Array[File] files
            command {
                while read fn; do
                    cat "$fn"
                done < ~{write_lines(files)}
                echo -n Alyssa, > alyssa.csv
                echo -n Ben, > ben.csv
            }
            output {
                File stdout = stdout()
                Array[File] friends = ["alyssa.csv", "ben.csv"]
                File alyssa_csv = "alyssa.csv"
            }
        }
        """, {"files": [ os.path.join(self._dir, "alyssa.txt"),
                         os.path.join(self._dir, "ben.txt") ]})
        with open(outputs["stdout"]) as infile:
            self.assertEqual(infile.read(), "Alyssa\nBen\n")
        self.assertEqual(len(outputs["friends"]), 2)
        with open(outputs["friends"][0]) as infile:
            self.assertEqual(infile.read(), "Alyssa,")
        with open(outputs["friends"][1]) as infile:
            self.assertEqual(infile.read(), "Ben,")
        with open(outputs["alyssa_csv"]) as infile:
            self.assertEqual(infile.read(), "Alyssa,")

    def test_optional_inputs(self):
        code = R"""
        version 1.0
        task defaults {
            input {
                String s0
                String s1 = "ben"
                String? s2
            }
            String? ns
            command {
                echo "~{s0}"
                echo "~{s1}"
                echo "~{if (defined(s2)) then s2 else 'None'}"
            }
            output {
                String out = read_string(stdout())
                String? null_string = ns
            }
        }
        """
        outputs = self._test_task(code, {"s0": "alyssa"})
        self.assertEqual(outputs["out"], "alyssa\nben\nNone")
        self.assertEqual(outputs["null_string"], None)

        outputs = self._test_task(code, {"s0": "alyssa", "s1": "cy"})
        self.assertEqual(outputs["out"], "alyssa\ncy\nNone")

        outputs = self._test_task(code, {"s0": "alyssa", "s2": "mallory"})
        self.assertEqual(outputs["out"], "alyssa\nben\nmallory")

        # FIXME: need some restrictions on what File inputs can default to
        self._test_task(R"""
        version 1.0
        task hacker {
            File host_passwords = "/etc/passwd"
            command {
                >&2 cat "~{host_passwords}"
            }
            output {
                String owned = read_string(stderr())
            }
        }
        """)

    def test_coercion(self):
        self._test_task(R"""
        version 1.0
        task t {
            input {
                Map[String,Pair[Array[String],Float]] x = {
                    1: ([2,3],4),
                    5: ([6,7],"8")
                }
            }
            command {}
        }
        """)
        outputs = self._test_task(R"""
        version 1.0
        struct Car {
            String model
            Int? year
            Int? mileage
        }
        task t {
            command {}
            output {
                Car car = object {
                    model: "Mazda",
                    year: "2017"
                }
                Car car2 = {
                    "model": "Toyota"
                }
            }
        }
        """)
        self.assertEqual(outputs["car"], {"model": "Mazda", "year": 2017, "mileage": None})
        self.assertEqual(outputs["car2"], {"model": "Toyota", "year": None, "mileage": None})
        # bad struct init from map
        self._test_task(R"""
        version 1.0
        struct Car {
            String model
            Float mileage
        }
        task t {
            command {}
            output {
                Car car = {
                    "model": "Mazda",
                    "mileage": "bogus"
                }
            }
        }
        """, expected_exception=WDL.Error.EvalError)

    def test_errors(self):
        self._test_task(R"""
        version 1.0
        task t {
            input {
                Array[Int] x = []
            }
            Array[Int]+ y = x
            command {}
        }
        """, expected_exception=WDL.Error.EmptyArray)
        self._test_task(R"""
        version 1.0
        task t {
            input {
                Array[Int] x = []
            }
            command {}
            output {
                Array[Int]+ y = x
            }
        }
        """, expected_exception=WDL.Error.EmptyArray)

    def test_filename_collisions(self):
        os.mkdir(os.path.join(self._dir, "a"))
        with open(os.path.join(self._dir, "a", "x"), "w") as outfile:
            outfile.write("x\n")
        with open(os.path.join(self._dir, "a", "x.y"), "w") as outfile:
            outfile.write("x.y\n")
        os.mkdir(os.path.join(self._dir, "b"))
        with open(os.path.join(self._dir, "b", "x"), "w") as outfile:
            outfile.write("x\n")
        with open(os.path.join(self._dir, "b", "x.y"), "w") as outfile:
            outfile.write("x.y\n")
        txt = R"""
        version 1.0
        task t {
            input {
                Array[File] files
            }
            command {
                cat "~{write_lines(files)}"
            }
            output {
                Array[String] outfiles = read_lines(stdout())
            }
        }
        """
        inp = {"files": [
            os.path.join(self._dir, "a", "x"),
            os.path.join(self._dir, "a", "x.y"),
            os.path.join(self._dir, "b", "x"),
            os.path.join(self._dir, "b", "x.y"),
            os.path.join(self._dir, "b", "x.y") # intentional duplicate
        ]}
        def chk(outfiles):
            self.assertEqual(len(outfiles), 5)
            self.assertEqual(os.path.basename(outfiles[0]), "x")
            self.assertEqual(os.path.basename(outfiles[1]), "x.y")
            self.assertEqual(os.path.dirname(outfiles[0]), os.path.dirname(outfiles[1]))
            self.assertEqual(os.path.basename(outfiles[2]), "x")
            self.assertEqual(os.path.basename(outfiles[3]), "x.y")
            self.assertEqual(os.path.dirname(outfiles[2]), os.path.dirname(outfiles[3]))
            self.assertNotEqual(os.path.dirname(outfiles[0]), os.path.dirname(outfiles[2]))
            self.assertEqual(outfiles[3], outfiles[4])

        outputs = self._test_task(txt, inp)
        chk(outputs["outfiles"])
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"copy_input_files": True}})
        outputs = self._test_task(txt, inp, cfg=cfg)
        chk(outputs["outfiles"])

        with self.assertRaises(WDL.Error.InputError):
            self._test_task(txt, {"files": [os.path.join(self._dir, "a", "x") + "/"]})

    def test_topsort(self):
        txt = R"""
        version 1.0
        task t {
            input {
                Int y = z-2
                Int x
            }
            Int z = x*2
            command {}
            output {
                Int yy = y
            }
        }
        """
        self.assertEqual(self._test_task(txt, {"x": 22})["yy"], 42)
        self.assertEqual(self._test_task(txt, {"x": 22, "y": 99})["yy"], 99)

        txt = R"""
        version 1.0
        task t {
            command {}
            output {
                Int b = a + 1
                Int a = 1
            }
        }
        """
        self.assertEqual(self._test_task(txt)["b"], 2)

    def test_signal(self):
        # also just covering codepaths for stderr status bar logging:
        with WDL._util.configure_logger(force_tty=True) as set_status, WDL.runtime._statusbar.enable(set_status):
            signal.alarm(10)
            t0 = time.time()
            self._test_task(R"""
            version 1.0
            task t {
                command {
                    sleep 30
                }
            }
            """, expected_exception=WDL.runtime.Terminated)
            t1 = time.time()
            self.assertLess(t1 - t0, 20)
        with WDL._util.configure_logger(json=True) as _:
            pass

    def test_orphan_background_process(self):
        # TODO: https://github.com/chanzuckerberg/miniwdl/issues/211
        output = self._test_task(R"""
        version 1.0
        task t {
            input {
                Int w
            }
            command {
                touch log
                echo -n wow | dd of=>(sleep ${w}; dd of=log)
            }
            output {
                Float logsize = size("log")
            }
        }
        """, {"w": 2})
        self.assertAlmostEqual(output["logsize"], 0.0)

    def test_cpu_limit(self):
        txt = R"""
        version 1.0
        task spin {
            input {
                Int n
                Int cpu
            }
            command <<<
                set -x
                source /root/.profile
                cat << EOF > spin_one_cpu_second.py
                import time
                while time.process_time() < 1.0:
                    pass
                EOF
                t0=$(date +"%s")
                for i in $(seq ~{n}); do
                    python3 spin_one_cpu_second.py &
                done
                wait
                t1=$(date +"%s")
                echo $(( t1 - t0 )) > wall_seconds
            >>>
            output {
                Int wall_seconds = read_int("wall_seconds")
            }
            runtime {
                container: ["continuumio/miniconda3"]
                cpu: cpu
            }
        }
        """
        # 4 concurrent spinners limited to 1 cpu should take 4 seconds
        outputs = self._test_task(txt, {"n": 4, "cpu": 1})
        self.assertGreaterEqual(outputs["wall_seconds"], 4)
        # 8 concurrent spinners on >1 cpus should take <8 seconds
        # (disabled on systems with <4 cpus)
        if multiprocessing.cpu_count() >= 4:
            outputs = self._test_task(txt, {"n": 8, "cpu": 4})
            self.assertLess(outputs["wall_seconds"], 8)
            # check task with overkill number of CPUs gets scheduled
            outputs = self._test_task(txt, {"n": 8, "cpu": 9999})
            self.assertLessEqual(outputs["wall_seconds"], 8)
        # check runtime_cpu_max set to 1 causes serialization
        outputs = self._test_task(txt, {"n": 8, "cpu": 9999}, cfg=WDL.runtime.config.Loader(logging.getLogger(self.id()), overrides={"task_runtime": {"cpu_max": 1}}))
        self.assertGreaterEqual(outputs["wall_seconds"], 8)

    def test_runtime_memory(self):
        txt = R"""
        version 1.0
        task nop {
            input {
                String memory
            }
            command <<<
                echo "~{memory}"
            >>>
            runtime {
                memory: "~{memory}"
                disks: "ignored"
                gpu: true
            }
        }
        """
        self._test_task(txt, {"memory": "100000000"})
        self._test_task(txt, {"memory": "1G"})
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"task_runtime": {"defaults": json.dumps({"docker":"ubuntu:18.10","cpu":1})}})
        self._test_task(txt, {"memory": "99T"}, cfg=cfg)
        cfg.override({"task_runtime": {"memory_max": " 123.45 MiB "}})
        self._test_task(txt, {"memory": "99T"}, cfg=cfg)
        self._test_task(txt, {"memory": "-1"}, expected_exception=WDL.Error.RuntimeError)
        self._test_task(txt, {"memory": "1Gaga"}, expected_exception=WDL.Error.RuntimeError)
        self._test_task(txt, {"memory": "bogus"}, expected_exception=WDL.Error.RuntimeError)

    def test_runtime_memory_limit(self):
        txt = R"""
        version 1.0
        task limit {
            input {
                String memory
            }
            command <<<
                cat /sys/fs/cgroup/memory/memory.limit_in_bytes \
                    || cat /sys/fs/cgroup/memory.max
            >>>
            output {
                String memory_limit_in_bytes = read_string(stdout())
            }
            runtime {
                cpu: 0.5
                memory: "~{memory}"
            }
        }
        """
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        outputs = self._test_task(txt, {"memory": "256MB"}, cfg=cfg)
        if outputs["memory_limit_in_bytes"] != "max":
            self.assertGreater(int(outputs["memory_limit_in_bytes"]), 300*1024*1024)
        cfg.override({"task_runtime": {"memory_limit_multiplier": 0.9}})
        outputs = self._test_task(txt, {"memory": "256MB"}, cfg=cfg)
        self.assertLess(int(outputs["memory_limit_in_bytes"]), 300*1024*1024)

    def test_runtime_returnCodes(self):
        txt = R"""
        version 1.0
        task limit {
            input {
                Int status
            }
            command <<<
                echo Hi
                exit ~{status}
            >>>
            output {
                File out = stdout()
            }
            runtime {
                returnCodes: 42
            }
        }
        """
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        self._test_task(txt, {"status": 0}, cfg=cfg, expected_exception=WDL.runtime.CommandFailed)
        self._test_task(txt, {"status": 42}, cfg=cfg)
        txt = R"""
        version 1.0
        task limit {
            input {
                Int status
            }
            command <<<
                echo Hi
                exit ~{status}
            >>>
            output {
                File out = stdout()
            }
            runtime {
                returnCodes: [0,42]
            }
        }
        """
        self._test_task(txt, {"status": 0}, cfg=cfg)
        self._test_task(txt, {"status": 42}, cfg=cfg)
        self._test_task(txt, {"status": 41}, cfg=cfg, expected_exception=WDL.runtime.CommandFailed)
        txt = R"""
        version 1.0
        task limit {
            input {
                Int status
            }
            command <<<
                echo Hi
                exit ~{status}
            >>>
            output {
                File out = stdout()
            }
            runtime {
                returnCodes: "*"
            }
        }
        """
        self._test_task(txt, {"status": 0}, cfg=cfg)
        self._test_task(txt, {"status": 42}, cfg=cfg)
        txt = R"""
        version 1.2
        task limit {
            input {
                Int status
            }
            command <<<
                echo Hi
                exit ~{status}
            >>>
            output {
                File out = stdout()
            }
            requirements {
                return_codes: 42
            }
        }
        """
        self._test_task(txt, {"status": 0}, cfg=cfg, expected_exception=WDL.runtime.CommandFailed)
        self._test_task(txt, {"status": 42}, cfg=cfg)
        txt = R"""
        version 1.1
        task limit {
            input {
                Int status
            }
            command <<<
                echo Hi
                exit ~{status}
            >>>
            output {
                File out = stdout()
            }
            runtime {
                return_codes: 42
            }
        }
        """
        self._test_task(txt, {"status": 42}, cfg=cfg, expected_exception=WDL.runtime.CommandFailed)

    def test_input_files_rw(self):
        txt = R"""
        version 1.0
        task clobber {
            input {
                Array[File] files
            }
            command <<<
                set -x
                touch ~{sep=" " files}
                mv ~{files[0]} alyssa2.txt
                rm ~{files[1]}
            >>>
            output {
                File outfile = glob("*.txt")[0]
            }
        }
        """
        with open(os.path.join(self._dir, "alyssa.txt"), "w") as outfile:
            outfile.write("Alyssa\n")
        with open(os.path.join(self._dir, "ben.txt"), "w") as outfile:
            outfile.write("Ben\n")

        self._test_task(txt, {"files": [os.path.join(self._dir, "alyssa.txt"), os.path.join(self._dir, "ben.txt")]},
                        expected_exception=WDL.runtime.CommandFailed)

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"copy_input_files": True}})
        outputs = self._test_task(txt, {"files": [os.path.join(self._dir, "alyssa.txt"), os.path.join(self._dir, "ben.txt")]}, cfg=cfg)
        self.assertTrue(outputs["outfile"].endswith("alyssa2.txt"))

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"copy_input_files_for": ["clobber"]}})
        outputs = self._test_task(txt, {"files": [os.path.join(self._dir, "alyssa.txt"), os.path.join(self._dir, "ben.txt")]}, cfg=cfg)
        self.assertTrue(outputs["outfile"].endswith("alyssa2.txt"))

        self._test_task(R"""
        version 1.0
        task rmdir {
            input {
                Array[File] files
            }
            command <<<
                set -x
                rm -rf _miniwdl*
            >>>
        }
        """, {"files": [os.path.join(self._dir, "alyssa.txt"), os.path.join(self._dir, "ben.txt")]},
             expected_exception=WDL.runtime.CommandFailed)
        self.assertTrue(os.path.exists(os.path.join(self._dir, "alyssa.txt")))

    def test_optional_file_outputs(self):
        outputs = self._test_task(R"""
        version 1.0
        task rmdir {
            String x = "foo"
            command <<<
                touch foobar.txt
            >>>
            output {
                Array[File?] files = ["~{x}bar.txt", "~{x}bas.txt"]
            }
        }
        """)
        self.assertEqual(len(outputs["files"]), 2)
        self.assertIsNotNone(outputs["files"][0])
        self.assertIsNone(outputs["files"][1])

    def test_download_input_files(self):
        self._test_task(R"""
        version 1.0
        task lines {
            input {
                File file
            }
            command {
                cat "~{file}" | wc -l
            }
            output {
                Int count = read_int(stdout())
            }
        }
        """, {"file": "https://google.com/robots.txt"},
        cfg=WDL.runtime.config.Loader(logging.getLogger(self.id()), overrides = {"task_runtime":{"as_user": True}}))

    @log_capture()
    def test_download_cache(self, capture):
        logger = logging.getLogger(self.id())
        cfg = WDL.runtime.config.Loader(logger)
        cfg.override({
            "download_cache": {
                "put": True,
                "get": True,
                "dir": os.path.join(self._dir, "cache")
            }
        })
        txt = R"""
        version 1.0
        task lines {
            input {
                File file
            }
            command {
                cat "~{file}" | wc -l
            }
            output {
                Int count = read_int(stdout())
            }
        }
        """
        inp = {"file": "https://google.com/robots.txt"}
        self._test_task(txt, inp, cfg=cfg)
        self._test_task(txt, inp, cfg=cfg)
        logs = [str(record.msg) for record in capture.records if str(record.msg).startswith("processed input URIs")]
        self.assertTrue("downloaded: 1" in logs[0])
        self.assertTrue("cached: 1" in logs[1])

        # quick test CallCache reentrancy
        with WDL.runtime.cache.CallCache(cfg, logger) as cache:
            self.assertIsNotNone(cache.get_download("https://google.com/robots.txt", logger=logger))
            self.assertIsNotNone(cache.get_download("https://google.com/robots.txt", logger=logger))
            self.assertEqual(len(cache._flocker._flocks), 1)
            with self.assertRaises(OSError):
                cache._flocker.flock(cache.download_path("https://google.com/robots.txt"), exclusive=True)

    @unittest.skipIf(platform.system() == "Darwin", reason="https://stackoverflow.com/a/43213455")
    def test_workdir_ownership(self):
        # verify that everything within working directory is owned by the invoking user
        txt = R"""
        version 1.0
        task clobber {
            input {
                Array[File] files
            }
            command <<<
                set -euxo pipefail
                ls -alR .. > /dev/stderr
                find . | grep -Fv uids.txt | xargs -t -n 1 stat -c %u | sort | uniq > uids.txt
            >>>
            output {
                Array[Int] uids = read_lines("uids.txt")
            }
        }
        """
        with open(os.path.join(self._dir, "alyssa.txt"), "w") as outfile:
            outfile.write("Alyssa\n")
        with open(os.path.join(self._dir, "ben.txt"), "w") as outfile:
            outfile.write("Ben\n")

        outputs = self._test_task(txt, {"files": [os.path.join(self._dir, "alyssa.txt"), os.path.join(self._dir, "ben.txt")]})
        self.assertEqual(len(outputs["uids"]), 1)
        self.assertEqual(outputs["uids"][0], os.geteuid())

    def test_delete_work(self):
        txt = R"""
        version 1.0
        task xxx {
            input {
                Array[File] files
            }
            File written = write_lines(files)
            command <<<
                set -euxo pipefail
                cp "~{written}" foo.txt
                cp "~{files[0]}" bar.txt
            >>>
            output {
                Array[File] outfiles = [write_lines(files), "foo.txt", "bar.txt"]
            }
        }
        """
        with open(os.path.join(self._dir, "alyssa.txt"), "w") as outfile:
            outfile.write("Alyssa\n")
        with open(os.path.join(self._dir, "ben.txt"), "w") as outfile:
            outfile.write("Ben\n")
        inputs = {"files": [os.path.join(self._dir, "alyssa.txt"), os.path.join(self._dir, "ben.txt")]}
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"output_hardlinks": True, "delete_work": "success"}})
        output = self._test_task(txt, inputs, cfg=cfg)
        self.assertFalse(os.path.isdir(os.path.join(self._rundir, "work")))
        self.assertFalse(os.path.isdir(os.path.join(self._rundir, "write_")))
        for fn in output["outfiles"]:
            self.assertTrue(os.path.isfile(fn) and not os.path.islink(fn))

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"output_hardlinks": False, "delete_work": "success"}})
        output = self._test_task(txt, inputs, cfg=cfg)
        self.assertTrue(os.path.isfile(os.path.join(self._rundir, "work", "foo.txt")))

    def test_plugins(self):
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            logger = logger.getChild("my_plugin")
            logger.critical("hello")
            yv = None
            try:
                xv = recv["inputs"].resolve_binding("x")
                xv.value.value += 1
                recv = yield recv
                if xv.value.value == 43:
                    raise RuntimeError("oh no you don't!")
                recv = yield recv
                yv = recv["outputs"].resolve_binding("y")
                yv.value.value += 1
                yield recv
            except WDL.runtime.error.CommandFailed as exn:
                logger.error(exn)
                exn.args = ("i was here",)
                exn.exit_status = 42
                raise
            finally:
                logger.critical("goodbye")
                if yv and yv.value.value == 43:
                    raise RuntimeError("goodbye")
        txt = R"""
        version 1.0
        task inc {
            input {
                Int x
            }
            command {}
            output {
                Int y = x+1
            }
        }
        """
        outputs = self._test_task(txt, {"x": 1}, _plugins=[my_plugin])
        self.assertEqual(outputs["y"], 4)

        try:
            self._test_task(txt, {"x": 42}, _plugins=[my_plugin])
        except RuntimeError as exn:
            assert exn.args[0] == "oh no you don't!"

        try:
            self._test_task(txt, {"x": 40}, _plugins=[my_plugin])
        except RuntimeError as exn:
            assert exn.args[0] == "goodbye"

        txt = R"""
        version 1.0
        task failer2000 {
            input {
                Int x
            }
            command {
                exit 1
            }
            output {
                Int y = x+1
            }
        }
        """
        try:
            self._test_task(txt, {"x": 1}, _plugins=[my_plugin])
        except WDL.runtime.error.CommandFailed as exn:
            self.assertEqual(exn.exit_status, 42)

    def test_plugin_changed_task_attempt_retry(self):
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["command"] += "\n# changed by plugin"
            yield recv

        txt = R"""
        version 1.2
        task t {
            command <<<
                echo "~{task.attempt}"
                exit 1
            >>>
            output {
            }
            requirements {
                maxRetries: 1
            }
        }
        """
        exn = self._test_task(
            txt, expected_exception=WDL.Error.RuntimeError, _plugins=[my_plugin]
        )
        self.assertIn("task.attempt", str(exn))

    def test_runtime_privileged(self):
        txt = R"""
        version 1.0
        task xxx {
            input {
                Boolean privileged
            }
            command {
                dmesg > /dev/null
            }
            output {
            }
            runtime {
                privileged: privileged
            }
        }
        """
        self._test_task(txt, {"privileged": False}, expected_exception=WDL.runtime.CommandFailed)
        self._test_task(txt, {"privileged": True}, expected_exception=WDL.runtime.CommandFailed)
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"task_runtime": {"allow_privileged": True}})
        self._test_task(txt, {"privileged": False}, cfg=cfg, expected_exception=WDL.runtime.CommandFailed)
        self._test_task(txt, {"privileged": True}, cfg=cfg)

    def test_mount_tmpdir(self):
        txt = R"""
        version 1.0
        task XXX {
            input {
            }
            command <<<
                echo $TMPDIR > "${TMPDIR}/tmpdir.txt"
                cp "${TMPDIR}/tmpdir.txt" tmpdir.txt
            >>>
            output {
                String tmpdir = read_string("tmpdir.txt")
            }
        }
        """

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        cfg.override({"file_io": {"mount_tmpdir_for": ["xyz"]}})
        outputs = self._test_task(txt, cfg=cfg)
        self.assertEqual(outputs["tmpdir"], "")
        outputs = self._test_task(txt.replace("XXX", "xyz"), cfg=cfg)
        self.assertTrue(outputs["tmpdir"].startswith("/mnt/miniwdl"))


class TestConfigLoader(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logging.basicConfig(level=logging.DEBUG, format='%(name)s %(levelname)s %(message)s')
        logger = logging.getLogger(cls.__name__)
        cfg = WDL.runtime.config.Loader(logger, [])

    # trigger various codepaths of the config loader that wouldn't be exercised otherwise
    def test_basic(self):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        self.assertEqual(cfg["file_io"]["copy_input_files"], "false")
        self.assertEqual(cfg["file_io"].get_bool("copy_input_files"), False)

        self.assertEqual(cfg["scheduler"].get_int("task_concurrency"), 0)

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), overrides = {"file_io":{"copy_input_files": "true"}})
        self.assertEqual(cfg["file_io"].get_bool("copy_input_files"), True)

        with self.assertRaises(WDL.runtime.config.ConfigMissing):
            cfg.get("bogus", "key")
        with self.assertRaises(WDL.runtime.config.ConfigMissing):
            cfg.get("file_io", "bogus")
        self.assertTrue(cfg.has_option("file_io", "copy_input_files"))
        self.assertFalse(cfg.has_option("bogus", "key"))
        self.assertFalse(cfg.has_option("file_io", "bogus"))

        with self.assertRaises(ValueError):
            cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), overrides = {"file_io":{"copy_input_files": "bogus123"}})
            cfg.get_bool("file_io", "copy_input_files")

    def test_env(self):
        with tempfile.NamedTemporaryFile(mode="w+", delete=False) as tmp:
            assert(os.path.isabs(tmp.name))
            print("""
            [file_io]
            copy_input_files = true
            expansion = $HOME
            made_up = 42
            """, file=tmp)
            tmp.flush()
        # Set environment for this test, restoring it (and removing the temp config) afterward so
        # copy_input_files=true and the MINIWDL__* overrides don't leak into other tests. Under
        # pytest-xdist a worker runs many tests in one process, where a leaked MINIWDL_CFG made
        # other tests' Loaders pick up copy_input_files=true (e.g. test_7runner source-relative).
        self.addCleanup(os.unlink, tmp.name)

        def _restore(key, prev):
            if prev is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = prev

        for key, val in {
            "MINIWDL_CFG": tmp.name,
            "MINIWDL__SCHEDULER__TASK_CONCURRENCY": "4",
            "MINIWDL__BOGUS__OPTION": "42",
        }.items():
            self.addCleanup(_restore, key, os.environ.get(key))
            os.environ[key] = val

        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        cfg.override({"bogus": {"option2": "42"}})
        self.assertEqual(cfg["scheduler"].get_int("task_concurrency"), 4)
        self.assertEqual(cfg["file_io"].get_bool("copy_input_files"), True)
        cfg.log_all()
        cfg.log_unused_options()
        self.assertTrue(os.path.isabs(cfg["file_io"]["expansion"]))

    def test_plugin_defaults(self):
        cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()), [])
        self.assertEqual(cfg["file_io"]["copy_input_files"], "false")
        cfg.plugin_defaults({"file_io": {"copy_input_files": True}, "x": {"y":"z"}})
        self.assertEqual(cfg["file_io"]["copy_input_files"], "false")
        self.assertEqual(cfg.get("x","y"), "z")


class TestTaskContainerRetryPaths(unittest.TestCase):
    class TaskContainerForTest(TaskContainer):
        @classmethod
        def global_init(cls, cfg, logger):
            pass

        @classmethod
        def detect_resource_limits(cls, cfg, logger):
            return {"cpu": 1, "mem_bytes": 1}

        def _run(self, logger, terminating, command):
            return 0

    class SubprocessContainerForTest(SubprocessBase):
        @classmethod
        def global_init(cls, cfg, logger):
            pass

        @property
        def cli_name(self):
            return "test"

        def _run_invocation(self, logger, cleanup, image):
            return []

    def setUp(self):
        self._dir = tempfile.mkdtemp(prefix="miniwdl_test_retry_paths_")
        self._logger = logging.getLogger(self.id())
        self._cfg = WDL.runtime.config.Loader(self._logger, [])
        self._input_file = os.path.join(self._dir, "input.txt")
        with open(self._input_file, "w") as outfile:
            outfile.write("hello\n")
        self._input_dir = os.path.join(self._dir, "input_dir")
        os.makedirs(self._input_dir)
        with open(os.path.join(self._input_dir, "nested.txt"), "w") as outfile:
            outfile.write("nested\n")

    def tearDown(self):
        shutil.rmtree(self._dir)

    def _container(self, cls):
        ans = cls(self._cfg, "test-run", os.path.join(self._dir, "run"))
        ans.add_paths([self._input_file])
        return ans

    def _container_with_directory_input(self, cls):
        ans = cls(self._cfg, "test-run", os.path.join(self._dir, "run"))
        ans.add_paths([self._input_dir + "/"])
        return ans

    def _assert_input_path(self, container, work_dir):
        self.assertTrue(
            os.path.isfile(
                os.path.join(container.host_dir, work_dir, "_miniwdl_inputs", "0", "input.txt")
            )
        )

    def test_copy_input_files_retry_uses_current_host_work_dir(self):
        container = self._container(self.TaskContainerForTest)

        for work_dir in ("work", "work2", "work3"):
            container.copy_input_files(self._logger)
            self._assert_input_path(container, work_dir)
            container.reset(self._logger)

    def test_copy_input_directory_retry_uses_current_host_work_dir(self):
        container = self._container_with_directory_input(self.TaskContainerForTest)

        for work_dir in ("work", "work2", "work3"):
            container.copy_input_files(self._logger)
            self.assertTrue(
                os.path.isfile(
                    os.path.join(
                        container.host_dir,
                        work_dir,
                        "_miniwdl_inputs",
                        "0",
                        "input_dir",
                        "nested.txt",
                    )
                )
            )
            container.reset(self._logger)

    def test_subprocess_mount_placeholders_retry_use_current_host_work_dir(self):
        container = self._container(self.SubprocessContainerForTest)

        for work_dir in ("work", "work2", "work3"):
            container.prepare_mounts()
            self._assert_input_path(container, work_dir)
            container.reset(self._logger)

    def test_subprocess_copy_input_files_can_retry_after_reset(self):
        container = self._container(self.SubprocessContainerForTest)

        for work_dir in ("work", "work2", "work3"):
            container.copy_input_files(self._logger)
            self._assert_input_path(container, work_dir)
            self.assertFalse(container._bind_input_files)
            container.reset(self._logger)
            self.assertTrue(container._bind_input_files)

    def test_subprocess_cli_log_numbered_per_retry(self):
        # https://github.com/chanzuckerberg/miniwdl/issues/787
        container = self._container(self.SubprocessContainerForTest)

        for log_name in ("test.log.txt", "test2.log.txt", "test3.log.txt"):
            self.assertEqual(
                container.host_cli_log_txt(container.cli_name),
                os.path.join(container.host_dir, log_name),
            )
            container.reset(self._logger)

    def test_swarm_reset_restores_input_binds(self):
        from WDL.runtime.backend.docker_swarm import SwarmContainer

        container = SwarmContainer(self._cfg, "test-run", os.path.join(self._dir, "run"))
        container.add_paths([self._input_file])
        container.copy_input_files(self._logger)
        self.assertFalse(container._bind_input_files)

        container.reset(self._logger)
        self.assertTrue(container._bind_input_files)


class TestProcessHints(unittest.TestCase):
    """
    On each task run, the core task runner evaluates the task's hints{} section and
    hands the evaluated values (dict[str, Value.Base]) to the TaskContainer via
    process_hints() -- which stores them in hints_values without acting on them.
    """

    class RecordingContainer(TaskContainer):
        # most recent instance, kept on the class because run_local_task
        # instantiates the container itself
        last_instance = None
        # number of task commands actually run, across all instances
        run_count = 0

        @classmethod
        def global_init(cls, cfg, logger):
            pass

        @classmethod
        def detect_resource_limits(cls, cfg, logger):
            return {"cpu": 1, "mem_bytes": 1}

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.hints_calls = 0
            type(self).last_instance = self

        def process_hints(self, logger, hints_eval):
            super().process_hints(logger, hints_eval)
            self.hints_calls += 1

        def _run(self, logger, terminating, command):
            type(self).run_count += 1
            return 0

    def setUp(self):
        self._dir = tempfile.mkdtemp(prefix="miniwdl_test_hints_")
        self._logger = logging.getLogger(self.id())
        self.RecordingContainer.last_instance = None
        self.RecordingContainer.run_count = 0
        self._cfg = WDL.runtime.config.Loader(self._logger, [])
        self._cfg.override({"scheduler": {"container_backend": "recording_test"}})
        WDL.runtime.task_container._backends["recording_test"] = self.RecordingContainer
        self.addCleanup(WDL.runtime.task_container._backends.pop, "recording_test", None)

    def tearDown(self):
        shutil.rmtree(self._dir)

    def _run_task(self, wdl, inputs_json=None):
        doc = WDL.parse_document(wdl)
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            inputs_json or {}, task.available_inputs, task.required_inputs, namespace=task.name
        )
        _, outputs = WDL.runtime.run_local_task(
            self._cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()]
        )
        return WDL.values_to_json(outputs)

    def test_process_hints_stores_values(self):
        # the base implementation stores the given dict (as a copy) in
        # hints_values, and logs the values at debug level
        container = self.RecordingContainer(
            self._cfg, "test-run", os.path.join(self._dir, "run")
        )
        self.assertEqual(container.hints_values, {})
        hints = {"max_cpu": WDL.Value.Int(8)}
        with self.assertLogs(self._logger, level="DEBUG") as logs:
            container.process_hints(self._logger, hints)
        self.assertEqual(container.hints_values, hints)
        self.assertIsNot(container.hints_values, hints)
        self.assertIn("max_cpu", "\n".join(logs.output))

    def test_run_delivers_evaluated_hints_with_override(self):
        outputs = self._run_task(
            """version 1.2
            task hinted {
                input { Int n = 4 }
                command <<< echo hello >>>
                output { String out = "done" }
                hints {
                    max_cpu: n * 2
                    short_task: true
                }
            }
            """,
            {"hinted.hints.max_cpu": 12},
        )
        self.assertEqual(outputs, {"out": "done"})
        # exactly one delivery; the input JSON override (12) supplants the declared
        # expression (n * 2 = 8), while the other declared hint is evaluated as-is
        container = self.RecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.hints_calls, 1)
        self.assertEqual(
            container.hints_values,
            {"max_cpu": WDL.Value.Int(12), "short_task": WDL.Value.Boolean(True)},
        )

    def test_run_without_hints_delivers_empty(self):
        outputs = self._run_task(
            """version 1.2
            task unhinted {
                command <<< echo hello >>>
                output { String out = "done" }
            }
            """
        )
        self.assertEqual(outputs, {"out": "done"})
        # process_hints() is invoked on every task run, with {} when the task
        # declares no hints and no overrides were supplied
        container = self.RecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.hints_calls, 1)
        self.assertEqual(container.hints_values, {})

    def test_run_with_unevaluable_hint_fails_task(self):
        # as with requirements{}, a hint expression that typechecks but fails
        # to evaluate at run time (division by zero) fails the task, before
        # any hints reach the container
        wdl = """version 1.2
            task bad_hint {
                input { Int n = 0 }
                command <<< echo hello >>>
                output { String out = "done" }
                hints {
                    max_cpu: 10 / n
                    short_task: true
                }
            }
            """
        with self.assertRaises(WDL.runtime.RunFailed) as ctx:
            self._run_task(wdl)
        self.assertIsInstance(ctx.exception.__cause__, WDL.Error.EvalError)
        container = self.RecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.hints_calls, 0)

    def test_run_with_unevaluable_hint_overridden(self):
        # overriding the hint avoids evaluating its expression, so the task runs
        outputs = self._run_task(
            """version 1.2
            task bad_hint {
                input { Int n = 0 }
                command <<< echo hello >>>
                output { String out = "done" }
                hints {
                    max_cpu: 10 / n
                }
            }
            """,
            {"bad_hint.hints.max_cpu": 2},
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.RecordingContainer.last_instance
        self.assertEqual(container.hints_values, {"max_cpu": WDL.Value.Int(2)})

    def test_consumer_subclass_uses_hint(self):
        # a TaskContainer subclass can consume hints through process_hints():
        # the documented promise is that process_hints() runs after
        # process_runtime(), so the subclass can adjust runtime_values based
        # on the hints -- here it sets the memory limit from the max_memory
        # hint, having found process_runtime()'s output already in place
        class MemoryHintContainer(self.RecordingContainer):
            def process_hints(self, logger, hints_eval):
                super().process_hints(logger, hints_eval)
                # record process_runtime()'s output as it stood when
                # process_hints() was invoked
                self.docker_at_hints_time = self.runtime_values.get("docker")
                max_memory = self.hints_values.get("max_memory")
                if isinstance(max_memory, WDL.Value.Int):
                    self.runtime_values["memory_limit"] = max_memory.value

        WDL.runtime.task_container._backends["memory_hint_test"] = MemoryHintContainer
        self.addCleanup(
            WDL.runtime.task_container._backends.pop, "memory_hint_test", None
        )
        cfg = WDL.runtime.config.Loader(self._logger, [])
        cfg.override({"scheduler": {"container_backend": "memory_hint_test"}})

        doc = WDL.parse_document(
            """version 1.2
            task hinted {
                command <<< echo hello >>>
                output { String out = "done" }
                requirements {
                    container: "ubuntu:latest"
                }
                hints {
                    max_memory: 17179869184
                    max_cpu: 4
                }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            {}, task.available_inputs, task.required_inputs, namespace=task.name
        )
        _, outputs = WDL.runtime.run_local_task(
            cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()]
        )
        self.assertEqual(WDL.values_to_json(outputs), {"out": "done"})
        container = MemoryHintContainer.last_instance
        self.assertIsNotNone(container)
        # the full evaluated hints were delivered
        self.assertEqual(container.hints_values["max_cpu"], WDL.Value.Int(4))
        # process_runtime() had already populated runtime_values (from the
        # task's container requirement) when process_hints() ran...
        self.assertEqual(container.docker_at_hints_time, "ubuntu:latest")
        self.assertEqual(container.runtime_values["docker"], "ubuntu:latest")
        # ...and the subclass's hint-driven adjustment is in place
        self.assertEqual(container.runtime_values["memory_limit"], 17179869184)

    WORKFLOW_WDL = """version 1.2
    task t1 {
        command <<< echo one >>>
        output { String out = "one" }
    }
    task t2 {
        input { String s }
        command <<< echo ~{s} >>>
        output { String out = s }
        hints {
            aws: hints {
                instance_type: "p5.48xlarge"
            }
        }
    }
    workflow wf {
        call t1
        call t2 {
            input: s = t1.out
        }
        output {
            String out = t2.out
        }
    }
    """

    def _run_workflow(self, inputs_json):
        doc = WDL.parse_document(self.WORKFLOW_WDL)
        doc.typecheck()
        wf = doc.workflow
        inputs = WDL.values_from_json(
            inputs_json, wf.available_inputs, wf.required_inputs, namespace="wf"
        )
        return WDL.runtime.workflow.run_local_workflow(self._cfg, wf, inputs, run_dir=self._dir)

    def test_block_hint_override_rejected_at_workflow_start(self):
        # t2 depends on t1; an override of t2's block-declared "aws" hint is
        # rejected at workflow startup, before t1 (or any task) runs. (The
        # override value is scalar: an object value would be rejected even
        # earlier, while the inputs JSON is parsed.)
        with self.assertRaises(WDL.Error.InputError) as ctx:
            self._run_workflow({"wf.t2.hints.aws": "m5.large"})
        self.assertIn("chanzuckerberg/miniwdl#967", str(ctx.exception))
        self.assertIsNone(self.RecordingContainer.last_instance)
        self.assertEqual(self.RecordingContainer.run_count, 0)

    def test_block_hint_override_rejected_in_subworkflow(self):
        # the startup validation recurses into subworkflows: an override of
        # a block-declared hint on a task inside an imported subworkflow is
        # rejected before anything runs
        with open(os.path.join(self._dir, "lib.wdl"), "w") as f:
            f.write(
                """version 1.2
                task hinted {
                    command <<< echo hello >>>
                    output { String out = "done" }
                    hints {
                        aws: hints {
                            instance_type: "p5.48xlarge"
                        }
                    }
                }
                workflow sub {
                    call hinted
                    output { String out = hinted.out }
                }
                """
            )
        with open(os.path.join(self._dir, "main.wdl"), "w") as f:
            f.write(
                """version 1.2
                import "lib.wdl" as lib
                workflow wf {
                    call lib.sub as sub
                    output { String out = sub.out }
                }
                """
            )
        doc = WDL.load(os.path.join(self._dir, "main.wdl"))  # (load typechecks)
        wf = doc.workflow
        inputs = WDL.values_from_json(
            {"wf.sub.hinted.hints.aws": "m5.large"},
            wf.available_inputs,
            wf.required_inputs,
            namespace="wf",
        )
        with self.assertRaises(WDL.Error.InputError) as ctx:
            WDL.runtime.workflow.run_local_workflow(self._cfg, wf, inputs, run_dir=self._dir)
        self.assertIn("chanzuckerberg/miniwdl#967", str(ctx.exception))
        self.assertIsNone(self.RecordingContainer.last_instance)
        self.assertEqual(self.RecordingContainer.run_count, 0)

    def _cache_hit_guard_isolated(self):
        # stub out the cache-key filter, which also resolves (and thereby
        # validates) override namespaces, so the cache-hit tests isolate the
        # explicit pre-cache validation: with that validation removed, the
        # cache would be consulted (and hit) instead of raising
        return mock.patch.object(
            WDL.runtime.task, "_without_hint_overrides", lambda avail, inputs: inputs
        )

    def test_cache_hit_cannot_bypass_block_hint_override(self):
        # standalone task runs validate hint overrides before the call cache
        # lookup, so a cache hit cannot bypass rejection of an override
        # targeting a block-declared hint
        class HitCache:
            def __init__(self):
                self.get_calls = 0

            def flock(self, *args, **kwargs):
                pass

            def get(self, key, inputs, outputs):
                self.get_calls += 1
                return {"out": WDL.Value.String("cached")}

        doc = WDL.parse_document(
            """version 1.2
            task hinted {
                command <<< echo hello >>>
                output { String out = "done" }
                hints {
                    aws: hints {
                        instance_type: "p5.48xlarge"
                    }
                }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            {"hinted.hints.aws": "m5.large"},
            task.available_inputs,
            task.required_inputs,
            namespace="hinted",
        )
        cache = HitCache()
        # run_local_task wraps task-run failures in RunFailed; the InputError
        # surfaces as its cause (previously, the cache hit would instead have
        # returned the cached outputs with no error at all)
        with self._cache_hit_guard_isolated(), self.assertRaises(WDL.runtime.RunFailed) as ctx:
            WDL.runtime.run_local_task(
                self._cfg,
                task,
                inputs,
                run_dir=self._dir,
                _cache=cache,
                logger_prefix=[self.id()],
            )
        self.assertIsInstance(ctx.exception.__cause__, WDL.Error.InputError)
        self.assertEqual(cache.get_calls, 0)

    def test_cache_hit_cannot_bypass_hint_alias_conflict(self):
        class HitCache:
            def __init__(self):
                self.get_calls = 0

            def flock(self, *args, **kwargs):
                pass

            def get(self, key, inputs, outputs):
                self.get_calls += 1
                return {"out": WDL.Value.String("cached")}

        doc = WDL.parse_document(
            """version 1.2
            task hinted {
                command <<< echo hello >>>
                output { String out = "done" }
                hints { max_cpu: 2 }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        for spellings in (
            {"hinted.hints.maxMemory": "1 GiB", "hinted.hints.max_memory": "2 GiB"},
            {"hinted.hints.max_memory": "2 GiB", "hinted.hints.maxMemory": "1 GiB"},
        ):
            inputs = WDL.values_from_json(
                spellings,
                task.available_inputs,
                task.required_inputs,
                namespace="hinted",
            )
            cache = HitCache()
            with (
                self._cache_hit_guard_isolated(),
                self.assertRaises(WDL.runtime.RunFailed, msg=str(spellings)) as ctx,
            ):
                WDL.runtime.run_local_task(
                    self._cfg,
                    task,
                    inputs,
                    run_dir=self._dir,
                    _cache=cache,
                    logger_prefix=[self.id()],
                )
            cause = ctx.exception.__cause__
            self.assertIsInstance(cause, WDL.Error.InputError, msg=str(spellings))
            # the error names both spellings, in either input order
            self.assertIn("maxMemory", str(cause), msg=str(spellings))
            self.assertIn("max_memory", str(cause), msg=str(spellings))
            self.assertEqual(cache.get_calls, 0, msg=str(spellings))

    def test_cache_hit_cannot_bypass_invalid_override_name(self):
        # likewise, an override name that isn't a valid identifier (here a
        # StructuredLogMessage field name) is rejected before the cache lookup
        class HitCache:
            def __init__(self):
                self.get_calls = 0

            def flock(self, *args, **kwargs):
                pass

            def get(self, key, inputs, outputs):
                self.get_calls += 1
                return {"out": WDL.Value.String("cached")}

        doc = WDL.parse_document(
            """version 1.2
            task hinted {
                command <<< echo hello >>>
                output { String out = "done" }
                hints { max_cpu: 2 }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        # raw bindings: values_from_json() itself rejects such names while
        # parsing, so this route (e.g. a plugin or another programmatic
        # caller) is the one the run-time validation guards
        inputs = WDL.Env.Bindings().bind("hints._message", WDL.Value.String("x"))
        cache = HitCache()
        with self._cache_hit_guard_isolated(), self.assertRaises(WDL.runtime.RunFailed) as ctx:
            WDL.runtime.run_local_task(
                self._cfg,
                task,
                inputs,
                run_dir=self._dir,
                _cache=cache,
                logger_prefix=[self.id()],
            )
        self.assertIsInstance(ctx.exception.__cause__, WDL.Error.InputError)
        self.assertEqual(cache.get_calls, 0)

    def _cache_cfg(self):
        cfg = WDL.runtime.config.Loader(self._logger, [])
        cfg.override(
            {
                "scheduler": {"container_backend": "recording_test"},
                "call_cache": {
                    "put": True,
                    "get": True,
                    "dir": os.path.join(self._dir, "_cache"),
                },
            }
        )
        return cfg

    def test_call_cache_ignores_hint_overrides(self):
        # hints don't affect results, so a task run differing from a cached one
        # only in a hint override reuses the cached outputs; a different
        # ordinary input still re-runs the task
        cfg = self._cache_cfg()
        doc = WDL.parse_document(
            """version 1.2
            task hinted {
                input { Int n = 1 }
                command <<< echo hello >>>
                output { String out = "done" }
                hints { max_cpu: 2 }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]

        def run(inputs_json):
            inputs = WDL.values_from_json(
                inputs_json, task.available_inputs, task.required_inputs, namespace="hinted"
            )
            WDL.runtime.run_local_task(
                cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()]
            )

        run({"hinted.hints.max_cpu": 4})
        self.assertEqual(self.RecordingContainer.run_count, 1)
        run({"hinted.hints.max_cpu": 8, "hinted.hints.short_task": True})
        self.assertEqual(self.RecordingContainer.run_count, 1)
        run({"hinted.n": 2, "hinted.hints.max_cpu": 4})
        self.assertEqual(self.RecordingContainer.run_count, 2)

    def test_workflow_call_cache_ignores_hint_overrides(self):
        # likewise for a workflow run whose inputs differ only in a call's hint
        # override
        cfg = self._cache_cfg()
        doc = WDL.parse_document(self.WORKFLOW_WDL)
        doc.typecheck()
        wf = doc.workflow

        def run(inputs_json):
            inputs = WDL.values_from_json(
                inputs_json, wf.available_inputs, wf.required_inputs, namespace="wf"
            )
            WDL.runtime.run_local_workflow(cfg, wf, inputs, run_dir=self._dir)

        run({"wf.t2.hints.max_cpu": 8})
        self.assertEqual(self.RecordingContainer.run_count, 2)
        run({"wf.t2.hints.max_cpu": 16})
        self.assertEqual(self.RecordingContainer.run_count, 2)

    def test_workflow_cache_hit_cannot_bypass_invalid_override_name(self):
        # with the call cache populated, a workflow run carrying an invalid
        # override name (with the same ordinary inputs as the warm run, so
        # its calls would be served from the cache) is still rejected before
        # any task runs
        cfg = self._cache_cfg()
        doc = WDL.parse_document(self.WORKFLOW_WDL)
        doc.typecheck()
        wf = doc.workflow

        def run(inputs_json):
            inputs = WDL.values_from_json(
                inputs_json, wf.available_inputs, wf.required_inputs, namespace="wf"
            )
            return WDL.runtime.run_local_workflow(cfg, wf, inputs, run_dir=self._dir)

        _, outputs = run({"wf.t2.hints.max_cpu": 8})
        self.assertEqual(WDL.values_to_json(outputs), {"out": "one"})
        self.assertEqual(self.RecordingContainer.run_count, 2)
        # sanity: the cache is warm -- a valid re-run doesn't re-run any task
        run({"wf.t2.hints.max_cpu": 16})
        self.assertEqual(self.RecordingContainer.run_count, 2)
        # raw bindings: values_from_json() itself rejects such names while
        # parsing, so this route (a programmatic caller) is the one the
        # run-time validation guards
        bad_inputs = WDL.Env.Bindings().bind("t2.hints._message", WDL.Value.String("x"))
        with self.assertRaises(WDL.Error.InputError) as ctx:
            WDL.runtime.run_local_workflow(cfg, wf, bad_inputs, run_dir=self._dir)
        self.assertIn("'_message'", str(ctx.exception))
        self.assertEqual(self.RecordingContainer.run_count, 2)

    def test_workflow_run_with_ordinary_hint_override(self):
        # positive control: an ordinary (top-level, undeclared) hint override
        # doesn't trip the startup validation, and the workflow runs through
        _, outputs = self._run_workflow({"wf.t2.hints.max_cpu": 8})
        self.assertEqual(WDL.values_to_json(outputs), {"out": "one"})
        self.assertEqual(self.RecordingContainer.run_count, 2)


class TestOverrideNameValidation(unittest.TestCase):
    """
    Overrides supplied under the requirements/runtime/hints namespaces name
    keys the task could have declared in the corresponding section, so their
    names must be identifiers (a letter, followed by letters, digits, and
    underscores) -- the grammar's rule for source-declared keys. Invalid
    names are input errors at launch-input parsing, at workflow startup,
    and in the raw-bindings (Python API) path -- never a downstream
    TypeError (a "_message" override name otherwise collides with the
    structured-logging constructor when the values are logged).
    """

    class RecordingContainer(TaskContainer):
        # most recent instance, kept on the class because run_local_task
        # instantiates the container itself
        last_instance = None
        # number of task commands actually run, across all instances
        run_count = 0

        @classmethod
        def global_init(cls, cfg, logger):
            pass

        @classmethod
        def detect_resource_limits(cls, cfg, logger):
            # generous, so process_runtime() doesn't adjust values to them
            return {"cpu": 1024, "mem_bytes": 1 << 40}

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            type(self).last_instance = self

        def _run(self, logger, terminating, command):
            type(self).run_count += 1
            return 0

    TASK_WDL = """version 1.2
    task t {
        command <<< echo hello >>>
        output { String out = "done" }
        hints { max_cpu: 2 }
    }
    """

    WORKFLOW_WDL = """version 1.2
    task t1 {
        command <<< echo one >>>
        output { String out = "one" }
    }
    task t2 {
        input { String s }
        command <<< echo ~{s} >>>
        output { String out = s }
        hints { max_cpu: 2 }
    }
    workflow wf {
        call t1
        call t2 {
            input: s = t1.out
        }
        output {
            String out = t2.out
        }
    }
    """

    def setUp(self):
        self._dir = tempfile.mkdtemp(prefix="miniwdl_test_override_names_")
        self._logger = logging.getLogger(self.id())
        self.RecordingContainer.last_instance = None
        self.RecordingContainer.run_count = 0
        self._cfg = WDL.runtime.config.Loader(self._logger, [])
        self._cfg.override({"scheduler": {"container_backend": "override_name_test"}})
        WDL.runtime.task_container._backends["override_name_test"] = self.RecordingContainer
        self.addCleanup(WDL.runtime.task_container._backends.pop, "override_name_test", None)

    def tearDown(self):
        shutil.rmtree(self._dir)

    def _task(self):
        doc = WDL.parse_document(self.TASK_WDL)
        doc.typecheck()
        return doc.tasks[0]

    def test_launch_inputs_reject_invalid_override_names(self):
        # every non-identifier shape is an input error at launch-input
        # parsing, in all three override namespaces
        task = self._task()
        for namespace in ("requirements", "runtime", "hints"):
            for name in ("_message", "9cpu", "foo.bar", "foo-bar", "bad name", ""):
                key = f"t.{namespace}.{name}"
                with self.assertRaises(WDL.Error.InputError, msg=key) as ctx:
                    WDL.values_from_json(
                        {key: 1},
                        task.available_inputs,
                        task.required_inputs,
                        namespace="t",
                    )
                if name:
                    self.assertIn(name, str(ctx.exception), msg=key)

    def test_launch_inputs_accept_valid_override_names(self):
        # identifiers with digits/underscores after the first letter are
        # accepted as overrides in all three namespaces
        task = self._task()
        inputs = WDL.values_from_json(
            {
                "t.runtime.cpu": 2,
                "t.runtime.mem_GB2": "4 GB",
                "t.requirements.max_retries9": 1,
                "t.hints.max_cpu": 4,
                "t.hints.x": True,
            },
            task.available_inputs,
            task.required_inputs,
            namespace="t",
        )
        self.assertEqual(inputs["runtime.cpu"], WDL.Value.Int(2))
        self.assertEqual(inputs["hints.max_cpu"], WDL.Value.Int(4))

    def test_raw_bindings_reject_invalid_override_names(self):
        # inputs built through the Python API, bypassing launch-input
        # parsing, are rejected by run_local_task before anything runs --
        # including the "_message" names that otherwise crash the
        # structured-logging call inside process_runtime()/process_hints()
        task = self._task()
        for name in (
            "runtime._message",
            "runtime.foo.bar",
            "requirements.9cpu",
            "hints._message",
        ):
            inputs = Env.Bindings().bind(name, WDL.Value.Int(1))
            with self.assertRaises(WDL.runtime.RunFailed, msg=name) as ctx:
                WDL.runtime.run_local_task(
                    self._cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()]
                )
            self.assertIsInstance(ctx.exception.__cause__, WDL.Error.InputError, msg=name)
            self.assertIn(name.split(".", 1)[1], str(ctx.exception.__cause__), msg=name)
        self.assertIsNone(self.RecordingContainer.last_instance)
        self.assertEqual(self.RecordingContainer.run_count, 0)

    def test_workflow_startup_rejects_invalid_override_names(self):
        # a bad override for t2 is rejected at workflow startup, before t1
        # (or any task) runs -- for runtime and hints overrides alike
        doc = WDL.parse_document(self.WORKFLOW_WDL)
        doc.typecheck()
        wf = doc.workflow
        for name in ("t2.runtime._message", "t2.hints._message"):
            inputs = Env.Bindings().bind(name, WDL.Value.Int(1))
            with self.assertRaises(WDL.Error.InputError, msg=name):
                WDL.runtime.workflow.run_local_workflow(
                    self._cfg, wf, inputs, run_dir=self._dir
                )
            self.assertIsNone(self.RecordingContainer.last_instance)
            self.assertEqual(self.RecordingContainer.run_count, 0)

    def test_workflow_startup_rejects_invalid_override_name_in_subworkflow(self):
        # the startup validation recurses into subworkflows for runtime
        # overrides as it does for hint overrides
        with open(os.path.join(self._dir, "lib.wdl"), "w") as f:
            f.write(
                """version 1.2
                task hinted {
                    command <<< echo hello >>>
                    output { String out = "done" }
                }
                workflow sub {
                    call hinted
                    output { String out = hinted.out }
                }
                """
            )
        with open(os.path.join(self._dir, "main.wdl"), "w") as f:
            f.write(
                """version 1.2
                import "lib.wdl" as lib
                workflow wf {
                    call lib.sub as sub
                    output { String out = sub.out }
                }
                """
            )
        doc = WDL.load(os.path.join(self._dir, "main.wdl"))  # (load typechecks)
        wf = doc.workflow
        inputs = Env.Bindings().bind("sub.hinted.runtime._message", WDL.Value.Int(1))
        with self.assertRaises(WDL.Error.InputError):
            WDL.runtime.workflow.run_local_workflow(self._cfg, wf, inputs, run_dir=self._dir)
        self.assertIsNone(self.RecordingContainer.last_instance)
        self.assertEqual(self.RecordingContainer.run_count, 0)

    def test_valid_overrides_run_end_to_end(self):
        # positive control: valid override names (including digits and
        # underscores after the first letter) are delivered as usual
        task = self._task()
        inputs = WDL.values_from_json(
            {
                "t.runtime.cpu": 2,
                "t.hints.max_cpu": 4,
                "t.hints.custom_1": "x",
            },
            task.available_inputs,
            task.required_inputs,
            namespace="t",
        )
        _, outputs = WDL.runtime.run_local_task(
            self._cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()]
        )
        self.assertEqual(WDL.values_to_json(outputs), {"out": "done"})
        container = self.RecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.hints_values["max_cpu"], WDL.Value.Int(4))
        self.assertEqual(container.hints_values["custom_1"], WDL.Value.String("x"))
        self.assertEqual(container.runtime_values["cpu"], 2)

    def test_structured_log_message_accepts_self_field(self):
        # "self" is a valid override name (an identifier), so it must be
        # usable as a structured-logging field name: the message
        # constructor's parameters are positional-only, so such fields land
        # in the keyword arguments instead of colliding with them
        msg = WDL._util.StructuredLogMessage("hello", self="x", _message="y")
        self.assertEqual(msg.message, "hello")
        self.assertEqual(msg.kwargs, {"self": "x", "_message": "y"})

    def test_self_named_overrides_run_end_to_end(self):
        # overrides named "self" are delivered like any other; logging the
        # evaluated runtime/hint values -- which expands their names into
        # the structured-logging constructor -- must not raise TypeError
        task = self._task()
        inputs = WDL.values_from_json(
            {
                "t.runtime.self": 2,
                "t.hints.self": 1,
            },
            task.available_inputs,
            task.required_inputs,
            namespace="t",
        )
        _, outputs = WDL.runtime.run_local_task(
            self._cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()]
        )
        self.assertEqual(WDL.values_to_json(outputs), {"out": "done"})
        container = self.RecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.hints_values["self"], WDL.Value.Int(1))

    def test_plugin_substituted_inputs_validated(self):
        # inputs a plugin substitutes are validated on receipt, like the
        # original inputs: an invalid override name among the substitutes is
        # rejected before the task runs (previously this relied on the
        # evaluators repeating the checks on every attempt)
        task = self._task()
        bad_inputs = WDL.Env.Bindings().bind("hints._message", WDL.Value.String("x"))

        def substituting_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv["inputs"] = bad_inputs
            recv = yield recv
            recv = yield recv
            yield recv

        inputs = WDL.values_from_json(
            {}, task.available_inputs, task.required_inputs, namespace="t"
        )
        with self.assertRaises(WDL.runtime.RunFailed) as ctx:
            WDL.runtime.run_local_task(
                self._cfg,
                task,
                inputs,
                run_dir=self._dir,
                logger_prefix=[self.id()],
                _plugins=[substituting_plugin],
            )
        self.assertIsInstance(ctx.exception.__cause__, WDL.Error.InputError)
        self.assertEqual(self.RecordingContainer.run_count, 0)


class TestPerAttemptEvaluation(unittest.TestCase):
    """
    Requirements and hints are (re)evaluated before each task attempt, with
    process_runtime() and process_hints() called before each attempt;
    runtime_values is rebuilt on each call, and the retry budget comes from the
    first attempt's evaluation. In WDL 1.3 (version development) the
    expressions can use the pre-evaluation task.attempt and task.previous.
    """

    class AttemptRecordingContainer(TaskContainer):
        # most recent instance, kept on the class because run_local_task
        # instantiates the container itself
        last_instance = None
        # number of task commands actually run, across all instances
        run_count = 0
        # _run() fails while run_count <= fail_until
        fail_until = 0

        @classmethod
        def global_init(cls, cfg, logger):
            pass

        @classmethod
        def detect_resource_limits(cls, cfg, logger):
            return {"cpu": 1024, "mem_bytes": 1 << 40}

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.events = []  # ("runtime"|"hints", delivered dict) in call order
            self.struct_at_run = []  # (attempt, previous memory) per command run
            self.runtime_values_at_run = []
            self.commands_at_run = []  # rendered command per command run
            type(self).last_instance = self

        def process_runtime(self, logger, runtime_eval):
            self.events.append(("runtime", dict(runtime_eval)))
            super().process_runtime(logger, runtime_eval)
            if len([e for e in self.events if e[0] == "runtime"]) == 1:
                # marker set only while processing the first attempt; it must
                # not leak into later attempts' runtime_values
                self.runtime_values["first_attempt_only"] = True

        def process_hints(self, logger, hints_eval):
            self.events.append(("hints", dict(hints_eval)))
            super().process_hints(logger, hints_eval)

        def _run(self, logger, terminating, command):
            type(self).run_count += 1
            struct = self.task_runtime_info_struct
            previous_memory = None
            if struct is not None and "previous" in struct.value:
                previous_memory = struct.value["previous"].value["memory"]
                previous_memory = (
                    None if isinstance(previous_memory, WDL.Value.Null) else previous_memory.value
                )
            self.struct_at_run.append(
                (
                    struct.value["attempt"].value if struct is not None else None,
                    previous_memory,
                )
            )
            self.runtime_values_at_run.append(dict(self.runtime_values))
            self.commands_at_run.append(command)
            return 1 if type(self).run_count <= type(self).fail_until else 0

    def setUp(self):
        self._dir = tempfile.mkdtemp(prefix="miniwdl_test_attempts_")
        self._logger = logging.getLogger(self.id())
        self.AttemptRecordingContainer.last_instance = None
        self.AttemptRecordingContainer.run_count = 0
        self.AttemptRecordingContainer.fail_until = 0
        self._cfg = WDL.runtime.config.Loader(self._logger, [])
        self._cfg.override({"scheduler": {"container_backend": "attempt_recording_test"}})
        WDL.runtime.task_container._backends["attempt_recording_test"] = (
            self.AttemptRecordingContainer
        )
        self.addCleanup(
            WDL.runtime.task_container._backends.pop, "attempt_recording_test", None
        )

    def tearDown(self):
        shutil.rmtree(self._dir)

    def _run_with_container(self, container_cls, wdl, plugins=None):
        # run a task on a one-off registered subclass of the recording
        # container backend; returns the outputs as JSON
        backend = "attempt_recording_custom_" + container_cls.__name__
        WDL.runtime.task_container._backends[backend] = container_cls
        self.addCleanup(WDL.runtime.task_container._backends.pop, backend, None)
        cfg = WDL.runtime.config.Loader(self._logger, [])
        cfg.override({"scheduler": {"container_backend": backend}})
        doc = WDL.parse_document(wdl)
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            {}, task.available_inputs, task.required_inputs, namespace=task.name
        )
        _, outputs = WDL.runtime.run_local_task(
            cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()], _plugins=plugins
        )
        return WDL.values_to_json(outputs)

    def _run_task(self, wdl, plugins=None, inputs_json=None):
        doc = WDL.parse_document(wdl)
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            inputs_json or {}, task.available_inputs, task.required_inputs, namespace=task.name
        )
        _, outputs = WDL.runtime.run_local_task(
            self._cfg,
            task,
            inputs,
            run_dir=self._dir,
            logger_prefix=[self.id()],
            _plugins=plugins,
        )
        return WDL.values_to_json(outputs)

    def test_per_attempt_values_development(self):
        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task retrying {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements {
                    memory: 256 * (2 ** task.attempt)
                    max_retries: 2
                }
                hints {
                    max_memory: 256 * (2 ** task.attempt)
                    prev_memory: select_first([task.previous.memory, -1])
                }
            }
            """
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        # both hooks called once per attempt, runtime before hints
        self.assertEqual(
            [kind for kind, _ in container.events],
            ["runtime", "hints", "runtime", "hints"],
        )
        runtime_evals = [d for kind, d in container.events if kind == "runtime"]
        self.assertEqual(
            [d["memory"] for d in runtime_evals],
            [WDL.Value.Int(256), WDL.Value.Int(512)],
        )
        self.assertEqual(
            [d for kind, d in container.events if kind == "hints"],
            [
                {"max_memory": WDL.Value.Int(256), "prev_memory": WDL.Value.Int(-1)},
                {"max_memory": WDL.Value.Int(512), "prev_memory": WDL.Value.Int(256)},
            ],
        )
        # the task.* struct reflects the current attempt; task.previous is
        # all-None on the first attempt, then carries the previous attempt's
        # computed requirements
        self.assertEqual(container.struct_at_run, [(0, None), (1, 256)])
        # runtime_values rebuilt per attempt: the fresh memory reservation is
        # in place, and the first attempt's marker didn't carry over
        self.assertEqual(container.runtime_values_at_run[0]["memory_reservation"], 256)
        self.assertIn("first_attempt_only", container.runtime_values_at_run[0])
        self.assertEqual(container.runtime_values_at_run[1]["memory_reservation"], 512)
        self.assertNotIn("first_attempt_only", container.runtime_values_at_run[1])
        self.assertEqual(self.AttemptRecordingContainer.run_count, 2)

    def test_max_retries_from_first_attempt(self):
        self.AttemptRecordingContainer.fail_until = 2
        outputs = self._run_task(
            """version development
            task retry_budget {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements {
                    max_retries: 2 - task.attempt
                }
            }
            """
        )
        self.assertEqual(outputs, {"out": "done"})
        # the first attempt's evaluation allows two retries; the budget isn't
        # re-read from later attempts' evaluations (which allow fewer)
        self.assertEqual(self.AttemptRecordingContainer.run_count, 3)

    @staticmethod
    def _command_changing_plugin(cfg, logger, task, run_id, run_dir, **recv):
        recv = yield recv
        recv["command"] += "\n# changed by plugin"
        recv = yield recv
        yield recv

    def test_plugin_changed_command_retries_with_invariant_task_member(self):
        # a plugin-changed command may still retry when the command references
        # only task members whose values cannot change between attempts
        # (task.name): the retry guard covers only retry-varying references
        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task retrying {
                command <<< echo ~{task.name} >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[self._command_changing_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        self.assertEqual(self.AttemptRecordingContainer.run_count, 2)

    def test_plugin_changed_command_cannot_retry_with_task_previous(self):
        # ...but not when the command references a retry-varying member:
        # the plugin-changed command can't be re-evaluated for the retry
        self.AttemptRecordingContainer.fail_until = 1
        with self.assertRaises(WDL.runtime.RunFailed) as ctx:
            self._run_task(
                """version development
                task retrying {
                    command <<< echo ~{select_first([task.previous.memory, -1])} >>>
                    output { String out = "done" }
                    requirements {
                        memory: 256
                        max_retries: 1
                    }
                }
                """,
                plugins=[self._command_changing_plugin],
            )
        self.assertIsInstance(ctx.exception.__cause__, WDL.Error.RuntimeError)
        self.assertIn("task.previous", str(ctx.exception.__cause__))
        self.assertEqual(self.AttemptRecordingContainer.run_count, 1)

    def test_plugin_edit_to_attempt_invariant_value_persists_on_retry(self):
        # a plugin that processes the task's inputs, command, and outputs
        # changes a runtime value whose expression doesn't reference the
        # attempt context: the value would re-evaluate identically on the
        # retry, so the plugin's first-attempt value is reapplied after
        # the retry refresh and the retry runs with the edited value
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["memory_reservation"] = 424242
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        with self.assertLogs(self._logger, level="WARNING") as logs:
            outputs = self._run_task(
                """version development
                task invariant_edit {
                    command <<< echo hi >>>
                    output { String out = "done" }
                    requirements {
                        memory: 256
                        max_retries: 1
                    }
                }
                """,
                plugins=[my_plugin],
            )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(
            [rv["memory_reservation"] for rv in container.runtime_values_at_run],
            [424242, 424242],
        )
        self.assertEqual(self.AttemptRecordingContainer.run_count, 2)
        # nothing was discarded, so no discard warning is logged
        self.assertFalse(any("not reapplied" in o for o in logs.output))

    def test_plugin_edit_to_attempt_dependent_value_fails_retry(self):
        # a plugin changes a runtime value whose expression references
        # the attempt context: the retry would re-evaluate the expression
        # (discarding the edit), and the edited value can't be carried
        # into the re-evaluation, so the retry fails instead of running
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["memory_reservation"] = 424242
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        with self.assertRaises(WDL.runtime.RunFailed) as ctx:
            self._run_task(
                """version development
                task dependent_edit {
                    command <<< echo hi >>>
                    output { String out = "done" }
                    requirements {
                        memory: 256 * (2 ** task.attempt)
                        max_retries: 1
                    }
                }
                """,
                plugins=[my_plugin],
            )
        self.assertIsInstance(ctx.exception.__cause__, WDL.Error.RuntimeError)
        self.assertIn("memory_reservation", str(ctx.exception.__cause__))
        # the retry never ran
        self.assertEqual(self.AttemptRecordingContainer.run_count, 1)

    def test_plugin_edit_persists_only_for_attempt_invariant_values(self):
        # the attempt context is referenced only by the memory expression;
        # the plugin edits cpu instead: the retry proceeds, cpu keeps the
        # plugin's value, and memory re-evaluates for the new attempt
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["cpu"] = 7
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task mixed_edit {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements {
                    memory: 256 * (2 ** task.attempt)
                    cpu: 2
                    max_retries: 1
                }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(
            [(rv["cpu"], rv["memory_reservation"]) for rv in container.runtime_values_at_run],
            [(7, 256), (7, 512)],
        )
        self.assertEqual(self.AttemptRecordingContainer.run_count, 2)

    def test_plugin_runtime_edits_persist_on_retry(self):
        # a plugin that processes the task's inputs, command, and outputs
        # (the "task" entry-point plugin kind; not a container backend)
        # processes the command and container only on the first attempt,
        # but its edits to attempt-invariant runtime values -- an added
        # entry, a changed entry, and a removed entry alike -- are
        # reapplied after the retry refresh rebuilds runtime_values, so
        # the retry runs with the edited values
        class PlantingContainer(self.AttemptRecordingContainer):
            def process_runtime(self, logger, runtime_eval):
                super().process_runtime(logger, runtime_eval)
                # planted on every attempt, so only the plugin patch can
                # keep it removed on the retry
                self.runtime_values["planted"] = "original"

        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["plugin_marker"] = "kept"
            recv["container"].runtime_values["memory_reservation"] = 424242
            del recv["container"].runtime_values["planted"]
            recv = yield recv
            yield recv

        PlantingContainer.run_count = 0
        PlantingContainer.fail_until = 1
        outputs = self._run_with_container(
            PlantingContainer,
            """version development
            task retrying {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements {
                    memory: 256
                    max_retries: 1
                }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        container = PlantingContainer.last_instance
        self.assertIsNotNone(container)
        # both attempts ran with the plugin's values in place (and the
        # entry it removed still gone, although the backend replanted it
        # during the retry refresh)
        for rv in container.runtime_values_at_run:
            self.assertEqual(rv["plugin_marker"], "kept")
            self.assertEqual(rv["memory_reservation"], 424242)
            self.assertNotIn("planted", rv)
        self.assertEqual(PlantingContainer.run_count, 2)

    def test_task_previous_unaffected_by_persisting_plugin_edit(self):
        # across three attempts: the plugin's edit to an attempt-invariant
        # entry persists on every attempt, while the attempt-dependent
        # memory requirement re-evaluates per attempt and task.previous
        # keeps exposing the attempts' evaluated requirements (never the
        # plugin's values)
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["plugin_marker"] = "kept"
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 99
        with self.assertRaises(WDL.runtime.RunFailed):
            self._run_task(
                """version development
                task edited {
                    command <<< echo hi >>>
                    output { String out = "done" }
                    requirements {
                        memory: 256 * (2 ** task.attempt)
                        max_retries: 2
                    }
                }
                """,
                plugins=[my_plugin],
            )
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(
            [rv["memory_reservation"] for rv in container.runtime_values_at_run],
            [256, 512, 1024],
        )
        self.assertEqual(
            [rv["plugin_marker"] for rv in container.runtime_values_at_run],
            ["kept", "kept", "kept"],
        )
        self.assertEqual(container.struct_at_run, [(0, None), (1, 256), (2, 512)])
        self.assertEqual(self.AttemptRecordingContainer.run_count, 3)

    def test_plugin_in_place_runtime_edit_applies_to_first_attempt_only(self):
        # a plugin may edit a nested runtime value in place (here the env
        # dict, without rebinding the top-level key). The shallow
        # name/value comparison used to detect edits can't see an in-place
        # nested edit -- the documented limit of the detection -- so it is
        # neither reapplied on the retry (the refresh rebuilds the value)
        # nor treated as an edit to an attempt-dependent value.
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["env"]["PLUGIN_MARKER"] = "1"
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task in_place {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.runtime_values_at_run[0]["env"].get("PLUGIN_MARKER"), "1")
        self.assertNotIn("PLUGIN_MARKER", container.runtime_values_at_run[1]["env"])

    def test_command_and_outputs_observe_attempt_and_previous(self):
        # across three attempts the command is re-rendered with each attempt's
        # task.attempt and task.previous; the output section then observes the
        # final attempt's task.previous -- the requirements computed for the
        # attempt before it (the successful attempt itself is never snapshotted)
        self.AttemptRecordingContainer.fail_until = 2
        outputs = self._run_task(
            """version development
            task observing {
                command <<<
                    echo ~{task.attempt} ~{select_first([task.previous.memory, 0])}
                >>>
                output {
                    Int prev_memory = select_first([task.previous.memory, -1])
                }
                requirements {
                    memory: 256 * (2 ** task.attempt)
                    max_retries: 2
                }
            }
            """
        )
        self.assertEqual(outputs, {"prev_memory": 512})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(
            [c.split() for c in container.commands_at_run],
            [["echo", "0", "0"], ["echo", "1", "256"], ["echo", "2", "512"]],
        )
        self.assertEqual(self.AttemptRecordingContainer.run_count, 3)

    def test_refresh_failure_aborts_without_running_command(self):
        # if re-evaluating the requirements for a retry attempt fails, the run
        # fails at that point; the command isn't run again
        self.AttemptRecordingContainer.fail_until = 1
        with self.assertRaises(WDL.runtime.RunFailed) as ctx:
            self._run_task(
                """version development
                task refresh_fails {
                    command <<< echo hi >>>
                    output { String out = "done" }
                    requirements {
                        memory: 256 / (1 - task.attempt)
                        max_retries: 1
                    }
                }
                """
            )
        self.assertIsInstance(ctx.exception.__cause__, WDL.Error.EvalError)
        self.assertEqual(self.AttemptRecordingContainer.run_count, 1)

    def test_opaque_runtime_value_tolerated(self):
        # a backend may keep opaque objects (e.g. a lock) in runtime_values;
        # nothing in the retry machinery copies or walks them -- the
        # plugin-edit detection compares the lock only to itself, and the
        # patch that reapplies edits holds references only -- while a
        # plugin's added entry persists across the retry
        class LockContainer(self.AttemptRecordingContainer):
            def process_runtime(self, logger, runtime_eval):
                super().process_runtime(logger, runtime_eval)
                self.runtime_values["opaque_lock"] = threading.Lock()

        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["memory_reservation"] = 424242
            recv = yield recv
            yield recv

        LockContainer.run_count = 0
        LockContainer.fail_until = 1
        outputs = self._run_with_container(
            LockContainer,
            """version development
            task with_lock {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        self.assertEqual(LockContainer.run_count, 2)
        container = LockContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.runtime_values_at_run[0]["memory_reservation"], 424242)
        self.assertEqual(container.runtime_values_at_run[1]["memory_reservation"], 424242)

    def test_plugin_added_entries_persist_on_retry(self):
        # entries a plugin adds to runtime_values -- here one holding a
        # lock, alongside a plain value edit -- are attempt-invariant, so
        # they're reapplied after the retry refresh: the retry's values
        # contain both, the added entry as the very same object (the patch
        # holds a reference; nothing copies or walks it)
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["opaque_new"] = {
                "lock": threading.Lock(),
                "state": [],
            }
            recv["container"].runtime_values["memory_reservation"] = 424242
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task opaque_added {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertIn("opaque_new", container.runtime_values_at_run[0])
        self.assertIs(
            container.runtime_values_at_run[1]["opaque_new"],
            container.runtime_values_at_run[0]["opaque_new"],
        )
        self.assertEqual(container.runtime_values_at_run[0]["memory_reservation"], 424242)
        self.assertEqual(container.runtime_values_at_run[1]["memory_reservation"], 424242)

    def test_plugin_added_exotic_entries_persist_on_retry(self):
        # entries that merely *look* like plain data: a list subclass
        # (which could override copying/equality), a cyclic list, and an
        # over-deep tree. The edit detection compares only top-level names
        # and values, so it detects these by name without walking them --
        # no crash, no hang -- and the patch reapplies them on the retry
        # by reference, again without walking them.
        class ListSubclass(list):
            pass

        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            cyclic = []
            cyclic.append(cyclic)
            deep = current = []
            for _ in range(200):
                nxt = []
                current.append(nxt)
                current = nxt
            recv["container"].runtime_values["subclassed"] = ListSubclass([1, 2, 3])
            recv["container"].runtime_values["cyclic"] = cyclic
            recv["container"].runtime_values["deep"] = deep
            recv["container"].runtime_values["memory_reservation"] = 424242
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task exotic {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        for key in ("subclassed", "cyclic", "deep"):
            self.assertIn(key, container.runtime_values_at_run[0])
            self.assertIs(
                container.runtime_values_at_run[1][key],
                container.runtime_values_at_run[0][key],
            )
        self.assertEqual(container.runtime_values_at_run[0]["memory_reservation"], 424242)
        self.assertEqual(container.runtime_values_at_run[1]["memory_reservation"], 424242)

    def test_plugin_replaced_entry_with_hostile_equality_detected(self):
        # the edit detection compares non-scalar values by identity, never
        # invoking their own equality: a plugin replacing an existing entry
        # with an object whose __eq__ raises is detected as a rebinding,
        # the run proceeds, and the replacement persists on the retry
        class HostileEq:
            def __eq__(self, other):
                raise AssertionError("a value's own equality must not be invoked")

        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["first_attempt_only"] = HostileEq()
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task hostile {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        self.assertEqual(self.AttemptRecordingContainer.run_count, 2)
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertIsInstance(
            container.runtime_values_at_run[0]["first_attempt_only"], HostileEq
        )
        self.assertIs(
            container.runtime_values_at_run[1]["first_attempt_only"],
            container.runtime_values_at_run[0]["first_attempt_only"],
        )

    def test_plugin_replaced_opaque_entry_with_raising_metaclass_equality(self):
        # the edit detection must not invoke equality even to classify a
        # value by type (a tuple-membership check would): an existing
        # entry holding an opaque value whose metaclass __eq__ raises,
        # replaced by the plugin, is detected as a rebinding, the run
        # proceeds, and the replacement persists on the retry
        class RaisingEqMeta(type):
            __hash__ = type.__hash__

            def __eq__(cls, other):
                raise AssertionError("metaclass equality must not be invoked")

        class OpaqueValue(metaclass=RaisingEqMeta):
            pass

        orig_process_runtime = self.AttemptRecordingContainer.process_runtime

        def planting_process_runtime(self, logger, runtime_eval):
            orig_process_runtime(self, logger, runtime_eval)
            self.runtime_values.setdefault("opaque_entry", OpaqueValue())

        self.AttemptRecordingContainer.process_runtime = planting_process_runtime
        self.addCleanup(
            setattr,
            self.AttemptRecordingContainer,
            "process_runtime",
            orig_process_runtime,
        )

        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["opaque_entry"] = "replaced"
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task opaque {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        self.assertEqual(self.AttemptRecordingContainer.run_count, 2)
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.runtime_values_at_run[0]["opaque_entry"], "replaced")
        self.assertEqual(container.runtime_values_at_run[1]["opaque_entry"], "replaced")

    def test_plugin_added_large_entries_persist_on_retry(self):
        # a shared (DAG-shaped) entry: 21 small lists whose expanded tree
        # has ~2**20 leaves, plus a wide list entry. The edit detection is
        # by top-level name only, so it never enumerates the entries; the
        # patch likewise reapplies them by reference on the retry.
        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            shared = ["leaf"]
            for _ in range(20):
                shared = [shared, shared]
            recv["container"].runtime_values["dag"] = shared
            recv["container"].runtime_values["wide"] = list(range(20_000))
            recv["container"].runtime_values["memory_reservation"] = 424242
            recv = yield recv
            yield recv

        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task dagged {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        for key in ("dag", "wide"):
            self.assertIn(key, container.runtime_values_at_run[0])
            self.assertIs(
                container.runtime_values_at_run[1][key],
                container.runtime_values_at_run[0][key],
            )
        self.assertEqual(container.runtime_values_at_run[0]["memory_reservation"], 424242)
        self.assertEqual(container.runtime_values_at_run[1]["memory_reservation"], 424242)

    def test_backend_opaque_value_fresh_per_attempt(self):
        # a backend keeping an identity-compared token in runtime_values:
        # each attempt keeps its own token (set by its process_runtime);
        # the retry machinery must not mistake the untouched token for a
        # plugin edit, nor substitute a stale copy of it (the patch covers
        # only the entries the plugin actually edited). Checked with a
        # plugin present (so edit detection runs) and with no plugin at all
        # (detection skipped); the plugin's own edit persists on the retry.
        class TokenContainer(self.AttemptRecordingContainer):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.tokens = []

            def process_runtime(self, logger, runtime_eval):
                super().process_runtime(logger, runtime_eval)
                token = object()
                self.tokens.append(token)
                self.runtime_values["backend_token"] = token

        def editing_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["memory_reservation"] = 424242
            recv = yield recv
            yield recv

        wdl = """version development
        task tokenized {
            command <<< echo hi >>>
            output { String out = "done" }
            requirements { max_retries: 1 }
        }
        """
        for plugins in (None, [editing_plugin]):
            TokenContainer.run_count = 0
            TokenContainer.fail_until = 1
            TokenContainer.last_instance = None
            outputs = self._run_with_container(TokenContainer, wdl, plugins=plugins)
            self.assertEqual(outputs, {"out": "done"})
            self.assertEqual(TokenContainer.run_count, 2)
            container = TokenContainer.last_instance
            self.assertIsNotNone(container)
            self.assertEqual(len(container.tokens), 2)
            for i, rv in enumerate(container.runtime_values_at_run):
                self.assertIs(rv["backend_token"], container.tokens[i])
            if plugins:
                # the plugin's added entry persists on the retry, while the
                # backend's untouched token (the same object before and
                # after the plugin stage, so not an edit) stays the fresh
                # per-attempt one asserted just above
                self.assertEqual(
                    container.runtime_values_at_run[0]["memory_reservation"], 424242
                )
                self.assertEqual(
                    container.runtime_values_at_run[1]["memory_reservation"], 424242
                )

    def test_plugin_edit_persists_backend_mutation_does_not_leak(self):
        # the plugin's first-attempt env replacement is reapplied after
        # each retry refresh, so every attempt runs with it. The backend's
        # own scratch entry -- replanted by its process_runtime on each
        # attempt and never touched by the plugin -- is rebuilt fresh, so
        # the in-place mutation it makes during one attempt doesn't leak
        # into the next.
        class MutatingContainer(self.AttemptRecordingContainer):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.env_at_run = []
                self.scratch_at_run = []

            def process_runtime(self, logger, runtime_eval):
                super().process_runtime(logger, runtime_eval)
                self.runtime_values["backend_scratch"] = {}

            def _run(self, logger, terminating, command):
                ans = super()._run(logger, terminating, command)
                self.env_at_run.append(copy.deepcopy(self.runtime_values.get("env")))
                self.scratch_at_run.append(
                    copy.deepcopy(self.runtime_values.get("backend_scratch"))
                )
                self.runtime_values["backend_scratch"]["BACKEND_MUTATION"] = "x"
                return ans

        def my_plugin(cfg, logger, task, run_id, run_dir, **recv):
            recv = yield recv
            recv["container"].runtime_values["env"] = {"PLUGIN": "1"}
            recv = yield recv
            yield recv

        MutatingContainer.run_count = 0
        MutatingContainer.fail_until = 2
        outputs = self._run_with_container(
            MutatingContainer,
            """version development
            task mutated {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 2 }
            }
            """,
            plugins=[my_plugin],
        )
        self.assertEqual(outputs, {"out": "done"})
        self.assertEqual(MutatingContainer.run_count, 3)
        container = MutatingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(container.env_at_run, [{"PLUGIN": "1"}] * 3)
        self.assertEqual(container.scratch_at_run, [{}] * 3)

    def test_backend_builder_placeholder_attempt(self):
        # the struct builder contract allows a backend to supply the task
        # runtime info struct with a placeholder attempt, relying on the
        # runner to set the counter; preparation does so, so the command
        # still observes each attempt's own counter on retries
        class PlaceholderAttemptContainer(self.AttemptRecordingContainer):
            def build_task_runtime_info_struct(self, logger, run_id, task):
                super().build_task_runtime_info_struct(logger, run_id, task)
                self.update_task_runtime_info_struct(attempt=WDL.Value.Int(0))

        PlaceholderAttemptContainer.run_count = 0
        PlaceholderAttemptContainer.fail_until = 1
        outputs = self._run_with_container(
            PlaceholderAttemptContainer,
            """version development
            task placeholder {
                command <<<
                    echo ~{task.attempt}
                >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """,
        )
        self.assertEqual(outputs, {"out": "done"})
        container = PlaceholderAttemptContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(
            [c.split() for c in container.commands_at_run], [["echo", "0"], ["echo", "1"]]
        )

    def test_hint_override_suppresses_failing_expression_on_retry(self):
        # a hint override replaces the hint's expression on every attempt,
        # including the retry refresh: this expression would fail on
        # attempt >= 1, but it's never evaluated
        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version development
            task hinted_retry {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
                hints {
                    risky: 10 / (1 - task.attempt)
                }
            }
            """,
            inputs_json={"hinted_retry.hints.risky": 5},
        )
        self.assertEqual(outputs, {"out": "done"})
        self.assertEqual(self.AttemptRecordingContainer.run_count, 2)
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        hints_evals = [d for kind, d in container.events if kind == "hints"]
        self.assertEqual([d["risky"] for d in hints_evals], [WDL.Value.Int(5), WDL.Value.Int(5)])

    def test_per_attempt_hooks_wdl12(self):
        self.AttemptRecordingContainer.fail_until = 1
        outputs = self._run_task(
            """version 1.2
            task retrying12 {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements {
                    max_retries: 1
                }
                hints {
                    max_cpu: 4
                }
            }
            """
        )
        self.assertEqual(outputs, {"out": "done"})
        container = self.AttemptRecordingContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(
            [kind for kind, _ in container.events],
            ["runtime", "hints", "runtime", "hints"],
        )
        self.assertEqual(
            [d for kind, d in container.events if kind == "hints"],
            [{"max_cpu": WDL.Value.Int(4)}] * 2,
        )
        self.assertEqual(container.struct_at_run, [(0, None), (1, None)])

    class PreSuperContainer(AttemptRecordingContainer):
        def process_runtime(self, logger, runtime_eval):
            # an entry written before invoking the base version must survive
            # it: the runner clears runtime_values before dispatching each
            # attempt, not inside the base version
            self.runtime_values["pre_super"] = "kept"
            super().process_runtime(logger, runtime_eval)

    def test_process_runtime_pre_super_values_survive(self):
        WDL.runtime.task_container._backends["pre_super_test"] = self.PreSuperContainer
        self.addCleanup(WDL.runtime.task_container._backends.pop, "pre_super_test", None)
        self.PreSuperContainer.last_instance = None
        self.PreSuperContainer.run_count = 0
        self.PreSuperContainer.fail_until = 1
        cfg = WDL.runtime.config.Loader(self._logger, [])
        cfg.override({"scheduler": {"container_backend": "pre_super_test"}})
        doc = WDL.parse_document(
            """version development
            task retrying {
                command <<< echo hi >>>
                output { String out = "done" }
                requirements { max_retries: 1 }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            {}, task.available_inputs, task.required_inputs, namespace=task.name
        )
        WDL.runtime.run_local_task(cfg, task, inputs, run_dir=self._dir, logger_prefix=[self.id()])
        container = self.PreSuperContainer.last_instance
        self.assertIsNotNone(container)
        self.assertEqual(self.PreSuperContainer.run_count, 2)
        self.assertEqual(
            [d.get("pre_super") for d in container.runtime_values_at_run],
            ["kept", "kept"],
        )


class TestHintsEval(unittest.TestCase):
    def _eval(self, task, inputs, env, stdlib):
        return _eval_task_hints(task, inputs, env, stdlib)

    def test_eval_end_to_end(self):
        # declared hints evaluate in the task input environment, a JSON
        # override supersedes its top-level key, and an inputs block
        # evaluates to a Struct of Object (its kind follows from the key)
        doc = WDL.parse_document(
            """version 1.2
            task test_hints {
                input {
                    File foo
                }
                command <<<
                wc -l < ~{foo}
                >>>
                output {
                    Int num_lines = read_int(stdout())
                }
                requirements {
                    container: "ubuntu:latest"
                }
                hints {
                    max_memory: "36 GB"
                    max_cpu: 24
                    short_task: true
                    localization_optional: false
                    inputs: input {
                        foo: hints {
                            localization_optional: true
                        }
                    }
                }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            {
                "test_hints.foo": "data/greetings.txt",
                "test_hints.hints.max_cpu": 12,
            },
            task.available_inputs,
            task.required_inputs,
            namespace="test_hints",
        )
        env: Env.Bindings[Value.Base] = Env.Bindings()
        env = env.bind("foo", inputs["foo"])
        ans = self._eval(task, inputs, env, StdLib.Base(task.effective_wdl_version))
        self.assertEqual(ans["max_cpu"], Value.Int(12))  # override superseded 24
        self.assertEqual(ans["max_memory"], Value.String("36 GB"))
        self.assertEqual(ans["short_task"], Value.Boolean(True))
        self.assertEqual(ans["localization_optional"], Value.Boolean(False))
        # the inputs block evaluates to a Struct of Object; its kind follows
        # from the "inputs" key
        inputs_val = ans["inputs"]
        self.assertIsInstance(inputs_val, Value.Struct)
        self.assertIsInstance(inputs_val.type, Type.Object)
        self.assertEqual(
            inputs_val.value["foo"].value, {"localization_optional": Value.Boolean(True)}
        )

    def _fixture(self):
        # task with expression hints, a compute-environment block, and
        # input/output hints blocks; called from a workflow
        txt = """version 1.2

        struct Person {
            String name
            File? cv
        }

        task analyze {
            input {
                Person person
                Int n_threads = 4
                File data
            }
            command <<<
                analyze --threads ~{n_threads} ~{data}
            >>>
            output {
                File report = "report.txt"
            }
            hints {
                max_cpu: n_threads * 2
                max_memory: if n_threads > 4 then "32 GB" else "16 GB"
                disk_spec: "/mnt/ssd"
                aws: hints {
                    instance_type: "p5.48xlarge"
                    max_cpu: 96
                }
                inputs: input {
                    person.cv: hints {
                        localization_optional: true
                    },
                    data: hints {
                        localization_optional: false,
                        streaming_min_size_mb: if defined(person.cv) then 10 else 0
                    }
                }
                outputs: output {
                    report: hints {
                        max_length: 5
                    }
                }
            }
        }

        workflow wf {
            input {
                Person p
                File d
            }
            call analyze {
                input: person = p, data = d
            }
            output {
                File report = analyze.report
            }
        }
        """
        doc = WDL.parse_document(txt)
        doc.typecheck()
        task = doc.tasks[0]
        wf = doc.workflow
        assert wf is not None
        stdlib = StdLib.Base(task.effective_wdl_version)
        return doc, task, wf, stdlib

    def _call_env(self, task, wf, stdlib, inputs_json):
        wf_inputs = WDL.values_from_json(
            inputs_json, wf.available_inputs, wf.required_inputs, namespace="wf"
        )
        call_inputs = wf_inputs.enter_namespace("analyze")
        wf_env: Env.Bindings[Value.Base] = Env.Bindings()
        wf_env = wf_env.bind("p", wf_inputs["p"]).bind("d", wf_inputs["d"])
        call = next(c for c in wf.body if isinstance(c, Tree.Call))
        env: Env.Bindings[Value.Base] = Env.Bindings()
        for name, expr in call.inputs.items():
            env = env.bind(name, expr.eval(wf_env, stdlib))
        env = env.bind("n_threads", call_inputs["n_threads"])
        return call_inputs, env

    def test_eval_declared(self):
        _, task, wf, stdlib = self._fixture()
        call_inputs, env = self._call_env(
            task,
            wf,
            stdlib,
            {
                "wf.p": {"name": "Joe", "cv": "data/cv.pdf"},
                "wf.d": "data/reads.bam",
                "wf.analyze.n_threads": 8,
            },
        )
        ans = self._eval(task, call_inputs, env, stdlib)
        self.assertEqual(ans["max_cpu"], Value.Int(16))
        self.assertEqual(ans["max_memory"], Value.String("32 GB"))
        self.assertEqual(ans["disk_spec"], Value.String("/mnt/ssd"))
        aws_val = ans["aws"]
        self.assertIsInstance(aws_val, Value.Struct)
        self.assertIsInstance(aws_val.type, Type.Object)
        self.assertEqual(
            aws_val.value,
            {"instance_type": Value.String("p5.48xlarge"), "max_cpu": Value.Int(96)},
        )
        inputs_val = ans["inputs"]
        self.assertIsInstance(inputs_val, Value.Struct)
        self.assertIsInstance(inputs_val.type, Type.Object)
        self.assertEqual(
            inputs_val.value["person.cv"].value,
            {"localization_optional": Value.Boolean(True)},
        )
        self.assertEqual(
            inputs_val.value["data"].value["streaming_min_size_mb"], Value.Int(10)
        )
        outputs_val = ans["outputs"]
        self.assertIsInstance(outputs_val, Value.Struct)
        self.assertEqual(outputs_val.value["report"].value, {"max_length": Value.Int(5)})

    def test_eval_overrides_replace(self):
        # JSON overrides replace the declared value of their top-level key
        # wholesale (they do not deep-merge into it), and may supply hints
        # the task doesn't declare. An object-valued override can no longer
        # arrive through JSON (it's rejected while the inputs are parsed;
        # see test_eval_override_errors), but supplied programmatically as
        # a Value it replaces the declared value wholesale in the same way.
        _, task, wf, stdlib = self._fixture()
        call_inputs, env = self._call_env(
            task,
            wf,
            stdlib,
            {
                "wf.p": {"name": "Joe", "cv": "data/cv.pdf"},
                "wf.d": "data/reads.bam",
                "wf.analyze.n_threads": 8,
                "wf.analyze.hints.max_cpu": 32,
                "wf.analyze.hints.custom_new": "hello",
            },
        )
        call_inputs = call_inputs.bind(
            "hints.disk_spec",
            Value.Struct(
                Type.Object({"/mnt/data": Type.String()}),
                {"/mnt/data": Value.String("SSD")},
            ),
        )
        ans = self._eval(task, call_inputs, env, stdlib)
        self.assertEqual(ans["max_cpu"], Value.Int(32))
        self.assertEqual(ans["custom_new"], Value.String("hello"))
        # the object-valued override has the same Struct-of-Object shape as
        # an evaluated declared hints object (cf. ans["aws"])
        disk_spec = ans["disk_spec"]
        self.assertIsInstance(disk_spec, Value.Struct)
        self.assertIsInstance(disk_spec.type, Type.Object)
        self.assertEqual(disk_spec.value, {"/mnt/data": Value.String("SSD")})
        # untouched keys still come from the WDL declarations
        self.assertEqual(ans["max_memory"], Value.String("32 GB"))
        self.assertEqual(
            ans["aws"].value,
            {"instance_type": Value.String("p5.48xlarge"), "max_cpu": Value.Int(96)},
        )

    def test_eval_override_errors(self):
        # Overrides addressing a value below the top-level key are input
        # errors citing chanzuckerberg/miniwdl#967 (the spec doesn't settle
        # how nested hint overrides combine with declared values), rejected
        # while the inputs are parsed (values_from_json).
        # Object-valued overrides are likewise rejected while parsing,
        # under the general rule against JSON objects in override values,
        # whatever key they address. Overrides of keys declared with
        # hints/input/output blocks can therefore reach the runner only
        # with a scalar value; they're rejected by its override-name
        # validation, again citing chanzuckerberg/miniwdl#967 (for workflow
        # runs, at workflow startup -- see TestProcessHints). The same
        # validation also guards overrides supplied programmatically as
        # Values, bypassing launch-input parsing (see
        # test_eval_dotted_override_raw_bindings).
        _, task, wf, stdlib = self._fixture()
        base_json = {
            "wf.p": {"name": "Joe", "cv": "data/cv.pdf"},
            "wf.d": "data/reads.bam",
            "wf.analyze.n_threads": 8,
        }
        dotted_overrides = [
            {"wf.analyze.hints.aws.instance_type": "p5.24xlarge"},
            {"wf.analyze.hints.inputs.data.localization_optional": True},
        ]
        for bad in dotted_overrides:
            inputs_json = dict(base_json)
            inputs_json.update(bad)
            with self.assertRaises(WDL.Error.InputError, msg=str(bad)) as ctx:
                self._call_env(task, wf, stdlib, inputs_json)
            self.assertIn("chanzuckerberg/miniwdl#967", str(ctx.exception), msg=str(bad))
        object_overrides = [
            # an undeclared key: nothing but the value's shape can trigger
            # the rejection
            {"wf.analyze.hints.custom_map": {"/mnt/data": "SSD"}},
        ]
        for bad in object_overrides:
            inputs_json = dict(base_json)
            inputs_json.update(bad)
            with self.assertRaises(WDL.Error.InputError, msg=str(bad)) as ctx:
                self._call_env(task, wf, stdlib, inputs_json)
            self.assertIn("aren't yet supported", str(ctx.exception), msg=str(bad))
        # a scalar JSON override of a block-declared key parses into a
        # binding, and is rejected by the override-name validation the
        # runner applies to the call inputs -- for both block kinds (a
        # hints {} block, and an input {} block)
        for key in ("wf.analyze.hints.aws", "wf.analyze.hints.inputs"):
            inputs_json = dict(base_json)
            inputs_json[key] = "x"
            call_inputs, env = self._call_env(task, wf, stdlib, inputs_json)
            with self.assertRaises(WDL.Error.InputError, msg=key) as ctx:
                _validate_hint_override_names(
                    task.hints, [b.name for b in call_inputs.enter_namespace("hints")]
                )
            self.assertIn("chanzuckerberg/miniwdl#967", str(ctx.exception), msg=key)

    def test_eval_aliases_normalized(self):
        # reserved hints' camelCase aliases are normalized to the snake_case
        # names, in declared hints (including nested hints objects) and in
        # overrides, so an override given via an alias supersedes the declared
        # spelling; input/output block keys (input names) are left alone
        doc = WDL.parse_document(
            """version 1.2
            task t {
                input {
                    File reads
                }
                command <<< true >>>
                hints {
                    max_memory: "1 GiB"
                    maxCpu: 2
                    aws: hints {
                        maxCpu: 4
                    }
                    inputs: input {
                        reads: hints {
                            localizationOptional: true
                        }
                    }
                }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        stdlib = StdLib.Base(task.effective_wdl_version)
        inputs: Env.Bindings[Value.Base] = Env.Bindings()
        inputs = inputs.bind("hints.maxMemory", Value.String("3 GiB"))
        ans = self._eval(task, inputs, Env.Bindings(), stdlib)
        self.assertEqual(
            {k: v.json for k, v in ans.items()},
            {
                "max_memory": "3 GiB",
                "max_cpu": 2,
                "aws": {"max_cpu": 4},
                "inputs": {"reads": {"localization_optional": True}},
            },
        )
        # an override given in both spellings is ambiguous; the runner's
        # override-name validation rejects it
        inputs = inputs.bind("hints.max_memory", Value.String("2 GiB"))
        with self.assertRaises(WDL.Error.InputError):
            _validate_hint_override_names(
                task.hints, [b.name for b in inputs.enter_namespace("hints")]
            )

    def test_eval_dotted_override_raw_bindings(self):
        # inputs built through the Python API (bypassing launch-input
        # parsing) can carry a dotted hint override name; the override-name
        # validation the runner applies on receipt rejects it, just as
        # launch-input parsing does
        _, task, _, stdlib = self._fixture()
        inputs: Env.Bindings[Value.Base] = Env.Bindings()
        inputs = inputs.bind("hints.aws.instance_type", Value.String("p5.24xlarge"))
        with self.assertRaises(WDL.Error.InputError) as ctx:
            _validate_hint_override_names(
                task.hints, [b.name for b in inputs.enter_namespace("hints")]
            )
        self.assertIn("chanzuckerberg/miniwdl#967", str(ctx.exception))

    def test_eval_override_supersedes_without_evaluating(self):
        # an override supersedes the declared expression without evaluating
        # it: the declared expression would fail (division by zero), if it
        # were evaluated before the override was applied
        doc = WDL.parse_document(
            """version 1.2
            task t {
                input {
                    Int n = 0
                }
                command <<< true >>>
                hints {
                    max_cpu: 10 / n
                }
            }
            """
        )
        doc.typecheck()
        task = doc.tasks[0]
        inputs = WDL.values_from_json(
            {"t.n": 0, "t.hints.max_cpu": 4},
            task.available_inputs,
            task.required_inputs,
            namespace="t",
        )
        env: Env.Bindings[Value.Base] = Env.Bindings()
        env = env.bind("n", inputs["n"])
        ans = _eval_task_hints(task, inputs, env, StdLib.Base(task.effective_wdl_version))
        self.assertEqual(ans, {"max_cpu": Value.Int(4)})

    def test_eval_error_propagates(self):
        # a hint that typechecks but fails to evaluate at runtime (division
        # by zero) raises, whether at the top level or within a nested hints
        # object, as an error in a requirements{} expression would
        for hint in ("max_cpu: 10 / n", "bad_env: hints { instance_count: 1 / n }"):
            with self.subTest(hint=hint):
                doc = WDL.parse_document(
                    f"""version 1.2
                    task t {{
                        input {{
                            Int n = 0
                        }}
                        command <<< true >>>
                        hints {{
                            short_task: true
                            {hint}
                        }}
                    }}
                    """
                )
                doc.typecheck()
                task = doc.tasks[0]
                inputs = WDL.values_from_json(
                    {"t.n": 0}, task.available_inputs, task.required_inputs, namespace="t"
                )
                env: Env.Bindings[Value.Base] = Env.Bindings()
                env = env.bind("n", inputs["n"])
                with self.assertRaises(WDL.Error.EvalError):
                    _eval_task_hints(task, inputs, env, StdLib.Base(task.effective_wdl_version))


class TestSubprocessScheduler(unittest.TestCase):
    def test_release_wakes_all_waiters(self):
        # Releasing a reservation must wake every waiter to re-check its fit
        # predicate: with notify(), one release wakes a single waiter, which
        # strands any other waiter that now fits (lost wakeup) -- either a
        # smaller waiter queued behind a larger one that still doesn't fit,
        # or the remaining waiters when one release frees room for several.
        from WDL.runtime.backend.cli_subprocess import _SubprocessScheduler

        # global_init() resets process-wide scheduler state, and the
        # subprocess backend initializes it only once per process; save it
        # here and restore it in the finally, so later tests in this process
        # still see the host's real resource limits.
        saved_cv = getattr(_SubprocessScheduler, "_cv", None)
        saved_state = dict(_SubprocessScheduler._state)

        held = []
        threads = []
        hold_open_events = []

        def hold(sched):
            sched.__enter__()
            held.append(sched)
            return sched

        def release(sched):
            if sched in held:
                held.remove(sched)
                sched.__exit__()

        try:
            _SubprocessScheduler.global_init({"cpu": 4, "mem_bytes": 1})

            def waiter_count():
                # _waiters is a CPython implementation detail of
                # threading.Condition; acceptable here to observe the wait
                # queue directly instead of inferring it from timing.
                with _SubprocessScheduler._cv:
                    return len(_SubprocessScheduler._cv._waiters)

            def wait_until(predicate):
                t0 = time.time()
                while not predicate():
                    self.assertLess(time.time() - t0, 10)
                    time.sleep(0.01)

            def spawn(sched, hold_open=None):
                entered = threading.Event()

                def run():
                    with sched:
                        entered.set()
                        if hold_open is not None:
                            hold_open.wait()

                thread = threading.Thread(target=run, daemon=True)
                thread.start()
                threads.append(thread)
                return entered

            # Heterogeneous waiters: a 2-cpu waiter queued ahead of a 1-cpu
            # waiter; releasing the 1-cpu holder makes room only for the
            # smaller waiter, which must enter despite being behind the
            # larger one in the queue.
            big = hold(_SubprocessScheduler(3, 0))  # holds 3 of 4 cpu
            filler = hold(_SubprocessScheduler(1, 0))  # holds the remaining cpu
            large_entered = spawn(_SubprocessScheduler(2, 0))
            wait_until(lambda: waiter_count() == 1)
            small_entered = spawn(_SubprocessScheduler(1, 0))
            wait_until(lambda: waiter_count() == 2)

            release(filler)
            self.assertTrue(small_entered.wait(timeout=10))
            release(big)
            self.assertTrue(large_entered.wait(timeout=10))
            for thread in threads:
                thread.join(timeout=10)
            threads.clear()

            # Identical waiters: one 4-cpu holder, four 1-cpu waiters; the
            # single release frees room for all of them, and all must enter.
            # Each waiter holds its reservation until all four are inside:
            # were it to release on entry, that release would wake the next
            # waiter in turn, and the case would pass even without the fix.
            _SubprocessScheduler.global_init({"cpu": 4, "mem_bytes": 1})
            holder = hold(_SubprocessScheduler(4, 0))
            all_inside = threading.Event()
            hold_open_events.append(all_inside)
            waiters_entered = [
                spawn(_SubprocessScheduler(1, 0), hold_open=all_inside) for _ in range(4)
            ]
            wait_until(lambda: waiter_count() == 4)
            release(holder)
            for entered in waiters_entered:
                self.assertTrue(entered.wait(timeout=10))
            all_inside.set()
            for thread in threads:
                thread.join(timeout=10)
            threads.clear()
        finally:
            for event in hold_open_events:
                event.set()
            while held:
                release(held[0])
            for thread in threads:
                thread.join(timeout=10)
            if saved_cv is None:
                try:
                    del _SubprocessScheduler._cv
                except AttributeError:
                    pass
            else:
                _SubprocessScheduler._cv = saved_cv
            _SubprocessScheduler._state.clear()
            _SubprocessScheduler._state.update(saved_state)


class TestSwarmMiscConfigUidGid(unittest.TestCase):
    """Test that SwarmContainer.misc_config handles out-of-range uid/gid values."""

    def _make_container(self, as_user: bool = False) -> "WDL.runtime.backend.docker_swarm.SwarmContainer":
        from WDL.runtime.backend.docker_swarm import SwarmContainer
        cfg = WDL.runtime.config.Loader(
            logging.getLogger(self.id()),
            overrides={"task_runtime": {"as_user": as_user}},
        )
        container = SwarmContainer.__new__(SwarmContainer)
        container.cfg = cfg
        container.runtime_values = {}
        # misc_config only needs cfg and runtime_values, so we skip full __init__
        yield container

    def test_normal_gid(self):
        """Normal gid should be passed as supplementary group."""
        from unittest.mock import patch
        for container in self._make_container():
            with patch("os.geteuid", return_value=1000), patch("os.getegid", return_value=1000):
                logger = logging.getLogger(self.id())
                _resources, user, groups = container.misc_config(logger)
                self.assertIsNone(user)
                self.assertEqual(groups, ["1000"])

    def test_large_gid_no_as_user(self):
        """Large gid (> 2^31-1) should be skipped when as_user is false."""
        from unittest.mock import patch
        for container in self._make_container():
            with patch("os.geteuid", return_value=1000), patch("os.getegid", return_value=3721906406):
                logger = logging.getLogger(self.id())
                _resources, user, groups = container.misc_config(logger)
                self.assertIsNone(user)
                self.assertEqual(groups, [])

    def test_large_gid_with_as_user(self):
        """Large gid with --as-me should raise a clear error."""
        from unittest.mock import patch
        for container in self._make_container(as_user=True):
            with patch("os.geteuid", return_value=1000), patch("os.getegid", return_value=3721906406):
                logger = logging.getLogger(self.id())
                with self.assertRaises(WDL.Error.RuntimeError):
                    container.misc_config(logger)

    def test_large_uid_with_as_user(self):
        """Large uid with --as-me should raise a clear error."""
        from unittest.mock import patch
        for container in self._make_container(as_user=True):
            with patch("os.geteuid", return_value=3721906406), patch("os.getegid", return_value=1000):
                logger = logging.getLogger(self.id())
                with self.assertRaises(WDL.Error.RuntimeError):
                    container.misc_config(logger)

    def test_root_gid(self):
        """gid=0 should still produce the root/wheel warning."""
        from unittest.mock import patch
        for container in self._make_container():
            with patch("os.geteuid", return_value=0), patch("os.getegid", return_value=0):
                logger = logging.getLogger(self.id())
                _resources, user, groups = container.misc_config(logger)
                self.assertIsNone(user)
                self.assertEqual(groups, ["0"])


class TestSwarmPollService(unittest.TestCase):
    """Test SwarmContainer.poll_service handling of task states & container exit codes."""

    class FakeService:
        short_id = "svc123"

        def __init__(self, run_id, status):
            self.attrs = {"Spec": {"Labels": {"miniwdl_run_id": run_id}}}
            self._status = status

        def reload(self):
            pass

        def tasks(self):
            return [{"ID": "task456789abc", "NodeID": "node12345678", "Status": self._status}]

    def _poll(self, container, **status):
        return container.poll_service(
            logging.getLogger(self.id()), self.FakeService(container.run_id, status)
        )

    def _container(self):
        from WDL.runtime.backend.docker_swarm import SwarmContainer

        container = SwarmContainer.__new__(SwarmContainer)
        container.cfg = WDL.runtime.config.Loader(logging.getLogger(self.id()))
        container.run_id = "test-run"
        container._observed_states = set()
        return container

    def test_running_without_exit(self):
        """docker reports ExitCode 0 for running containers; that isn't an exit."""
        container = self._container()
        for _ in range(3):
            self.assertIsNone(
                self._poll(container, State="running", ContainerStatus={"PID": 42, "ExitCode": 0})
            )

    def test_exited(self):
        container = self._container()
        self.assertEqual(
            self._poll(container, State="failed", ContainerStatus={"ExitCode": 42}), 42
        )

    def test_nonzero_exit_code_while_running(self):
        """A nonzero exit code with a non-terminal state: wait for docker to catch up (issue #902)"""
        container = self._container()
        status = {"State": "running", "ContainerStatus": {"ExitCode": 42}}
        for _ in range(3):
            self.assertIsNone(self._poll(container, **status))
        # docker settling into a terminal state yields the exit code
        self.assertEqual(
            self._poll(container, State="failed", ContainerStatus={"ExitCode": 42}), 42
        )

    def test_negative_exit_code_while_running(self):
        """exit code -1 signals the worker node went down (issue #374)"""
        container = self._container()
        with self.assertRaises(WDL.runtime.error.Interrupted):
            self._poll(container, State="running", ContainerStatus={"ExitCode": -1})

    def test_desired_state_shutdown(self):
        container = self._container()
        with self.assertRaises(WDL.runtime.error.Interrupted):
            self._poll(
                container,
                State="running",
                DesiredState="shutdown",
                ContainerStatus={"ExitCode": 0},
            )

    def test_rejected(self):
        container = self._container()
        with self.assertRaises(WDL.Error.RuntimeError):
            self._poll(container, State="rejected", Err="No such image")


class TestComposeCoroutines(unittest.TestCase):
    def test_plugin_exception_translation(self):
        # compose_coroutines contract: a plugin coroutine may catch an exception thrown
        # through the composition and replace it with a different exception; the
        # replacement (not the original exception) must propagate to the caller.
        def translating_plugin(x):
            try:
                while True:
                    x = yield x
            except Exception as exn:
                raise RuntimeError(f"plugin translated: {exn}") from exn

        with WDL._util.compose_coroutines([translating_plugin], None) as cor:
            next(cor)  # start the composed coroutines
            with self.assertRaises(RuntimeError) as ctx:
                cor.throw(ValueError("original"))
        self.assertEqual(str(ctx.exception), "plugin translated: original")
