import contextlib
import logging
import os
import pathlib
import tempfile
import unittest

from .context import WDL


class TestZipWarnings(unittest.TestCase):
    def _source_relative_fixture(self, cleanup):
        # WDL 1.2 workflow exercising the source-relative reference classes: literal
        # File/Directory defaults, literals nested in an Array, a computed path, an
        # optional missing default, a call input binding, and an imported task default
        testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
        src = os.path.join(testdir, "src")
        os.makedirs(os.path.join(src, "data", "refdir"))
        os.makedirs(os.path.join(src, "lib"))
        for relpath, contents in [
            ("data/literal.txt", "literal\n"),
            ("data/refdir/a.txt", "a\n"),
            ("data/refdir/b.txt", "b\n"),
            ("data/ref.fa", "fa\n"),
            ("data/ref.fa.fai", "fai\n"),
            ("data/dynamic_A.txt", "dynamic\n"),
            ("data/callbound.txt", "callbound\n"),
            ("lib/helper.txt", "helper\n"),
        ]:
            pathlib.Path(os.path.join(src, relpath)).write_text(contents)
        pathlib.Path(os.path.join(src, "lib", "tasks.wdl")).write_text(
            "version 1.2\n"
            "task helper_task {\n"
            "    input {\n"
            '        File helper = "helper.txt"\n'
            "        String msg\n"
            "    }\n"
            "    command { cat ~{helper} }\n"
            "    output { String out = read_string(stdout()) }\n"
            "}\n"
        )
        pathlib.Path(os.path.join(src, "main.wdl")).write_text(
            "version 1.2\n"
            'import "lib/tasks.wdl" as lib\n'
            "workflow zipprobe {\n"
            "    input {\n"
            '        File literal_ref = "data/literal.txt"\n'
            '        Directory ref_dir = "data/refdir"\n'
            '        Array[File] ref_set = ["data/ref.fa", "data/ref.fa.fai"]\n'
            '        String sample = "A"\n'
            '        File computed_ref = "data/dynamic_" + sample + ".txt"\n'
            '        File? maybe_ref = "data/not_present.txt"\n'
            "        File json_ref\n"
            "    }\n"
            '    call lib.helper_task as h { input: helper = "data/callbound.txt", msg = "x" }\n'
            "    output { File o_json = json_ref }\n"
            "}\n"
        )
        return testdir, src

    def test_warnings_uncovered_refs(self):
        with contextlib.ExitStack() as cleanup:
            testdir, src = self._source_relative_fixture(cleanup)
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(doc, zip_fn, logger)
            warnings = "\n".join(logs.output)
            # every uncovered reference warns: literals, the Directory, the Array
            # members, the call input, and the imported task's default
            for needle in [
                "data/literal.txt",
                "data/refdir",
                "data/ref.fa",
                "data/ref.fa.fai",
                "data/callbound.txt",
                "helper.txt",
                "not included in the archive",
            ]:
                self.assertIn(needle, warnings)
            # a path computed by an expression isn't warned about: which file it
            # names isn't knowable statically
            self.assertNotIn("computed_ref", warnings)
            self.assertNotIn("Cannot determine statically", warnings)
            # the optional missing default is acceptable and stays silent
            self.assertNotIn("not_present.txt", warnings)

            # nothing is included automatically: the archive holds only the WDL
            # sources and the manifest
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "main.wdl")))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "lib", "tasks.wdl")))
            for relpath in [
                "data/literal.txt",
                "data/refdir/a.txt",
                "data/ref.fa",
                "data/callbound.txt",
                "lib/helper.txt",
            ]:
                self.assertFalse(os.path.exists(os.path.join(source_dir, relpath)), relpath)

    def test_warnings_classification(self):
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(src)
            pathlib.Path(os.path.join(src, "plain.txt")).write_text("plain\n")
            pathlib.Path(os.path.join(testdir, "outside.txt")).write_text("outside\n")
            pathlib.Path(os.path.join(src, "main.wdl")).write_text(
                "version 1.2\n"
                "workflow w {\n"
                "    input {\n"
                '        File gone = "data/absent.txt"\n'
                '        File esc = "../outside.txt"\n'
                '        Directory wrong_kind = "plain.txt"\n'
                "    }\n"
                "}\n"
            )
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(doc, zip_fn, logger)
            warnings = "\n".join(logs.output)
            self.assertIn("does not exist", warnings)
            self.assertIn("data/absent.txt", warnings)
            self.assertIn("resolves outside", warnings)
            self.assertIn("is not a directory", warnings)
            # warnings never fail the archive, and uncovered files stay out of it
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "main.wdl")))
            self.assertFalse(os.path.exists(os.path.join(source_dir, "plain.txt")))

    def test_additional_files_cover_refs(self):
        with contextlib.ExitStack() as cleanup:
            testdir, src = self._source_relative_fixture(cleanup)
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(
                    doc,
                    zip_fn,
                    logger,
                    additional_files=[
                        os.path.join(src, "data", "literal.txt"),
                        os.path.join(src, "data", "ref.fa"),
                        os.path.join(src, "data", "ref.fa.fai"),
                    ],
                )
            warnings = "\n".join(logs.output)
            # the --additional files cover their references
            self.assertNotIn("data/literal.txt", warnings)
            self.assertNotIn("data/ref.fa", warnings)
            # the Directory still warns; the computed path never does
            self.assertIn("data/refdir", warnings)
            self.assertNotIn("computed_ref", warnings)

            # staging one file of a Directory target does not cover the reference:
            # directory coverage is verified file by file
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(
                    doc,
                    zip_fn,
                    logger,
                    additional_files=[os.path.join(src, "data", "refdir", "a.txt")],
                )
            self.assertIn("data/refdir", "\n".join(logs.output))

    def test_non_literal_expressions_silent(self):
        # only plain literals are scanned: paths computed by expressions draw no
        # warning of any kind -- not an Any-typed function result (whose own
        # arguments aren't scanned either), not a path derived from another File
        # (bam + ".bai"), not a concatenation rooted in a string literal, and not
        # a File-typed selection over Files (select_first([bam]))
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(src)
            pathlib.Path(os.path.join(src, "config.json")).write_text('{"f": "x"}\n')
            pathlib.Path(os.path.join(src, "main.wdl")).write_text(
                "version 1.2\n"
                "workflow w {\n"
                "    input {\n"
                "        File bam\n"
                '        String sample = "A"\n'
                '        File from_json = read_json("config.json")\n'
                '        File bai = bam + ".bai"\n'
                '        File computed_ref = "data/dynamic_" + sample + ".txt"\n'
                "        File idx = select_first([bam])\n"
                "    }\n"
                "}\n"
            )
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertNoLogs(logger, level="WARNING"):
                WDL.Zip.build(doc, zip_fn, logger)

    def test_selection_expression_silent(self):
        # a literal inside a selection expression is not a plain literal at a
        # File/Directory position: the expression draws no warning, and nothing
        # is included automatically
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "data"))
            pathlib.Path(os.path.join(src, "data", "default.fa")).write_text("fa\n")
            pathlib.Path(os.path.join(src, "main.wdl")).write_text(
                "version 1.2\n"
                "workflow w {\n"
                "    input {\n"
                "        File? ref_override\n"
                '        File ref = select_first([ref_override, "data/default.fa"])\n'
                "    }\n"
                "}\n"
            )
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertNoLogs(logger, level="WARNING"):
                WDL.Zip.build(doc, zip_fn, logger)
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertFalse(os.path.exists(os.path.join(source_dir, "data", "default.fa")))

    def test_legacy_call_binding_scanned(self):
        # a call binding into a task without an input{} section (pre-1.0 style
        # "implicit" inputs) is scanned through the callee's available_inputs
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "data"))
            os.makedirs(os.path.join(src, "lib"))
            pathlib.Path(os.path.join(src, "data", "legacy.txt")).write_text("legacy\n")
            pathlib.Path(os.path.join(src, "lib", "legacy.wdl")).write_text(
                "version 1.2\n"
                "task legacy {\n"
                "    File f\n"
                "    command { cat ~{f} }\n"
                "    output { String o = read_string(stdout()) }\n"
                "}\n"
            )
            pathlib.Path(os.path.join(src, "main.wdl")).write_text(
                "version 1.2\n"
                'import "lib/legacy.wdl" as lib\n'
                "workflow w {\n"
                '    call lib.legacy { input: f = "data/legacy.txt" }\n'
                "}\n"
            )
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(doc, zip_fn, logger)
            self.assertIn("data/legacy.txt", "\n".join(logs.output))
            # and --additional covering it silences the warning
            with self.assertNoLogs(logger, level="WARNING"):
                WDL.Zip.build(
                    doc,
                    zip_fn,
                    logger,
                    additional_files=[os.path.join(src, "data", "legacy.txt")],
                )

    def test_pre_1_2_not_scanned(self):
        # source-relative paths are a WDL 1.2 feature; earlier documents aren't scanned
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "data"))
            pathlib.Path(os.path.join(src, "data", "literal.txt")).write_text("literal\n")
            pathlib.Path(os.path.join(src, "main.wdl")).write_text(
                "version 1.1\n"
                "workflow w {\n"
                "    input {\n"
                '        File literal_ref = "data/literal.txt"\n'
                "    }\n"
                "}\n"
            )
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertNoLogs(logger, level="WARNING"):
                WDL.Zip.build(doc, zip_fn, logger)


if __name__ == "__main__":
    unittest.main()
