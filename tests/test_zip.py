import contextlib
import json
import logging
import os
import pathlib
import shutil
import subprocess
import tarfile
import tempfile
import unittest
import unittest.mock
import zipfile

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
            # names isn't knowable statically -- neither under its declaration
            # name, nor under the literal fragments or the file it would resolve
            # to (data/dynamic_A.txt exists in the fixture)
            self.assertNotIn("computed_ref", warnings)
            self.assertNotIn("Cannot determine statically", warnings)
            self.assertNotIn("data/dynamic_", warnings)
            self.assertNotIn("dynamic_A.txt", warnings)
            # and the warning set is exactly the six uncovered references above:
            # a false positive (e.g. on the String input, or the File with no
            # default) would show up in this count
            scanner_warnings = [
                record for record in logs.records if "Source-relative" in record.getMessage()
            ]
            self.assertEqual(len(scanner_warnings), 6)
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

            # staging the Directory's whole tree does cover the reference
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(
                    doc,
                    zip_fn,
                    logger,
                    additional_files=[os.path.join(src, "data", "refdir")],
                )
            self.assertNotIn("data/refdir", "\n".join(logs.output))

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


class TestZipAddAllRelativeFiles(unittest.TestCase):
    def _git(self, cwd, *args):
        # test fixtures may drive the git executable directly
        subprocess.run(["git", "-C", cwd, *args], check=True, capture_output=True)

    def _init_git_repo(self, path):
        self._git(path, "init", "-q")

    def _git_commit_all(self, cwd):
        self._git(
            cwd,
            "-c",
            "user.email=miniwdl@test",
            "-c",
            "user.name=miniwdl",
            "commit",
            "-q",
            "-a",
            "-m",
            "fixture",
        )

    @contextlib.contextmanager
    def _git_unavailable(self):
        # simulate a machine with no usable git executable: every attempt to run git
        # raises FileNotFoundError, as exec of a missing program does
        real_run = subprocess.run

        def run(cmd, *args, **kwargs):
            if cmd and cmd[0] == "git":
                raise FileNotFoundError(2, "No such file or directory", "git")
            return real_run(cmd, *args, **kwargs)

        with unittest.mock.patch.object(subprocess, "run", run):
            yield

    def _require_outside_work_tree(self, src):
        # guard for tests that need a plain directory: the temp tree must not sit
        # inside some enclosing git work tree
        if shutil.which("git"):
            proc = subprocess.run(
                ["git", "-C", src, "rev-parse", "--git-dir"],
                capture_output=True,
                check=False,
            )
            if proc.returncode == 0:
                self.skipTest("temporary directory is inside a git work tree")

    @unittest.skipUnless(shutil.which("git"), "git executable not available")
    def test_add_all_relative_files_git_tree(self):
        # in a git work tree the sweep is git's own enumeration: tracked files
        # (including one force-added past the ignore rules, and one with a
        # non-ASCII name) plus untracked files the ignore rules don't exclude.
        # Ignored files are excluded, a tracked file deleted from disk is
        # skipped, and a tracked symlink escaping the tree is skipped with a
        # warning. The swept files are recorded in MANIFEST.json.
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "sub"))
            pathlib.Path(os.path.join(testdir, "outside.txt")).write_text("outside\n")
            pathlib.Path(os.path.join(src, ".gitignore")).write_text("*.log\n!keep.log\n")
            for relpath in [
                "tracked.txt",
                "sub/tracked_sub.txt",
                "force_tracked.log",
                "café.txt",
                "deleted.txt",
            ]:
                pathlib.Path(os.path.join(src, relpath)).write_text("x\n")
            os.symlink(os.path.join(testdir, "outside.txt"), os.path.join(src, "escape_link"))
            os.symlink("tracked.txt", os.path.join(src, "in_link"))
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            self._init_git_repo(src)
            self._git(src, "add", "-A")
            self._git(src, "add", "-f", "force_tracked.log")
            self._git_commit_all(src)
            # after the commit: untracked files the rules keep and exclude, and
            # a tracked file deleted from disk
            pathlib.Path(os.path.join(src, "untracked.txt")).write_text("x\n")
            pathlib.Path(os.path.join(src, "keep.log")).write_text("x\n")
            pathlib.Path(os.path.join(src, "skip.log")).write_text("x\n")
            os.unlink(os.path.join(src, "deleted.txt"))

            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="INFO") as logs:
                WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            log_text = "\n".join(logs.output)
            self.assertIn("Files included by --add-all-relative-files", log_text)
            self.assertIn("symlink resolves outside the swept directory", log_text)
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            for relpath in [
                "tracked.txt",
                "sub/tracked_sub.txt",
                "force_tracked.log",
                "café.txt",
                "untracked.txt",
                "keep.log",
                ".gitignore",
                "in_link",
            ]:
                self.assertTrue(os.path.isfile(os.path.join(source_dir, relpath)), relpath)
            for relpath in ["skip.log", "deleted.txt", "escape_link"]:
                self.assertFalse(os.path.lexists(os.path.join(source_dir, relpath)), relpath)
            manifest = json.loads(
                pathlib.Path(os.path.join(source_dir, "MANIFEST.json")).read_text()
            )
            for relpath in [
                "tracked.txt",
                "sub/tracked_sub.txt",
                "force_tracked.log",
                "café.txt",
                "untracked.txt",
                "keep.log",
                ".gitignore",
                "in_link",
            ]:
                self.assertIn(relpath, manifest["addAllRelativeFileURLs"])
            self.assertNotIn("skip.log", manifest["addAllRelativeFileURLs"])
            # the WDL sources are staged as sources, not recorded as swept files
            self.assertNotIn("main.wdl", manifest["addAllRelativeFileURLs"])

    def test_add_all_relative_files_outside_work_tree(self):
        # outside a git work tree, ignore rules are not emulated: everything is
        # swept (including files a .gitignore names), with an info note logged
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "sub"))
            self._require_outside_work_tree(src)
            pathlib.Path(os.path.join(src, ".gitignore")).write_text("*.log\n")
            for relpath in ["keep.txt", "skip.log", "sub/inner.txt"]:
                pathlib.Path(os.path.join(src, relpath)).write_text("x\n")
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="INFO") as logs:
                WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            self.assertIn("not in a git work tree", "\n".join(logs.output))
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            for relpath in ["keep.txt", "skip.log", "sub/inner.txt", ".gitignore"]:
                self.assertTrue(os.path.isfile(os.path.join(source_dir, relpath)), relpath)

    def test_add_all_relative_files_git_unavailable_plain_dir(self):
        # with no usable git executable and no evidence of a repository, the
        # sweep falls back to sweeping everything, exactly as outside a work tree
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(src)
            self._require_outside_work_tree(src)
            pathlib.Path(os.path.join(src, "keep.txt")).write_text("ok\n")
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="INFO") as logs, self._git_unavailable():
                WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            self.assertIn("not in a git work tree", "\n".join(logs.output))
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "keep.txt")))

    def test_add_all_relative_files_git_unavailable_repo_evidence(self):
        # with no usable git executable, evidence that the directory belongs to
        # a repository -- a .git directory in it, or a .gitignore anywhere in
        # the tree -- makes the sweep stop with an error instead of sweeping
        # everything and bypassing the ignore rules the user relies on
        for evidence in ["git_dir", "git_file", "tree_gitignore", "ancestor_gitignore"]:
            with self.subTest(evidence=evidence), contextlib.ExitStack() as cleanup:
                testdir = cleanup.enter_context(
                    tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_")
                )
                src = os.path.join(testdir, "src")
                os.makedirs(os.path.join(src, "sub"))
                if evidence == "git_dir":
                    os.makedirs(os.path.join(src, ".git"))
                elif evidence == "git_file":
                    # a worktree/submodule-style .git file pointing at the git dir
                    pathlib.Path(os.path.join(src, ".git")).write_text("gitdir: elsewhere\n")
                elif evidence == "ancestor_gitignore":
                    pathlib.Path(os.path.join(testdir, ".gitignore")).write_text("*.log\n")
                else:
                    pathlib.Path(os.path.join(src, "sub", ".gitignore")).write_text("*.log\n")
                pathlib.Path(os.path.join(src, "main.wdl")).write_text(
                    "version 1.2\nworkflow w {}\n"
                )
                doc = WDL.load(os.path.join(src, "main.wdl"))
                zip_fn = os.path.join(testdir, "source.zip")
                logger = logging.getLogger("miniwdl_zip_test")
                with (
                    self._git_unavailable(),
                    self.assertRaisesRegex(
                        WDL.Error.InputError,
                        "install git.*drop --add-all-relative-files and use --add",
                    ),
                ):
                    WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)

    @unittest.skipUnless(shutil.which("git"), "git executable not available")
    def test_add_all_relative_files_submodule_not_swept(self):
        # git lists a submodule as a single gitlink entry: the sweep doesn't
        # include its contents, and warns about the skip
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            sub_src = os.path.join(testdir, "sub_src")
            os.makedirs(sub_src)
            pathlib.Path(os.path.join(sub_src, "inner.txt")).write_text("inner\n")
            src = os.path.join(testdir, "src")
            os.makedirs(src)
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            pathlib.Path(os.path.join(src, "top.txt")).write_text("top\n")
            try:
                self._init_git_repo(sub_src)
                self._git(sub_src, "add", "inner.txt")
                self._git_commit_all(sub_src)
                self._init_git_repo(src)
                self._git(
                    src,
                    "-c",
                    "protocol.file.allow=always",
                    "submodule",
                    "add",
                    "-q",
                    sub_src,
                    "sub",
                )
                self._git(src, "add", "-A")
                self._git_commit_all(src)
            except subprocess.CalledProcessError:
                self.skipTest("could not build a submodule fixture in this environment")
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            self.assertIn("submodule", "\n".join(logs.output))
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertFalse(os.path.lexists(os.path.join(source_dir, "sub", "inner.txt")))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "top.txt")))

    def test_add_all_relative_files_symlinks(self):
        # in the plain-directory sweep, in-tree symlinks are followed (their
        # content is swept); symlinks whose targets escape the source directory
        # are skipped with a warning
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "data", "realdir"))
            os.makedirs(os.path.join(testdir, "outside_dir"))
            self._require_outside_work_tree(src)
            pathlib.Path(os.path.join(src, "data", "real.txt")).write_text("real\n")
            pathlib.Path(os.path.join(src, "data", "realdir", "inner.txt")).write_text("inner\n")
            pathlib.Path(os.path.join(testdir, "outside.txt")).write_text("outside\n")
            pathlib.Path(os.path.join(testdir, "outside_dir", "secret.txt")).write_text("secret\n")
            os.symlink("real.txt", os.path.join(src, "data", "link_in.txt"))
            os.symlink("realdir", os.path.join(src, "data", "aliasdir"))
            os.symlink(
                os.path.join(testdir, "outside.txt"), os.path.join(src, "data", "escape.txt")
            )
            os.symlink(os.path.join(testdir, "outside_dir"), os.path.join(src, "data", "link_out"))
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="WARNING") as logs:
                WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            self.assertIn("resolves outside the source directory", "\n".join(logs.output))
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertEqual(
                pathlib.Path(os.path.join(source_dir, "data", "link_in.txt")).read_text(),
                "real\n",
            )
            self.assertEqual(
                pathlib.Path(os.path.join(source_dir, "data", "aliasdir", "inner.txt")).read_text(),
                "inner\n",
            )
            self.assertFalse(os.path.lexists(os.path.join(source_dir, "data", "escape.txt")))
            self.assertFalse(os.path.lexists(os.path.join(source_dir, "data", "link_out")))

    def test_add_all_relative_files_manifest_and_summary(self):
        # the swept files are recorded in MANIFEST.json under
        # addAllRelativeFileURLs, and a one-line summary of files/bytes is logged
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "data"))
            self._require_outside_work_tree(src)
            pathlib.Path(os.path.join(src, "data", "a.txt")).write_text("hello\n")
            pathlib.Path(os.path.join(src, "data", "b.txt")).write_text("bb\n")
            pathlib.Path(os.path.join(src, "top.txt")).write_text("t\n")
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertLogs(logger, level="INFO") as logs:
                WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            log_text = "\n".join(logs.output)
            self.assertIn("Files included by --add-all-relative-files", log_text)
            self.assertIn("files: 3, bytes: 11", log_text)
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            manifest = json.loads(
                pathlib.Path(os.path.join(source_dir, "MANIFEST.json")).read_text()
            )
            self.assertEqual(
                manifest["addAllRelativeFileURLs"], ["data/a.txt", "data/b.txt", "top.txt"]
            )

    def test_add_all_relative_files_covers_refs(self):
        # swept files count as covered for the warning pass: with the sweep on,
        # the fixture's literal references are all in the archive and stay silent
        with contextlib.ExitStack() as cleanup:
            testdir, src = TestZipWarnings()._source_relative_fixture(cleanup)
            self._require_outside_work_tree(src)
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            with self.assertNoLogs(logger, level="WARNING"):
                WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "data", "literal.txt")))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "data", "dynamic_A.txt")))
            self.assertTrue(os.path.isfile(os.path.join(source_dir, "lib", "helper.txt")))

    def test_add_all_relative_files_flag_alias(self):
        # --add-all is a shorthand alias for --add-all-relative-files
        parser = WDL.CLI.create_arg_parser()
        for flag in ["--add-all-relative-files", "--add-all"]:
            args = parser.parse_args(["zip", "x.wdl", flag])
            self.assertTrue(args.add_all_relative_files)
        args = parser.parse_args(["zip", "x.wdl"])
        self.assertFalse(args.add_all_relative_files)

    def test_cli_add_all_relative_files(self):
        with contextlib.ExitStack() as cleanup:
            testdir, src = TestZipWarnings()._source_relative_fixture(cleanup)
            self._require_outside_work_tree(src)
            main_wdl = os.path.join(src, "main.wdl")
            zip_fn = os.path.join(testdir, "cli.zip")
            WDL.CLI.zip_wdl(main_wdl, output=zip_fn, force=True)
            with zipfile.ZipFile(zip_fn) as zf:
                self.assertNotIn("data/literal.txt", zf.namelist())
            WDL.CLI.zip_wdl(main_wdl, output=zip_fn, force=True, add_all_relative_files=True)
            with zipfile.ZipFile(zip_fn) as zf:
                names = zf.namelist()
            self.assertIn("data/literal.txt", names)
            self.assertIn("data/dynamic_A.txt", names)


class TestZipRiders(unittest.TestCase):
    def test_empty_directory_preserved(self):
        # empty directories survive archiving (as directory entries, in both zip
        # and tar) instead of vanishing
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(os.path.join(src, "data", "emptydir"))
            os.makedirs(os.path.join(src, "data", "tree", "hollow"))
            os.makedirs(os.path.join(src, "data", "tree", "full"))
            pathlib.Path(os.path.join(src, "data", "tree", "full", "x.txt")).write_text("x\n")
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            doc = WDL.load(os.path.join(src, "main.wdl"))
            logger = logging.getLogger("miniwdl_zip_test")

            zip_fn = os.path.join(testdir, "source.zip")
            WDL.Zip.build(doc, zip_fn, logger, add_all_relative_files=True)
            source_dir, _main_wdl, _inputs_file = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            self.assertTrue(os.path.isdir(os.path.join(source_dir, "data", "emptydir")))
            self.assertTrue(os.path.isdir(os.path.join(source_dir, "data", "tree", "hollow")))
            self.assertTrue(
                os.path.isfile(os.path.join(source_dir, "data", "tree", "full", "x.txt"))
            )

            tar_fn = os.path.join(testdir, "source.tar")
            WDL.Zip.build(doc, tar_fn, logger, archive_format="tar", add_all_relative_files=True)
            with tarfile.open(tar_fn) as tar:
                members = {member.name: member for member in tar.getmembers()}
            self.assertTrue(members["data/emptydir"].isdir())
            self.assertTrue(members["data/tree/hollow"].isdir())
            self.assertTrue(members["data/tree/full/x.txt"].isfile())
            # directory entries need a searchable mode (TarInfo's default 0644 is not)
            self.assertEqual(members["data/emptydir"].mode, 0o755)

    def test_unpack_source_zip_fail_fast(self):
        # `miniwdl run` on an already-unpacked source archive directory outside
        # file_io.root fails fast with an actionable message
        with contextlib.ExitStack() as cleanup:
            testdir = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_test_"))
            src = os.path.join(testdir, "src")
            os.makedirs(src)
            pathlib.Path(os.path.join(src, "main.wdl")).write_text("version 1.2\nworkflow w {}\n")
            doc = WDL.load(os.path.join(src, "main.wdl"))
            zip_fn = os.path.join(testdir, "source.zip")
            logger = logging.getLogger("miniwdl_zip_test")
            WDL.Zip.build(doc, zip_fn, logger)
            root = cleanup.enter_context(tempfile.TemporaryDirectory(prefix="miniwdl_zip_root_"))

            # an already-unpacked directory under file_io.root is used in place
            unpacked = cleanup.enter_context(WDL.Zip.unpack(zip_fn, tempdir_parent=root))
            self.assertEqual(
                WDL.CLI.unpack_source_zip(logger, cleanup, unpacked.dir, root),
                (unpacked.main_wdl, None),
            )

            # but one outside file_io.root fails fast
            outside = cleanup.enter_context(WDL.Zip.unpack(zip_fn))
            with self.assertRaisesRegex(WDL.Error.InputError, "outside file_io.root") as exn:
                WDL.CLI.unpack_source_zip(logger, cleanup, outside.dir, root)
            self.assertIn(outside.dir, str(exn.exception))
            self.assertIn(root, str(exn.exception))

            # a sibling directory sharing a string prefix with file_io.root is
            # still outside it: containment is decided by path segments
            sibling_parent = root + "-elsewhere"
            os.makedirs(sibling_parent)
            cleanup.callback(shutil.rmtree, sibling_parent, True)
            sibling = cleanup.enter_context(WDL.Zip.unpack(zip_fn, tempdir_parent=sibling_parent))
            with self.assertRaisesRegex(WDL.Error.InputError, "outside file_io.root"):
                WDL.CLI.unpack_source_zip(logger, cleanup, sibling.dir, root)


if __name__ == "__main__":
    unittest.main()
