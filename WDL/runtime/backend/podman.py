# NOTE: this file is excluded from coverage analysis since alternate container backends aren't
#       available in the main CI environment. They're tested separately by the alt_backends GitHub
#       workflow (.github/workflows/alt_backends.yml). To test locally: prove -v tests/podman.t
import logging
import os
import shlex
import subprocess
from contextlib import ExitStack

from ..._util import StructuredLogMessage as _
from ...Error import InputError, RuntimeError
from .. import config
from .cli_subprocess import SubprocessBase


class PodmanContainer(SubprocessBase):
    """
    podman task runtime based on cli_subprocess.SubprocessBase
    """

    @classmethod
    def global_init(cls, cfg: config.Loader, logger: logging.Logger) -> None:
        podman_version_cmd = cfg.get_list("podman", "exe")
        podman_version_cmd.append("--version")

        try:
            podman_version = subprocess.run(
                podman_version_cmd,
                capture_output=True,
                text=True,
                check=True,
            )
        except subprocess.CalledProcessError as cpe:
            logger.error(_(" ".join(podman_version_cmd), stderr=cpe.stderr.strip().split("\n")))
            msg = f"Unable to check `{' '.join(podman_version_cmd)}`; verify Podman installation"
            if podman_version_cmd[0] == "sudo":
                msg += " with no-password sudo"
            raise RuntimeError(msg) from None

        logger.notice(
            _(
                "Podman runtime initialized (BETA)",
                podman_version=podman_version.stdout.strip(),
            )
        )

    @property
    def cli_name(self) -> str:
        return "podman"

    @property
    def cli_exe(self) -> list[str]:
        return self.cfg.get_list("podman", "exe")

    def _pull_invocation(self, logger: logging.Logger, cleanup: ExitStack) -> tuple[str, list[str]]:
        image, invocation = super()._pull_invocation(logger, cleanup)
        if invocation[0] == "sudo":
            _sudo_canary()
        return (image, invocation)

    @property
    def _cidfile(self) -> str:
        # numbered per retry attempt, like the CLI log (host_cli_log_txt)
        return os.path.join(
            self.host_dir, f"podman{self.try_counter if self.try_counter > 1 else ''}.cid"
        )

    def _run_invocation(self, logger: logging.Logger, cleanup: ExitStack, image: str) -> list[str]:
        """
        Formulate `podman run` command-line invocation
        """
        # podman refuses to reuse an existing cidfile; clear any stale one from a prior attempt
        # sharing this name (e.g. host_dir reused) so _terminate() can address this container
        if os.path.exists(self._cidfile):
            os.remove(self._cidfile)
        ans = self.cli_exe + [
            "run",
            "--rm",
            "--cidfile",
            self._cidfile,
            "--workdir",
            os.path.join(self.container_dir, "work"),
        ]
        if ans[0] == "sudo":
            _sudo_canary()

        cpu = self.runtime_values.get("cpu", 0)
        if cpu > 0:
            ans += ["--cpus", str(cpu)]
        memory_limit = self.runtime_values.get("memory_limit", 0)
        if memory_limit > 0:
            ans += ["--memory", str(memory_limit)]

        if self.cfg.get_bool("task_runtime", "as_user"):
            if os.geteuid() == 0:
                logger.warning(
                    "container command will run explicitly as root, since you are root and set --as-me"
                )
            ans += ["--user", f"{os.geteuid()}:{os.getegid()}"]

        if self.runtime_values.get("privileged", False) is True:
            logger.warning("runtime.privileged enabled (security & portability warning)")
            ans.append("--privileged")

        mounts = self.prepare_mounts()
        logger.info(
            _(
                "podman invocation",
                args=" ".join(shlex.quote(s) for s in (ans + [image])),
                binds=len(mounts),
            )
        )
        for container_path, host_path, writable in mounts:
            if ":" in (container_path + host_path):
                raise InputError("Podman input filenames cannot contain ':'")
            ans.append("-v")
            bind_arg = f"{host_path}:{container_path}"
            if not writable:
                bind_arg += ":ro"
            ans.append(bind_arg)
        ans.append(image)

        cleanup.callback(lambda: self._chown(logger))
        return ans

    def _terminate(self, logger: logging.Logger, proc: subprocess.Popen) -> None:
        # SIGTERM to `podman run` is forwarded to the container's PID 1 (the task shell),
        # where the kernel drops it for lack of a handler, so the container runs to
        # completion despite the abort (issue #984). Stop the container explicitly instead:
        # `podman stop` SIGTERMs PID 1 and SIGKILLs it after the grace period, which works
        # even without a handler. Fall back to terminating the CLI if we can't address the
        # container (cidfile not written yet, or stop fails).
        if os.path.isfile(self._cidfile) and os.path.getsize(self._cidfile) > 0:
            stop_cmd = self.cli_exe + ["stop", "--time", "5", "--cidfile", self._cidfile]
            logger.notice(_("podman stop", command=" ".join(stop_cmd)))
            try:
                subprocess.run(
                    stop_cmd,
                    capture_output=True,
                    text=True,
                    check=True,
                    timeout=60,
                )
                return
            except (subprocess.SubprocessError, OSError) as exn:
                logger.error(
                    _(
                        "podman stop failed; terminating podman run process instead",
                        exception=str(exn),
                    )
                )
        proc.terminate()

    def _chown(self, logger: logging.Logger):
        if (
            not self.cfg.get_bool("file_io", "chown")
            or self.cfg.get_bool("task_runtime", "as_user")
            or (os.geteuid() == 0 and os.getegid() == 0)
        ):
            return
        paste = shlex.quote(
            os.path.join(
                self.container_dir, f"work{self.try_counter if self.try_counter > 1 else ''}"
            )
        )
        script = f"""
        (find {paste} -type d -print0 && find {paste} -type f -print0 \
            && find {paste} -type l -print0) \
            | xargs -0 -P 10 chown -Ph {os.geteuid()}:{os.getegid()}
        """.strip()
        try:
            subprocess.run(
                self.cli_exe
                + [
                    "run",
                    "--rm",
                    "-v",
                    shlex.quote(f"{self.host_dir}:{self.container_dir}"),
                    "alpine:3",
                    "/bin/ash",
                    "-eo",
                    "pipefail",
                    "-c",
                    script,
                ],
                capture_output=True,
                text=True,
                check=True,
            )
        except subprocess.CalledProcessError as cpe:
            logger.error(
                _(
                    "post-task chown failed; try setting [file_io] chown = false",
                    error=cpe.stderr.strip().split("\n"),
                )
            )


def _sudo_canary():
    try:
        subprocess.run(
            ["sudo", "-n", "id"],
            capture_output=True,
            text=True,
            check=True,
        )
    except subprocess.SubprocessError:
        raise RuntimeError(
            "no-password sudo expired (required for Podman)"
            "; see miniwdl/podman documentation for workarounds"
        )
