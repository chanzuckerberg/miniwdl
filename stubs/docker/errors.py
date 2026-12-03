# mypy: ignore-errors

from typing import Iterable, Dict

class DockerException(Exception):
    pass

class BuildError(DockerException):
    msg : str
    build_log : Iterable[Dict[str,str]]

class ImageNotFound(DockerException):
    pass

class APIError(DockerException):
    def is_server_error(self) -> bool:
        ...