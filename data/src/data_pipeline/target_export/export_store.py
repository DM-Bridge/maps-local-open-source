"""The few OneLake file operations of the export, over ``notebookutils.fs``."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Optional


class NotebookFileStore:
    def __init__(self, fs: Any):
        self._fs = fs

    def directories(self, uri: str) -> list[str]:
        """Names of the folders directly under ``uri``; empty when ``uri`` does not exist."""
        if not self._fs.exists(uri):
            return []
        return sorted(item.name.rstrip("/") for item in self._fs.ls(uri) if item.isDir)

    def size(self, uri: str) -> Optional[int]:
        """Size of the file at ``uri``, or None when there is no such file."""
        if not self._fs.exists(uri):
            return None
        parent, name = uri.rsplit("/", 1)
        found = [item for item in self._fs.ls(parent) if item.name.rstrip("/") == name and not item.isDir]
        return found[0].size if len(found) == 1 else None

    def upload(self, local_path: str, uri: str) -> None:
        """Copy a driver-local file to OneLake."""
        self._fs.cp(Path(local_path).resolve().as_uri(), uri)

    def move(self, source: str, destination: str) -> None:
        """Rename within the Lakehouse, replacing an existing destination."""
        self._fs.mv(source, destination, create_path=True, overwrite=True)

    def delete(self, uri: str) -> None:
        if self._fs.exists(uri):
            self._fs.rm(uri, False)
