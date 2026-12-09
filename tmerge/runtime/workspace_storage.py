"""Replace regular files in a workspace reserved for typed file operations."""

from pathlib import Path
import re
from stat import S_IMODE, S_ISDIR, S_ISREG


CONTAINER_WORKSPACE = "/tmerge-workspace"


class WorkspaceLayoutError(ValueError):
    pass


class FileWorkspace:
    def __init__(self, root, base=None):
        self.root = Path(root)
        self.base = base

    def path(self, name):
        if not isinstance(name, str) or re.fullmatch(r"[a-z0-9][a-z0-9._-]*", name) is None:
            raise ValueError("Expected a lowercase workspace filename")
        if not S_ISDIR(self.root.lstat().st_mode):
            raise WorkspaceLayoutError("Expected a dedicated workspace directory")
        path = self.root / name
        try:
            info = path.lstat()
        except FileNotFoundError:
            return path
        if not S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise WorkspaceLayoutError("Workspace entries must be independent regular files")
        return path

    def snapshot(self):
        if not S_ISDIR(self.root.lstat().st_mode):
            raise WorkspaceLayoutError("Expected a dedicated workspace directory")
        return {path.name: self.path(path.name).read_bytes() for path in self.root.iterdir()}

    def modes(self, files):
        return {name: S_IMODE(self.path(name).lstat().st_mode) & 0o777 for name in files}

    def read(self, name):
        try:
            return self.path(name).read_bytes()
        except FileNotFoundError:
            return None

    def write(self, name, data):
        self.path(name).write_bytes(data)

    def delete(self, name):
        self.path(name).unlink(missing_ok=True)

    def install(self, files, *, modes=None):
        current = self.snapshot()
        for name in files:
            self.path(name)
        for name in current.keys() - files.keys():
            self.delete(name)
        for name, data in files.items():
            if current.get(name) != data:
                self.write(name, data)
            if modes is not None:
                self.path(name).chmod(modes[name])
