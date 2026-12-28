"""Private, immutable local objects for the bounded checksum demo.

The ledger owns all references. Writers and collection share its write lock.
No storage key, directory name or filename comes from a worker or HTTP client.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import stat
from contextlib import contextmanager
from pathlib import Path

MAX_RECEIPT_BYTES = 4096
KEY = re.compile(r"[0-9a-f]{32}")


class CorruptArtifact(Exception):
    """An authorized read could not verify the original bytes."""


class StorageUnavailable(Exception):
    """The private storage location is unavailable. Never expose a local path."""


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def verify(data: bytes, size: int, expected: str) -> None:
    if not isinstance(data, bytes) or not 0 < len(data) == size <= MAX_RECEIPT_BYTES or digest(data) != expected:
        raise CorruptArtifact


def _private(info: os.stat_result) -> bool:
    # A directory junction on Windows can redirect a read just like a symlink.
    if getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        return False
    return os.name != "posix" or (info.st_uid == os.geteuid() and not info.st_mode & 0o077)


class LocalArtifactStore:
    def __init__(self, database: Path, namespace: str):
        if not KEY.fullmatch(namespace):
            raise StorageUnavailable
        self.root = database.absolute().with_name(database.name + ".artifacts")
        self.namespace = namespace

    @contextmanager
    def _directory(self, *, create: bool = False):
        """Pin the private directory for relative operations on POSIX."""
        fd = None
        try:
            if create:
                try:
                    self.root.mkdir(mode=0o700)
                except FileExistsError:
                    pass
                else:
                    if os.name == "posix":
                        parent = os.open(self.root.parent, os.O_RDONLY | os.O_DIRECTORY)
                        try:
                            os.fsync(parent)
                        finally:
                            os.close(parent)
            info = self.root.lstat()
            if not stat.S_ISDIR(info.st_mode) or not _private(info):
                raise StorageUnavailable
            if os.name == "posix":
                fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                if not os.path.samestat(info, os.fstat(fd)):
                    raise StorageUnavailable
            yield fd
        finally:
            if fd is not None:
                os.close(fd)

    def _path(self, name: str, directory: int | None) -> Path:
        return Path(name) if directory is not None else self.root / name

    def _read(self, directory: int | None, name: str, size: int, expected: str) -> bytes:
        path = self._path(name, directory)
        info = os.stat(path, dir_fd=directory, follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not _private(info) or info.st_size != size:
            raise CorruptArtifact
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
        with os.fdopen(os.open(path, flags, dir_fd=directory), "rb") as source:
            if not os.path.samestat(info, os.fstat(source.fileno())):
                raise CorruptArtifact
            data = source.read(MAX_RECEIPT_BYTES + 1)
        verify(data, size, expected)
        return data

    def read(self, ref: str, size: int, expected: str) -> bytes:
        if not isinstance(ref, str) or not KEY.fullmatch(ref):
            raise CorruptArtifact
        try:
            with self._directory() as directory:
                return self._read(directory, f"{self.namespace}-{ref}.blob", size, expected)
        except FileNotFoundError as exc:
            raise CorruptArtifact from exc
        except OSError as exc:
            raise StorageUnavailable from exc

    def put(self, data: bytes, expected: str, *, create: bool = False) -> str:
        """Stage, verify and install without replacement before committing a reference."""
        verify(data, len(data), expected)
        ref = secrets.token_hex(16)
        name = f"{self.namespace}-{ref}"
        try:
            with self._directory(create=create) as directory:
                temp = self._path(name + ".tmp", directory)
                final = self._path(name + ".blob", directory)
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                fd = os.open(temp, flags, mode=0o600, dir_fd=directory)
                try:
                    with os.fdopen(fd, "wb") as out:
                        out.write(data)
                        out.flush()
                        os.fsync(out.fileno())
                    self._read(directory, name + ".tmp", len(data), expected)
                    if directory is None:
                        # On Windows rename fails if the destination exists.
                        os.rename(temp, final)
                    else:
                        os.link(temp, final, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
                finally:
                    try:
                        os.unlink(temp, dir_fd=directory)
                    except FileNotFoundError:
                        pass
                if directory is not None:
                    os.fsync(directory)
                self._read(directory, name + ".blob", len(data), expected)
                return ref
        except (OSError, CorruptArtifact) as exc:
            raise StorageUnavailable from exc

    def orphans(self, live: set[str], *, remove: bool = False) -> int:
        """Only consider regular files owned by this ledger. Caller holds BEGIN IMMEDIATE."""
        pattern = re.compile(self.namespace + r"-([a-f0-9]{32})\.(tmp|blob)")
        count = 0
        try:
            with self._directory() as directory:
                for name in os.listdir(directory if directory is not None else self.root):
                    match = pattern.fullmatch(name)
                    if not match or match[1] in live:
                        continue
                    path = self._path(name, directory)
                    info = os.stat(path, dir_fd=directory, follow_symlinks=False)
                    if not stat.S_ISREG(info.st_mode) or not _private(info):
                        continue
                    count += 1
                    if remove:
                        os.unlink(path, dir_fd=directory)
                if remove and directory is not None:
                    os.fsync(directory)
        except FileNotFoundError as exc:
            if not live and not self.root.exists():
                return 0
            raise StorageUnavailable from exc
        except OSError as exc:
            raise StorageUnavailable from exc
        return count
