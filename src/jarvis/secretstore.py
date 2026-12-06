"""File-based secret store.

One secret per file in a directory (``JARVIS_SECRETS_DIR``):
  * local dev:   ./secrets (gitignored, 0700 dir / 0600 files)
  * containers:  /run/secrets (Docker Compose secrets)
  * AWS EC2:     tmpfs filled from AWS Secrets Manager at boot (deploy/aws/fetch-secrets.sh)

The same code path runs everywhere; only the directory changes.
"""

from __future__ import annotations

import os
import re
import stat
import tempfile
from pathlib import Path

from jarvis.config import get_settings

_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_]{0,62}(\.json|\.conf)?$")


class SecretError(RuntimeError):
    """A secret is missing, unreadable or stored insecurely. Never contains the value."""


class SecretStore:
    def __init__(self, base_dir: Path) -> None:
        self._base = base_dir.expanduser().resolve()

    def _path(self, name: str) -> Path:
        if not _NAME_RE.fullmatch(name):
            raise SecretError(f"invalid secret name: {name!r}")
        path = (self._base / name).resolve()
        if path.parent != self._base:  # defence in depth against traversal / symlinks
            raise SecretError(f"secret {name!r} resolves outside the secrets directory")
        return path

    def exists(self, name: str) -> bool:
        return self._path(name).is_file()

    def read(self, name: str) -> str:
        path = self._path(name)
        try:
            st = path.stat()
        except FileNotFoundError:
            raise SecretError(f"secret {name!r} not found in {self._base}") from None
        if not stat.S_ISREG(st.st_mode):
            raise SecretError(f"secret {name!r} is not a regular file")
        if st.st_mode & stat.S_IRWXO:
            raise SecretError(f"secret {name!r} is accessible by other users; chmod o-rwx it")
        value = path.read_text(encoding="utf-8").strip()
        if not value:
            raise SecretError(f"secret {name!r} is empty")
        return value

    def write(self, name: str, value: str, *, overwrite: bool = False) -> None:
        """Atomically write a secret with mode 0600."""
        path = self._path(name)
        self._base.mkdir(mode=0o700, parents=True, exist_ok=True)
        if path.exists() and not overwrite:
            raise SecretError(f"secret {name!r} already exists (use overwrite)")
        fd, tmp = tempfile.mkstemp(dir=self._base, prefix=".tmp-")
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(value)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise


def store() -> SecretStore:
    return SecretStore(get_settings().secrets_dir)


def read_secret(name: str) -> str:
    return store().read(name)
