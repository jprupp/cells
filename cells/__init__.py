"""Cells: cross-machine KVM VM and rootless Podman job runner. Python 3.12+ stdlib only."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_STATE_ROOT = Path("/srv/cells")
DEFAULT_SOCKET = Path("/run/cells/cells.sock")
DEFAULT_WEB_SOCKET = Path("/run/cells/web.sock")
DEFAULT_HOSTS = (
    Path("/etc/cells/hosts.toml")
    if Path("/etc/cells/hosts.toml").is_file()
    else REPO_ROOT / "config" / "cells-hosts.toml"
)

__version__ = "0.2.0"
