from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path


_SYSTEM_RO = (
    ("/usr", False),
    ("/bin", True),
    ("/sbin", True),
    ("/lib", True),
    ("/lib64", True),
    ("/lib32", True),
    ("/etc", False),
    ("/opt", True),
    ("/var/lib", True),
    ("/run/systemd/resolve", True),
)


@dataclass(frozen=True)
class BindSpec:
    src: str
    dst: str
    mode: str = "ro"
    optional: bool = False

    def to_argv(self) -> list[str]:
        flag = {"ro": "--ro-bind", "rw": "--bind", "dev": "--dev-bind"}[self.mode]
        if self.optional:
            flag += "-try"
        return [flag, self.src, self.dst]


def resolve_bwrap() -> str | None:
    explicit = os.environ.get("MSM_E2E_BWRAP")
    if explicit:
        p = Path(explicit)
        return str(p) if p.exists() else None
    found = shutil.which("bwrap")
    return found


def require_bwrap() -> str:
    b = resolve_bwrap()
    if b is None:
        raise RuntimeError(
            "no bwrap binary was found (set MSM_E2E_BWRAP=/path/to/bwrap or install bwrap on PATH)."
        )
    return b


def build_bwrap_argv(
    inner_argv: list[str],
    *,
    binds: list[BindSpec],
    bwrap: str = "bwrap",
    chdir: str | None = None,
    tmp_bind: BindSpec | None = None,
    keep_children: bool = False,
) -> list[str]:
    # keep_children shares the host pid namespace, so a process the agent detaches
    # outlives the jail. The caller must then own cleanup, e.g. through a cgroup.
    argv = [bwrap] + ([] if keep_children else ["--die-with-parent", "--unshare-pid"])
    argv += ["--unshare-ipc", "--unshare-uts", "--unshare-cgroup-try"]
    argv += ["--proc", "/proc", "--dev", "/dev"]
    if tmp_bind is not None:
        argv += tmp_bind.to_argv()
    else:
        argv += ["--tmpfs", "/tmp"]
    for b in binds:
        argv += b.to_argv()
    if chdir is not None:
        argv += ["--chdir", chdir]
    argv += ["--"]
    argv += inner_argv
    return argv


CLAUDE_CREDENTIALS_REL = Path(".claude") / ".credentials.json"


def default_binds(
    sandbox_root: Path,
    home: Path,
    *,
    extra_ro: list[Path] | None = None,
) -> list[BindSpec]:
    binds: list[BindSpec] = [
        BindSpec(src, src, "ro", optional) for src, optional in _SYSTEM_RO
    ]
    seen: set[str] = set()
    for p in (extra_ro or []):
        s = str(p)
        if s and s not in seen:
            seen.add(s)
            binds.append(BindSpec(s, s, "ro", optional=True))
    binds.append(BindSpec(str(sandbox_root), str(sandbox_root), "rw"))
    # Only the credentials file: the rest of ~/.claude holds the host's
    # CLAUDE.md, memory, settings and MCP config, which would leak into the agent.
    creds = Path.home() / CLAUDE_CREDENTIALS_REL
    if creds.exists():
        binds.append(BindSpec(str(creds), str(home / CLAUDE_CREDENTIALS_REL), "rw"))
    return binds
