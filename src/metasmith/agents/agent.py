from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import yaml

from ..constants import AgentPaths, BUILD_HASH, CONTAINER_TAG, MODULE_PATH, VERSION
from ..coms.terminals import (
    IDLE_TIMEOUT, LiveShell, PROBE_TIMEOUT, RemoveLeadingIndent,
    SSH_CONNECT_TIMEOUT,
)

DEPLOY_STEP_IDLE_TIMEOUT = 1800
from ..env import ContainerDef, Environment, Rootfs, Runtime
from ..hashing import KeyGenerator
from ..logging import Log
from ..caching.layout import JOURNAL_MODE_MARK, default_cache_root
from ..models.libraries import DataTypeLibrary, TransformInstanceLibrary
from ..models.remote import GlobusSource, Logistics, Source, SourceType, SshSource
from ..models.solver import Endpoint, Solution
from ..models.workflow import BIND_FILE
from .pool import _PoolAccess
from .run_control import _RunControl
from .shell import AgentShell
from .workflow_ops import _WorkflowOps
from .agent_lock import exclusive


DEFAULT_CONTAINER = f"docker://quay.io/hallamlab/metasmith:{CONTAINER_TAG}"


def _local_docker_image(container: str) -> bool:
    ref = container.removeprefix("docker://")
    try:
        return subprocess.run(["docker", "image", "inspect", ref], capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _registry_has_tag(container: str) -> bool|None:
    repo, _, tag = container.removeprefix("docker://").removeprefix("quay.io/").partition(":")
    url = f"https://quay.io/api/v1/repository/{repo}/tag/?specificTag={tag}&onlyActiveTags=true"
    try:
        with urllib.request.urlopen(url, timeout=15) as r:
            return bool(json.load(r).get("tags"))
    except (OSError, ValueError):
        return None


def _assert_container_resolvable(container: str, runtime: Runtime, native: bool, local_home: bool = False) -> None:
    # A source checkout has no build hash, so the default names the bare
    # version: a tag that 404s until that version is published, and after that
    # names whichever build was pushed last rather than this tree.
    if native or runtime == Runtime.MAMBA or BUILD_HASH: return
    if container != DEFAULT_CONTAINER: return
    if runtime == Runtime.DOCKER and local_home and _local_docker_image(container): return
    found = _registry_has_tag(container)
    if found is False:
        raise ValueError(
            f"this metasmith [{VERSION}] runs from a source tree with no build hash, and [{container}] "
            f"is not published. Pass container=<image> to Agent (image=<image> to Deploy), for "
            f"example the image `dev/metasmith.sh -bd` built"
        )
    if found is None:
        Log.Warn(f"could not check that [{container}] is published; deploying with it anyway")
    else:
        Log.Warn(f"[{container}] is the published {VERSION} image, not this source tree. Pass container= to run this tree's engine")


_DEPLOY_PROBES = {
    "agent home": 'realpath "{home}"',
    "user home": "realpath ~",
    "hostname": "hostname",
}


def _resolve_deploy_paths(shell, home) -> list[str]:
    # Labelled, so a login banner or a profile's own output cannot shift the
    # answers, and a probe that fails is named with what it printed.
    cmds = [
        f'printf "MSM_PROBE|{label}|%s\\n" "$({cmd.format(home=home)} 2>&1)"'
        for label, cmd in _DEPLOY_PROBES.items()
    ]
    res = shell.Exec("\n".join(cmds), history=True, idle_timeout=PROBE_TIMEOUT)
    found: dict[str, str] = {}
    for ln in res.out:
        tag, _, rest = ln.strip().partition("|")
        if tag != "MSM_PROBE": continue
        label, _, value = rest.partition("|")
        found[label] = value.strip()
    bad = [
        f"{label} [{found.get(label, '')}]" for label in _DEPLOY_PROBES
        if not found.get(label) or (label != "hostname" and not found[label].startswith("/"))
    ]
    if bad:
        raise RuntimeError(
            f"could not resolve {', '.join(bad)} on the agent host; "
            f"the shell printed: {(res.out + res.err)[:10]}"
        )
    return [found[label] for label in _DEPLOY_PROBES]


@dataclass
class Agent(_WorkflowOps, _RunControl, _PoolAccess):
    home: Source
    id: str = field(default_factory=lambda: KeyGenerator().GenerateUID(l=8))
    setup_commands: list[str] = field(default_factory=list)
    container: str = DEFAULT_CONTAINER
    globus_uuid: str|None = None
    runtime: Runtime=Runtime.APPTAINER
    native: bool = False
    rootfs: Rootfs = Rootfs.AUTO
    gpu_args: list[str] = field(default_factory=list)
    default_preset: str|None = None
    default_params: dict = field(default_factory=dict)
    real_path: Path|None = None

    def _environment(self) -> Environment:
        return Environment(
            image=self.container, runtime=self.runtime, native=self.native,
            rootfs=self.rootfs,
        )

    def _is_ssh(self):
        return self.home.type == SourceType.SSH

    def Pack(self) -> dict:
        optional = {k:str(v) for k, v in dict(
            globus_uuid=self.globus_uuid,
            default_preset=self.default_preset,
            real_path=self.real_path,
            rootfs=None if self.rootfs == Rootfs.AUTO else self.rootfs.name,
        ).items() if v is not None}
        if self.default_params:
            optional["default_params"] = dict(self.default_params)
        return dict(
            id=self.id,
            setup_commands=list(self.setup_commands),
            home=self.home.Pack(),
            container=self.container,
            runtime=self.runtime.name,
            native=self.native,
            gpu_args=list(self.gpu_args),
        ) | optional

    def Save(self, file_path: Path):
        with open(file_path, "w") as f:
            yaml.dump(self.Pack(), f)

    @classmethod
    def Unpack(cls, data):
        data["home"] = Source.Unpack(data["home"])
        data["runtime"] = Runtime[data["runtime"]]
        data.setdefault("native", False)
        data.setdefault("gpu_args", [])
        data.setdefault("default_preset", None)
        data.setdefault("default_params", {})
        data["rootfs"] = Rootfs[data["rootfs"]] if data.get("rootfs") else Rootfs.AUTO
        k = "real_path"
        if k in data:
            data[k] = Path(data[k])
        return cls(**data)

    @classmethod
    def Load(cls, file_path: Path):
        with open(file_path, "r") as f:
            data = yaml.safe_load(f)
        agent = cls.Unpack(data)
        if "id" not in data:
            agent.Save(file_path)
        return agent
    
    def _get_realpath(self):
        assert self.real_path is not None, "not resolved"
        return self.real_path

    def _run_setup(self, shell: LiveShell, timeout: int|None = None):
        if self._is_ssh():
            ssh_src = SshSource.Parse(self.home.address)
            Log.Info(f"starting ssh to [{ssh_src.host}]")
            # ConnectTimeout bounds the handshake, so a host that accepts nothing
            # fails in seconds. This Exec inherits stdin so a passphrase or a
            # second factor can be typed; the idle bound gives a person time for
            # that, and stops a prompt nobody will ever answer, as in the GUI,
            # from holding the calling thread for the life of the process.
            shell.Exec(
                f"ssh -o ConnectTimeout={SSH_CONNECT_TIMEOUT:g} {ssh_src.host}",
                inherit_stdin=True,
                idle_timeout=IDLE_TIMEOUT, what=f"ssh login to [{ssh_src.host}]",
            )
            SUCCESS = f"ssh_connected_flag.{KeyGenerator.FromInt(2**42)}"
            def on_out(x):
                if SUCCESS in x: return
                Log.Info(f"{x}")
            def on_err(x):
                Log.Error(f"{x}")
            shell.RegisterOnOut(on_out)
            shell.RegisterOnErr(on_err)
            res = shell.Exec(
                f'[ ! -z "$SSH_CONNECTION" ] && echo "{SUCCESS}"',
                timeout=timeout, history=True,
                idle_timeout=PROBE_TIMEOUT, what=f"ssh probe on [{ssh_src.host}]",
            )
            shell.RemoveOnOut(on_out)
            shell.RemoveOnErr(on_err)
            if not any(SUCCESS in x for x in res.out):
                assert False, f"ssh connection failed {res.err}"

        for cmd in self.setup_commands:
            shell.Exec(
                cmd, timeout=timeout,
                idle_timeout=IDLE_TIMEOUT, what="agent setup command",
            )

    def _run_cleanup(self, shell: LiveShell):
        pass

    @exclusive("deploying")
    def DeployDevOverlay(self, src: Path|str = MODULE_PATH) -> dict:
        import tarfile

        src = Path(src).resolve()
        if not (src/"__init__.py").is_file():
            raise ValueError(f"[{src}] is not a metasmith package: it has no __init__.py")

        def _no_bytecode(info: tarfile.TarInfo):
            name = Path(info.name)
            if {"__pycache__", "node_modules"} & set(name.parts) or name.suffix == ".pyc": return None
            return info

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            part = tmpdir/"dev"/"metasmith.tar.part"
            part.parent.mkdir(parents=True)
            with tarfile.open(part, "w") as tar:
                tar.add(src, arcname="metasmith", filter=_no_bytecode)
            with tarfile.open(part) as tar:
                # A hardlink member extracts as one more regular file.
                n_files = sum(1 for m in tar.getmembers() if m.isfile() or m.islnk())
            mover = Logistics()
            mover.QueueTransfer(src=Source.FromLocal(tmpdir), dest=self.home)
            res = mover.ExecuteTransfers()
            for e in res.errors:
                Log.Error(e)
            assert len(res.completed) == 1, f"failed to send the dev overlay to [{self.home.address}]"

        # The bootstrap stages the tarball per node and binds the tree where it
        # cannot, so the two are swapped in only once the tree is whole.
        dev = Path(self.home.GetPath())/"dev"
        res = self._remote_oneshot("\n".join([
            f"cd {dev} || exit 1",
            "rm -rf metasmith.next && mkdir metasmith.next",
            'tar -xf metasmith.tar.part -C metasmith.next || { echo "MSM_OVERLAY|FAIL|tar"; exit 1; }',
            'n=$(find metasmith.next/metasmith -type f | wc -l | tr -d " ")',
            f'[ "$n" = "{n_files}" ] || {{ echo "MSM_OVERLAY|FAIL|$n of {n_files} files"; exit 1; }}',
            "rm -rf metasmith.prev",
            "{ [ -e metasmith ] || [ -L metasmith ]; } && mv metasmith metasmith.prev",
            "mv metasmith.next/metasmith metasmith && rmdir metasmith.next && mv -f metasmith.tar.part metasmith.tar",
            'echo "MSM_OVERLAY|OK|$(stat -c %Y-%s metasmith.tar 2>/dev/null || stat -f %m-%z metasmith.tar 2>/dev/null)"',
        ]), timeout=300)
        status = [ln.strip().split("|") for ln in res.out if ln.startswith("MSM_OVERLAY|")]
        if not status or status[-1][1] != "OK":
            raise RuntimeError(
                f"the dev overlay did not land in [{dev}] on [{self.home.address}]: "
                f"{(res.out + res.err)[-10:]}"
            )
        return {"src": str(src), "overlay": str(dev/"metasmith"), "files": n_files, "stage_key": status[-1][2]}

    @exclusive("deploying")
    def Deploy(self, assertive: bool=False, runtime: Runtime|None=None, image: str|None=None, native: bool|None=None, rootfs: Rootfs|str|None=None, on_phase=None):
        _phase = on_phase or (lambda _: None)
        if runtime is not None:
            self.runtime = runtime
        if image is not None:
            self.container = image
        if native is not None:
            self.native = native
        if rootfs is not None:
            self.rootfs = Rootfs.Parse(rootfs)
        _assert_container_resolvable(self.container, self.runtime, self.native,
                                     local_home=self.home.type in (SourceType.DIRECT, SourceType.SYMLINK))
        Log.Info(f"deploying agent version [{VERSION}] to [{self.home.address}] using runtime [{self.runtime.name}] (native={self.native}, rootfs={self.rootfs.value})")
        with LiveShell() as shell, tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            _quiet = False
            shell.RegisterOnOut(lambda x: (Log.Info(x) if not _quiet else None))
            shell.RegisterOnErr(lambda x: (Log.Error(x) if not _quiet else None))

            def do_step(cmd: str, display_cmd: str|None=None, timeout:float|None=None):
                if display_cmd is not None: Log.Info(f">>> {display_cmd}")
                str_cmd = RemoveLeadingIndent(cmd)
                for x in str_cmd.split("\n"):
                    if display_cmd is None: Log.Info(f">>> {x}")
                # Provisioning (an image build, an env solve) can be silent for
                # minutes; half an hour of silence is a wedged step.
                return shell.Exec(
                    cmd, timeout=timeout, history=True,
                    idle_timeout=None if timeout is not None else DEPLOY_STEP_IDLE_TIMEOUT,
                    what=display_cmd,
                )

            _staged = []
            def _remote_file(x: str|Path, dest: str|Path, executable=False):
                if not isinstance(dest, Path): dest = Path(dest)
                assert not dest.is_absolute() or dest.is_relative_to(self.home.GetPath()), f"dest [{dest}] must be relative to [{self.home.GetPath()}]"
                (tmpdir/dest).parent.mkdir(parents=True, exist_ok=True)
                if isinstance(x, str):
                    x = RemoveLeadingIndent(x)
                    fpath = tmpdir/dest
                    with open(fpath, "w") as f:
                        f.write(x)
                    if executable: os.chmod(fpath, 0o755)
                else:
                    shutil.copytree(x, tmpdir/dest)
                _staged.append(dest)
                Log.Info(f"staged [{dest}]")

            def _sync_remote_files():
                mover = Logistics()
                mover.QueueTransfer(
                    src=Source.FromLocal(tmpdir),
                    dest=self.home,
                )
                Log.Info(f"deploying [{len(_staged)}] staged files")
                res = mover.ExecuteTransfers()
                for e in res.errors:
                    Log.Error(e)
                assert len(res.completed) == 1, f"failed to deploy files"

            _phase("connecting")
            _quiet = True
            self._run_setup(shell)
            _quiet = False

            shell.Exec(f'mkdir -p {self.home.GetPath()}', idle_timeout=PROBE_TIMEOUT)
            _quiet = True
            resolved_agent_home, resolved_home, hostname = _resolve_deploy_paths(shell, self.home.GetPath())
            _quiet = False
            if any(c.isspace() for c in resolved_agent_home):
                raise ValueError(
                    f"the agent home [{resolved_agent_home}] contains whitespace; the generated "
                    f"workflow and its launchers pass it to bash, so deploy to a path without any"
                )
            resolved_agent_home = Path(resolved_agent_home)
            resolved_home = Path(resolved_home)

            dev_src = "$AGENT_HOME/dev/metasmith"
            dev_target = "/opt/conda/envs/metasmith_env/lib/python3.12/site-packages/metasmith"
            dev_mock = Environment(
                image=self.container,
                runtime=self.runtime,
                native=self.native,
                rootfs=self.rootfs,
                container=ContainerDef(writable_binds=[
                    (dev_src, Path(dev_target)),
                ]),
            )
            container = Environment(
                image=self.container,
                platform=None,
                runtime=self.runtime,
                native=self.native,
                rootfs=self.rootfs,
                container=ContainerDef(
                    cache=Path("$AGENT_HOME")/AgentPaths.CONTAINER_CACHE,
                    writable_binds=[
                        ("$(pwd -P)", Path("/ws")),
                        ("$AGENT_HOME", Path("/msm_home")),
                        ("$AGENT_HOME", Path(str(resolved_agent_home))),
                        ('${TMPDIR-"/tmp"}', '${TMPDIR-"/tmp"}'),
                        (resolved_home/".globus", resolved_home/".globus"),
                        (resolved_home/".globusonline", resolved_home/".globusonline"),
                    ],
                ),
            )
            _cmds = [
                f"AGENT_HOME={resolved_agent_home}"
            ] + [
                f"mkdir -p {p}" for p, _ in container.container.writable_binds
            ]
            do_step("\n".join(_cmds))
            if container.needs_relay:
                # WAL corrupts the store on Docker Desktop's shared folders.
                _store = default_cache_root(resolved_agent_home)
                shell.Exec(
                    f'[ "$(uname -s)" != Darwin ] || [ -e {_store/JOURNAL_MODE_MARK} ] || '
                    f'{{ mkdir -p {_store} && echo DELETE > {_store/JOURNAL_MODE_MARK}; }}',
                    idle_timeout=PROBE_TIMEOUT, what="setting the cache's journal mode",
                )
            _phase("provisioning")
            _steps = list(container.ProvisionSteps(agent_home=resolved_agent_home, assertive=assertive))
            for _i, (_cmd, _display_cmd) in enumerate(_steps):
                _phase(f"provisioning:{_i}/{len(_steps)}")
                res = do_step(cmd=_cmd, display_cmd=_display_cmd)
                assert res.exit_code in (0, None), f"provisioning step failed (exit={res.exit_code}): {_display_cmd or _cmd}"

            _phase("staging")
            _remote_file(
                container.RenderMsmWrapper(
                    agent_home=resolved_agent_home,
                    run_command=container.MakeRunCommand(local=True, custom_bind_param="$BINDS"),
                    main_binds=container.MakeBindsParam(),
                    dev_binds=dev_mock.MakeBindsParam(),
                    dev_src=dev_src,
                ),
                dest="msm",
                executable=True,
            )

            self.real_path = resolved_agent_home
            _remote_copy = Agent.Unpack(self.Pack())
            _remote_copy.home = Source.FromLocal(resolved_agent_home)
            _remote_copy.real_path = resolved_agent_home
            _remote_file(
                yaml.dump(_remote_copy.Pack()),
                dest=AgentPaths.to_definition(Path(".")),
            )

            bootstrap_container = Environment(
                image=self.container,
                platform=None,
                runtime=self.runtime,
                native=self.native,
                rootfs=self.rootfs,
                container=ContainerDef(
                    cache=Path("$AGENT_HOME")/AgentPaths.CONTAINER_CACHE,
                    workdir=Path("/ws"),
                    writable_binds=[
                        ("$(pwd -P)", Path("/ws")),
                        ("$AGENT_HOME", Path("/msm_home")),
                    ],
                ),
            )
            _remote_file(
                bootstrap_container.RenderBootstrap(
                    agent_home=resolved_agent_home,
                    run_command=bootstrap_container.MakeRunCommand(local=True, custom_bind_param="$BINDS"),
                    run_binds=bootstrap_container.MakeBindsParam(),
                    dev_src=dev_src,
                    dev_target=dev_target,
                    bind_file=BIND_FILE,
                ),
                dest=AgentPaths.to_bootstrap(Path(".")),
                executable=True,
            )

            _sync_remote_files()
            _phase("finishing")
            relay_bin = AgentPaths.to_relay(resolved_agent_home)
            if not container.needs_relay:
                Log.Info(f"runtime [{self.runtime.name}] needs no relay, skipping container extraction")
            elif f"msm_relay {VERSION}" in shell.Exec(
                    f'[[ -x "{relay_bin}" ]] && "{relay_bin}" --version', history=True,
                    idle_timeout=PROBE_TIMEOUT).out and not assertive:
                Log.Info(f"relay binary {VERSION} present at [{relay_bin}], skipping container extraction")
            else:
                do_step(f"{resolved_agent_home}/msm api deploy_from_container -a workspace={AgentPaths.CONTAINER_HOME_ROOT} architecture=$(uname -m) system=$(uname -s)")
                res = shell.Exec(
                    f'[[ -e "{relay_bin}" ]] && echo "relay-deployed"', history=True,
                    idle_timeout=PROBE_TIMEOUT,
                )
                assert "relay-deployed" in res.out, f"deploy_from_container completed but relay binary missing at [{relay_bin}]"
            self._run_cleanup(shell)
            Log.Info(f"deployed to [{self.home.address}]")
