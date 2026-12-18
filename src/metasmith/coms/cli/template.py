from __future__ import annotations

import json
import sys
from pathlib import Path

from ...ops import template as _ops


def register(subs):
    t = subs.add_parser("template", help="solve or run a template folder")
    sp = t.add_subparsers(dest="sub", metavar="ACTION", required=True)

    def add(name: str, func, help: str):
        p = sp.add_parser(name, help=help, description=help)
        p.add_argument("template", metavar="FOLDER",
                       help="folder holding a spec.yml, or the name of a shipped template")
        p.add_argument("--library", default=None, metavar="ROOT",
                       help="transform library root (default: the library the folder sits in, "
                            "else the standard library)")
        p.add_argument("--fresh", action="store_true",
                       help="ignore cached_solve.yml, solve again and rewrite it")
        p.set_defaults(func=func)
        return p

    add("solve", _cmd_solve, "check the template's cached_solve.yml, or solve the template and write it")
    r = add("run", _cmd_run, "run a template on your files and print where the results are")
    r.add_argument("-i", "--input", action="append", default=[], metavar="TYPE=PATH",
                   help="file or folder for the template's input of that type "
                        "(e.g. geoquery::aoi_table=aois.kml); on an ssh agent, a path on its host")
    r.add_argument("--value", action="append", default=[], metavar="TYPE=TEXT",
                   help="the same, for an input that is a short text")
    r.add_argument("-d", "--data", default=None, metavar="LIBRARY",
                   help="data instance library holding the inputs, in place of -i and --value; "
                        "use it for several samples")
    r.add_argument("--agent-home", type=Path, default=None,
                   help="deployed agent home (containing lib/agent.yml); defaults to $AGENT_HOME")
    r.add_argument("--preset", help="nextflow config preset (default: the agent's own)")
    r.add_argument("--params", help="JSON dict")
    r.add_argument("--timeout", type=float, default=float("inf"), help="seconds to wait (default: no limit)")


def _pairs(flag: str, form: str, items: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items:
        k, eq, v = item.partition("=")
        if not eq or not k:
            # The item is left out of the message, because an input can name a secret.
            raise ValueError(f"one {flag} is not of the form TYPE={form}")
        if k in out:
            raise ValueError(f"[{k}] is given twice; use --data for several samples")
        out[k] = v
    return out


def _refusing(call):
    try:
        return call()
    except ValueError as e:
        print(e, file=sys.stderr)
        sys.exit(2)


def _cmd_solve(args) -> dict:
    return _refusing(lambda: _ops.solve(args.template, args.library, args.fresh, args.workspace))


def _cmd_run(args) -> dict:
    result = _refusing(lambda: _ops.run(
        args.template, args.agent_home, _pairs("--input", "PATH", args.input), _pairs("--value", "TEXT", args.value), args.data,
        library=args.library, preset=args.preset, params=json.loads(args.params) if args.params else None,
        fresh=args.fresh, timeout_s=args.timeout, workspace=args.workspace,
    ))
    if result["status"] != "completed":
        print("\n".join(result.get("tail") or []), file=sys.stderr)
        print(f"the run {result['status']}; logs are in [{result['run_dir']}]", file=sys.stderr)
        sys.exit(1)
    return {k: result[k] for k in ("status", "task_key", "steps", "results")}
