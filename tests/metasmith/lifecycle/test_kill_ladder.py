"""The mechanism everything else rests on: a signal to a process group.

Nothing of metasmith is in the first test. It is the characterization of the
assumption that `kill -TERM -<pgid>` reaches a shell's children, and it is what
would speak up on a platform where that does not hold.
"""
import os
import signal

from metasmith.coms.terminals import LiveShell, TerminalProcess

from _procs import alive, pids_matching, wait_until


def test_terminal_process_dispose_leaves_no_descendants():
    # TerminalProcess owns the session it created, so Dispose signals the group.
    shell = LiveShell()
    shell.Exec("sleep 404 & echo started", history=True)
    assert wait_until(lambda: pids_matching("sleep 404"))
    children = pids_matching("sleep 404")

    shell.Dispose()

    assert wait_until(lambda: not any(alive(p) for p in children)), (
        "LiveShell.Dispose orphaned a process the shell started"
    )


def test_dispose_without_a_session_signals_only_the_shell():
    # new_session=False is for a shell that must stay inside the caller's group
    # -- the run driver's. Signalling the group there would signal the caller.
    term = TerminalProcess(new_session=False)
    assert os.getpgid(term.pid) == os.getpgid(0)
    term.Write("sleep 405 &")
    assert wait_until(lambda: pids_matching("sleep 405"))
    orphans = pids_matching("sleep 405")

    term.Dispose()

    assert wait_until(lambda: not alive(term.pid))
    assert all(alive(p) for p in orphans)
    for p in orphans:
        os.kill(p, signal.SIGKILL)
