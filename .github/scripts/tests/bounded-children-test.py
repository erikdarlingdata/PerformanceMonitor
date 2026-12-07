#!/usr/bin/env python3
"""Bounded waits and a rendezvous for the script tests' child processes (#10662). Run: python -I .github/scripts/tests/bounded-children-test.py

run-ci-leg-dry-run-slices-test.py and run-ci-leg-own-files-test.py load this file (by its path, as `python -I` puts no test folder on
the import path) for:
  - launch(): starts a child in a process group of its own and fixes its deadline at launch, so a test that waits on several children
    that already run gives none of them a fresh bound;
  - finish(): waits for a child until its deadline. Past it, the child and every process it started (a pwsh leg's packer or Python
    child) are stopped, and the code is 'timeout';
  - held_command(), held_at_rendezvous() and release(): each of two children marks a rendezvous folder before and after its own work
    and waits there for the other, so the test can show both reached it while both were alive. A serial run of the two never meets.
Run as a script, it checks finish() on a parent that holds a sleeping child: past the bound both stop, and a wait that begins after
the deadline returns at once.
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/."""
import glob
import os
import signal
import subprocess
import sys
import time


def launch(argv, seconds, **kwargs):
    """A started child whose wait ends `seconds` after this call, in a process group of its own so a stop takes its descendants."""
    if os.name == "nt":
        kwargs["creationflags"] = kwargs.get("creationflags", 0) | subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    p = subprocess.Popen(argv, **kwargs)
    p.deadline = time.monotonic() + seconds
    return p


def stop_tree(p):
    """Stops the child and every process it started."""
    if os.name == "nt":
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(p.pid)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)
    else:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    if p.poll() is None:
        p.kill()


def finish(p):
    """(exit code, piped output or None) of a launched child. Still going at its deadline: the child and its descendants are stopped,
    and the code is 'timeout'. A child that ended but left a descendant holding its output open has that descendant stopped too."""
    try:
        out, _ = p.communicate(timeout=max(0.0, p.deadline - time.monotonic()))
        return p.returncode, out
    except subprocess.TimeoutExpired:
        ended = p.poll() is not None
        stop_tree(p)
        out, _ = p.communicate(timeout=60)
        return (p.returncode if ended else "timeout"), out


# One side of the rendezvous: marks <Dir>/<Mark>, then waits until <Count> files of <Dir> match <WaitFor>, or throws after <Seconds>.
HOLD = r'''
param([string] $Dir, [string] $Mark, [string] $WaitFor, [int] $Count, [int] $Seconds)
New-Item -ItemType File -Force -Path (Join-Path $Dir $Mark) | Out-Null
$watch = [System.Diagnostics.Stopwatch]::StartNew()
while (@(Get-ChildItem -LiteralPath $Dir -File -Filter $WaitFor).Count -lt $Count) {
    if ($watch.Elapsed.TotalSeconds -gt $Seconds) { throw "rendezvous: $Mark waited $Seconds s for $Count file(s) $WaitFor in $Dir" }
    Start-Sleep -Milliseconds 100
}
'''


# A held child waits at most this long at each side of the rendezvous: the other child's start, or its leg and the test's look.
HOLD_SECONDS = 120


def held_command(leg_call, count, seconds=HOLD_SECONDS):
    """A pwsh -Command text: arrive at the rendezvous and wait for all `count` children, run `leg_call`, then mark leave-<me> and wait
    for the test's release. Each wait throws after `seconds`, which fails the child. HOLD_DIR and HOLD_ME come from the environment."""
    # One line with no double quote: a Windows command line carries it to pwsh as one argument with nothing to escape.
    hold = f"& (Join-Path $env:HOLD_DIR 'hold.ps1') -Dir $env:HOLD_DIR -Seconds {int(seconds)}"
    return "; ".join([
        "$ErrorActionPreference = 'Stop'",
        f"{hold} -Mark ('arrive-' + $env:HOLD_ME) -WaitFor 'arrive-*' -Count {int(count)}",
        "$code = 1",
        f"try {{ {leg_call}; $code = $LASTEXITCODE }} catch {{ 'leg threw: ' + $_.Exception.Message }}",
        f"{hold} -Mark ('leave-' + $env:HOLD_ME) -WaitFor 'release' -Count 1",
        "exit $code"])


def new_rendezvous(folder):
    """Makes the rendezvous folder and its hold.ps1."""
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, "hold.ps1"), "w", encoding="utf-8") as f:
        f.write(HOLD)
    return folder


def held_at_rendezvous(folder, children):
    """True when every child marked leave-* while every child was still running: they all ran their work and wait for release()."""
    deadline = min(c.deadline for c in children)
    while time.monotonic() < deadline:
        if len(glob.glob(os.path.join(folder, "leave-*"))) >= len(children):
            return all(c.poll() is None for c in children)
        if any(c.poll() is not None for c in children):
            return False
        time.sleep(0.1)
    return False


def release(folder):
    with open(os.path.join(folder, "release"), "w", encoding="utf-8"):
        pass


# The self-check: a parent that starts a child which appends a dot to a file every 0.1 s, for at most 60 s, then sleeps itself.
HOLDER = r'''
import subprocess, sys, time
subprocess.Popen([sys.executable, "-I", "-c", "import sys, time\nfor _ in range(600):\n    open(sys.argv[1], 'a').write('.')\n    time.sleep(0.1)", sys.argv[1]])
time.sleep(300)
'''


def self_check():
    import tempfile
    failures = []
    with tempfile.TemporaryDirectory() as root:
        beat = os.path.join(root, "beat.txt")
        bound = 4
        parent = launch([sys.executable, "-I", "-c", HOLDER, beat], bound)
        while not os.path.exists(beat) and time.monotonic() < parent.deadline:
            time.sleep(0.05)
        started = os.path.exists(beat)
        # The wait begins a second after the deadline, as a test's second or third finish() does after the first ran to its bound.
        time.sleep(max(0.0, parent.deadline - time.monotonic()) + 1)
        began = time.monotonic()
        code, _ = finish(parent)
        waited = time.monotonic() - began
        size = os.path.getsize(beat) if started else 0
        time.sleep(1.5)
        grown = (os.path.getsize(beat) if started else 0) - size
        if not started:
            failures.append(f"the holding parent's child started: no {beat} within {bound} s")
        if code != "timeout" or parent.poll() is None:
            failures.append(f"a parent past its bound is stopped: code {code}, still running {parent.poll() is None}")
        if grown != 0:
            failures.append(f"the parent's sleeping child is stopped with it: its file grew {grown} bytes in 1.5 s after the stop")
        if waited >= 2.5:
            failures.append(f"a wait that begins after the deadline returns at once: it waited {waited:.1f} s (bound {bound} s from launch)")
    return failures


if __name__ == "__main__":
    problems = self_check()
    if problems:
        print("\n".join("FAIL " + f for f in problems))
        sys.exit(1)
    print("bounded-children-test passed")
