#!/usr/bin/env python3
"""Checks for `darling-shard-pack.py collections` and the sources it reads (#10655). Run: python -I .github/scripts/tests/darling-shard-pack-collections-test.py

A source the scan cannot read used to be skipped, so the scan reported success without the collections that file declares.
  - a test source the scan cannot read fails the command, naming the file (one case holds the file open with no sharing, which
    is how a build or an editor holds one on Windows, and one case makes the path a folder, which open() cannot read on any OS);
  - a .cs file under bin or obj is build output a build writes while the scan runs, so it is left out, read or not, and its
    collections are not in the output;
  - a folder of readable sources prints its collection lines and exits 0.
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/."""
import contextlib
import importlib.util
import io
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.normpath(os.path.join(here, "..", "darling-shard-pack.py"))
spec = importlib.util.spec_from_file_location("dsp", script)
M = importlib.util.module_from_spec(spec)
sys.dont_write_bytecode = True
spec.loader.exec_module(M)
failures = []


def collections(tests_dir, real_repo=False):
    """(exit code, stdout, stderr) of `collections --tests-dir tests_dir`. In process, with REPO_ROOT on the fixture's parent, so
    the scan does not read the thousands of sources of this checkout's two test projects each time. real_repo runs the command
    as CI does, a child process over this checkout."""
    if real_repo:
        done = subprocess.run([sys.executable, "-I", script, "collections", "--tests-dir", tests_dir], capture_output=True, text=True, timeout=120)
        return done.returncode, done.stdout, done.stderr
    out, err = io.StringIO(), io.StringIO()
    saved = M.REPO_ROOT
    M.REPO_ROOT = os.path.dirname(tests_dir)
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = M.main(["collections", "--tests-dir", tests_dir])
    finally:
        M.REPO_ROOT = saved
    return rc, out.getvalue(), err.getvalue()


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)


def hold_exclusive(path):
    """Open path with a share mode of 0, so any other open fails with a sharing violation (a PermissionError from open()). Windows only."""
    import ctypes
    from ctypes import wintypes
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.CreateFileW.restype = wintypes.HANDLE
    k32.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    handle = k32.CreateFileW(path, 0x80000000, 0, None, 3, 0x80, None)  # GENERIC_READ, no sharing, OPEN_EXISTING
    if handle is None or handle == wintypes.HANDLE(-1).value:
        raise OSError(ctypes.get_last_error(), "CreateFileW failed", path)
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    return lambda: k32.CloseHandle(handle)


GOOD = '[Collection("good-one")]\npublic sealed class GoodTests {}\n'

with tempfile.TemporaryDirectory() as root:
    # A folder of readable sources: the baseline the other cases are measured against.
    ok_dir = os.path.join(root, "ok")
    write(os.path.join(ok_dir, "Good.cs"), GOOD)
    rc, out, err = collections(ok_dir)
    if not (rc == 0 and "use\tGoodTests\tgood-one" in out):
        failures.append(f"FAIL readable sources: exit {rc}, stdout {out[-200:]!r}, stderr {err[-200:]!r}")

    # Build output is left out: a .cs file under obj that declares a collection is not in the output, and a .cs path under bin
    # that open() cannot read (a folder) does not fail the scan.
    build_dir = os.path.join(root, "build")
    write(os.path.join(build_dir, "Good.cs"), GOOD)
    write(os.path.join(build_dir, "obj", "Debug", "Generated.cs"), '[Collection("from-obj")]\npublic sealed class ObjTests {}\n')
    os.makedirs(os.path.join(build_dir, "bin", "Debug", "Locked.cs"))
    rc, out, err = collections(build_dir)
    if not (rc == 0 and "use\tGoodTests\tgood-one" in out and "ObjTests" not in out and "from-obj" not in out):
        failures.append(f"FAIL a .cs file under obj or bin: exit {rc}, stdout {out[-200:]!r}, stderr {err[-200:]!r}")

    # A source that is a folder: open() raises on every OS, and the command names the path.
    dir_case = os.path.join(root, "dircase")
    write(os.path.join(dir_case, "Good.cs"), GOOD)
    os.makedirs(os.path.join(dir_case, "Sub", "Unreadable.cs"))
    rc, out, err = collections(dir_case)
    if not (rc != 0 and "Unreadable.cs" in err):
        failures.append(f"FAIL an unreadable source (a folder named .cs): exit {rc}, stderr {err[-300:]!r}")
    # The same through the command line, as a leg runs it: a non-zero exit code and the file's name on stderr.
    rc, out, err = collections(dir_case, real_repo=True)
    if not (rc != 0 and "Unreadable.cs" in err):
        failures.append(f"FAIL an unreadable source through the command line: exit {rc}, stderr {err[-300:]!r}")

    # A source another process holds open with no sharing, the way a build holds one on Windows.
    if os.name == "nt":
        held_dir = os.path.join(root, "held")
        write(os.path.join(held_dir, "Good.cs"), GOOD)
        held = os.path.join(held_dir, "Held.cs")
        write(held, '[Collection("held-one")]\npublic sealed class HeldTests {}\n')
        release = hold_exclusive(held)
        try:
            rc, out, err = collections(held_dir)
        finally:
            release()
        if not (rc != 0 and "Held.cs" in err):
            failures.append(f"FAIL a source held open with no sharing: exit {rc}, stderr {err[-300:]!r}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("darling-shard-pack-collections-test: all checks passed")
