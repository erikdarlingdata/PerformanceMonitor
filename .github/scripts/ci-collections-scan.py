#!/usr/bin/env python3
"""The test collection scan, made once per run beside a build job's compile instead of once per test leg (#10625).

  ci-collections-scan.py start <suite> <tests-dir> [--out-dir DIR]   start the scan in a detached process and return at once
  ci-collections-scan.py wait  <suite> [--out-dir DIR] [--timeout S]  wait for it; exit 1 when it failed, was never started, found nothing or is malformed
  ci-collections-scan.py fingerprint <tests-dir>                      print the `dir` and `tree` lines the scan records for that folder

`darling-shard-pack.py collections` reads only the test sources, and run-ci-leg.ps1 splits a leg's classes by its output, so
the answer is the same on every leg. A build job starts the scan before `dotnet build` and waits for it after the build, so the
scan costs the job nothing. The output, ci-collections-<suite>.txt, rides in the build artifact and every leg reads it
(run-ci-leg.ps1 -CollectionScanDir). The worker writes ci-collections-<suite>.rc last, so a missing or non-zero rc file or an
output with no `use` or `serial` line is a failed scan and fails the job, never a leg that guesses.

The output's first line is `rev<TAB><sha>`, the commit the scan read (`git rev-parse HEAD` in the tests directory's repository, #10650).
A leg given -CollectionScanDir refuses a scan made from another commit, which a hosted run never has (the build job and its
legs check out the same sha) and a local run can have.

Two more header lines follow it (#10655). `dir<TAB><folder>` is the tests folder the scan read, relative to the repository root with
forward slashes: a leg refuses a scan of another suite's folder. `tree<TAB><sha256>` fingerprints the folder's uncommitted state
(git status, git diff HEAD and the contents of untracked files, all limited to the folder): a leg refuses a scan whose value
differs from its own, since an uncommitted edit to a [Collection] attribute leaves HEAD unchanged. bin/ and obj/ are git-ignored,
so a hosted leg's downloaded build output does not change it. The scan's lines are `rev`, `dir`, `tree` (two fields each),
`use` (three) and `serial` (two), every field non-empty: wait and the leg refuse any other line and name it.
"""
import hashlib
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PACK = os.path.join(HERE, "darling-shard-pack.py")


def files(suite, out_dir):
    base = os.path.join(out_dir, f"ci-collections-{suite}")
    return base + ".txt", base + ".rc", base + ".err"


def _git(tests_dir, *args):
    done = subprocess.run(["git", "-C", tests_dir, *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if done.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed in {tests_dir} (exit {done.returncode}): {done.stderr.decode('utf-8', 'replace').strip()}")
    return done.stdout


def header_lines(tests_dir):
    """The `dir` and `tree` lines (#10655) for a tests folder, as text. Raises RuntimeError when git cannot answer."""
    prefix = _git(tests_dir, "rev-parse", "--show-prefix").decode("utf-8").strip().rstrip("/") or "."
    hasher = hashlib.sha256()
    hasher.update(_git(tests_dir, "status", "--porcelain=v1", "--untracked-files=all", "--", "."))
    hasher.update(b"\0")
    hasher.update(_git(tests_dir, "diff", "HEAD", "--no-ext-diff", "--no-color", "--", "."))
    # git diff HEAD does not show an untracked file's content, so an edit to a new file would leave status unchanged.
    for name in sorted(_git(tests_dir, "ls-files", "--others", "--exclude-standard", "-z", "--", ".").split(b"\0")):
        if not name:
            continue
        try:
            with open(os.path.join(tests_dir, os.fsdecode(name)), "rb") as f:
                content = hashlib.sha256(f.read()).digest()
        except OSError:  # a dangling link or a folder entry has no content to hash: its name still counts
            content = b""
        hasher.update(b"\0" + name + b"\0" + content)
    return f"dir\t{prefix}\ntree\t{hasher.hexdigest()}\n"


def malformed_line(lines):
    """The first line that is not `rev`, `dir` or `tree` with 2 fields, `use` with 3 or `serial` with 2 (every field non-empty), as `line N: text`, or None (#10655)."""
    want = {"rev": 2, "dir": 2, "tree": 2, "use": 3, "serial": 2}
    for number, line in enumerate(lines, 1):
        fields = line.split("\t")
        if want.get(fields[0]) != len(fields) or not all(fields):
            return f"line {number}: {line!r}"
    return None


def worker(suite, tests_dir, out_dir):
    out, rc, err = files(suite, out_dir)
    try:
        with open(out, "wb") as fo, open(err, "wb") as fe:
            head = subprocess.run(["git", "-C", tests_dir, "rev-parse", "HEAD"], stdout=subprocess.PIPE, stderr=fe)
            if head.returncode != 0:
                fe.write(f"git rev-parse HEAD failed in {tests_dir}, so the scan cannot record its commit\n".encode())
                code = 1
            else:
                try:
                    header = header_lines(tests_dir)
                except RuntimeError as exc:
                    fe.write(f"{exc}, so the scan cannot record the tests folder or its uncommitted state\n".encode())
                    header = None
                if header is None:
                    code = 1
                else:
                    scan = subprocess.run([sys.executable, "-I", PACK, "collections", "--tests-dir", tests_dir], stdout=subprocess.PIPE, stderr=fe)
                    fo.write(b"rev\t" + head.stdout.strip() + b"\n" + header.encode("utf-8") + scan.stdout)
                    code = scan.returncode
    except Exception as exc:  # the worker has no console: the reason goes where `wait` prints it
        with open(err, "a", encoding="utf-8") as fe:
            fe.write(f"the scan worker failed: {exc}\n")
        code = 1
    tmp = rc + ".tmp"
    with open(tmp, "w", encoding="ascii") as f:
        f.write(f"{code}\n")
    os.replace(tmp, rc)  # appears whole, and only after the output is complete
    return 0


def start(suite, tests_dir, out_dir):
    os.makedirs(out_dir, exist_ok=True)  # #10650: the worker cannot open its files in a folder that is not there, and no rc file would ever appear
    for path in files(suite, out_dir):
        if os.path.exists(path):
            os.remove(path)
    kwargs = {"stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL, "close_fds": True}
    if os.name == "nt":
        kwargs["creationflags"] = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    subprocess.Popen([sys.executable, "-I", os.path.abspath(__file__), "run", suite, tests_dir, out_dir], **kwargs)
    print(f"collection scan for {suite} started in the background ({tests_dir})")
    return 0


def wait(suite, out_dir, timeout):
    out, rc, err = files(suite, out_dir)
    deadline = time.monotonic() + timeout
    while not os.path.exists(rc):
        if time.monotonic() > deadline:
            print(f"::error title=Collection scan did not finish::{suite}: no {rc} after {timeout:.0f} s, so the scan was never started or its process ended early.")
            return 1
        time.sleep(0.25)
    with open(rc, encoding="ascii") as f:
        code = f.read().strip()
    if code != "0":
        text = open(err, encoding="utf-8", errors="replace").read() if os.path.exists(err) else ""
        print(f"::error title=Collection scan failed::{suite}: the collection scan exited {code}.\n{text}")
        return 1
    with open(out, encoding="utf-8") as f:
        text = f.read().splitlines()
    lines = len(text)
    bad = malformed_line(text)
    if bad:
        print(f"::error title=Collection scan is malformed::{suite}: {out} has a line that is not a rev, dir, tree, use or serial line with its fields, {bad}.")
        return 1
    missing = [kind for kind in ("rev", "dir", "tree") if not any(ln.startswith(kind + "\t") for ln in text)]
    if missing:
        print(f"::error title=Collection scan is incomplete::{suite}: {out} has no {', '.join(missing)} line, so the scan was not made by this script.")
        return 1
    if not any(ln.startswith(("use\t", "serial\t")) for ln in text):  # the rev line alone is not a scan (#10650)
        print(f"::error title=Collection scan found nothing::{suite}: {out} has no `use` or `serial` line, so the tests directory is wrong or the scan read no source.")
        return 1
    print(f"collection scan for {suite} done: {lines} lines in {out}")
    return 0


def main(argv):
    flags, rest = {}, []
    it = iter(argv)
    for a in it:
        if a in ("--out-dir", "--timeout"):
            flags[a] = next(it, "")
        else:
            rest.append(a)
    out_dir = flags.get("--out-dir", ".")
    if rest[:1] == ["run"] and len(rest) == 4:  # the detached worker `start` launches
        return worker(rest[1], rest[2], rest[3])
    if rest[:1] == ["start"] and len(rest) == 3:
        return start(rest[1], rest[2], out_dir)
    if rest[:1] == ["fingerprint"] and len(rest) == 2:  # run-ci-leg.ps1 computes its own tests folder's lines with the same code
        try:
            sys.stdout.write(header_lines(rest[1]))
        except RuntimeError as exc:
            print(exc, file=sys.stderr)
            return 1
        return 0
    if rest[:1] == ["wait"] and len(rest) == 2:
        return wait(rest[1], out_dir, float(flags.get("--timeout", "300")))
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
