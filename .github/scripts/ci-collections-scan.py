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

Three more header lines follow it (#10655, #10667). `dir<TAB><folder>` is the tests folder the scan read, relative to the repository
root with forward slashes: a leg refuses a scan of another suite's folder. `tree<TAB><sha256>` fingerprints the C# sources the packer
reads: every .cs file outside a bin or obj folder under the tests folder, under Darling/Darling.Tests and under Lite.Tests (the
packer resolves a collection name from a constant in either tree, and Lite.Tests links Darling.Tests files in), hashed by content.
A leg refuses a scan whose value differs from its own: an uncommitted edit to a [Collection] attribute leaves HEAD unchanged, and
so does an edit to a constant in the other tree or to a source Git ignores. bin/ and obj/ are left out, so a hosted leg's
downloaded build output does not change it. The worker hashes before and after the packer runs and fails the scan when the value
moved, so a file edited while the scan ran is never recorded as the state the scan read.
`body<TAB><rows><TAB><sha256>` closes the header: the number of `use` and `serial` lines that follow, and the digest of those lines
joined with newlines. A scan cut at a row boundary, or one with a row edited, no longer matches it (#10667).

The scan's lines are `rev`, `dir`, `tree` (two fields each), `body` (three), `use` (three) and `serial` (two), every field non-empty.
The first four lines are exactly rev, dir, tree, body in that order, once each, and only use and serial lines follow: wait and the
leg refuse any other line and name it, and refuse a header that repeats or a body that does not match its `body` line.

  ci-collections-scan.py sources <tests-dir>   print how many test sources (.cs outside bin and obj) the folder holds (#10667)
"""
import hashlib
import importlib.util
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


REPO_ROOT = os.path.normpath(os.path.join(HERE, "..", ".."))
HEADER = ("rev", "dir", "tree", "body")  # the first four lines of a scan, in this order, once each (#10667)


def _raise(exc):
    raise exc


def _lite_pack():
    """lite-shard-pack.py as a module: project_linked_sources there is the one reading of a tests project's linked files, shared with the packer (#10820)."""
    spec = importlib.util.spec_from_file_location("lite_shard_pack", os.path.join(HERE, "lite-shard-pack.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True  # no __pycache__ beside the scripts in a checkout
    spec.loader.exec_module(mod)
    return mod


def source_files(root):
    """The .cs files under root outside any folder named bin or obj, as sorted `/`-separated paths relative to root: the files
    the packer reads (darling-shard-pack.py's _source_texts skips those two folders). A folder that cannot be listed raises its
    OSError, which names it: a walk that skipped it would fingerprint a scan without the files it could not see (#10667)."""
    found = []
    if not os.path.isdir(root):
        return found
    for folder, dirs, names in os.walk(root, onerror=_raise):
        dirs[:] = [d for d in dirs if d not in ("bin", "obj")]
        rel = os.path.relpath(folder, root).replace("\\", "/")
        found.extend(n if rel == "." else f"{rel}/{n}" for n in names if n.lower().endswith(".cs"))
    return sorted(found)


def source_fingerprint(tests_dir):
    """sha256 over the content of every C# source the packer can read for `collections --tests-dir tests_dir` (#10667): the tests
    folder, Darling.Tests and Lite.Tests (it resolves a collection name from a constant in either tree, and Lite.Tests links a
    Darling.Tests file in), outside bin and obj. Git does not decide: an ignored source counts, and so does an edit in the other
    tree. Raises RuntimeError naming a folder or file that cannot be read."""
    hasher = hashlib.sha256()
    seen = set()
    for tag, root in (("tests", tests_dir), ("darling", os.path.join(REPO_ROOT, "Darling", "Darling.Tests")), ("lite", os.path.join(REPO_ROOT, "Lite.Tests")), ("linked", tests_dir)):
        try:
            # #10820: "linked" is the files the tests project compiles in from outside its folder (the other test tree, tools/, tests/Shared/),
            # which the packer reads with the folder's own. A linked file inside a tree above is hashed there, once, under that tree's tag.
            if tag == "linked":
                linked = _lite_pack().project_linked_sources(tests_dir)
                rels = [os.path.relpath(p, root).replace("\\", "/") if os.path.splitdrive(p)[0] == os.path.splitdrive(root)[0] else os.path.basename(p)
                        for p in linked]
                # #10834: the set of links is hashed too, ahead of the dedupe below. A link to a file a tree above already holds adds no
                # content to the hash, so without this a new <Compile Include> for it leaves the fingerprint as it was and the stale check passes.
                names = sorted(os.path.relpath(p, REPO_ROOT).replace("\\", "/") if os.path.splitdrive(p)[0] == os.path.splitdrive(REPO_ROOT)[0] else p.replace("\\", "/")
                               for p in linked)
                hasher.update(("links\0" + "\n".join(names) + "\0").encode("utf-8"))
            else:
                rels = source_files(root)
            for rel in rels:
                path = os.path.normpath(os.path.join(root, rel))
                key = os.path.normcase(os.path.realpath(path))
                if key in seen:  # the tests folder is one of the two trees
                    continue
                seen.add(key)
                with open(path, "rb") as f:
                    content = hashlib.sha256(f.read()).digest()
                hasher.update(f"{tag}\0{rel}\0".encode("utf-8") + content)
        except OSError as exc:
            raise RuntimeError(f"cannot read the test source {exc.filename or root}: {exc.strerror or exc}") from exc
    return hasher.hexdigest()


def header_lines(tests_dir):
    """The `dir` and `tree` lines (#10655, #10667) for a tests folder, as text. Raises RuntimeError when git or a source cannot answer."""
    prefix = _git(tests_dir, "rev-parse", "--show-prefix").decode("utf-8").strip().rstrip("/") or "."
    return f"dir\t{prefix}\ntree\t{source_fingerprint(tests_dir)}\n"


def body_digest(rows):
    """sha256 of the body lines joined with newlines: the `body` line's last field. run-ci-leg.ps1 computes the same value."""
    return hashlib.sha256("\n".join(rows).encode("utf-8")).hexdigest()


def malformed_line(lines):
    """The first line that is not `rev`, `dir` or `tree` with 2 fields, `body` or `use` with 3 or `serial` with 2 (every field non-empty), as `line N: text`, or None (#10655)."""
    want = {"rev": 2, "dir": 2, "tree": 2, "body": 3, "use": 3, "serial": 2}
    for number, line in enumerate(lines, 1):
        fields = line.split("\t")
        if want.get(fields[0]) != len(fields) or not all(fields):
            return f"line {number}: {line!r}"
    return None


def structure_error(lines):
    """(title, text) for why a scan whose lines are all well formed is not one this script wrote, or None (#10667): a missing,
    misplaced or repeated header line, or a body that is not the one its `body` line counts and digests. A scan cut at a row boundary
    or with a row edited fails the count or the digest, and a header repeated after a matching first copy fails the repeat."""
    kinds = [ln.split("\t")[0] for ln in lines]
    missing = [kind for kind in HEADER if kind not in kinds]
    if missing:
        return "Collection scan is incomplete", f"has no {', '.join(missing)} line, so the scan was not made by this script."
    if tuple(kinds[:len(HEADER)]) != HEADER:
        return "Collection scan is out of order", "does not start with the rev, dir, tree and body lines in that order, so the scan was not made by this script."
    for number, kind in enumerate(kinds[len(HEADER):], len(HEADER) + 1):
        if kind in HEADER:
            return "Collection scan repeats a header line", f"line {number} is a second {kind} line, so the scan was not made by this script."
    rows = lines[len(HEADER):]
    _, count, digest = lines[3].split("\t")
    if count != str(len(rows)):
        return "Collection scan is truncated", f"its body line counts {count} rows but {len(rows)} follow, so the scan was cut or edited."
    if digest != body_digest(rows):
        return "Collection scan does not match its digest", "its rows are not the ones its body line digests, so the scan was edited."
    return None


def source_count(tests_dir):
    """How many test sources (.cs outside bin and obj) the folder holds (#10667): a folder with only build output has none, which
    is not the same as a scan of sources that name no collection."""
    return len(source_files(tests_dir))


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
                    fe.write(f"{exc}, so the scan cannot record the tests folder or its sources\n".encode())
                    header = None
                if header is None:
                    code = 1
                else:
                    scan = subprocess.run([sys.executable, "-I", PACK, "collections", "--tests-dir", tests_dir], stdout=subprocess.PIPE, stderr=fe)
                    code = scan.returncode
                    rows = scan.stdout.decode("utf-8").splitlines()
                    try:
                        # #10667: the packer reads the files itself, so the fingerprint is taken on both sides of it. A source edited while
                        # it ran would otherwise be recorded as the state the scan read.
                        after = header_lines(tests_dir)
                    except RuntimeError as exc:
                        fe.write(f"{exc}, so the scan cannot confirm its sources did not change while it ran\n".encode())
                        after = None
                    if code == 0 and after != header:
                        fe.write(b"a test source changed while the scan was reading, so the scan's tree line would not describe what it read\n")
                        code = 1
                    fo.write(b"rev\t" + head.stdout.strip() + b"\n" + header.encode("utf-8")
                             + f"body\t{len(rows)}\t{body_digest(rows)}\n".encode("utf-8") + "".join(r + "\n" for r in rows).encode("utf-8"))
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
        print(f"::error title=Collection scan is malformed::{suite}: {out} has a line that is not a rev, dir, tree, body, use or serial line with its fields, {bad}.")
        return 1
    wrong = structure_error(text)
    if wrong:
        print(f"::error title={wrong[0]}::{suite}: {out} {wrong[1]}")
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
    if rest[:1] == ["sources"] and len(rest) == 2:  # run-ci-leg.ps1's local run: no sources is not the same as no collection rows (#10667)
        try:
            print(source_count(rest[1]))
        except OSError as exc:
            print(f"cannot read the test source folder {exc.filename or rest[1]}: {exc.strerror or exc}", file=sys.stderr)
            return 1
        return 0
    if rest[:1] == ["wait"] and len(rest) == 2:
        return wait(rest[1], out_dir, float(flags.get("--timeout", "300")))
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
