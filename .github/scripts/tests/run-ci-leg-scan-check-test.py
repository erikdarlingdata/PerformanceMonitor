"""run-ci-leg.ps1 -CollectionScanDir refuses a scan that is for another folder, another uncommitted state or malformed (#10655).

A saved scan whose `rev` matches the leg's HEAD can still be wrong: it was made from another suite's folder (`ci-collections-scan.py
start darling Lite.Tests`), after an uncommitted edit to a [Collection] attribute, or it holds a line the leg would skip without a word
(`use<TAB>Class` lost that class's collection). Each case is one dry-run leg. The scan-side half is in ci-collections-scan-test.py,
and the case where a good scan is accepted is in run-ci-leg-dry-run-test.py.
"""
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
pwsh = shutil.which("pwsh")
if not pwsh:
    print("run-ci-leg-scan-check: pwsh is not on PATH, so the leg was not exercised")
    sys.exit(0)

failures = []
head = subprocess.run(["git", "-C", scripts, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
root = subprocess.run(["git", "-C", scripts, "rev-parse", "--show-toplevel"], capture_output=True, text=True, check=True).stdout.strip()
SUITES = (("darling", "Darling/Darling.Tests"), ("lite", "Lite.Tests"))
# The `dir` and `tree` lines the scan would record for each suite's folder: the same code the leg runs on its own copy.
own = {suite: dict(ln.split("\t") for ln in subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-collections-scan.py"), "fingerprint",
                                                            os.path.join(root, d)], capture_output=True, text=True, check=True).stdout.replace("\r", "").splitlines())
       for suite, d in SUITES}


def body_line(rows):
    """The `body` line ci-collections-scan.py writes for these rows: their count and the sha256 of the rows joined with newlines."""
    return f"body\t{len(rows)}\t" + hashlib.sha256("\n".join(rows).encode("utf-8")).hexdigest()


def write_scans(folder, dirs=None, tree=None, body=("use\tNoSuchClass\tsome-collection",), counted=None):
    """A scan of this commit for each suite. `dirs` names the folder each file claims to have read, `tree` replaces the fingerprint.
    `counted` names the rows the body line counts when they are not the rows written (a scan cut after it was made)."""
    for suite, d in SUITES:
        claimed = (dirs or {}).get(suite, own[suite]["dir"])
        with open(os.path.join(folder, f"ci-collections-{suite}.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write(f"rev\t{head}\ndir\t{claimed}\ntree\t{tree or own[suite]['tree']}\n")
            f.write(body_line(body if counted is None else counted) + "\n")  # #10667: the count and digest of the rows the scan holds
            for line in body:
                f.write(line + "\n")


def squash(text):
    """The error text with its colour codes, line wraps, error-view bars and whitespace removed, so a phrase wrapped across lines still matches."""
    return re.sub(r"[\s|]+", "", re.sub(r"\x1b\[[0-9;]*m", "", text))


def refused(folder):
    done = subprocess.run([pwsh, "-NoProfile", "-File", os.path.join(scripts, "run-ci-leg.ps1"), "-LegCount", "2", "-DryRun",
                           "-CollectionScanDir", folder], cwd=folder, capture_output=True, text=True, timeout=300)
    return done.returncode, squash(done.stdout + done.stderr)


with tempfile.TemporaryDirectory() as folder:
    # 2. A scan of the other suite's folder: the Darling file holds the Lite scan, as `start darling Lite.Tests` writes it.
    write_scans(folder, dirs={"darling": "Lite.Tests", "lite": "Darling/Darling.Tests"})
    code, out = refused(folder)
    if code == 0 or "readthetestsfolder'Lite.Tests'" not in out and "readthetestsfolder'Darling/Darling.Tests'" not in out or "-CollectionScanDir" not in out:
        failures.append(f"FAIL a scan of another suite's folder was not refused naming the folder: exit {code}, {out[-500:]}")

    # 1. A scan made with other uncommitted changes to the tests folder: the same commit, a different fingerprint.
    zero = "0" * 64
    write_scans(folder, tree=zero)
    code, out = refused(folder)
    if code == 0 or "otheruncommittedchanges" not in out or zero not in out or "-CollectionScanDir" not in out:
        failures.append(f"FAIL a scan with another uncommitted state was not refused naming its tree: exit {code}, {out[-500:]}")

    # 3. A line that is not one of the known shapes with its fields filled in, each refused naming the line.
    for bad, shown in (("use\tOnlyClass", "useOnlyClass"), ("use\tSomeClass\t", "useSomeClass"), ("serial\tA\tB", "serialAB"), ("bogus\tx", "bogusx")):
        write_scans(folder, body=("use\tNoSuchClass\tsome-collection", bad))
        code, out = refused(folder)
        if code == 0 or "fieldsfilledin" not in out or f"'{shown}'" not in out:
            failures.append(f"FAIL the malformed line {bad!r} was not refused naming it: exit {code}, {out[-500:]}")

    # 4. #10667: a scan cut at a row boundary. Its header and the rows it still holds are well formed, and only the body line's count
    # shows a row is gone. A row edited in place keeps the count and fails the digest.
    first, second = "use\tNoSuchClass\tsome-collection", "use\tOtherClass\tother-collection"
    write_scans(folder, body=(first,), counted=(first, second))
    code, out = refused(folder)
    if code == 0 or "counts2rowsbut1follow" not in out or "-CollectionScanDir" not in out:
        failures.append(f"FAIL a scan with a trailing row dropped was not refused naming the count: exit {code}, {out[-500:]}")
    write_scans(folder, body=(first, second.replace("other", "edited")), counted=(first, second))
    code, out = refused(folder)
    if code == 0 or "doesnotmatchitsdigest" not in out:
        failures.append(f"FAIL a scan with a row edited was not refused naming the digest: exit {code}, {out[-500:]}")

    # 5. #10667: a header line repeated after the first copy matched. Each copy sits at the end of the file, where the body check
    # alone would not see it, and the first copy of each is right.
    for kind in ("rev", "dir", "tree", "body"):
        write_scans(folder, body=(first, second))
        for suite, _ in SUITES:
            path = os.path.join(folder, f"ci-collections-{suite}.txt")
            with open(path, encoding="utf-8") as f:
                lines = f.read().splitlines()
            again = next(ln for ln in lines if ln.startswith(kind + "\t"))
            with open(path, "a", encoding="utf-8", newline="\n") as f:
                f.write(again + "\n")
        code, out = refused(folder)
        if code == 0 or f"isasecond{kind}line" not in out:
            failures.append(f"FAIL a scan with a second {kind} line was not refused naming it: exit {code}, {out[-500:]}")

# 6. #10667: the Lite fingerprint covers the Darling.Tests constant Lite.Tests resolves a collection name from. A mirror of the
# repository layout, with its own scripts, makes the leg's own tree the one under test (the scripts find both trees relative to
# themselves), so the edit is to a file of the mirror and never of this checkout.
def git_in(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com", *args], capture_output=True, text=True, check=True).stdout.strip()


with tempfile.TemporaryDirectory() as mirror:
    mirror_scripts = os.path.join(mirror, ".github", "scripts")
    os.makedirs(mirror_scripts)
    for name in os.listdir(scripts):
        if os.path.isfile(os.path.join(scripts, name)):
            shutil.copy(os.path.join(scripts, name), mirror_scripts)
    theme = os.path.join(mirror, "Darling", "Darling.Tests", "ApplicationThemeGuard.cs")
    os.makedirs(os.path.dirname(theme))
    os.makedirs(os.path.join(mirror, "Lite.Tests"))
    with open(os.path.join(mirror, "Darling", "Darling.Tests", "DarlingUses.cs"), "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("darling-own")]\npublic class DarlingUsesTests\n{\n}\n')
    with open(os.path.join(mirror, "Lite.Tests", "LiteUses.cs"), "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection(ThemeHolder.Name)]\npublic class LiteUsesTests\n{\n}\n')

    def write_theme(name):
        with open(theme, "w", encoding="utf-8", newline="\n") as f:
            f.write('public static class ThemeHolder\n{\n    public const string Name = "%s";\n}\n' % name)

    write_theme("theme-a")
    git_in(mirror, "init", "-q")
    git_in(mirror, "add", ".github", "Darling", "Lite.Tests")
    git_in(mirror, "commit", "-q", "-m", "x")
    mirror_scan = os.path.join(mirror_scripts, "ci-collections-scan.py")
    saved = os.path.join(mirror, "scans")
    for suite, d in SUITES:
        subprocess.run([sys.executable, "-I", mirror_scan, "start", suite, os.path.join(mirror, d), "--out-dir", saved], check=True, capture_output=True)
    for suite, _ in SUITES:
        done = subprocess.run([sys.executable, "-I", mirror_scan, "wait", suite, "--out-dir", saved, "--timeout", "120"], capture_output=True, text=True)
        if done.returncode != 0:
            failures.append(f"FAIL the mirror's {suite} scan did not finish: {done.stdout[-300:]}")

    def mirror_leg():
        done = subprocess.run([pwsh, "-NoProfile", "-File", os.path.join(mirror_scripts, "run-ci-leg.ps1"), "-LegCount", "2", "-DryRun",
                               "-CollectionScanDir", saved], cwd=mirror, capture_output=True, text=True, timeout=300)
        return done.returncode, squash(done.stdout + done.stderr)

    code, out = mirror_leg()
    if "otheruncommittedchanges" in out:
        failures.append(f"FAIL the leg refused a scan of the unchanged mirror: exit {code}, {out[-500:]}")
    # Only the linked constant changes. The Darling scan is made again, so its tree is current and the Lite scan alone is stale.
    write_theme("theme-b")
    subprocess.run([sys.executable, "-I", mirror_scan, "start", "darling", os.path.join(mirror, "Darling", "Darling.Tests"), "--out-dir", saved], check=True, capture_output=True)
    subprocess.run([sys.executable, "-I", mirror_scan, "wait", "darling", "--out-dir", saved, "--timeout", "120"], check=True, capture_output=True)
    code, out = mirror_leg()
    if code == 0 or "otheruncommittedchanges" not in out or "ci-collections-lite.txt" not in out:
        failures.append(f"FAIL a lite scan made before an edit to only the linked Darling constant was not refused: exit {code}, {out[-500:]}")

# 7. #10667: a local run (no -CollectionScanDir) in a folder that holds a build and no test sources. The scan of it is zero rows, the
# same as for a tree whose classes sit in no collection, and every collection-only class would run in Main. It is refused, naming the
# folder and what is missing. A folder with a source that names no collection is still accepted.
with tempfile.TemporaryDirectory() as built:
    for d in ("Darling/Darling.Tests", "Lite.Tests"):
        for part in ("bin/Debug/Tests.dll", "obj/Debug/Tests.AssemblyInfo.cs"):
            target = os.path.join(built, d, part)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with open(target, "w", encoding="utf-8") as f:
                f.write("built")

    def local_run():
        done = subprocess.run([pwsh, "-NoProfile", "-File", os.path.join(scripts, "run-ci-leg.ps1"), "-LegCount", "2", "-DryRun"],
                              cwd=built, capture_output=True, text=True, timeout=300)
        return done.returncode, squash(done.stdout + done.stderr)

    code, out = local_run()
    if code == 0 or "holdsnotestsources" not in out:
        failures.append(f"FAIL a local run in a build-only folder was not refused as having no test sources: exit {code}, {out[-500:]}")
    for d in ("Darling/Darling.Tests", "Lite.Tests"):
        with open(os.path.join(built, d, "Plain.cs"), "w", encoding="utf-8") as f:
            f.write("namespace T;\n\npublic class PlainTests\n{\n}\n")
    code, out = local_run()
    if "holdsnotestsources" in out:
        failures.append(f"FAIL a local run in a folder with sources that name no collection was refused as having no test sources: exit {code}, {out[-500:]}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-scan-check: all checks passed")
