"""Behaviour checks for ci-build-cache.py (#10710, #10763): which tracked files the stamp sets to the old time and which it sets past the restored outputs."""
import os
import subprocess
import sys
import tempfile
import time

here = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(here, "..", "ci-build-cache.py")
OLD_TIME = 946684800
failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"FAIL {name}: expected {expected!r}, got {actual!r}")


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
                          capture_output=True, text=True, check=True).stdout.strip()


def run(repo, *args):
    return subprocess.run([sys.executable, "-I", SCRIPT, *args], cwd=repo, capture_output=True, text=True, timeout=120)


def write(repo, rel, text):
    path = os.path.join(repo, *rel.split("/"))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)


def mtime(repo, rel):
    return int(os.stat(os.path.join(repo, *rel.split("/"))).st_mtime)


with tempfile.TemporaryDirectory() as tmp:
    repo = os.path.join(tmp, "repo")  # the manifest and the output file sit beside it, so `git add -A` never takes them
    os.makedirs(repo)
    git(repo, "init", "-q")
    for rel in ("same.cs", "edited.cs", "gone.cs", "src/deep/same too.cs", "dirty.cs"):
        write(repo, rel, "// " + rel + "\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "cached")
    cached_commit = git(repo, "rev-parse", "HEAD")
    manifest = os.path.join(tmp, "manifest.txt")
    check("manifest exits 0", run(repo, "manifest", manifest).returncode, 0)

    # The next commit: one edit, one removal, one addition. same.cs and "same too.cs" keep their blob.
    write(repo, "edited.cs", "// edited\n")
    git(repo, "rm", "-q", "gone.cs")
    write(repo, "added.cs", "// added\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "pull request")
    # A working copy that differs from the index (a step that edited a tracked file after the checkout).
    write(repo, "dirty.cs", "// dirty, not committed\n")

    # A fresh checkout gives every file the current time: make that so, then stamp.
    checkout_time = int(time.time())
    for rel in ("same.cs", "edited.cs", "added.cs", "src/deep/same too.cs", "dirty.cs"):
        os.utime(os.path.join(repo, *rel.split("/")), (checkout_time, checkout_time))
    # The dev build that saved the cache finished after this checkout: its manifest, and so its outputs, are newer than the checkout (#10763).
    manifest_time = checkout_time + 100
    os.utime(manifest, (manifest_time, manifest_time))
    out_file = os.path.join(tmp, "github-output.txt")
    done = run(repo, "stamp", manifest, "--github-output", out_file)
    check("stamp exits 0", done.returncode, 0)

    check("a file with the manifest's blob is set old", mtime(repo, "same.cs"), OLD_TIME)
    check("a file with the manifest's blob under a folder with a space is set old", mtime(repo, "src/deep/same too.cs"), OLD_TIME)
    check("an edited file ends newer than the manifest", mtime(repo, "edited.cs") > manifest_time, True)
    check("an added file ends newer than the manifest", mtime(repo, "added.cs") > manifest_time, True)
    check("a file edited after the checkout ends newer than the manifest though the index blob matches", mtime(repo, "dirty.cs") > manifest_time, True)
    check("the counts say what was done", "stamped 2, changed 2, added 1, removed 1" in done.stdout, True)
    with open(out_file, encoding="utf-8") as fh:
        check("the output names the cached commit and not the current one", fh.read().strip(), f"base_commit={cached_commit}")

    check("a removed .cs file with no project above it freshens no unchanged file", "freshened 0 " in done.stdout, True)

    bad = os.path.join(repo, "bad-manifest.txt")
    write(repo, "bad-manifest.txt", "not a manifest\n")
    check("a manifest with no commit line is refused", run(repo, "stamp", bad).returncode != 0, True)

# A removed file that is not a .cs file: the project that held it builds again, the others do not (#10763).
with tempfile.TemporaryDirectory() as tmp:
    repo = os.path.join(tmp, "repo")
    os.makedirs(repo)
    git(repo, "init", "-q")
    files = ("root.txt", "app/App.csproj", "app/Main.cs", "app/Themes/a.xaml", "app/Themes/b.xaml", "app/Themes/sub/c.xaml",
             "lib/Lib.csproj", "lib/Lib.cs", "lib/Gone.cs", "lib/Keep.cs", "other/Other.csproj", "other/Other.cs")
    for rel in files:
        write(repo, rel, "// " + rel + "\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "cached")
    manifest = os.path.join(tmp, "manifest.txt")
    check("the project scenario manifest exits 0", run(repo, "manifest", manifest).returncode, 0)
    git(repo, "rm", "-q", "app/Themes/b.xaml", "lib/Gone.cs")
    git(repo, "commit", "-q", "-m", "pull request")
    checkout_time = int(time.time())
    for rel in files:
        if os.path.exists(os.path.join(repo, *rel.split("/"))):
            os.utime(os.path.join(repo, *rel.split("/")), (checkout_time, checkout_time))
    manifest_time = checkout_time + 100
    os.utime(manifest, (manifest_time, manifest_time))
    done = run(repo, "stamp", manifest)
    check("the project scenario stamp exits 0", done.returncode, 0)

    for rel in ("app/App.csproj", "app/Main.cs", "app/Themes/a.xaml", "app/Themes/sub/c.xaml"):
        check(f"{rel}: an unchanged file of the project that lost a .xaml ends newer than the manifest", mtime(repo, rel) > manifest_time, True)
    for rel in ("lib/Lib.csproj", "lib/Lib.cs", "lib/Keep.cs", "other/Other.csproj", "other/Other.cs", "root.txt"):
        check(f"{rel}: a file outside the project that lost a .xaml keeps the old time, and a removed .cs freshens no project", mtime(repo, rel), OLD_TIME)
    check("the freshened count names the 4 files of the one project", "freshened 4 unchanged files of 1 projects" in done.stdout, True)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-build-cache: all checks passed")
