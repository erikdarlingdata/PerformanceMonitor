#!/usr/bin/env python3
"""The file times a cached build needs, so MSBuild's own incremental build skips the projects a pull request left alone (#10710).

  ci-build-cache.py manifest <out-file>                       write the manifest of the checkout: its commit and `git ls-files -s`
  ci-build-cache.py stamp <manifest> [--github-output FILE]   set every tracked file the manifest holds with the same blob to an old time

A dev push build saves its obj folders beside a manifest of the commit it built. A pull request build restores them, and every file
in a fresh checkout is newer than every restored output, so MSBuild would find every input changed and compile everything. `stamp`
gives a tracked file whose blob and mode equal the manifest's the fixed old time below, and leaves the rest (changed, added, and
any file whose working copy differs from the index) at the time the checkout gave it. A project with no newer input then skips its
compile, and the SDK's CoreCompileInputs.cache still sees an added or removed source file, because it hashes the item list and not times.

It prints `stamped`, `changed`, `added` and `removed` counts and, with --github-output, writes `base_commit=<sha>` (the commit the
manifest names) for the workflow to pass as SourceRevisionId: Directory.Build.props stamps that commit into every assembly (#9591), so the
commit of the cached build keeps the generated AssemblyInfo of an untouched project byte-identical and its compile skippable.
"""
import argparse
import os
import subprocess
import sys

# 2000-01-01T00:00:00Z. Older than any file a build writes, and a valid Windows file time.
OLD_TIME = 946684800
# A regular file, executable or not. A symlink (120000) or a submodule (160000) has no file time worth setting.
REGULAR_MODES = ("100644", "100755")


def git(*args):
    return subprocess.run(["git", *args], capture_output=True, check=True).stdout


def tracked():
    """{path: (mode, blob)} of the index, stage 0."""
    out = git("ls-files", "-s", "-z").decode("utf-8")
    entries = {}
    for record in out.split("\0"):
        if not record:
            continue
        meta, path = record.split("\t", 1)
        mode, blob, stage = meta.split(" ")
        if stage == "0":
            entries[path] = (mode, blob)
    return entries


def dirty():
    """Tracked paths whose working copy differs from the index."""
    out = git("diff", "--name-only", "-z").decode("utf-8")
    return {p for p in out.split("\0") if p}


def write_manifest(path):
    commit = git("rev-parse", "HEAD").decode("ascii").strip()
    lines = [f"commit\t{commit}"]
    for p, (mode, blob) in sorted(tracked().items()):
        lines.append(f"{mode} {blob}\t{p}")
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")


def read_manifest(path):
    with open(path, encoding="utf-8") as fh:
        lines = fh.read().split("\n")
    head = lines[0].split("\t")
    if len(head) != 2 or head[0] != "commit" or not head[1]:
        raise SystemExit(f"{path}: the first line is not `commit<TAB><sha>`")
    entries = {}
    for line in lines[1:]:
        if not line:
            continue
        meta, p = line.split("\t", 1)
        mode, blob = meta.split(" ")
        entries[p] = (mode, blob)
    return head[1], entries


def stamp(manifest_path, github_output):
    commit, base = read_manifest(manifest_path)
    now = tracked()
    modified = dirty()
    stamped = changed = added = 0
    for p, entry in now.items():
        if p not in base:
            added += 1
        elif base[p] != entry or p in modified:
            changed += 1
        elif entry[0] in REGULAR_MODES and os.path.isfile(p):
            os.utime(p, (OLD_TIME, OLD_TIME))
            stamped += 1
    removed = sum(1 for p in base if p not in now)
    print(f"base commit {commit}: stamped {stamped}, changed {changed}, added {added}, removed {removed}")
    if github_output:
        with open(github_output, "a", encoding="utf-8", newline="\n") as fh:
            fh.write(f"base_commit={commit}\n")
    return 0


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    m = sub.add_parser("manifest")
    m.add_argument("out")
    s = sub.add_parser("stamp")
    s.add_argument("manifest")
    s.add_argument("--github-output")
    args = parser.parse_args(argv)
    if args.command == "manifest":
        write_manifest(args.out)
        return 0
    return stamp(args.manifest, args.github_output)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
