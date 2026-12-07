#!/usr/bin/env python3
"""The file times a cached build needs, so MSBuild's own incremental build skips the projects a pull request left alone and compiles the ones it changed (#10710, #10763).

  ci-build-cache.py manifest <out-file>                       write the manifest of the checkout: its commit and `git ls-files -s`
  ci-build-cache.py stamp <manifest> [--github-output FILE]   set the file times from the manifest, so only a changed project builds

A dev push build saves its obj folders beside a manifest of the commit it built. A pull request build restores them, and every file
in a fresh checkout is newer than every restored output, so MSBuild would find every input changed and compile everything. `stamp`
gives a tracked file whose blob and mode equal the manifest's the fixed old time below. A project with no newer input then skips its
compile, and the SDK's CoreCompileInputs.cache still sees an added or removed source file, because it hashes the item list and not times.

The restored outputs keep the times of the dev build that wrote them, and that build can finish after the pull request's checkout. A
changed, added or dirty file (a tracked file whose working copy differs from the index) therefore gets a time past the restored outputs and
not the checkout time: two seconds past the later of now and the manifest's own time. The manifest is written after the dev build, so it
is newer than every output that build wrote, and it also covers a clock that runs behind on the runner that built (#10763).

A removed file that is not a `.cs` file (a wildcard resource such as `Themes/*.xaml` or `Resources/PlanIcons/*.png`) leaves every remaining
input of its project older than the output, so the resource step would keep the deleted file. `stamp` sets every tracked file under the
nearest folder above the removed path that holds a tracked `.csproj` to that same later time, so the project builds again. A removed
`.cs` file needs none of this: the item list it leaves out changes the CoreCompileInputs hash (#10763).

It prints `stamped`, `changed`, `added` and `removed` counts, then a count of the files the project rule set to the later time, and,
with --github-output, writes `base_commit=<sha>` (the commit the manifest names) for the workflow to pass as SourceRevisionId:
Directory.Build.props stamps that commit into every assembly (#9591), so the commit of the cached build keeps the generated
AssemblyInfo of an untouched project byte-identical and its compile skippable.
"""
import argparse
import os
import subprocess
import sys
import time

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


def project_folder(path, project_folders):
    """The nearest folder at or above `path` that holds a tracked .csproj, or None. The repository root is ''."""
    folder = os.path.dirname(path)
    while True:
        if folder in project_folders:
            return folder
        if not folder:
            return None
        folder = os.path.dirname(folder)


def stamp(manifest_path, github_output):
    commit, base = read_manifest(manifest_path)
    now = tracked()
    modified = dirty()
    # Past the restored outputs: the manifest is newer than every output of the build that saved it (#10763).
    fresh = max(time.time(), os.path.getmtime(manifest_path)) + 2
    stamped = changed = added = 0
    new_time = set()
    for p, entry in now.items():
        if p not in base:
            added += 1
            new_time.add(p)
        elif base[p] != entry or p in modified:
            changed += 1
            new_time.add(p)
    removed_paths = [p for p in base if p not in now]
    # A removed resource leaves every remaining input of its project older than the output, so the project's files all get the new time.
    project_folders = {os.path.dirname(p) for p in now if p.endswith(".csproj")}
    rebuilt_folders = set()
    for p in removed_paths:
        if not p.endswith(".cs"):
            folder = project_folder(p, project_folders)
            if folder is not None:
                rebuilt_folders.add(folder)
    project_files = set()
    for p in now:
        if any(not f or p.startswith(f + "/") for f in rebuilt_folders):
            project_files.add(p)
    freshened = 0
    for p, entry in now.items():
        if entry[0] not in REGULAR_MODES or not os.path.isfile(p):
            continue
        if p in new_time:
            os.utime(p, (fresh, fresh))
        elif p in project_files:
            os.utime(p, (fresh, fresh))
            freshened += 1
        else:
            os.utime(p, (OLD_TIME, OLD_TIME))
            stamped += 1
    print(f"base commit {commit}: stamped {stamped}, changed {changed}, added {added}, removed {len(removed_paths)}")
    print(f"freshened {freshened} unchanged files of {len(rebuilt_folders)} projects that lost a file other than .cs")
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
