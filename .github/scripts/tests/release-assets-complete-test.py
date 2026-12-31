#!/usr/bin/env python3
"""release-assets-complete.ps1 passes a whole release and names each file that is missing or not finished (#14302).
Run: python -I .github/scripts/tests/release-assets-complete-test.py

Each case runs the real script on a folder with the release's file list, checksum files and feeds. No case uses the network."""
import json
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.normpath(os.path.join(here, "..", "release-assets-complete.ps1"))
pwsh = shutil.which("pwsh")
if not pwsh:
    print("FAIL pwsh is not on the PATH: release-assets-complete.ps1 needs PowerShell 7")
    sys.exit(1)
failures = []

LISTS = {
    "SHA256SUMS.txt": ["PerformanceMonitorLite-9.9.9.zip", "PerformanceMonitorDarling-9.9.9.zip", "PerformanceMonitorDarlingExport-9.9.9-win-x64.zip"],
    "SHA256SUMS-linux.txt": ["PerformanceMonitorDarling-linux-x64-9.9.9.tar.gz", "PerformanceMonitorDarling-compose-9.9.9.tar.gz",
                             "PerformanceMonitorDarlingExport-9.9.9-linux-x64.zip"],
    "releases.lite.json": ["PerformanceMonitorLite-9.9.9-lite-full.nupkg", "PerformanceMonitorLite-9.9.9-lite-delta.nupkg"],
    "releases.darlingviewer.json": ["PerformanceMonitorDarlingViewer-9.9.9-darlingviewer-full.nupkg"],
}
INSTALLERS = [
    "PerformanceMonitorLite-lite-Setup.exe", "PerformanceMonitorLite-lite-Portable.zip",
    "PerformanceMonitorDarlingViewer-darlingviewer-Setup.exe", "PerformanceMonitorDarlingViewer-darlingviewer-Portable.zip",
]
EVERY_FILE = [*LISTS, *INSTALLERS, *(n for names in LISTS.values() for n in names)]


def run(drop=(), change=None, lists=None, add=(), tag="v9.9.9"):
    """Exit code and output for a release with `add` and without `drop`, with `change` {name: fields} and `lists` {file: names} laid over it."""
    contents = {**LISTS, **(lists or {})}
    with tempfile.TemporaryDirectory(prefix="release-assets-") as folder:
        for name, names in contents.items():
            with open(os.path.join(folder, name), "w", encoding="utf-8", newline="\n") as f:
                if name.endswith(".json"):
                    json.dump({"Assets": [{"FileName": n, "Size": 5} for n in names]}, f)
                else:
                    f.write("".join(f"{'a' * 64}  {n}\n" for n in names))
        assets = [{"name": n, "state": "uploaded", "size": 5, **(change or {}).get(n, {})} for n in [*EVERY_FILE, *add] if n not in drop]
        listing = os.path.join(folder, "assets.json")
        with open(listing, "w", encoding="utf-8") as f:
            json.dump(assets, f)
        done = subprocess.run([pwsh, "-NoProfile", "-File", script, "-Tag", tag, "-Repository", "owner/repo", "-AssetsJson", listing],
                              capture_output=True, text=True, timeout=120)
    return done.returncode, done.stdout + done.stderr


def expect(name, result, code, *named):
    """The exit code, and that the errors name exactly the files in `named`."""
    got, out = result
    errors = [line for line in out.splitlines() if line.startswith("::error")]
    if got != code or len(errors) != len(named) or not all(any(n in e for e in errors) for n in named):
        failures.append(f"{name}: exit {got}, expected {code} naming {list(named)}: {out[-600:]}")


expect("a whole release", run(), 0)
for gone in ("PerformanceMonitorLite-9.9.9-lite-full.nupkg", "PerformanceMonitorDarling-9.9.9.zip",
             "PerformanceMonitorDarling-linux-x64-9.9.9.tar.gz", "PerformanceMonitorDarlingViewer-darlingviewer-Setup.exe",
             "SHA256SUMS-linux.txt", "releases.darlingviewer.json"):
    expect(f"without {gone}", run(drop=[gone]), 1, gone)
package = "PerformanceMonitorLite-9.9.9-lite-delta.nupkg"
expect("an upload that did not finish", run(change={package: {"state": "starter"}}), 1, package)
expect("an empty file", run(change={package: {"size": 0}}), 1, package)
older = "PerformanceMonitorLite-9.9.8-lite-full.nupkg"
expect("a feed that names a file the release lacks", run(lists={"releases.lite.json": [*LISTS["releases.lite.json"], older]}), 1, older)
expect("a feed that names nothing", run(lists={"releases.lite.json": []}), 1, "releases.lite.json")
expect("a checksum file that names nothing", run(lists={"SHA256SUMS.txt": []}), 1, "SHA256SUMS.txt")
compose = "PerformanceMonitorDarling-compose-9.9.9.tar.gz"
expect("a missing archive that no list names",
       run(drop=[compose], lists={"SHA256SUMS-linux.txt": [n for n in LISTS["SHA256SUMS-linux.txt"] if n != compose]}), 1, compose)
expect("a feed with only the previous version's full package", run(lists={"releases.lite.json": [older]}, add=[older]), 1, "releases.lite.json")
expect("a whole release under an rc tag", run(tag="v9.9.9-rc.1"), 0)
expect("two faults at once", run(drop=[package], change={INSTALLERS[0]: {"size": 0}}), 1, package, INSTALLERS[0])

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("release-assets-complete: all checks passed")
