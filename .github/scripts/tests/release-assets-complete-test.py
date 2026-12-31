#!/usr/bin/env python3
"""release-assets-complete.ps1 passes a whole release and names each file that is missing, not finished, unexpected or not the attested one (#14302).
Run: python -I .github/scripts/tests/release-assets-complete-test.py

Each case runs the real script on a folder with the release's file list, checksum files, feeds and attestations. No case uses the network."""
import hashlib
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


CHART = ["performancemonitor-darling-9.9.9.tgz", "SHA256SUMS-helm.txt"]


def sha(name):
    return hashlib.sha256(name.encode()).hexdigest()


def run(drop=(), change=None, lists=None, add=(), tag="v9.9.9", listed=None, attested=None, public=False):
    """Exit code and output for a release with `add` and without `drop`, with `change` {name: fields} and `lists` {file: names} laid over it.
    `listed` {name: hash} changes what the checksum files and feeds say. `attested` is a list of {name: hash}, one per attestation;
    without it, one attestation covers every file of the release except the chart."""
    listed = listed or {}
    contents = {**LISTS, **(lists or {})}
    with tempfile.TemporaryDirectory(prefix="release-assets-") as folder:
        for name, names in contents.items():
            with open(os.path.join(folder, name), "w", encoding="utf-8", newline="\n") as f:
                if name.endswith(".json"):
                    json.dump({"Assets": [{"FileName": n, "SHA256": listed.get(n, sha(n)).upper(), "Size": 5} for n in names]}, f)
                else:
                    f.write("".join(f"{listed.get(n, sha(n))}  {n}\n" for n in names))
        assets = [{"name": n, "state": "uploaded", "size": 5, "digest": f"sha256:{sha(n)}", **(change or {}).get(n, {})} for n in [*EVERY_FILE, *add] if n not in drop]
        listing = os.path.join(folder, "assets.json")
        with open(listing, "w", encoding="utf-8") as f:
            json.dump(assets, f)
        if attested is None:
            attested = [{a["name"]: a["digest"][7:] for a in assets if a["name"] not in CHART}]
        with open(os.path.join(folder, "attestations.json"), "w", encoding="utf-8") as f:
            json.dump([{"verificationResult": {"statement": {"subject": [{"name": n, "digest": {"sha256": h}} for n, h in one.items()]}}}
                       for one in attested], f)
        done = subprocess.run([pwsh, "-NoProfile", "-File", script, "-Tag", tag, "-Repository", "owner/repo", "-AssetsJson", listing, *(["-Public"] if public else [])],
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
zipped, setup, other = "PerformanceMonitorLite-9.9.9.zip", INSTALLERS[0], "b" * 64
whole = {n: sha(n) for n in EVERY_FILE}
expect("a file that differs from its checksum file", run(listed={zipped: other}), 1, zipped)
expect("a package that differs from its feed", run(listed={package: other}), 1, package)
expect("a file with no digest", run(change={zipped: {"digest": None}}, attested=[whole]), 1, zipped)
expect("a file nobody expects", run(add=["extra.zip"], attested=[whole]), 1, "extra.zip")
expect("the chart on a draft", run(add=CHART), 1, *CHART)
expect("the chart on a public release", run(add=CHART, public=True), 0)
expect("an installer that is not the attested one", run(change={setup: {"digest": f"sha256:{other}"}}, attested=[whole]), 1, setup)
expect("a package and its feed replaced together",
       run(listed={package: other}, change={package: {"digest": f"sha256:{other}"}, "releases.lite.json": {"digest": f"sha256:{other}"}}, attested=[whole]),
       1, package, "releases.lite.json")
expect("no attestation", run(attested=[]), 1, "SHA256SUMS.txt")
expect("an attestation that leaves a file out", run(attested=[{n: h for n, h in whole.items() if n != setup}]), 1, setup)
expect("a second build's attestation beside the right one", run(attested=[{n: other for n in EVERY_FILE}, whole]), 0)
expect("files of two attested builds", run(attested=[{**whole, setup: other}, {n: h if n in (setup, "SHA256SUMS.txt") else other for n, h in whole.items()}]), 1, setup)
expect("two faults at once", run(drop=[package], change={INSTALLERS[0]: {"size": 0}}), 1, package, INSTALLERS[0])

# With no -AssetsJson the script asks gh, which this function replaces. Only a call that names the exact signer gets an attestation.
SIGNER = "https://github.com/owner/repo/.github/workflows/build.yml@refs/tags/v9.9.9"
GH = """
$global:tries = 0
function global:Start-Sleep { }
function global:gh {
  $global:LASTEXITCODE = 0
  $text = "$args"
  if ($text -like '*/assets*') { Get-Content assets.jsonl }
  elseif ($text -like 'api*') { '{"id":1,"tag_name":"v9.9.8","draft":false}'; '{"id":2,"tag_name":"v9.9.9","draft":true}' }
  elseif ($text -like 'release download*') { Copy-Item $args[$args.IndexOf('-p') + 1] $args[$args.IndexOf('-D') + 1] }
  elseif ($text -clike "attestation verify*--cert-identity $env:SIGNER *" -and ++$global:tries -ge [int]$env:GOOD_TRY) { Get-Content attestations.json }
  else { $global:LASTEXITCODE = 1 }
}
"""


def online(good_try, signer=SIGNER):
    with tempfile.TemporaryDirectory(prefix="release-assets-") as folder:
        def write(name, text):
            with open(os.path.join(folder, name), "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
        for name, names in LISTS.items():
            write(name, json.dumps({"Assets": [{"FileName": n, "SHA256": sha(n)} for n in names]}) if name.endswith(".json")
                  else "".join(f"{sha(n)}  {n}\n" for n in names))
        write("assets.jsonl", "".join(json.dumps({"name": n, "state": "uploaded", "size": 5, "digest": f"sha256:{h}"}) + "\n" for n, h in whole.items()))
        write("attestations.json", json.dumps([{"verificationResult": {"statement": {"subject": [{"name": n, "digest": {"sha256": h}} for n, h in whole.items()]}}}]))
        write("run.ps1", GH + f"& '{script}' -Tag v9.9.9 -Repository owner/repo\nexit $LASTEXITCODE\n")
        done = subprocess.run([pwsh, "-NoProfile", "-File", "run.ps1"], cwd=folder, capture_output=True, text=True, timeout=120,
                              env={**os.environ, "SIGNER": signer, "GOOD_TRY": str(good_try)})
    return done.returncode, done.stdout + done.stderr


expect("a draft read through gh", online(1), 0)
expect("an attestation that GitHub returns late", online(3), 0)
expect("an attestation by another workflow", online(1, SIGNER.replace("build.yml", "other.yml")), 1, "SHA256SUMS.txt")

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("release-assets-complete: all checks passed")
