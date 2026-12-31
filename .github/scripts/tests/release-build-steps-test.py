#!/usr/bin/env python3
"""Three steps of the release workflow, run as build.yml holds them with gh, docker and vpk replaced (#14302).
Run: python -I .github/scripts/tests/release-build-steps-test.py

`:latest` moves only for the newest release, a failed download of the previous package never counts as one,
and the publish command in the job summary keeps an older version from becoming the latest release."""
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap

here = os.path.dirname(os.path.abspath(__file__))
workflow = os.path.normpath(os.path.join(here, "..", "..", "workflows", "build.yml"))
failures = []


def find_bash():
    if os.name == "nt":
        # The bash on a Windows PATH can be WSL's, which sees other paths. Git's own is the one the scripts use.
        for root in (os.environ.get("ProgramFiles", r"C:\Program Files"), r"C:\Program Files"):
            path = os.path.join(root, "Git", "bin", "bash.exe")
            if os.path.exists(path):
                return path
    return shutil.which("bash")


bash, pwsh = find_bash(), shutil.which("pwsh")
if not bash or not pwsh:
    print("FAIL this test needs bash and pwsh")
    sys.exit(1)
with open(workflow, encoding="utf-8") as f:
    yaml = f.read().replace("\r\n", "\n")


def block(pattern):
    found = re.search(pattern, yaml, re.S | re.M)
    if not found:
        print(f"FAIL build.yml has nothing that matches {pattern}")
        sys.exit(1)
    return textwrap.dedent(found.group(1))


def check(name, ok, detail):
    if not ok:
        failures.append(f"{name}: {detail}")


def run(command, folder, **env):
    done = subprocess.run(command, cwd=folder, env={**os.environ, **env}, capture_output=True, text=True, timeout=120)
    return done.returncode, done.stdout + done.stderr


LATEST_STEP = block(r"^      - name: Point the latest image at this version\n.*?^        run: \|\n(.*?)(?=^ {0,8}\S|\Z)")
BASH_STUBS = """
gh() { [ "$LATEST" != unreadable ] || return 1; echo "$LATEST"; }
docker() {
  case "$*" in
    login*) cat > /dev/null ;;
    *" create "*) touch moved ;;
    *" inspect "*:latest*) if [ -e moved ]; then echo sha256:this; else echo sha256:other; fi ;;
    *" inspect "*) echo sha256:this ;;
  esac
}
"""


def latest_image(latest):
    """Exit code, whether `:latest` moved, and the output, for a publish of v9.9.8 while `latest` is the newest release."""
    with tempfile.TemporaryDirectory(prefix="release-steps-") as folder:
        with open(os.path.join(folder, "step.sh"), "w", encoding="utf-8", newline="\n") as f:
            f.write(BASH_STUBS + LATEST_STEP)
        code, out = run([bash, "step.sh"], folder, LATEST=latest, TAG="v9.9.8", IMAGE="ghcr.io/owner/image", ACTOR="someone",
                        GH_TOKEN="none", GITHUB_REPOSITORY="owner/repo")
        return code, os.path.exists(os.path.join(folder, "moved")), out


code, moved, out = latest_image("v9.9.8")
check("the newest release moves :latest", code == 0 and moved, f"exit {code}, moved {moved}: {out[-400:]}")
code, moved, out = latest_image("v9.9.9")
check("an older release leaves :latest alone", code == 0 and not moved and "v9.9.9" in out, f"exit {code}, moved {moved}: {out[-400:]}")
code, moved, out = latest_image("unreadable")
check("an unreadable newest release fails the step", code != 0 and not moved, f"exit {code}, moved {moved}: {out[-400:]}")

DOWNLOAD = block(r"^(          function Invoke-VpkChannelDownload.*?^          \}\n)").replace("${{ github.repository }}", "owner/repo")
PWSH_STUBS = """
$ErrorActionPreference = 'Stop'
$script:tries = 0
function Start-Sleep { }
function gh { $global:LASTEXITCODE = 0; '[{"tag_name":"v9.9.8","prerelease":false,"draft":false,"assets":[{"name":"releases.lite.json"}]}]' }
function vpk {
  $script:tries++
  $good = $script:tries -eq [int]$env:GOOD_TRY
  Set-Content -LiteralPath (Join-Path packages "$(if ($good) { 'whole' } else { "cut$script:tries" }).nupkg") -Value x
  $global:LASTEXITCODE = if ($good) { 0 } else { 1 }
}
"""


def download(good_try):
    """Exit code, the packages left, and the output, when only try number `good_try` succeeds. Each failed one leaves a cut-off file."""
    with tempfile.TemporaryDirectory(prefix="release-steps-") as folder:
        packages = os.path.join(folder, "packages")
        os.mkdir(packages)
        with open(os.path.join(folder, "step.ps1"), "w", encoding="utf-8") as f:
            f.write(PWSH_STUBS + DOWNLOAD + "Invoke-VpkChannelDownload 'lite' 'packages'\nexit 0\n")
        code, out = run([pwsh, "-NoProfile", "-File", "step.ps1"], folder, GOOD_TRY=str(good_try))
        return code, sorted(os.listdir(packages)), out


code, left, out = download(2)
check("a failed download is tried again and its file removed", code == 0 and left == ["whole.nupkg"], f"exit {code}, left {left}: {out[-400:]}")
code, left, out = download(0)
check("a download that never succeeds fails the step", code != 0 and left == [], f"exit {code}, left {left}: {out[-400:]}")

SUMMARY_STEP = block(r"^      - name: Check that the draft holds every release file\n.*?^        run: \|\n(.*?)(?=^ {0,8}\S|\Z)")
GH_STUB = """
$ErrorActionPreference = 'Stop'
function gh { if ($env:LATEST -eq 'unreadable') { $global:LASTEXITCODE = 1 } else { $global:LASTEXITCODE = 0; $env:LATEST } }
"""


def publish_commands(tag, latest):
    """Exit code, and the publish commands in the job summary, for a whole draft of `tag` while `latest` is the newest release."""
    with tempfile.TemporaryDirectory(prefix="release-steps-") as folder:
        os.makedirs(os.path.join(folder, ".github", "scripts"))
        with open(os.path.join(folder, ".github", "scripts", "release-assets-complete.ps1"), "w", encoding="utf-8") as f:
            f.write("exit 0\n")
        with open(os.path.join(folder, "step.ps1"), "w", encoding="utf-8") as f:
            # The runner ends a pwsh step with the last exit code.
            f.write(GH_STUB + SUMMARY_STEP + "\nexit $LASTEXITCODE\n")
        summary = os.path.join(folder, "summary.md")
        code, out = run([pwsh, "-NoProfile", "-File", "step.ps1"], folder, TAG=tag, LATEST=latest, GH_TOKEN="none",
                        GITHUB_REPOSITORY="owner/repo", GITHUB_STEP_SUMMARY=summary)
        text = open(summary, encoding="utf-8").read() if os.path.exists(summary) else out
        return code, re.findall(r"`(gh release edit [^`]*)`", text)


plain = "gh release edit {} --draft=false"
for name, tag, latest, commands in (
        ("a newer version", "v9.10.0", "v9.9.9", [plain]),
        ("an older version", "v9.9.9", "v9.10.0", [plain + " --latest=false"]),
        ("an unreadable latest release", "v9.9.9", "unreadable", [plain, plain + " --latest=false"]),
        ("a rehearsal", "v9.9.9-rc.1", "v9.9.8", [])):
    got = publish_commands(tag, latest)
    check(f"the publish command for {name}", got == (0, [c.format(tag) for c in commands]), str(got))

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("release-build-steps: all checks passed")
