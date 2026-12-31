#!/usr/bin/env python3
"""Steps of the release workflow, run as build.yml holds them with gh, docker, cosign and vpk replaced (#14302).
Run: python -I .github/scripts/tests/release-build-steps-test.py

The image tags are set only on a signed build, `:latest` moves only for the newest release, a failed download of the previous package never counts as one,
nothing is uploaded to a public release, the build starts only from main or release/*,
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


LATEST_STEP = block(r"^      - name: Point the [^\n]*\n.*?^        run: \|\n(.*?)(?=^ {0,8}\S|\Z)")
BASH_STUBS = """
gh() { [ "$LATEST" != unreadable ] || return 1; echo "$LATEST"; }
docker() {
  case "$*" in
    login*) cat > /dev/null ;;
    *" create "*--tag\\ *:latest*) touch latest ;;
    *" create "*--tag\\ *:9.9.8*) touch version ;;
    *" inspect "*:latest*) if [ -e latest ]; then echo sha256:this; else echo sha256:other; fi ;;
    *" inspect "*) echo sha256:this ;;
  esac
}
cosign() { case "$*" in "verify ghcr.io/owner/image@sha256:this "*"--certificate-identity $SIGNER "*) ;; *) return 1 ;; esac; }
"""


def latest_image(latest, signer="https://github.com/owner/repo/.github/workflows/build.yml@refs/tags/v9.9.8"):
    """Exit code, whether `:latest` moved, whether `:9.9.8` was set, and the output, for a publish of v9.9.8 while `latest` is the
    newest release and `signer` signed the image."""
    with tempfile.TemporaryDirectory(prefix="release-steps-") as folder:
        with open(os.path.join(folder, "step.sh"), "w", encoding="utf-8", newline="\n") as f:
            f.write(BASH_STUBS + LATEST_STEP)
        code, out = run([bash, "step.sh"], folder, LATEST=latest, TAG="v9.9.8", IMAGE="ghcr.io/owner/image", ACTOR="someone",
                        GH_TOKEN="none", GITHUB_REPOSITORY="owner/repo", GITHUB_RUN_ID="1", SIGNER=signer)
        return code, os.path.exists(os.path.join(folder, "latest")), os.path.exists(os.path.join(folder, "version")), out


code, moved, tagged, out = latest_image("v9.9.8")
check("the newest release moves both tags", code == 0 and moved and tagged, f"exit {code}, moved {moved}, tagged {tagged}: {out[-400:]}")
code, moved, tagged, out = latest_image("v9.9.9")
check("an older release gets its tag and leaves :latest alone", code == 0 and not moved and tagged and "v9.9.9" in out,
      f"exit {code}, moved {moved}, tagged {tagged}: {out[-400:]}")
code, moved, tagged, out = latest_image("unreadable")
check("an unreadable newest release fails the step", code != 0 and not moved and not tagged, f"exit {code}, moved {moved}, tagged {tagged}: {out[-400:]}")
code, moved, tagged, out = latest_image("v9.9.8", signer="nobody")
check("an image that build.yml did not sign gets no tag", code != 0 and not moved and not tagged, f"exit {code}, moved {moved}, tagged {tagged}: {out[-400:]}")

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

# Every step that changes the release or pushes an image, run against a public release and against a draft.
GATE_PWSH = """
$ErrorActionPreference = 'Stop'
function Start-Sleep { }
function gh {
  $global:LASTEXITCODE = 0
  $text = "$args"
  if ($text -like 'release view*isDraft*') { if ($env:DRAFT -eq 'none') { $global:LASTEXITCODE = 1 } else { $env:DRAFT } }
  elseif ($text -like 'release view*') { 'releases.lite.json' }
  elseif ($text -like 'api*matching-refs/heads/main*') { 'refs/heads/main aaa'; 'refs/heads/main-old bbb' }
  elseif ($text -like 'api*matching-refs/heads/release/*') { 'refs/heads/release/9.9.8 ccc' }
  elseif ($text -like 'api*compare/*') { if ($text -like "*compare/$env:ON...*") { 'behind' } else { 'diverged' } }
  else { Add-Content -LiteralPath changes.txt -Value $text }
}
"""
GATE_BASH = """
pwsh() { command pwsh -NoProfile -Command ". ./stubs.ps1; ./$3 $4 '$5' $6 '$7'; exit \\$LASTEXITCODE"; }
gh() { echo "$*" >> changes.txt; }
git() { echo abc; }
docker() { case "$1" in login) cat > /dev/null ;; push) echo "$*" >> changes.txt ;; esac; }
"""


def step(name):
    """The body and the shell of a step."""
    text = block(r"^(      - name: " + re.escape(name) + r"\n.*?)(?=^ {0,6}\S|\Z)")
    body = re.search(r"^  run: (?:\|\n)?(.*)", text, re.S | re.M).group(1)
    return re.sub(r"\$\{\{.*?\}\}", "9.9.8", textwrap.dedent(body)), "pwsh" if "shell: pwsh" in text else "bash"


def gated(body, shell, draft, on="aaa"):
    """Exit code, the changes made to the release or the registry, and the output."""
    with tempfile.TemporaryDirectory(prefix="release-steps-") as folder:
        shutil.copytree(os.path.join(here, ".."), os.path.join(folder, ".github", "scripts"),
                        ignore=lambda _, names: [n for n in names if not n.startswith("release-")])
        for name in ("a.zip", "SHA256SUMS.txt", "velopack-lite/a.nupkg", "velopack-darlingviewer/a.nupkg"):
            path = os.path.join(folder, "releases", *name.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            open(path, "w").close()
        with open(os.path.join(folder, "Directory.Build.props"), "w", encoding="utf-8") as f:
            f.write("<Project><PropertyGroup><Version>9.9.8</Version></PropertyGroup></Project>")
        script = "step.ps1" if shell == "pwsh" else "step.sh"
        for name, text in (("stubs.ps1", GATE_PWSH), (script, (GATE_PWSH if shell == "pwsh" else GATE_BASH) + body)):
            with open(os.path.join(folder, name), "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
        code, out = run([pwsh, "-NoProfile", "-File", script] if shell == "pwsh" else [bash, script], folder, DRAFT=draft, ON=on, TAG="v9.9.8",
                        REF_TYPE="tag", COMMIT="abc", GH_TOKEN="none", GITHUB_REPOSITORY="owner/repo")
        changes = os.path.join(folder, "changes.txt")
        return code, open(changes, encoding="utf-8").read().splitlines() if os.path.exists(changes) else [], out


FEEDS = block(r"^(          \$names = @\(gh release view.*?^          \}\n)")
for name, (body, shell) in {"Delete the feeds": (FEEDS, "pwsh"), **{n: step(n) for n in (
        "Upload release assets", "Upload Lite Velopack artifacts", "Upload Darling Viewer Velopack artifacts",
        "Upload linux artifact to the release", "Build and push container image (ghcr, versioned)")}}.items():
    code, changes, out = gated(body, shell, "false")
    check(f"{name}: a public release", code != 0 and not changes and "--draft=true" in out, f"exit {code}, changes {changes}: {out[-400:]}")
    code, changes, out = gated(body, shell, "true")
    check(f"{name}: a draft", code == 0 and len(changes) == 1, f"exit {code}, changes {changes}: {out[-400:]}")

# The Windows job hands its list over with CR LF line ends.
LIST = step("List every release file")[0]
for name, given, good in (("a Windows list", "11  SHA256SUMS.txt\r\n22  a.nupkg\r", True), ("no list", "", False)):
    with tempfile.TemporaryDirectory(prefix="release-steps-") as folder:
        os.makedirs(os.path.join(folder, "releases"))
        open(os.path.join(folder, "releases", "a.tar.gz"), "w").close()
        with open(os.path.join(folder, "step.sh"), "w", encoding="utf-8", newline="\n") as f:
            f.write(LIST)
        code, out = run([bash, "step.sh"], folder, WINDOWS_FILES=given, GITHUB_RUN_ID="1")
        path = os.path.join(folder, "release-files.txt")
        lines = open(path, encoding="utf-8", newline="").read().split("\n") if os.path.exists(path) else []
    names = [re.split(r" [ *]", line, maxsplit=1)[1] for line in lines if line]
    check(f"the list of files to attest with {name}", (code == 0 and names == ["SHA256SUMS.txt", "a.nupkg", "a.tar.gz"]) if good else code != 0,
          f"exit {code}, names {names}: {out[-400:]}")

START = step("Check that the tag has a draft release")
for name, draft, on, good in (("a commit on main", "true", "aaa", True), ("a commit on a release branch", "true", "ccc", True),
                              ("a commit only on another branch", "true", "bbb", False), ("a commit on no branch", "true", "none", False),
                              ("a public release", "false", "aaa", False), ("no release", "none", "aaa", False)):
    code, _, out = gated(*START, draft, on)
    check(f"the start of the build with {name}", (code == 0) == good, f"exit {code}: {out[-400:]}")

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("release-build-steps: all checks passed")
