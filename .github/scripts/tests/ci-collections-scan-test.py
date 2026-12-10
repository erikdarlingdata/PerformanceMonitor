"""Behaviour checks for ci-collections-scan.py (#10625): the detached scan a build job starts, and the wait that fails the job."""
import hashlib
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(here, "..", "ci-collections-scan.py")
failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"FAIL {name}: expected {expected!r}, got {actual!r}")


def run(*args):
    return subprocess.run([sys.executable, "-I", SCRIPT, *args], capture_output=True, text=True, timeout=120)


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com", *args], capture_output=True, text=True, check=True).stdout.strip()


with tempfile.TemporaryDirectory() as tmp:
    tests_dir = os.path.join(tmp, "Tests")
    os.makedirs(tests_dir)
    git(tmp, "init", "-q")  # the scan records the commit its tests directory's repository is at (#10650)
    with open(os.path.join(tests_dir, "Sample.cs"), "w", encoding="utf-8") as f:
        f.write('namespace T;\n\n[Collection("serial-sample")]\npublic class SampleTests\n{\n}\n\n[Collection("other-sample")]\npublic class OtherTests\n{\n}\n')
    git(tmp, "add", "Tests")
    git(tmp, "commit", "-q", "-m", "x")
    head = git(tmp, "rev-parse", "HEAD")
    out_dir = os.path.join(tmp, "out")
    os.makedirs(out_dir)

    # A scan that was started and finished: wait passes, and the file holds what `collections` printed for the class.
    check("start returns 0", run("start", "darling", tests_dir, "--out-dir", out_dir).returncode, 0)
    waited = run("wait", "darling", "--out-dir", out_dir, "--timeout", "60")
    check("wait passes after a scan", waited.returncode, 0)
    with open(os.path.join(out_dir, "ci-collections-darling.txt"), encoding="utf-8") as f:
        text = f.read()
    check("the output names the class's collection", "use\tSampleTests\tserial-sample" in text.replace("\r", ""), True)

    check("the output's first line is the commit it was made from", text.replace("\r", "").split("\n")[0], f"rev\t{head}")

    # #10655: the scan records the tests folder (relative to the repository root, forward slashes) and a fingerprint of its uncommitted
    # state, so a leg can refuse a scan made before an edit that leaves HEAD unchanged.
    check("the output records the folder it read", text.replace("\r", "").split("\n")[1], "dir\tTests")
    tree_line = text.replace("\r", "").split("\n")[2]
    check("the output records a tree fingerprint", bool(re.fullmatch(r"tree\t[0-9a-f]{64}", tree_line)), True)
    # #10667: the fourth line counts the body rows and digests them, so a scan cut at a row boundary no longer matches it.
    scan_lines = text.replace("\r", "").split("\n")[:-1]
    body_rows = scan_lines[4:]
    check("the output's fourth line is the body count and digest", scan_lines[3], f"body\t{len(body_rows)}\t" + hashlib.sha256("\n".join(body_rows).encode("utf-8")).hexdigest())
    check("the body holds both classes", len(body_rows), 2)

    def fingerprint():
        done = run("fingerprint", tests_dir)
        return done.returncode, done.stdout.replace("\r", "")

    base = fingerprint()
    check("the fingerprint matches what the scan recorded", base, (0, f"dir\tTests\n{tree_line}\n"))
    check("the fingerprint is stable while nothing changes", fingerprint(), base)
    # A build writes bin/ and obj/ beside the sources, and a hosted leg downloads them: the repository's own .gitignore must hide them.
    shutil.copy(os.path.join(here, "..", "..", "..", ".gitignore"), os.path.join(tmp, ".gitignore"))
    git(tmp, "add", ".gitignore")
    git(tmp, "commit", "-q", "-m", "ignore")
    base = fingerprint()
    for built in ("bin/Release/Tests.dll", "obj/project.assets.json", "obj/Generated.cs"):
        os.makedirs(os.path.dirname(os.path.join(tests_dir, built)), exist_ok=True)
        with open(os.path.join(tests_dir, built), "w", encoding="utf-8") as f:
            f.write("built")
    check("build output in bin and obj does not change the fingerprint", fingerprint(), base)
    sample = os.path.join(tests_dir, "Sample.cs")
    with open(sample, "rb") as f:  # bytes, so restoring the file restores its line endings too
        original = f.read()
    with open(sample, "wb") as f:
        f.write(re.sub(rb'\[Collection\("serial-sample"\)\]\r?\n', b"", original))  # the edit that moves a class out of its collection and leaves HEAD alone
    edited = fingerprint()
    check("an uncommitted edit to a committed file changes the fingerprint", (edited[0], edited[1] != base[1]), (0, True))
    with open(sample, "wb") as f:
        f.write(original)
    check("undoing the edit restores the fingerprint", fingerprint(), base)
    fresh_file = os.path.join(tests_dir, "New.cs")
    with open(fresh_file, "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("a")]\nclass A {}\n')
    added = fingerprint()
    check("a new untracked file changes the fingerprint", (added[0], added[1] != base[1]), (0, True))
    with open(fresh_file, "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("b")]\nclass A {}\n')
    check("an edit to an untracked file changes the fingerprint", fingerprint()[1] not in (base[1], added[1]), True)
    os.remove(fresh_file)
    check("removing the new file restores the fingerprint", fingerprint(), base)

    # #10667: a C# source Git ignores is still a source the packer reads, so an edit to it changes the fingerprint.
    with open(os.path.join(tmp, ".gitignore"), "a", encoding="utf-8", newline="\n") as f:
        f.write("\nGeneratedSources/\n")
    base = fingerprint()
    ignored_file = os.path.join(tests_dir, "GeneratedSources", "Gen.cs")
    os.makedirs(os.path.dirname(ignored_file))
    with open(ignored_file, "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("a")]\nclass Gen {}\n')
    check("git ignores the source", git(tmp, "status", "--porcelain", "--ignored", "--", "Tests/GeneratedSources").startswith("!!"), True)
    ignored = fingerprint()
    check("an ignored source changes the fingerprint", (ignored[0], ignored[1] != base[1]), (0, True))
    with open(ignored_file, "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("b")]\nclass Gen {}\n')
    check("an edit to an ignored source changes the fingerprint", fingerprint()[1] not in (base[1], ignored[1]), True)
    shutil.rmtree(os.path.dirname(ignored_file))
    check("removing the ignored source restores the fingerprint", fingerprint(), base)

    # #10667: the source count tells a folder with no sources from one whose sources name no collection.
    def sources(folder):
        done = run("sources", folder)
        return done.returncode, done.stdout.strip()

    check("sources counts the .cs files outside bin and obj", sources(tests_dir), (0, "1"))
    check("sources of a folder that is not there is zero", sources(os.path.join(tmp, "NoSuchFolder")), (0, "0"))
    build_only = os.path.join(tmp, "BuildOnly")
    for built in ("bin/Debug/Tests.dll", "obj/Debug/Tests.AssemblyInfo.cs", "bin/Debug/Gen.cs"):
        os.makedirs(os.path.dirname(os.path.join(build_only, built)), exist_ok=True)
        with open(os.path.join(build_only, built), "w", encoding="utf-8") as f:
            f.write("built")
    check("sources of a folder with only build output is zero", sources(build_only), (0, "0"))

    # #10655: every line of a finished scan must be a known shape with its fields filled in, and the wait names the first that is not.
    # The header lines are present, so only the shape is wrong.
    def scan_text(rows):
        """A scan the way the worker writes it: the four header lines in order, then the rows the body line counts and digests."""
        digest = hashlib.sha256("\n".join(rows).encode("utf-8")).hexdigest()
        return "".join(ln + "\n" for ln in ("rev\tabc", "dir\tTests", "tree\t" + "0" * 64, f"body\t{len(rows)}\t{digest}", *rows))

    def finished(name, content):
        with open(os.path.join(out_dir, f"ci-collections-{name}.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write(content)
        with open(os.path.join(out_dir, f"ci-collections-{name}.rc"), "w", encoding="ascii") as f:
            f.write("0\n")
        return run("wait", name, "--out-dir", out_dir, "--timeout", "5")

    two_rows = ["use\tFirst\tcol-a", "use\tSecond\tcol-b"]
    check("wait passes a well formed scan", finished("wellformed", scan_text(two_rows)).returncode, 0)
    for index, bad in enumerate(("use\tOnlyClass", "use\tA\t", "use\t\tB", "use\tA\tB\tC", "serial", "serial\t", "serial\tA\tB", "bogus\tx", "", "rev\t", "body\t1")):
        shaped = finished(f"shape{index}", scan_text(["use\tFine\tcol"]) + bad + "\n")
        check(f"wait refuses the line {bad!r} and names it", (shaped.returncode, f"line 6: {bad!r}" in shaped.stdout), (1, True))
    for index, missing in enumerate(("rev", "dir", "tree", "body")):
        full = scan_text(["use\tFine\tcol"]).splitlines()
        short = finished(f"missing{index}", "".join(ln + "\n" for ln in full if not ln.startswith(missing + "\t")))
        check(f"wait refuses a scan with no {missing} line", (short.returncode, f"no {missing} line" in short.stdout), (1, True))

    # #10667: a scan cut at a row boundary keeps every line well formed and its header intact. The body line counts and digests the
    # rows, so the missing row is found, and a row swapped for another is found by the digest.
    cut = scan_text(two_rows).splitlines()[:-1]
    truncated = finished("truncated", "".join(ln + "\n" for ln in cut))
    check("wait refuses a scan with a trailing row dropped", (truncated.returncode, "counts 2 rows but 1 follow" in truncated.stdout), (1, True))
    swapped = finished("swapped", scan_text(two_rows).replace("col-b", "col-c"))
    check("wait refuses a scan with a row edited", (swapped.returncode, "does not match its digest" in swapped.stdout), (1, True))
    # A repeated header: the first copy of each line is right, so only the repeat shows it. Each header line is repeated at the end,
    # between the rows and right after itself.
    good = scan_text(two_rows).splitlines()
    for index, kind in enumerate(("rev", "dir", "tree", "body")):
        again = next(ln for ln in good if ln.startswith(kind + "\t"))
        for where, lines in (("at the end", good + [again]), ("between the rows", good[:5] + [again] + good[5:]), ("after itself", good[:index + 1] + [again] + good[index + 1:])):
            repeated = finished(f"repeat{kind}", "".join(ln + "\n" for ln in lines))
            check(f"wait refuses a {kind} line repeated {where}", (repeated.returncode, "is a second" in repeated.stdout or "in that order" in repeated.stdout), (1, True))
    out_of_order = finished("order", "".join(ln + "\n" for ln in good[1:2] + good[0:1] + good[2:]))
    check("wait refuses header lines out of order", (out_of_order.returncode, "in that order" in out_of_order.stdout), (1, True))

    # A tests folder outside any repository: the scan cannot record its commit, and wait says the scan failed, not that one program did.
    with tempfile.TemporaryDirectory() as outside:
        loose = os.path.join(outside, "Tests")
        os.makedirs(loose)
        no_repo_env = {**os.environ, "GIT_CEILING_DIRECTORIES": outside}
        subprocess.run([sys.executable, "-I", SCRIPT, "start", "loose", loose, "--out-dir", out_dir], env=no_repo_env, check=True, capture_output=True)
        lost = subprocess.run([sys.executable, "-I", SCRIPT, "wait", "loose", "--out-dir", out_dir, "--timeout", "30"], env=no_repo_env, capture_output=True, text=True)
        check("wait fails for a folder outside a repository and says what failed", (lost.returncode, "the collection scan exited 1" in lost.stdout, "git rev-parse HEAD failed" in lost.stdout), (1, True, True))

    # A scan that read no source fails the job instead of handing every leg an empty split. The folder is readable and its
    # sources name no collection, so the scan itself succeeds: its output holds the header and no use or serial line (#10650).
    bare_dir = os.path.join(tmp, "Bare")
    os.makedirs(bare_dir)
    with open(os.path.join(bare_dir, "Plain.cs"), "w", encoding="utf-8") as f:
        f.write("namespace T;\n\npublic class PlainTests\n{\n}\n")
    check("start returns 0 on a folder with no collection", run("start", "lite", bare_dir, "--out-dir", out_dir).returncode, 0)
    empty = run("wait", "lite", "--out-dir", out_dir, "--timeout", "60")
    check("wait fails on a scan with no use or serial line", (empty.returncode, "found nothing" in empty.stdout), (1, True))

    # A start into an --out-dir that is not there yet makes it: the worker could open no file in it and wrote no rc file, so wait stalled.
    fresh_dir = os.path.join(tmp, "not", "yet", "there")
    check("start returns 0 into a missing out dir", run("start", "darling", tests_dir, "--out-dir", fresh_dir).returncode, 0)
    fresh = run("wait", "darling", "--out-dir", fresh_dir, "--timeout", "15")
    check("wait passes after a start into a missing out dir", fresh.returncode, 0)

    # A scan that was never started (or whose process died) leaves no rc file: wait fails once its timeout passes.
    never = run("wait", "never", "--out-dir", out_dir, "--timeout", "1")
    check("wait fails when no scan was started", never.returncode, 1)

    # A scan that exited non-zero fails the job and prints its error text.
    with open(os.path.join(out_dir, "ci-collections-bad.txt"), "w", encoding="utf-8") as f:
        f.write("use\tX\ty\n")
    with open(os.path.join(out_dir, "ci-collections-bad.rc"), "w", encoding="ascii") as f:
        f.write("3\n")
    with open(os.path.join(out_dir, "ci-collections-bad.err"), "w", encoding="utf-8") as f:
        f.write("boom from the scan\n")
    bad = run("wait", "bad", "--out-dir", out_dir, "--timeout", "5")
    check("wait fails on a non-zero scan", (bad.returncode, "boom from the scan" in bad.stdout), (1, True))


# #10667: the Lite scan's fingerprint covers the Darling.Tests constant Lite.Tests resolves a collection name from. A mirror of the
# repository layout (the scripts, Darling.Tests and Lite.Tests) makes the scan's own tree the one under test, since the script
# finds both trees relative to itself.
def make_mirror(root):
    scripts = os.path.join(root, ".github", "scripts")
    os.makedirs(scripts)
    for name in ("ci-collections-scan.py", "darling-shard-pack.py", "lite-shard-pack.py"):
        shutil.copy(os.path.join(here, "..", name), scripts)
    for folder, name, text in (("Darling/Darling.Tests", "ApplicationThemeGuard.cs", 'public static class ThemeHolder\n{\n    public const string Name = "theme-a";\n}\n'),
                               ("Lite.Tests", "LiteUses.cs", '[Collection(ThemeHolder.Name)]\npublic class LiteUsesTests\n{\n}\n')):
        os.makedirs(os.path.join(root, folder))
        with open(os.path.join(root, folder, name), "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
    # #10820: Lite.Tests links a [Collection] class in from a folder that is neither test tree, as it links WpfExitSwitchTests in from
    # Darling.Tests and the UI smoke walk's guards in from tools/. The project file writes its separators as backslashes.
    os.makedirs(os.path.join(root, "tools", "linked"))
    with open(os.path.join(root, "tools", "linked", "LinkedTiming.cs"), "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("timing")] // the exit time is a clock; the timing collection runs alone.\npublic sealed class LinkedTimingTests\n{\n}\n')
    with open(os.path.join(root, "Lite.Tests", "Lite.Tests.csproj"), "w", encoding="utf-8", newline="\n") as f:
        f.write('<Project Sdk="Microsoft.NET.Sdk">\n  <ItemGroup>\n    <Compile Include="..\\tools\\linked\\LinkedTiming.cs" Link="LinkedTiming.cs" />\n  </ItemGroup>\n</Project>\n')
    git(root, "init", "-q")
    git(root, "add", ".github", "Darling", "Lite.Tests", "tools")
    git(root, "commit", "-q", "-m", "x")
    return os.path.join(scripts, "ci-collections-scan.py")


with tempfile.TemporaryDirectory() as mirror:
    mirror_script = make_mirror(mirror)

    def mirror_run(*args):
        return subprocess.run([sys.executable, "-I", mirror_script, *args], capture_output=True, text=True, timeout=120)

    scans = os.path.join(mirror, "scans")
    mirror_run("start", "lite", os.path.join(mirror, "Lite.Tests"), "--out-dir", scans)
    check("the mirror's lite scan finishes", mirror_run("wait", "lite", "--out-dir", scans, "--timeout", "60").returncode, 0)
    with open(os.path.join(scans, "ci-collections-lite.txt"), encoding="utf-8") as f:
        saved = f.read().replace("\r", "").split("\n")
    check("the lite scan resolved the linked constant", "use\tLiteUsesTests\ttheme-a" in saved, True)
    saved_tree = next(ln for ln in saved if ln.startswith("tree\t"))
    own = mirror_run("fingerprint", os.path.join(mirror, "Lite.Tests")).stdout.replace("\r", "")
    check("the lite fingerprint matches its own scan", saved_tree in own.split("\n"), True)
    theme = os.path.join(mirror, "Darling", "Darling.Tests", "ApplicationThemeGuard.cs")
    with open(theme, "w", encoding="utf-8", newline="\n") as f:
        f.write('public static class ThemeHolder\n{\n    public const string Name = "theme-b";\n}\n')
    own = mirror_run("fingerprint", os.path.join(mirror, "Lite.Tests")).stdout.replace("\r", "")
    check("an edit to only the linked Darling constant changes the lite fingerprint", saved_tree in own.split("\n"), False)

    # #10820: a class the project links in from outside its folder gets its row, and an edit to that file changes the fingerprint.
    check("the lite scan gives a linked timing class its row", "use\tLinkedTimingTests\ttiming" in saved, True)
    with open(theme, "w", encoding="utf-8", newline="\n") as f:
        f.write('public static class ThemeHolder\n{\n    public const string Name = "theme-a";\n}\n')
    own = mirror_run("fingerprint", os.path.join(mirror, "Lite.Tests")).stdout.replace("\r", "")
    check("undoing the Darling edit restores the lite fingerprint", saved_tree in own.split("\n"), True)
    with open(os.path.join(mirror, "tools", "linked", "LinkedTiming.cs"), "a", encoding="utf-8", newline="\n") as f:
        f.write("// edited\n")
    own = mirror_run("fingerprint", os.path.join(mirror, "Lite.Tests")).stdout.replace("\r", "")
    check("an edit to a linked file outside both test trees changes the lite fingerprint", saved_tree in own.split("\n"), False)

    # #10834: a new link to a file the Darling tree already holds adds no content to the hash (it is hashed once, under the Darling
    # tag), so the project's list of links is part of the fingerprint. Removing the link restores it.
    with open(os.path.join(mirror, "tools", "linked", "LinkedTiming.cs"), "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("timing")] // the exit time is a clock; the timing collection runs alone.\npublic sealed class LinkedTimingTests\n{\n}\n')
    own = mirror_run("fingerprint", os.path.join(mirror, "Lite.Tests")).stdout.replace("\r", "")
    check("the lite fingerprint is back to the scan's after the edits are undone", saved_tree in own.split("\n"), True)
    csproj = os.path.join(mirror, "Lite.Tests", "Lite.Tests.csproj")
    with open(csproj, encoding="utf-8", newline="") as f:
        csproj_text = f.read()
    with open(csproj, "w", encoding="utf-8", newline="\n") as f:
        f.write(csproj_text.replace("  </ItemGroup>", '    <Compile Include="..\\Darling\\Darling.Tests\\ApplicationThemeGuard.cs" Link="ApplicationThemeGuard.cs" />\n  </ItemGroup>'))
    own = mirror_run("fingerprint", os.path.join(mirror, "Lite.Tests")).stdout.replace("\r", "")
    check("a new link to a file the Darling tree already holds changes the lite fingerprint", saved_tree in own.split("\n"), False)
    with open(csproj, "w", encoding="utf-8", newline="") as f:
        f.write(csproj_text)
    own = mirror_run("fingerprint", os.path.join(mirror, "Lite.Tests")).stdout.replace("\r", "")
    check("removing that link restores the lite fingerprint", saved_tree in own.split("\n"), True)

# #10667: the scan hashes the sources before and after the packer reads them. A packer that sees a source change while it runs
# (stood in for here by one that edits a file) leaves a tree line that does not describe what it read, so the scan fails.
module_spec = importlib.util.spec_from_file_location("ci_collections_scan_under_test", SCRIPT)
scan_module = importlib.util.module_from_spec(module_spec)
sys.dont_write_bytecode = True
module_spec.loader.exec_module(scan_module)
with tempfile.TemporaryDirectory() as race:
    git(race, "init", "-q")
    os.makedirs(os.path.join(race, "Tests"))
    with open(os.path.join(race, "Tests", "Sample.cs"), "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("a")]\npublic class SampleTests {}\n')
    git(race, "add", "Tests")
    git(race, "commit", "-q", "-m", "x")
    stub = os.path.join(race, "edits-while-reading.py")
    with open(stub, "w", encoding="utf-8", newline="\n") as f:
        f.write("import os, sys\n"
                "with open(os.path.join(sys.argv[3], 'Sample.cs'), 'a', encoding='utf-8') as g:\n"
                "    g.write('// edited while the scan ran\\n')\n"
                "print('use\\tSampleTests\\ta')\n")
    scan_module.PACK = stub
    race_out = os.path.join(race, "out")
    os.makedirs(race_out)
    scan_module.worker("race", os.path.join(race, "Tests"), race_out)
    with open(os.path.join(race_out, "ci-collections-race.rc"), encoding="ascii") as f:
        check("the worker fails a scan whose sources changed while the packer read them", f.read().strip(), "1")
    with open(os.path.join(race_out, "ci-collections-race.err"), encoding="utf-8") as f:
        check("the worker says a source changed while it read", "changed while the scan was reading" in f.read(), True)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-collections-scan: all checks passed")
