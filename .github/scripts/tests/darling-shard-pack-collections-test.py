#!/usr/bin/env python3
"""Checks for `darling-shard-pack.py collections` and the sources it reads (#10655). Run: python -I .github/scripts/tests/darling-shard-pack-collections-test.py

A source the scan cannot read used to be skipped, so the scan reported success without the collections that file declares.
  - a test source the scan cannot read fails the command, naming the file (one case holds the file open with no sharing, which
    is how a build or an editor holds one on Windows, and one case makes the path a folder, which open() cannot read on any OS);
  - a .cs file under bin or obj is build output a build writes while the scan runs, so it is left out, read or not, and its
    collections are not in the output;
  - a folder of readable sources prints its collection lines and exits 0;
  - #10667: a folder the walk cannot list is reported by name and fails the scan, where glob dropped it without a word, in the scan
    and in lite-shard-pack.py's own passes (the serial collection names, the declared classes, the linked Darling sources);
  - #10667: a collection declared DisableParallelization under obj or bin is generated output, and no pass reads it;
  - #10667: a source held open (no sharing) fails the serial pass, which used to skip a file it could not read;
  - #10667: a source that is not valid UTF-8 fails with an error that names the file, from the scan, from the serial pass and from
    the command line, where UnicodeDecodeError, which is not an OSError, stopped on a traceback that named none.
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/."""
import contextlib
import importlib.util
import io
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.normpath(os.path.join(here, "..", "darling-shard-pack.py"))
spec = importlib.util.spec_from_file_location("dsp", script)
M = importlib.util.module_from_spec(spec)
sys.dont_write_bytecode = True
spec.loader.exec_module(M)
failures = []


def collections(tests_dir, real_repo=False):
    """(exit code, stdout, stderr) of `collections --tests-dir tests_dir`. In process, with REPO_ROOT on the fixture's parent, so
    the scan does not read the thousands of sources of this checkout's two test projects each time. real_repo runs the command
    as CI does, a child process over this checkout."""
    if real_repo:
        done = subprocess.run([sys.executable, "-I", script, "collections", "--tests-dir", tests_dir], capture_output=True, text=True, timeout=120)
        return done.returncode, done.stdout, done.stderr
    out, err = io.StringIO(), io.StringIO()
    saved = M.REPO_ROOT
    M.REPO_ROOT = os.path.dirname(tests_dir)
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = M.main(["collections", "--tests-dir", tests_dir])
    finally:
        M.REPO_ROOT = saved
    return rc, out.getvalue(), err.getvalue()


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)


def hold_exclusive(path):
    """Open path with a share mode of 0, so any other open fails with a sharing violation (a PermissionError from open()). Windows only."""
    import ctypes
    from ctypes import wintypes
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.CreateFileW.restype = wintypes.HANDLE
    k32.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    handle = k32.CreateFileW(path, 0x80000000, 0, None, 3, 0x80, None)  # GENERIC_READ, no sharing, OPEN_EXISTING
    if handle is None or handle == wintypes.HANDLE(-1).value:
        raise OSError(ctypes.get_last_error(), "CreateFileW failed", path)
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    return lambda: k32.CloseHandle(handle)


def raised(call):
    """The exception a call raises, or None: a case whose old code raised some other exception fails its own check, not the file."""
    try:
        call()
    except Exception as e:  # noqa: BLE001
        return e
    return None


def lite_root(root):
    """(the old REPO_ROOT, a fresh lite-shard-pack module whose REPO_ROOT is root): its linked Darling sources are read from there."""
    lite = M._lite_pack()
    saved = lite.REPO_ROOT
    lite.REPO_ROOT = root
    return saved, lite


@contextlib.contextmanager
def denied_folder(name):
    """os.scandir raises PermissionError for any folder with this name, as an unreadable subtree does on any OS (a real ACL needs
    a privilege and a platform tool). os.walk and glob both list through os.scandir, so what each does with the error is the case."""
    real = os.scandir

    def scandir(path="."):
        if isinstance(path, (str, os.PathLike)) and os.path.basename(os.fspath(path).rstrip("/\\")) == name:
            raise PermissionError(13, "Access is denied", os.fspath(path))
        return real(path)
    os.scandir = scandir
    try:
        yield
    finally:
        os.scandir = real


GOOD = '[Collection("good-one")]\npublic sealed class GoodTests {}\n'

with tempfile.TemporaryDirectory() as root:
    # A folder of readable sources: the baseline the other cases are measured against.
    ok_dir = os.path.join(root, "ok")
    write(os.path.join(ok_dir, "Good.cs"), GOOD)
    rc, out, err = collections(ok_dir)
    if not (rc == 0 and "use\tGoodTests\tgood-one" in out):
        failures.append(f"FAIL readable sources: exit {rc}, stdout {out[-200:]!r}, stderr {err[-200:]!r}")

    # #10820: a class the project links in from outside its folder is one of its classes. The project file writes backslashes. A
    # trailing comment with a `;` after the attribute (as WpfExitSwitchTests has) must not hide the attribute from its class.
    link_dir = os.path.join(root, "linkcase", "Fixture.Tests")
    write(os.path.join(link_dir, "Good.cs"), GOOD)
    write(os.path.join(root, "linkcase", "Shared", "Timing.cs"), '[Collection("timing")] // a clock; it runs alone, after the parallel classes.\npublic sealed class LinkedTimingTests {}\n')
    write(os.path.join(root, "linkcase", "Shared", "Plain.cs"), '[Collection("plain-one")]\npublic sealed class LinkedPlainTests {}\n')
    write(os.path.join(root, "linkcase", "Shared", "NotLinked.cs"), '[Collection("not-linked")]\npublic sealed class NotLinkedTests {}\n')
    write(os.path.join(link_dir, "Fixture.Tests.csproj"),
          '<Project Sdk="Microsoft.NET.Sdk">\n  <ItemGroup>\n'
          '    <Compile Include="..\\Shared\\Timing.cs" Link="Timing.cs" />\n'
          '    <Compile Include="..\\Shared\\Plain.cs" Link="Plain.cs" />\n'
          '    <Compile Include="Good.cs" />\n  </ItemGroup>\n</Project>\n')
    rc, out, err = collections(link_dir)
    if not (rc == 0 and "use\tLinkedTimingTests\ttiming" in out and "use\tLinkedPlainTests\tplain-one" in out and "use\tGoodTests\tgood-one" in out):
        failures.append(f"FAIL a class linked in from outside the project folder: exit {rc}, stdout {out[-300:]!r}, stderr {err[-200:]!r}")
    if "NotLinkedTests" in out:
        failures.append("FAIL a source the project does not link is read as one of its classes")
    # A serial collection declared in a linked file is declared for the project too.
    write(os.path.join(root, "linkcase", "Shared", "Gate.cs"), '[CollectionDefinition("linked-gate", DisableParallelization = true)]\npublic sealed class LinkedGate {}\n')
    write(os.path.join(link_dir, "Fixture.Tests.csproj"),
          '<Project Sdk="Microsoft.NET.Sdk">\n  <ItemGroup>\n    <Compile Include="..\\Shared\\Gate.cs" Link="Gate.cs" />\n  </ItemGroup>\n</Project>\n')
    rc, out, err = collections(link_dir)
    if not (rc == 0 and "serial\tlinked-gate" in out):
        failures.append(f"FAIL a serial collection declared in a linked file: exit {rc}, stdout {out[-300:]!r}, stderr {err[-200:]!r}")
    # A linked file that is not there fails the scan and names the file: a project that does not build has no collections to record.
    write(os.path.join(link_dir, "Fixture.Tests.csproj"),
          '<Project Sdk="Microsoft.NET.Sdk">\n  <ItemGroup>\n    <Compile Include="..\\Shared\\Gone.cs" Link="Gone.cs" />\n  </ItemGroup>\n</Project>\n')
    rc, out, err = collections(link_dir)
    if not (rc != 0 and "Gone.cs" in err):
        failures.append(f"FAIL a linked file that does not exist: exit {rc}, stderr {err[-300:]!r}")

    # #10834: the project file is read as XML. A commented-out link to a file that is gone is not an item, so it does not fail the scan.
    write(os.path.join(link_dir, "Fixture.Tests.csproj"),
          '<Project Sdk="Microsoft.NET.Sdk">\n  <ItemGroup>\n    <Compile Include="..\\Shared\\Plain.cs" Link="Plain.cs" />\n'
          '    <!-- <Compile Include="..\\Shared\\Gone.cs" Link="Gone.cs" /> -->\n  </ItemGroup>\n</Project>\n')
    rc, out, err = collections(link_dir)
    if not (rc == 0 and "use\tLinkedPlainTests\tplain-one" in out):
        failures.append(f"FAIL a commented-out link to a missing file: exit {rc}, stdout {out[-300:]!r}, stderr {err[-200:]!r}")
    # An Include in single quotes is an item too, and so is one under an MSBuild namespace.
    write(os.path.join(link_dir, "Fixture.Tests.csproj"),
          "<Project Sdk='Microsoft.NET.Sdk'>\n  <ItemGroup>\n    <Compile Include='..\\Shared\\Timing.cs' Link='Timing.cs' />\n  </ItemGroup>\n</Project>\n")
    rc, out, err = collections(link_dir)
    if not (rc == 0 and "use\tLinkedTimingTests\ttiming" in out):
        failures.append(f"FAIL a single-quoted link: exit {rc}, stdout {out[-300:]!r}, stderr {err[-200:]!r}")
    write(os.path.join(link_dir, "Fixture.Tests.csproj"),
          '<Project xmlns="http://schemas.microsoft.com/developer/msbuild/2003">\n  <ItemGroup>\n    <Compile Include="..\\Shared\\Plain.cs" />\n  </ItemGroup>\n</Project>\n')
    rc, out, err = collections(link_dir)
    if not (rc == 0 and "use\tLinkedPlainTests\tplain-one" in out):
        failures.append(f"FAIL a link under the MSBuild namespace: exit {rc}, stdout {out[-300:]!r}, stderr {err[-200:]!r}")
    # A project file that is not XML fails the scan and names the file.
    write(os.path.join(link_dir, "Fixture.Tests.csproj"), '<Project>\n  <ItemGroup>\n    <Compile Include="..\\Shared\\Plain.cs" Link="Plain.cs" >\n</Project>\n')
    rc, out, err = collections(link_dir)
    if not (rc != 0 and "Fixture.Tests.csproj" in err):
        failures.append(f"FAIL a project file that is not valid XML: exit {rc}, stderr {err[-300:]!r}")

    # Build output is left out: a .cs file under obj that declares a collection is not in the output, and a .cs path under bin
    # that open() cannot read (a folder) does not fail the scan.
    build_dir = os.path.join(root, "build")
    write(os.path.join(build_dir, "Good.cs"), GOOD)
    write(os.path.join(build_dir, "obj", "Debug", "Generated.cs"), '[Collection("from-obj")]\npublic sealed class ObjTests {}\n')
    os.makedirs(os.path.join(build_dir, "bin", "Debug", "Locked.cs"))
    rc, out, err = collections(build_dir)
    if not (rc == 0 and "use\tGoodTests\tgood-one" in out and "ObjTests" not in out and "from-obj" not in out):
        failures.append(f"FAIL a .cs file under obj or bin: exit {rc}, stdout {out[-200:]!r}, stderr {err[-200:]!r}")

    # A source that is a folder: open() raises on every OS, and the command names the path.
    dir_case = os.path.join(root, "dircase")
    write(os.path.join(dir_case, "Good.cs"), GOOD)
    os.makedirs(os.path.join(dir_case, "Sub", "Unreadable.cs"))
    rc, out, err = collections(dir_case)
    if not (rc != 0 and "Unreadable.cs" in err):
        failures.append(f"FAIL an unreadable source (a folder named .cs): exit {rc}, stderr {err[-300:]!r}")
    # The same through the command line, as a leg runs it: a non-zero exit code and the file's name on stderr.
    rc, out, err = collections(dir_case, real_repo=True)
    if not (rc != 0 and "Unreadable.cs" in err):
        failures.append(f"FAIL an unreadable source through the command line: exit {rc}, stderr {err[-300:]!r}")

    # #10667: a subtree the walk cannot list. glob dropped it, so the scan passed without the collections under it.
    denied_dir = os.path.join(root, "denied")
    write(os.path.join(denied_dir, "Good.cs"), GOOD)
    write(os.path.join(denied_dir, "Locked", "Hidden.cs"), '[Collection("hidden-one")]\npublic sealed class HiddenTests {}\n')
    with denied_folder("Locked"):
        rc, out, err = collections(denied_dir)
        if not (rc != 0 and "Locked" in err):
            failures.append(f"FAIL a folder the scan cannot list: exit {rc}, stdout {out[-200:]!r}, stderr {err[-300:]!r}")
        lite = M._lite_pack()
        for what, call in (("the serial names", lambda: lite.serial_collection_names(denied_dir)),
                           ("the declared classes", lambda: lite.declared_class_names([denied_dir]))):
            e = raised(call)
            if not (isinstance(e, OSError) and "Locked" in str(e.filename)):
                failures.append(f"FAIL {what} over a folder that cannot be listed: raised {e!r}")
    linked_root = os.path.join(root, "linked")
    write(os.path.join(linked_root, "Darling", "Darling.Tests", "Theme.cs"), "public static class Theme {}\n")
    saved_root, lite = lite_root(linked_root)
    with denied_folder("Darling.Tests"):
        e = raised(lite.linked_texts)
    lite.REPO_ROOT = saved_root
    if not (isinstance(e, OSError) and "Darling.Tests" in str(e.filename)):
        failures.append(f"FAIL the linked Darling sources in a folder that cannot be listed: raised {e!r}")

    # #10667: generated serial declarations under obj and bin are not read by the serial pass either.
    gen_dir = os.path.join(root, "generated")
    write(os.path.join(gen_dir, "Good.cs"), '[CollectionDefinition("real-serial", DisableParallelization = true)]\npublic sealed class RealDef {}\n')
    write(os.path.join(gen_dir, "obj", "Debug", "Gen.cs"), '[CollectionDefinition("from-obj", DisableParallelization = true)]\npublic sealed class ObjDef {}\n')
    write(os.path.join(gen_dir, "bin", "Gen.cs"), '[CollectionDefinition("from-bin", DisableParallelization = true)]\npublic sealed class BinDef {}\n')
    names, _ = M._lite_pack().serial_collection_names(gen_dir)
    if names != {"real-serial"}:
        failures.append(f"FAIL a serial declaration under obj or bin: names {sorted(names)}")
    rc, out, err = collections(gen_dir)
    if not (rc == 0 and "serial\treal-serial" in out and "from-obj" not in out and "from-bin" not in out):
        failures.append(f"FAIL the command reads a serial declaration under obj or bin: exit {rc}, stdout {out[-200:]!r}, stderr {err[-200:]!r}")

    # #10667: MSBuild compiles a source named with an uppercase .CS extension on Windows, so both packers read it, as
    # glob did and as ci-collections-scan.py does: its class keeps its use row and its serial declaration its serial row.
    case_dir = os.path.join(root, "upper")
    write(os.path.join(case_dir, "Good.cs"), GOOD)
    write(os.path.join(case_dir, "UpperTests.CS"),
          '[Collection("upper-one")]\npublic sealed class UpperTests {}\n'
          '[CollectionDefinition("upper-serial", DisableParallelization = true)]\npublic sealed class UpperDef {}\n')
    rc, out, err = collections(case_dir)
    if not (rc == 0 and "use\tUpperTests\tupper-one" in out and "serial\tupper-serial" in out):
        failures.append(f"FAIL a source with an uppercase .CS extension: exit {rc}, stdout {out[-200:]!r}, stderr {err[-200:]!r}")
    names, _ = M._lite_pack().serial_collection_names(case_dir)
    if names != {"upper-serial"}:
        failures.append(f"FAIL the serial pass over an uppercase .CS extension: names {sorted(names)}")

    # #10667: a source that is not valid UTF-8 (a stray 0xFF) names the file on every path that reads it.
    bad_dir = os.path.join(root, "badbytes")
    write(os.path.join(bad_dir, "Good.cs"), GOOD)
    with open(os.path.join(bad_dir, "Broken.cs"), "wb") as f:
        f.write(b'[Collection("broken-one")]\npublic sealed class BrokenTests {} // \xff\n')
    e = raised(lambda: collections(bad_dir))
    if e is not None:
        failures.append(f"FAIL an invalid UTF-8 source in the scan: raised {e!r}")
    else:
        rc, out, err = collections(bad_dir)
        if not (rc != 0 and "Broken.cs" in err):
            failures.append(f"FAIL an invalid UTF-8 source in the scan: exit {rc}, stderr {err[-300:]!r}")
    e = raised(lambda: M._lite_pack().serial_collection_names(bad_dir))
    if not (isinstance(e, OSError) and "Broken.cs" in str(e.filename)):
        failures.append(f"FAIL an invalid UTF-8 source in the serial pass: raised {e!r}")
    rc, out, err = collections(bad_dir, real_repo=True)
    if not (rc != 0 and "Broken.cs" in err and "Traceback" not in err):
        failures.append(f"FAIL an invalid UTF-8 source through the command line: exit {rc}, stderr {err[-300:]!r}")
    # Declarations are all the class scan wants, so a byte that is not UTF-8 does not stop it.
    if M._lite_pack().declared_class_names([bad_dir]) != {"GoodTests", "BrokenTests"}:
        failures.append("FAIL the class scan stops on an invalid UTF-8 byte")

    # A source another process holds open with no sharing, the way a build holds one on Windows.
    if os.name == "nt":
        held_dir = os.path.join(root, "held")
        write(os.path.join(held_dir, "Good.cs"), GOOD)
        held = os.path.join(held_dir, "Held.cs")
        write(held, '[Collection("held-one")]\npublic sealed class HeldTests {}\n')
        release = hold_exclusive(held)
        try:
            rc, out, err = collections(held_dir)
        finally:
            release()
        if not (rc != 0 and "Held.cs" in err):
            failures.append(f"FAIL a source held open with no sharing: exit {rc}, stderr {err[-300:]!r}")
        # #10667: the serial pass read the same file second and skipped it when it could not.
        release = hold_exclusive(held)
        try:
            e = raised(lambda: M._lite_pack().serial_collection_names(held_dir))
        finally:
            release()
        if not (isinstance(e, OSError) and "Held.cs" in str(e.filename)):
            failures.append(f"FAIL a source held open in the serial pass: raised {e!r}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("darling-shard-pack-collections-test: all checks passed")
