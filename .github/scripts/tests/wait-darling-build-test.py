"""wait-darling-build.ps1 waits for the run's Darling build artifact, downloads it, checks it and unpacks it (#10889).

The script runs for real (pwsh) against a fake GitHub API served from this process on 127.0.0.1: the run's jobs, one job, the artifacts
list (with an ETag, answering 304 to a conditional request, as GitHub does) and the zip. One server serves every case, each case under a
run id of its own, and each case's artifacts and job state change on a timeline that starts at its first request.

  appears    the artifact is listed after a few polls: unpacked, origin checked, the leg's -OnPoll called while it waited, the script's
             count of API calls equal to the answers the server did not give as 304, and conditional polls answered 304
  job fails  the build job completed and is not `success`: exit 1, an ::error naming the Darling build, nothing unpacked
  digest     the zip does not match the artifact's digest: exit 1, nothing unpacked
  stale      an artifact created before the build job started (an earlier attempt's) is never taken: with only that one listed the
             wait fails, and with a new one listed too the new one is unpacked
  no digest  an artifact listed with a null digest is not taken until its digest is there
  origin     a build made for another workspace or commit fails the wait
  transient  a 5xx, a 429 or a rate-limit 403 from the API is logged and polled through (a Retry-After is waited, capped), the wait gives
             up after -MaxTransient in a row or -GiveUpSeconds of them with the last error in the message, and a 404 fails at once
  download   a 500, a 404, a 429 and a 403 with a Retry-After on the download are tried again with a fresh file (a Retry-After is
             waited, capped), a zip that never matches its digest and a download that always answers 404 fail after 5 tries, and a
             plain 403 fails at once
  deadline   a build job that stays queued ends the script at -MaxWaitSeconds with a message naming the job state, and a download
             that keeps answering 429 with a long Retry-After ends at the deadline too

Each check fails on a script without it (the change's own proof was run by hand, with the check taken out of a copy of the script).
WAIT_DARLING_SCRIPT points the test at such a copy.
"""
import hashlib
import io
import itertools
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

here = os.path.dirname(os.path.abspath(__file__))
script = os.environ.get("WAIT_DARLING_SCRIPT") or os.path.normpath(os.path.join(here, "..", "wait-darling-build.ps1"))
pwsh = shutil.which("pwsh")
if not pwsh:
    print("wait-darling-build: pwsh is not on PATH, so the script was not exercised")
    sys.exit(0)

WORKSPACE = "D:/a/repo/repo"
SHA = "0123456789abcdef0123456789abcdef01234567"
TOKEN = "test-token-not-a-secret"
JOB_STARTED = "2026-01-01T10:00:00Z"
FRESH = "2026-01-01T10:03:00Z"
STALE = "2026-01-01T09:00:00Z"
REQUIRED = [
    "Darling/Darling.Tests/bin/Release/net10.0-windows/Darling.Tests.dll",
    "Darling/Darling.Tests/bin/Release/net10.0-windows/Darling.Tests.exe",
    "Darling/Darling.Tests/obj/project.assets.json",
    "ci-collections-darling.txt",
]


def make_zip(marker, workspace=WORKSPACE, sha=SHA):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("guard-build-origin-darling.txt", f"workspace={workspace}\nsha={sha}\n")
        for name in REQUIRED:
            z.writestr(name, marker)
    return buffer.getvalue()


def digest_of(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


class Case:
    """One run id's fake state. `jobs` and `artifacts` are timelines: (seconds after the first request, value), the last one at or
    before now is the answer. An artifact value is a list of (id, created_at, digest, zip bytes)."""

    def __init__(self, run_id, jobs, artifacts, blobs):
        self.run_id = run_id
        CASES[run_id] = self
        self.jobs = jobs
        self.artifacts = artifacts
        self.blobs = blobs
        self.faults = {}  # kind -> iterator of an int status, or (status, headers): answered before the real answer, one per request
        self.t0 = None
        self.requests = []  # (kind, status)
        self.lock = threading.Lock()

    def now(self):
        if self.t0 is None:
            self.t0 = time.monotonic()
        return time.monotonic() - self.t0

    @staticmethod
    def at(timeline, now):
        current = timeline[0][1]
        for t, value in timeline:
            if t <= now:
                current = value
        return current


CASES = {}
BASE = "http://127.0.0.1:0"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, status, body=b"", headers=None):
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("X-RateLimit-Remaining", "4321")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def fault(self, case, kind):
        """The next scripted failure for this kind of request, answered and recorded, or None."""
        with case.lock:
            nxt = next(case.faults.get(kind, iter(())), None)
            if nxt is not None:
                case.requests.append((kind, nxt[0] if isinstance(nxt, tuple) else nxt))
        if nxt is None:
            return False
        status, headers = nxt if isinstance(nxt, tuple) else (nxt, {})
        self.send(status, b'{"message":"scripted failure"}', dict(headers, **{"Content-Type": "application/json"}))
        return True

    def do_GET(self):
        path, _, query = self.path.partition("?")
        parts = path.strip("/").split("/")
        if self.headers.get("Authorization") != f"Bearer {TOKEN}":
            return self.send(401, b'{"message":"Bad credentials"}')
        if parts[:2] == ["download", "run"]:
            case = CASES[int(parts[2])]
            blob = case.blobs[int(parts[3])]
            if self.fault(case, "download"):
                return
            with case.lock:
                case.requests.append(("download", 200))
            return self.send(200, blob, {"Content-Type": "application/zip"})
        # /repos/o/r/actions/runs/{id}/jobs, /repos/o/r/actions/jobs/{id}, /repos/o/r/actions/runs/{id}/artifacts
        if parts[:3] != ["repos", "o", "r"] or parts[3] != "actions":
            return self.send(404, b"{}")
        if parts[4] == "runs" and parts[6] == "jobs":
            case = CASES[int(parts[5])]
            job = Case.at(case.jobs, case.now())
            body = {"total_count": 1, "jobs": [dict(job, id=case.run_id * 10, name="Build Darling.Tests")]}
            kind = "jobs-list"
        elif parts[4] == "jobs":
            case = CASES[int(parts[5]) // 10]
            if self.fault(case, "job"):
                return
            body = dict(Case.at(case.jobs, case.now()), id=case.run_id * 10, name="Build Darling.Tests")
            kind = "job"
        elif parts[4] == "runs" and parts[6] == "artifacts":
            case = CASES[int(parts[5])]
            if self.fault(case, "artifacts"):
                return
            listed = Case.at(case.artifacts, case.now())
            items = [
                {
                    "id": a[0], "name": "ci-test-build-darling", "created_at": a[1], "digest": a[2], "expired": False,
                    "archive_download_url": f"{BASE}/download/run/{case.run_id}/{a[0]}",
                }
                for a in listed
            ]
            body = {"total_count": len(items), "artifacts": items}
            kind = "artifacts"
        else:
            return self.send(404, b"{}")
        raw = json.dumps(body).encode()
        etag = '"' + hashlib.sha1(raw).hexdigest() + '"'
        if kind == "artifacts" and self.headers.get("If-None-Match") == etag:
            with case.lock:
                case.requests.append((kind, 304))
            return self.send(304, b"", {"ETag": etag})
        with case.lock:
            case.requests.append((kind, 200))
        self.send(200, raw, {"Content-Type": "application/json", "ETag": etag} if kind == "artifacts" else {"Content-Type": "application/json"})


def job(status, conclusion=None):
    return {"status": status, "conclusion": conclusion, "started_at": JOB_STARTED, "html_url": "http://example.invalid/job"}


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
BASE = f"http://127.0.0.1:{server.server_address[1]}"
threading.Thread(target=server.serve_forever, daemon=True).start()

failures = []


def run(case, root, workspace=WORKSPACE, timeout=45, extra=""):
    cmd = (
        f"& '{script}' -ApiUrl '{BASE}' -Repository o/r -RunId {case.run_id} -RunAttempt 1 -Token '{TOKEN}' -Root '{root}' "
        f"-ThisWorkspace '{workspace}' -ThisSha '{SHA}' -PollSeconds 0.3 -JobCheckSeconds 1 -GraceSeconds 3 "
        f"-DownloadPauseSeconds 0.2 {extra} "
        "-OnPoll { Write-Host 'ONPOLL' }; $c = $LASTEXITCODE; if ($null -eq $c) { $c = 99 }; exit $c"
    )
    try:
        done = subprocess.run([pwsh, "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as e:
        partial = e.stdout.decode(errors="replace") if isinstance(e.stdout, bytes) else (e.stdout or "")
        return None, "timed out: " + partial
    return done.returncode, done.stdout + done.stderr


def unpacked(root):
    return all(os.path.exists(os.path.join(root, f)) for f in REQUIRED)


def read(root, name):
    with open(os.path.join(root, name), encoding="utf-8") as f:
        return f.read()


def check(label, ok, detail):
    if not ok:
        failures.append(f"FAIL {label}: {detail}")


new_zip = make_zip("new build")
stale_zip = make_zip("stale build")
bad_zip = make_zip("tampered build")

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # appears: empty list for a while, then the artifact, then the job completes. Digest and origin are right.
    case = Case(101, [(0, job("in_progress")), (2.4, job("completed", "success"))],
                [(0, []), (2.0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    root = os.path.join(tmp, "appears")
    os.makedirs(root)
    code, text = run(case, root)
    check("appears: exit code", code == 0, f"exit {code}: {text[-500:]}")
    check("appears: unpacked and checked", unpacked(root) and read(root, REQUIRED[3]) == "new build", f"not unpacked: {text[-300:]}")
    check("appears: OnPoll ran while it waited", text.count("ONPOLL") >= 3, f"{text.count('ONPOLL')} polls")
    counted = [r for r in case.requests if r[1] != 304]
    not_modified = [r for r in case.requests if r[1] == 304]
    check("appears: conditional polls were answered 304", len(not_modified) >= 3, f"{len(not_modified)} 304s of {len(case.requests)} requests")
    jobs_seen = sum(1 for r in case.requests if r[0] in ('job', 'jobs-list'))
    check("appears: the job's state is read rarely", jobs_seen <= 5, f"{jobs_seen} job requests in a wait of about 2 s")
    check("appears: the count is what the server answered other than 304", f"{len(counted)} counted API calls" in text,
          f"server answered {len(counted)} not as 304: {[l for l in text.splitlines() if 'counted' in l]}")
    check("appears: remaining and download lines", "last X-RateLimit-Remaining 4321" in text and "Darling build download:" in text, text[-400:])

    # job fails: completed with failure. The script must say so and stop, not wait for an artifact that never comes.
    case = Case(102, [(0, job("in_progress")), (1.5, job("completed", "failure"))], [(0, [])], {})
    root = os.path.join(tmp, "fails")
    os.makedirs(root)
    code, text = run(case, root, timeout=30)
    check("job fails: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("job fails: the error names the Darling build", "::error" in text and "Darling build" in text and "failure" in text, text[-400:])
    check("job fails: nothing unpacked", not os.path.exists(os.path.join(root, REQUIRED[0])), "files were unpacked")

    # digest: the zip is not the artifact's.
    case = Case(103, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: bad_zip})
    root = os.path.join(tmp, "digest")
    os.makedirs(root)
    code, text = run(case, root)
    check("digest: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("digest: nothing unpacked and the error names the SHA-256", not unpacked(root) and "SHA-256" in text, text[-400:])

    # stale: an earlier attempt's artifact, created before this build job started. Only it listed: the wait fails after the grace.
    case = Case(104, [(0, job("completed", "success"))], [(0, [(1, STALE, digest_of(stale_zip))])], {1: stale_zip})
    root = os.path.join(tmp, "stale")
    os.makedirs(root)
    code, text = run(case, root)
    check("stale only: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("stale only: not taken", not unpacked(root) and "no new" in text, text[-400:])
    # stale, then the new build overwrites it: the new one is taken.
    case = Case(105, [(0, job("in_progress")), (1.5, job("completed", "success"))],
                [(0, [(1, STALE, digest_of(stale_zip))]), (1.0, [(2, FRESH, digest_of(new_zip))])], {1: stale_zip, 2: new_zip})
    root = os.path.join(tmp, "stale-then-new")
    os.makedirs(root)
    code, text = run(case, root)
    check("stale then new: exit code", code == 0, f"exit {code}: {text[-400:]}")
    check("stale then new: the new build is the one unpacked", unpacked(root) and read(root, REQUIRED[3]) == "new build", "unpacked the stale build or nothing")

    # no digest: an artifact listed with a null digest is not taken, the wait goes on until the digest is there (the download is
    # checked against it).
    case = Case(106, [(0, job("in_progress")), (0.5, job("completed", "success"))],
                [(0, [(1, FRESH, None)]), (1.2, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    root = os.path.join(tmp, "nodigest")
    os.makedirs(root)
    code, text = run(case, root)
    check("no digest: waited for the digest", code == 0 and unpacked(root), f"exit {code}: {text[-300:]}")

    # origin: the build says another workspace.
    other = make_zip("other workspace", workspace="C:/elsewhere")
    case = Case(107, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(other))])], {1: other})
    root = os.path.join(tmp, "origin")
    os.makedirs(root)
    code, text = run(case, root)
    check("origin: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("origin: the error says another workspace", "workspace" in text and "C:/elsewhere" in text, text[-400:])

    # transient: the artifact list answers 502 twice, then the artifact. The wait goes on and succeeds, and says how many it saw.
    case = Case(108, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["artifacts"] = iter([502, 502])
    root = os.path.join(tmp, "transient-artifacts")
    os.makedirs(root)
    code, text = run(case, root)
    check("transient artifacts: exit code", code == 0, f"exit {code}: {text[-500:]}")
    check("transient artifacts: unpacked", unpacked(root) and read(root, REQUIRED[3]) == "new build", text[-300:])
    check("transient artifacts: the count is logged", "2 transient errors" in text and "in place" in text, [l for l in text.splitlines() if "transient" in l])

    # transient: a rate-limit 403 with a Retry-After far over the cap is waited only up to the cap. Without the cap the wait is 30 s.
    case = Case(109, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["artifacts"] = iter([(403, {"Retry-After": "30"}), (429, {})])
    root = os.path.join(tmp, "transient-retry-after")
    os.makedirs(root)
    started = time.monotonic()
    code, text = run(case, root, timeout=20, extra="-MaxRetryAfterSeconds 0.5")
    check("transient retry-after: exit code", code == 0, f"exit {code}: {text[-500:]}")
    check("transient retry-after: capped", time.monotonic() - started < 15, f"took {time.monotonic() - started:.1f} s")
    check("transient retry-after: both failures seen", "2 transient errors" in text, [l for l in text.splitlines() if "transient" in l])

    # transient: the job check answers 503 every time. The wait gives up after the limit with the error in the message.
    case = Case(110, [(0, job("in_progress"))], [(0, [])], {})
    case.faults["job"] = itertools.repeat(503)
    root = os.path.join(tmp, "transient-job")
    os.makedirs(root)
    code, text = run(case, root, timeout=30)
    check("transient job: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("transient job: the error names the 503 and the give-up", "::error" in text and "answered 503" in text and "gave up after 6 transient failures" in text, text[-500:])
    check("transient job: six answers, no more", sum(1 for r in case.requests if r == ("job", 503)) == 6, case.requests[-8:])

    # transient: nothing but failures for -GiveUpSeconds ends the wait before -MaxTransient does.
    case = Case(111, [(0, job("in_progress"))], [(0, [])], {})
    case.faults["job"] = itertools.repeat(503)
    root = os.path.join(tmp, "transient-time")
    os.makedirs(root)
    code, text = run(case, root, timeout=30, extra="-MaxTransient 1000 -GiveUpSeconds 1.5")
    check("transient time: nonzero exit and the error", code is not None and code != 0 and "gave up after" in text and "answered 503" in text, f"exit {code}: {text[-400:]}")

    # a 404 is not transient: the wait fails at once on the first answer.
    case = Case(112, [(0, job("completed", "success"))], [(0, [])], {})
    case.faults["artifacts"] = itertools.repeat(404)
    root = os.path.join(tmp, "hard-404")
    os.makedirs(root)
    code, text = run(case, root, timeout=30)
    check("404: nonzero exit", code is not None and code != 0 and "answered 404" in text, f"exit {code}: {text[-300:]}")
    check("404: asked once", sum(1 for r in case.requests if r[0] == "artifacts") == 1, case.requests)

    # download: a 500, then the right zip. A fresh try succeeds and unpacks.
    case = Case(113, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["download"] = iter([500])
    root = os.path.join(tmp, "download-500")
    os.makedirs(root)
    code, text = run(case, root)
    check("download 500: exit code", code == 0, f"exit {code}: {text[-500:]}")
    check("download 500: unpacked", unpacked(root) and read(root, REQUIRED[3]) == "new build", text[-300:])
    check("download 500: two download requests", [r for r in case.requests if r[0] == "download"] == [("download", 500), ("download", 200)], case.requests)

    # download: the zip never matches its digest. Five tries (the default), then the wait fails and nothing is unpacked.
    case = Case(114, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: bad_zip})
    root = os.path.join(tmp, "download-mismatch")
    os.makedirs(root)
    code, text = run(case, root)
    check("download mismatch: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("download mismatch: five tries and the SHA-256 error", sum(1 for r in case.requests if r[0] == "download") == 5 and "SHA-256" in text and "5 download attempts" in text, text[-500:])
    check("download mismatch: nothing unpacked", not unpacked(root), "files were unpacked")

    # download: an artifact is listed a few seconds before its download works (#10889, run 47908557381), so a 404 twice, then the right zip.
    case = Case(115, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["download"] = iter([404, 404])
    root = os.path.join(tmp, "download-404-then-ok")
    os.makedirs(root)
    code, text = run(case, root)
    check("download 404 twice: exit code", code == 0, f"exit {code}: {text[-500:]}")
    check("download 404 twice: unpacked", unpacked(root) and read(root, REQUIRED[3]) == "new build", text[-300:])
    check("download 404 twice: three download requests", [r for r in case.requests if r[0] == "download"] == [("download", 404), ("download", 404), ("download", 200)], case.requests)

    # download: a 404 on every try fails after the attempts, and the message names the 404.
    case = Case(116, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["download"] = itertools.repeat(404)
    root = os.path.join(tmp, "download-404-always")
    os.makedirs(root)
    code, text = run(case, root)
    check("download 404 always: nonzero exit and the 404", code is not None and code != 0 and "404" in text and "5 download attempts" in text, f"exit {code}: {text[-400:]}")
    check("download 404 always: five download requests", sum(1 for r in case.requests if r[0] == "download") == 5, case.requests)
    check("download 404 always: nothing unpacked", not unpacked(root), "files were unpacked")

    # download: a 403 (or 401) is not tried again.
    case = Case(117, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["download"] = itertools.repeat(403)
    root = os.path.join(tmp, "download-403")
    os.makedirs(root)
    code, text = run(case, root)
    check("download 403: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("download 403: asked once", sum(1 for r in case.requests if r[0] == "download") == 1, case.requests)

    # download: every leg asks at the moment the build ends, so a 429 is likely. It is tried again, then the right zip.
    case = Case(118, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["download"] = iter([429])
    root = os.path.join(tmp, "download-429-then-ok")
    os.makedirs(root)
    code, text = run(case, root)
    check("download 429 once: exit code", code == 0, f"exit {code}: {text[-500:]}")
    check("download 429 once: unpacked", unpacked(root) and read(root, REQUIRED[3]) == "new build", text[-300:])
    check("download 429 once: two download requests", [r for r in case.requests if r[0] == "download"] == [("download", 429), ("download", 200)], case.requests)

    # download: a 403 that carries a Retry-After is the rate limit, as Invoke-Api reads it. The Retry-After is waited up to the cap.
    case = Case(119, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["download"] = iter([(403, {"Retry-After": "30"})])
    root = os.path.join(tmp, "download-403-retry-after")
    os.makedirs(root)
    started = time.monotonic()
    code, text = run(case, root, timeout=25, extra="-MaxRetryAfterSeconds 0.5")
    check("download 403 with Retry-After: exit code", code == 0, f"exit {code}: {text[-500:]}")
    check("download 403 with Retry-After: unpacked", unpacked(root) and read(root, REQUIRED[3]) == "new build", text[-300:])
    check("download 403 with Retry-After: two download requests", [r for r in case.requests if r[0] == "download"] == [("download", 403), ("download", 200)], case.requests)
    check("download 403 with Retry-After: capped", time.monotonic() - started < 20, f"took {time.monotonic() - started:.1f} s")

    # deadline: a build job that stays queued ends the script at -MaxWaitSeconds, with the job state and the seconds waited.
    case = Case(120, [(0, job("queued"))], [(0, [])], {})
    root = os.path.join(tmp, "deadline-queued")
    os.makedirs(root)
    started = time.monotonic()
    code, text = run(case, root, timeout=40, extra="-MaxWaitSeconds 3")
    took = time.monotonic() - started
    check("deadline queued: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("deadline queued: the message names the job state and the seconds", "::error" in text and "no Darling build artifact after 3 s" in text and "is queued" in text, text[-500:])
    check("deadline queued: ended near the deadline", took < 20, f"took {took:.1f} s")
    check("deadline queued: nothing unpacked", not unpacked(root), "files were unpacked")

    # deadline: the download's pauses and tries stay inside the same deadline. A 429 with a 30 s Retry-After on every try is not waited out.
    case = Case(121, [(0, job("completed", "success"))], [(0, [(1, FRESH, digest_of(new_zip))])], {1: new_zip})
    case.faults["download"] = itertools.repeat((429, {"Retry-After": "30"}))
    root = os.path.join(tmp, "deadline-download")
    os.makedirs(root)
    started = time.monotonic()
    code, text = run(case, root, timeout=40, extra="-MaxWaitSeconds 3")
    took = time.monotonic() - started
    check("deadline download: nonzero exit", code is not None and code != 0, f"exit {code}: {text[-300:]}")
    check("deadline download: ended near the deadline", took < 20, f"took {took:.1f} s: {text[-300:]}")
    check("deadline download: nothing unpacked", not unpacked(root), "files were unpacked")

server.shutdown()
if failures:
    print("\n".join(failures))
    sys.exit(1)
print("wait-darling-build: every case passed")
