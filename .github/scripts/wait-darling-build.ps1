<#
.SYNOPSIS
  Waits for this run's Darling.Tests build artifact, downloads it and unpacks it into the workspace (#10889).

.DESCRIPTION
  A test leg starts when the plan and the Lite build are done, so it has its Lite build and not the Darling one. run-ci-leg.ps1 starts
  its Lite processes and calls this script, which:
    1. finds the run's "Build Darling.Tests" job (GET .../actions/runs/{id}/jobs?filter=latest: a re-run of only the failed legs
       lists the earlier attempt's build job, which is the one whose artifact is still there);
    2. polls the run's artifacts named ci-test-build-darling until one is listed that was created after that job started and carries a
       digest (an artifact of an earlier attempt stays listed until the new build overwrites it, so it is never taken), and checks the
       job's state no more often than -JobCheckSeconds: a build job that completed and is not `success` fails the wait at once, and one
       that succeeded with no new artifact listed within -GraceSeconds fails it too;
    3. downloads archive_download_url with the token, checks the zip's SHA-256 against the digest and unpacks it into -Root;
    4. checks what pr.yml's fetch check checked for the Darling build: the origin file (workspace and commit), the required files.
  Exit 0 when the build is in place, 1 with an ::error that names the Darling build otherwise (the caller waits for its own test
  processes and saves their results).

  Rate limit: GITHUB_TOKEN allows 1,000 REST calls an hour for the repository, shared by every leg of every run. The artifact list is
  polled with If-None-Match, and an answer of 304 is not counted, so only the changes count. The job's state is read with one counted
  call at most every -JobCheckSeconds. A leg's typical count is under 10. The count and the last X-RateLimit-Remaining are logged.

  Transient answers: an answer of 5xx or 429, a 403 that says the rate limit is used up (X-RateLimit-Remaining 0 or a Retry-After) and a
  network exception are logged in one line and the call is made again after -PollSeconds, or after the Retry-After seconds (at most
  -MaxRetryAfterSeconds). The wait gives up, with the last error in the message, after -MaxTransient of them in a row or -GiveUpSeconds of
  nothing but them. Any other answer that is not 200 or 304 (a 404, a 401) fails the wait at once. The download is tried up to
  -DownloadAttempts times (5), -DownloadPauseSeconds apart (5), again on a network exception, a 404, a 5xx, a 429, a 403 that carries
  X-RateLimit-Remaining 0 or a Retry-After (waited, at most -MaxRetryAfterSeconds) or a SHA-256 mismatch (#10889). A plain 401 or 403
  on the download fails at once. The count of transient errors is logged beside the count of calls.

  Deadline: one -MaxWaitSeconds (1600) covers the wait for the build and every download try, from the script's start. It sits under the
  leg's run step timeout, so a build that never ends fails this script, and the leg then still waits for its Lite processes and runs
  Lite M, instead of the step timeout killing run-ci-leg.ps1 with their results unsaved. Each download try is cut at
  -DownloadTimeoutSeconds (180), and never runs past the deadline.

  -OnPoll is a script block called once a poll: the leg uses it to print its Lite processes' output while it waits.
#>
param(
    [string] $ApiUrl = $env:GITHUB_API_URL,
    [string] $Repository = $env:GITHUB_REPOSITORY,
    [string] $RunId = $(if ($env:RUN_ID) { $env:RUN_ID } else { $env:GITHUB_RUN_ID }),
    [string] $RunAttempt = $(if ($env:RUN_ATTEMPT) { $env:RUN_ATTEMPT } else { $env:GITHUB_RUN_ATTEMPT }),
    [string] $Token = $env:GH_TOKEN,
    [string] $Root = (Get-Location).Path,
    [string] $ThisWorkspace = $env:GITHUB_WORKSPACE,
    [string] $ThisSha = $env:GITHUB_SHA,
    [string] $BuildJobName = 'Build Darling.Tests',
    [string] $ArtifactName = 'ci-test-build-darling',
    [string[]] $RequiredFiles = @(
        'Darling/Darling.Tests/bin/Release/net10.0-windows/Darling.Tests.dll',
        'Darling/Darling.Tests/bin/Release/net10.0-windows/Darling.Tests.exe',
        'Darling/Darling.Tests/obj/project.assets.json',
        'ci-collections-darling.txt'),
    [double] $PollSeconds = 5,
    [double] $JobCheckSeconds = 30,
    [double] $GraceSeconds = 120,
    [int] $MaxTransient = 6,
    [double] $GiveUpSeconds = 180,
    [double] $MaxRetryAfterSeconds = 60,
    [double] $ApiTimeoutSeconds = 60,
    [int] $DownloadAttempts = 5,
    [double] $DownloadPauseSeconds = 5,
    [double] $MaxWaitSeconds = 1600,
    [double] $DownloadTimeoutSeconds = 180,
    [scriptblock] $OnPoll = $null
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
Add-Type -AssemblyName System.IO.Compression.FileSystem

$script:counted = 0
$script:remaining = 'unknown'
$script:transient = 0
$script:failStreak = 0
$script:failingSince = $null

# A response header by name, '' when the answer has none (indexing a missing key of the headers dictionary can throw).
function Get-Header($response, [string] $name) {
    foreach ($key in @($response.Headers.Keys)) { if ($key -ieq $name) { return "$(@($response.Headers[$key])[0])" } }
    return ''
}

# One REST call. An answer of 304 to a conditional request is not counted by GitHub, so it is not counted here. A transient failure (see
# the header) comes back with Transient set, for Invoke-ApiPolling to try again. Any other status that is not 200 stops the wait: a
# failed listing is not a build that is not there yet.
function Invoke-Api([string] $path, [string] $etag = '') {
    $headers = @{ Authorization = "Bearer $Token"; Accept = 'application/vnd.github+json'; 'X-GitHub-Api-Version' = '2022-11-28' }
    if ($etag) { $headers['If-None-Match'] = $etag }
    try {
        $response = Invoke-WebRequest -Uri "$($ApiUrl.TrimEnd('/'))$path" -Headers $headers -SkipHttpErrorCheck -UseBasicParsing -TimeoutSec ([int]$ApiTimeoutSeconds)
    }
    catch {
        return [pscustomobject]@{ Transient = $true; Error = "GET $path failed: $($_.Exception.Message)"; RetryAfter = 0; Status = 0; Body = $null; ETag = '' }
    }
    $status = [int]$response.StatusCode
    if ($status -ne 304) { $script:counted++ }
    $left = Get-Header $response 'X-RateLimit-Remaining'
    if ($left) { $script:remaining = $left }
    if ($status -ne 200 -and $status -ne 304) {
        $text = "GET $path answered $status : $("$($response.Content)".Substring(0, [math]::Min(200, "$($response.Content)".Length)))"
        $retryAfter = Get-Header $response 'Retry-After'
        if ($status -ge 500 -or $status -eq 429 -or ($status -eq 403 -and ($left -eq '0' -or $retryAfter))) {
            $seconds = 0.0
            if (-not [double]::TryParse($retryAfter, [System.Globalization.NumberStyles]::Float, [System.Globalization.CultureInfo]::InvariantCulture, [ref] $seconds)) { $seconds = 0.0 }
            return [pscustomobject]@{ Transient = $true; Error = $text; RetryAfter = $seconds; Status = $status; Body = $null; ETag = '' }
        }
        throw $text
    }
    return [pscustomobject]@{ Transient = $false; Error = ''; RetryAfter = 0; Status = $status; Body = $(if ($status -eq 200) { "$($response.Content)" | ConvertFrom-Json } else { $null }); ETag = (Get-Header $response 'ETag') }
}

# Invoke-Api that goes on after a transient failure: one log line, a pause (the Retry-After seconds, at most -MaxRetryAfterSeconds, else
# -PollSeconds), then the same call again. It throws after -MaxTransient failures in a row or -GiveUpSeconds of nothing but failures,
# with the last error in the message. Any answer that is not a failure, a 304 included, ends the run of failures.
function Invoke-ApiPolling([string] $path, [string] $etag = '') {
    while ($true) {
        $answer = Invoke-Api $path $etag
        if (-not $answer.Transient) {
            $script:failStreak = 0
            $script:failingSince = $null
            return $answer
        }
        $script:transient++
        $script:failStreak++
        if ($null -eq $script:failingSince) { $script:failingSince = [System.Diagnostics.Stopwatch]::StartNew() }
        $failingFor = [int]$script:failingSince.Elapsed.TotalSeconds
        if ($script:failStreak -ge $MaxTransient -or $script:failingSince.Elapsed.TotalSeconds -ge $GiveUpSeconds) {
            throw "gave up after $($script:failStreak) transient failures in a row over $failingFor s, the last: $($answer.Error)"
        }
        $pause = $PollSeconds
        if ($answer.RetryAfter -gt 0) { $pause = [math]::Min($answer.RetryAfter, $MaxRetryAfterSeconds) }
        Write-Host "Darling build wait: transient failure $($script:failStreak) of $MaxTransient ($($answer.Error)), trying again in $pause s"
        Start-Sleep -Milliseconds ([int]($pause * 1000))
    }
}

function ConvertTo-UtcTime($value) {
    if ($null -eq $value -or "$value" -eq '') { return $null }
    if ($value -is [datetime]) { return $value.ToUniversalTime() }
    return [datetimeoffset]::Parse("$value", [System.Globalization.CultureInfo]::InvariantCulture).UtcDateTime
}

function Find-BuildJob {
    $page = 1
    while ($true) {
        $answer = Invoke-ApiPolling "/repos/$Repository/actions/runs/$RunId/jobs?filter=latest&per_page=100&page=$page"
        $found = @($answer.Body.jobs | Where-Object { $_.name -ceq $BuildJobName })
        if ($found.Count -gt 0) { return $found[0] }
        if ($page * 100 -ge [int]$answer.Body.total_count) { throw "run $RunId lists no job named '$BuildJobName' (filter=latest, $($answer.Body.total_count) jobs)" }
        $page++
    }
}

$startedAt = [System.Diagnostics.Stopwatch]::StartNew()
$stage = 'waiting for the build'
try {
    foreach ($pair in @(@('GH_TOKEN', $Token), @('the API URL (GITHUB_API_URL)', $ApiUrl), @('the repository (GITHUB_REPOSITORY)', $Repository), @('RUN_ID', $RunId))) {
        if (-not $pair[1]) { throw "$($pair[0]) is not set, so the run's Darling build cannot be fetched" }
    }
    Write-Host "Darling build wait (#10889): run $RunId attempt $RunAttempt, job '$BuildJobName', artifact $ArtifactName"

    $job = Find-BuildJob
    $jobId = $job.id
    $lastJobCheck = [System.Diagnostics.Stopwatch]::StartNew()
    $etag = ''
    $artifacts = @()
    $artifact = $null
    $succeededAt = $null
    while ($null -eq $artifact) {
        if ($OnPoll) { & $OnPoll }
        # #10889: one deadline for the whole wait. A build job that stays queued or running must end this script before the leg's step timeout.
        if ($startedAt.Elapsed.TotalSeconds -ge $MaxWaitSeconds) {
            throw "no Darling build artifact after $([int]$startedAt.Elapsed.TotalSeconds) s (-MaxWaitSeconds $([int]$MaxWaitSeconds)): the build job '$BuildJobName' is $($job.status)$(if ($job.conclusion) { ' ' + $job.conclusion }) ($($job.html_url))"
        }
        # The build job's state, no more often than every -JobCheckSeconds (the first look is the listing above).
        if ($lastJobCheck.Elapsed.TotalSeconds -ge $JobCheckSeconds) {
            $job = (Invoke-ApiPolling "/repos/$Repository/actions/jobs/$jobId").Body
            $lastJobCheck.Restart()
        }
        if ($job.status -eq 'completed') {
            if ($job.conclusion -ne 'success') {
                throw "the Darling build job '$BuildJobName' ended $($job.conclusion), so Darling.Tests did not build ($($job.html_url))"
            }
            if ($null -eq $succeededAt) { $succeededAt = [System.Diagnostics.Stopwatch]::StartNew() }
        }
        $answer = Invoke-ApiPolling "/repos/$Repository/actions/runs/$RunId/artifacts?name=$ArtifactName&per_page=100" $etag
        if ($answer.Status -eq 200) { $artifacts = @($answer.Body.artifacts); $etag = $answer.ETag }
        # Only an artifact made after this build job started: an earlier attempt's is listed until the new build overwrites it.
        $jobStart = ConvertTo-UtcTime $job.started_at
        if ($null -ne $jobStart) {
            $fresh = @($artifacts | Where-Object { $_.name -ceq $ArtifactName -and -not $_.expired -and $_.digest -and (ConvertTo-UtcTime $_.created_at) -gt $jobStart } |
                    Sort-Object { ConvertTo-UtcTime $_.created_at } -Descending)
            if ($fresh.Count -gt 0) { $artifact = $fresh[0]; break }
        }
        if ($null -ne $succeededAt -and $succeededAt.Elapsed.TotalSeconds -ge $GraceSeconds) {
            throw "the Darling build job '$BuildJobName' succeeded but no new $ArtifactName artifact with a digest was listed within $([int]$GraceSeconds) s ($($job.html_url))"
        }
        Start-Sleep -Milliseconds ([int]($PollSeconds * 1000))
    }
    $waited = [int]$startedAt.Elapsed.TotalSeconds
    Write-Host "Darling build wait: the artifact was listed after $waited s, $script:counted counted API calls so far, $script:transient transient errors, last X-RateLimit-Remaining $script:remaining"

    $stage = 'downloading the build'
    if ("$($artifact.digest)" -notmatch '^sha256:([0-9a-fA-F]{64})$') { throw "the artifact's digest '$($artifact.digest)' is not sha256:<64 hex digits>" }
    $wantHash = $Matches[1]
    $downloadWatch = [System.Diagnostics.Stopwatch]::StartNew()
    # Up to -DownloadAttempts tries, each into a temp file of its own. A network exception, a 5xx and a SHA-256 mismatch are tried
    # again, and so is a 404 (the artifact is listed before it can be downloaded). Any other status is not.
    $attempt = 0
    $lastRetryReason = $null
    $unpackedOk = $false
    while (-not $unpackedOk) {
        $attempt++
        $stage = 'downloading the build'
        $zip = Join-Path ([System.IO.Path]::GetTempPath()) "darling-build-$([guid]::NewGuid().ToString('N')).zip"
        $retryReason = $null
        $retryAfter = 0.0
        $timeLeft = $MaxWaitSeconds - $startedAt.Elapsed.TotalSeconds
        if ($timeLeft -le 0) { throw "no time left for download attempt $attempt after $([int]$startedAt.Elapsed.TotalSeconds) s (-MaxWaitSeconds $([int]$MaxWaitSeconds))$(if ($lastRetryReason) { ", the last failure: $lastRetryReason" })" }
        try {
            try {
                # Invoke-WebRequest drops the Authorization header when the answer redirects to another host (the blob store), which is what
                # the redirect needs: the signed URL carries its own credential.
                $script:counted++
                Invoke-WebRequest -Uri $artifact.archive_download_url -Headers @{ Authorization = "Bearer $Token"; Accept = 'application/vnd.github+json' } -OutFile $zip -UseBasicParsing -TimeoutSec ([int][math]::Ceiling([math]::Min($DownloadTimeoutSeconds, $timeLeft)))
            }
            catch {
                $httpStatus = 0
                $limitLeft = ''
                if ($null -ne $_.Exception.Response) {
                    $httpStatus = [int]$_.Exception.Response.StatusCode
                    $errorHeaders = $null
                    $retryAfterText = ''
                    if ($_.Exception.Response.Headers.TryGetValues('Retry-After', [ref] $errorHeaders)) { $retryAfterText = "$(@($errorHeaders)[0])" }
                    if ($_.Exception.Response.Headers.TryGetValues('X-RateLimit-Remaining', [ref] $errorHeaders)) { $limitLeft = "$(@($errorHeaders)[0])" }
                    if (-not [double]::TryParse($retryAfterText, [System.Globalization.NumberStyles]::Float, [System.Globalization.CultureInfo]::InvariantCulture, [ref] $retryAfter)) { $retryAfter = 0.0 }
                }
                # The same rule as Invoke-Api: a network exception, a 5xx, a 429 and a 403 that says the rate limit is used up are transient.
                # Every leg asks for the download when the build ends, so a 429 is likely. A 404 is tried again too: an artifact is listed a
                # few seconds before its download answers (#10889, seen 4 s early). A plain 401 or 403 and any other 4xx stay a hard failure.
                $transientDownload = $httpStatus -eq 0 -or $httpStatus -ge 500 -or $httpStatus -eq 404 -or $httpStatus -eq 429 -or ($httpStatus -eq 403 -and ($limitLeft -eq '0' -or $retryAfter -gt 0))
                if (-not $transientDownload) { throw }
                $retryReason = "the download failed: $($_.Exception.Message)"
            }
            if ($null -eq $retryReason) {
                $size = (Get-Item -LiteralPath $zip).Length
                $gotHash = (Get-FileHash -LiteralPath $zip -Algorithm SHA256).Hash
                if ($gotHash -ne $wantHash) { $retryReason = "the downloaded $ArtifactName zip has SHA-256 $gotHash, but its digest says $wantHash" }
                else {
                    $stage = 'unpacking the build'
                    [System.IO.Compression.ZipFile]::ExtractToDirectory($zip, $Root)
                    $unpackedOk = $true
                }
            }
        }
        finally { if (Test-Path -LiteralPath $zip) { Remove-Item -LiteralPath $zip -Force -ErrorAction SilentlyContinue } }
        if (-not $unpackedOk) {
            $script:transient++
            $lastRetryReason = $retryReason
            if ($attempt -ge $DownloadAttempts) { throw "$retryReason (gave up after $attempt download attempts)" }
            $pause = $DownloadPauseSeconds
            if ($retryAfter -gt 0) { $pause = [math]::Min($retryAfter, $MaxRetryAfterSeconds) }
            $pause = [math]::Max(0, [math]::Min($pause, $MaxWaitSeconds - $startedAt.Elapsed.TotalSeconds))
            Write-Host "Darling build wait: download attempt $attempt of $DownloadAttempts failed ($retryReason), trying again in $pause s"
            Start-Sleep -Milliseconds ([int]($pause * 1000))
        }
    }
    Write-Host "Darling build download: $([math]::Round($size / 1MB, 1)) MB in $([math]::Round($downloadWatch.Elapsed.TotalSeconds, 1)) s (download, SHA-256 check and unpack)"

    $stage = 'checking the build'
    $origin = @{}
    $originFile = Join-Path $Root 'guard-build-origin-darling.txt'
    if (Test-Path -LiteralPath $originFile) {
        foreach ($line in Get-Content -LiteralPath $originFile) { if ($line -match '^(\w+)=(.*)$') { $origin[$Matches[1]] = $Matches[2] } }
    }
    if ($origin['workspace'] -ne $ThisWorkspace -or $origin['sha'] -ne $ThisSha) {
        throw "the fetched Darling build says workspace '$($origin['workspace'])' at '$($origin['sha'])', and this leg is at '$ThisWorkspace' at '$ThisSha'"
    }
    foreach ($file in $RequiredFiles) {
        if (-not (Test-Path -LiteralPath (Join-Path $Root $file))) { throw "the fetched Darling build has no $file" }
    }
    Write-Host "Darling build in place: $script:counted counted API calls, $script:transient transient errors, last X-RateLimit-Remaining $script:remaining, $([int]$startedAt.Elapsed.TotalSeconds) s in all"
    exit 0
}
catch {
    Write-Host "::error title=Darling build::Darling.Tests not run: the Darling build was not fetched ($stage): $($_.Exception.Message)"
    Write-Host "Darling build wait: $script:counted counted API calls, $script:transient transient errors, last X-RateLimit-Remaining $script:remaining, $([int]$startedAt.Elapsed.TotalSeconds) s"
    exit 1
}
