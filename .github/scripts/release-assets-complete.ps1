# Names every file of the release <Tag> that is missing, unexpected, or not the file that build.yml attested at this tag,
# and exits 1 when there is one (#14302). A running or failed upload is listed by name too, so only `uploaded` counts.
# -AssetsJson reads the file list from a JSON array, and the other files from its folder, with no network.
param(
    [Parameter(Mandatory)] [string] $Tag,
    [Parameter(Mandatory)] [string] $Repository,
    [string] $AssetsJson,
    # With -AssetsJson only: the release is public.
    [switch] $Public
)
$ErrorActionPreference = 'Stop'

$sums = 'SHA256SUMS.txt', 'SHA256SUMS-linux.txt'
$version = $Tag -creplace '^v', '' -creplace '-rc\.\d+$', ''
# Each feed, with the full package of this version that it must name.
$feeds = [ordered]@{
    'releases.lite.json'          = "PerformanceMonitorLite-$version-lite-full.nupkg"
    'releases.darlingviewer.json' = "PerformanceMonitorDarlingViewer-$version-darlingviewer-full.nupkg"
}
# The files that build.yml makes for every release. The MSI depends on a repository variable, so it counts only when a list names it.
$required = 'PerformanceMonitorLite-lite-Setup.exe', 'PerformanceMonitorLite-lite-Portable.zip',
    'PerformanceMonitorDarlingViewer-darlingviewer-Setup.exe', 'PerformanceMonitorDarlingViewer-darlingviewer-Portable.zip',
    "PerformanceMonitorLite-$version.zip", "PerformanceMonitorDarling-$version.zip",
    "PerformanceMonitorDarlingExport-$version-win-x64.zip", "PerformanceMonitorDarlingExport-$version-linux-x64.zip",
    "PerformanceMonitorDarling-linux-x64-$version.tar.gz", "PerformanceMonitorDarling-compose-$version.tar.gz"
# darling-helm-release.yml adds these after the publish, so build.yml does not attest them.
$chart = "performancemonitor-darling-$version.tgz", 'SHA256SUMS-helm.txt'
# One problem per file, the first one found.
$problems = [ordered]@{}

if ($AssetsJson) {
    $isDraft = -not $Public
    $folder = Split-Path -Parent (Resolve-Path -LiteralPath $AssetsJson).Path
    $assets = @(Get-Content -LiteralPath $AssetsJson -Raw | ConvertFrom-Json)
}
else {
    # releases/tags/<tag> does not answer for a draft. The list does, for a token that can write.
    $releases = @(gh api --paginate "repos/$Repository/releases?per_page=100" --jq '.[] | {id, tag_name, draft}' | ForEach-Object { $_ | ConvertFrom-Json } | Where-Object { $_.tag_name -ceq $Tag })
    if ($LASTEXITCODE -ne 0) { throw "Listing the releases of $Repository failed (gh exit $LASTEXITCODE)." }
    if ($releases.Count -ne 1) { throw "$Repository has $($releases.Count) releases for the tag $Tag, expected one. Look at them: gh release list -R $Repository" }
    $isDraft = $releases[0].draft
    $assets = @(gh api --paginate "repos/$Repository/releases/$($releases[0].id)/assets?per_page=100" --jq '.[] | {name, state, size, digest}' | ForEach-Object { $_ | ConvertFrom-Json })
    if ($LASTEXITCODE -ne 0) { throw "Listing the files of the release $Tag failed (gh exit $LASTEXITCODE)." }
    $folder = Join-Path ([IO.Path]::GetTempPath()) "release-assets-$([guid]::NewGuid().ToString('N'))"
    New-Item -ItemType Directory -Path $folder | Out-Null
}

$byName = @{}
foreach ($asset in $assets) { $byName[$asset.name] = $asset }

function Add-Problem([string] $Name, [string] $Text) {
    if (-not $problems.Contains($Name)) { $problems[$Name] = "$Name $Text" }
}

# Every name that something expects, for the search for unexpected files.
$expected = [Collections.Generic.HashSet[string]]::new()

function Test-Asset([string] $Name, [string] $Source, [string] $Sha256) {
    $expected.Add($Name) | Out-Null
    $asset = $byName[$Name]
    if (-not $asset) { Add-Problem $Name "is missing ($Source)"; return $false }
    if ($asset.state -ne 'uploaded') { Add-Problem $Name "is not finished, its state is '$($asset.state)' ($Source)"; return $false }
    if ($asset.size -le 0) { Add-Problem $Name "has a size of 0 ($Source)"; return $false }
    if ($Sha256 -and $asset.digest -ne "sha256:$Sha256") { Add-Problem $Name "has the digest '$($asset.digest)', not sha256:$($Sha256.ToLower()) ($Source)"; return $false }
    return $true
}

# The path of a file that lists other files, or nothing when the release does not hold it.
function Get-ListFile([string] $Name) {
    if (-not (Test-Asset $Name 'every release has it')) { return }
    if (-not $AssetsJson) {
        gh release download $Tag -R $Repository -p $Name -D $folder | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Downloading $Name of the release $Tag failed (gh exit $LASTEXITCODE)." }
    }
    Join-Path $folder $Name
}

foreach ($name in $required) { Test-Asset $name 'every release has it' | Out-Null }

foreach ($list in $sums) {
    $path = Get-ListFile $list
    if (-not $path) { continue }
    $named = @(Get-Content -LiteralPath $path | Where-Object { $_.Trim() } | ForEach-Object {
        if ($_ -notmatch '^([0-9a-fA-F]{64})\s+\*?(\S+)\s*$') { throw "$list has a line that is not a checksum: $_" }
        [pscustomobject]@{ Name = $Matches[2]; Sha256 = $Matches[1] }
    })
    if ($named.Count -eq 0) { Add-Problem $list 'names no file' }
    foreach ($file in $named) { Test-Asset $file.Name "named in $list" $file.Sha256 | Out-Null }
}

foreach ($feed in $feeds.Keys) {
    $path = Get-ListFile $feed
    if (-not $path) { continue }
    $named = @((Get-Content -LiteralPath $path -Raw | ConvertFrom-Json).Assets | Where-Object { $_.FileName })
    if ($named.FileName -notcontains $feeds[$feed]) { Add-Problem $feed "does not name $($feeds[$feed])" }
    foreach ($file in $named) {
        if ($file.SHA256 -notmatch '^[0-9a-fA-F]{64}$') { Add-Problem $feed "has no SHA256 for $($file.FileName)"; continue }
        Test-Asset $file.FileName "named in $feed" $file.SHA256 | Out-Null
    }
}

# The verified attestations of SHA256SUMS.txt. Each one is signed and names every file of its build run with its digest,
# so this one small file is enough and the packages need no download.
function Get-Attestation {
    if ($AssetsJson) { return Get-Content -LiteralPath (Join-Path $folder 'attestations.json') -Raw | ConvertFrom-Json }
    $signer = "https://github.com/$Repository/.github/workflows/build.yml@refs/tags/$Tag"
    # GitHub can need a moment before it returns a new attestation.
    foreach ($wait in 10, 20, 40, 60, 0) {
        $json = gh attestation verify (Join-Path $folder $sums[0]) --repo $Repository --cert-identity $signer --deny-self-hosted-runners --format json
        if ($LASTEXITCODE -eq 0) { return ($json -join "`n") | ConvertFrom-Json }
        if ($wait) { Start-Sleep -Seconds $wait }
    }
}

if (Test-Asset $sums[0] 'every release has it') {
    # One attestation must cover all files, so files of two build runs do not pass together.
    $best = $null
    foreach ($attestation in @(Get-Attestation)) {
        $digests = @{}
        foreach ($subject in $attestation.verificationResult.statement.subject) { $digests[$subject.name] = $subject.digest.sha256 }
        $wrong = @($assets | Where-Object { $_.name -notin $chart -and $_.digest -ne "sha256:$($digests[$_.name])" }).Count
        if ($null -eq $best -or $wrong -lt $best.Wrong) { $best = @{ Digests = $digests; Wrong = $wrong } }
    }
    if ($null -eq $best) { Add-Problem $sums[0] "has no attestation from build.yml at the tag $Tag" }
    else {
        foreach ($name in $best.Digests.Keys | Sort-Object) { Test-Asset $name 'attested by the build run' $best.Digests[$name] | Out-Null }
        foreach ($asset in $assets) {
            if ($expected.Contains($asset.name) -and -not $best.Digests.ContainsKey($asset.name)) { Add-Problem $asset.name 'is not in the attestation of the build run' }
        }
    }
}

foreach ($asset in $assets) {
    if ($expected.Contains($asset.name) -or (-not $isDraft -and $asset.name -in $chart)) { continue }
    Add-Problem $asset.name "is not a file of this release. Remove it: gh release delete-asset $Tag $($asset.name) --yes"
}

if ($problems.Count -gt 0) {
    foreach ($problem in $problems.Values) { Write-Host "::error title=Release ${Tag}::$problem" }
    if (-not $isDraft) { Write-Host "The release is public. Take it back first: gh release edit $Tag --draft=true" }
    Write-Host "If the build run stopped early, finish it: gh run rerun <run id> --failed. For any other wrong or missing file, build again: gh workflow run build.yml --ref $Tag"
    exit 1
}
Write-Host "The release $Tag holds every file, as build.yml attested them ($($assets.Count) in all)."
exit 0
