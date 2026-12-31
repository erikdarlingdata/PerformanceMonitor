# Names every file that the release <Tag> should hold and does not, and exits 1 when there is one (#14302). A file counts
# only when GitHub reports it as `uploaded` with a size, because a running or failed upload is listed by name too.
# -AssetsJson reads the file list from a JSON array, and the checksum files and feeds from its folder, with no network.
param(
    [Parameter(Mandatory)] [string] $Tag,
    [Parameter(Mandatory)] [string] $Repository,
    [string] $AssetsJson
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
# One problem per file, the first one found.
$problems = [ordered]@{}

if ($AssetsJson) {
    $folder = Split-Path -Parent (Resolve-Path -LiteralPath $AssetsJson).Path
    $assets = @(Get-Content -LiteralPath $AssetsJson -Raw | ConvertFrom-Json)
}
else {
    # releases/tags/<tag> does not answer for a draft. The list does, for a token that can write.
    $ids = @(gh api --paginate "repos/$Repository/releases?per_page=100" --jq ".[] | select(.tag_name == `"$Tag`") | .id")
    if ($LASTEXITCODE -ne 0) { throw "Listing the releases of $Repository failed (gh exit $LASTEXITCODE)." }
    if ($ids.Count -ne 1) { throw "$Repository has $($ids.Count) releases for the tag $Tag, expected one." }
    $assets = @(gh api --paginate "repos/$Repository/releases/$($ids[0])/assets?per_page=100" --jq '.[] | {name, state, size}' | ForEach-Object { $_ | ConvertFrom-Json })
    if ($LASTEXITCODE -ne 0) { throw "Listing the files of the release $Tag failed (gh exit $LASTEXITCODE)." }
    $folder = Join-Path ([IO.Path]::GetTempPath()) "release-assets-$([guid]::NewGuid().ToString('N'))"
    New-Item -ItemType Directory -Path $folder | Out-Null
}

$byName = @{}
foreach ($asset in $assets) { $byName[$asset.name] = $asset }

function Add-Problem([string] $Name, [string] $Text) {
    if (-not $problems.Contains($Name)) { $problems[$Name] = "$Name $Text" }
}

function Test-Asset([string] $Name, [string] $Source) {
    $asset = $byName[$Name]
    if (-not $asset) { Add-Problem $Name "is missing ($Source)"; return $false }
    if ($asset.state -ne 'uploaded') { Add-Problem $Name "is not finished, its state is '$($asset.state)' ($Source)"; return $false }
    if ($asset.size -le 0) { Add-Problem $Name "has a size of 0 ($Source)"; return $false }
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
        if ($_ -notmatch '^[0-9a-fA-F]{64}\s+\*?(\S+)\s*$') { throw "$list has a line that is not a checksum: $_" }
        $Matches[1]
    })
    if ($named.Count -eq 0) { Add-Problem $list 'names no file' }
    foreach ($name in $named) { Test-Asset $name "named in $list" | Out-Null }
}

foreach ($feed in $feeds.Keys) {
    $path = Get-ListFile $feed
    if (-not $path) { continue }
    $named = @((Get-Content -LiteralPath $path -Raw | ConvertFrom-Json).Assets | ForEach-Object { $_.FileName } | Where-Object { $_ })
    if ($named -notcontains $feeds[$feed]) { Add-Problem $feed "does not name $($feeds[$feed])" }
    foreach ($name in $named) { Test-Asset $name "named in $feed" | Out-Null }
}

if ($problems.Count -gt 0) {
    foreach ($problem in $problems.Values) { Write-Host "::error title=Release ${Tag}::$problem" }
    exit 1
}
Write-Host "The release $Tag holds every file ($($assets.Count) in all)."
exit 0
