# Stops the caller unless the release <Tag> is a draft (#14302). build.yml calls it at the start of each job that
# changes the release, and again right before each change, because a run can wait hours for its approvals.
param(
    [Parameter(Mandatory)] [string] $Tag,
    [Parameter(Mandatory)] [string] $Repository
)
$ErrorActionPreference = 'Stop'

# A failed read costs a whole attempt of the run, and SignPath signs only the first 3, so it is tried again.
foreach ($try in 1..3) {
    $draft = "$(gh release view $Tag -R $Repository --json isDraft --jq .isDraft)"
    if ($LASTEXITCODE -eq 0) { break }
    if ($try -eq 3) {
        throw "Read no release for the tag '$Tag' (gh exit $LASTEXITCODE). If it has none, create the draft and start again: gh release create $Tag --draft --verify-tag --title `"$Tag`" --notes `"See CHANGELOG.md for details.`""
    }
    Start-Sleep -Seconds (5 * $try)
}
if ($draft -ne 'true') {
    throw "The release '$Tag' is public, and this workflow changes only a draft. If its files must change, take it back first: gh release edit $Tag --draft=true"
}
Write-Host "The release $Tag is a draft."
