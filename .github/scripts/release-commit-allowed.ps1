# Stops the caller unless <Commit> is on main or on a release/* branch (#14302). It asks GitHub, because the
# workflow's checkout holds one commit and no history.
param(
    [Parameter(Mandatory)] [string] $Commit,
    [Parameter(Mandatory)] [string] $Repository
)
$ErrorActionPreference = 'Stop'

$heads = @(foreach ($prefix in 'heads/main', 'heads/release/') {
    gh api --paginate "repos/$Repository/git/matching-refs/$prefix" --jq '.[] | .ref + " " + .object.sha'
    if ($LASTEXITCODE -ne 0) { throw "Listing the branches of $Repository failed (gh exit $LASTEXITCODE). Run the failed job again: gh run rerun <run id> --failed" }
})
foreach ($head in $heads) {
    $ref, $sha = $head -split ' '
    # matching-refs answers with every ref that starts with the prefix, so `main` also finds `main-old`.
    if ($ref -cne 'refs/heads/main' -and $ref -cnotlike 'refs/heads/release/*') { continue }
    $status = "$(gh api "repos/$Repository/compare/$sha...$Commit" --jq .status)"
    if ($LASTEXITCODE -ne 0) { throw "Comparing $Commit with $ref failed (gh exit $LASTEXITCODE). Run the failed job again: gh run rerun <run id> --failed" }
    if ($status -in 'identical', 'behind') {
        Write-Host "$Commit is on $ref."
        return
    }
}
throw "The commit $Commit is on neither main nor a release/* branch. Merge it there by pull request, delete the draft and the tag (gh release delete <tag> --cleanup-tag), then tag the merged commit."
