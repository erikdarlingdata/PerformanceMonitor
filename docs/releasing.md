# Release upgrade validation

Audience: maintainers.

Seeded after #2119, where 3.4.0 shipped a migration ladder no store from a released 3.3.0 could
climb — every pre-release check had run either a **fresh** store (full generator, no ladder) or the
dogfood box (which walks each rung in the era it ships). Nobody pointed new binaries at a store a
released build had made, which is the only path that **replays** old rungs with current-code
generator output — and the only path users take.

Two gates, one automated and one at cut time:

## 1. CI: the previous-release ladder fixture (automated, every PR)

`Darling.Tests/Fixtures/migration-ladder-v<prev>.sql` is the previous release's migration ladder
**exactly as that release resolved it** — every rung's SQL frozen from the release tag's own code,
generators included, plus the version-table DDL and stamps its migrator writes.
`MigrationUpgradeLadderLiveTests` builds that store on scratch Postgres and runs the current ladder
over it. It goes red the day a generator learns a column an old rung will replay.

**At each release cut, regenerate the fixture from the new tag** so the gate always guards the
"from the release users are actually on" path:

```
git worktree add /tmp/pm-vX.Y.Z vX.Y.Z
cd Darling/tools/generate-ladder-fixture
dotnet run -p:StorageProject=/tmp/pm-vX.Y.Z/Darling/PerformanceMonitor.Darling.Storage/PerformanceMonitor.Darling.Storage.csproj \
  -- ../../Darling.Tests/Fixtures/migration-ladder-vX.Y.Z.sql
```

then keep the file beside the older ones. `MigrationUpgradeLadderLiveTests` runs every
`migration-ladder-v*.sql` file in that folder as one test case, so no edit to the test is needed.
Do not retire the old files: an older file replays more rungs, and it finds more defects.

Right after the release is tagged, bump `<Version>` in `Directory.Build.props` to the next minor in a PR to `dev`. Nightlies then sort above the release just shipped, and the fixture test checks for that release's fixture.

## 2. Cut time: previous release image, same volume (the literal operator path)

Before publishing, run the PREVIOUS release's container against a fresh volume, let it initialize
and collect for a few minutes, stop it, and start the RELEASE-CANDIDATE image (`<rc>` is
`<version>-draft`, the tag that the build run pushes) **on the same volume**:

```
docker volume create pm-upgrade-check
docker run -d --name pm-old -v pm-upgrade-check:/var/lib/darling ghcr.io/erikdarlingdata/performancemonitor-darling:<prev>
# wait for "store ready", stop:
docker rm -f pm-old
docker run --rm --user 0 --entrypoint chown -v pm-upgrade-check:/var/lib/darling ghcr.io/erikdarlingdata/performancemonitor-darling:<rc> -R 1654:1654 /var/lib/darling
docker run -d --name pm-new -v pm-upgrade-check:/var/lib/darling ghcr.io/erikdarlingdata/performancemonitor-darling:<rc>
docker logs -f pm-new   # must reach "store ready (schema vNN, M migration(s) applied)" with M > 0
```

The `chown` is there because the `<prev>` releases ran as root, so their volume is root-owned and the new image would stop collection on it.

`M > 0` is the point: zero applied means the ladder never ran and the check validated nothing.
Windows/Velopack releases ride the same store code, so the container check covers the ladder for
both — the Windows-specific surfaces (installer, service, DPAPI) have their own checks.
