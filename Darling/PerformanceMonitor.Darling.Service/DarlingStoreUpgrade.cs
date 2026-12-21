/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The service-orchestrated in-place upgrade of an existing managed store (#1706, #1705). A changed zip hash in
/// <see cref="RuntimeStampFileName"/> triggers it. The old runtime is rescued to <c>pg-runtime-prev\pgsql</c> BEFORE
/// the new zip is extracted, since pg_upgrade needs both. TimescaleDB is first updated on the OLD cluster, because the
/// new runtime ships only one versioned library. A failure records the zip hash in <see cref="RuntimeBlockedFileName"/>
/// so the next start does not retry it (#3927).
/// </summary>
[SupportedOSPlatform("windows")]
internal sealed partial class DarlingStoreUpgrade
{
    /// <summary>
    /// Records the SHA256 of the zip the extracted runtime came from: the change detector. Since #3908 it has
    /// its own name, because the name it used to have belongs to <see cref="LegacyRuntimeStampFileName"/>.
    /// </summary>
    public const string RuntimeStampFileName = "pg-runtime.sha256";

    /// <summary>
    /// The stamp file releases 3.3.0 through 3.8.x read (#3908). Pinned to <see cref="LegacyRuntimePackageHash"/> so a
    /// reinstalled older release does not swap in a runtime that cannot load the newer extension.
    /// </summary>
    public const string LegacyRuntimeStampFileName = "pg-runtime.stamp";

    /// <summary>The SHA256 of the pg-runtime.zip shipped by every release from 3.3.0 through 3.8.x.</summary>
    public const string LegacyRuntimePackageHash = "b8d8bcb54a0f57e941e417708e8eb06e7bbc3c07d01d6a7fcf0b93e9f4d38640";

    /// <summary>
    /// The SHA256 of a zip whose upgrade FAILED. A start that sees the same hash skips the swap instead of retrying;
    /// a different zip re-arms it.
    /// </summary>
    public const string RuntimeBlockedFileName = "pg-runtime.blocked";

    /// <summary>
    /// The pre-upgrade postgresql.auto.conf, kept beside the new data directory (#4253) after
    /// <see cref="CarryAutoConfAsync"/> runs, as the operator's record of what ALTER SYSTEM had set.
    /// </summary>
    public const string PreUpgradeAutoConfFileName = "postgresql.auto.conf.pre-upgrade";

    /// <summary>The pre-upgrade postgresql.conf, the record of any rejected or uncarried operator line (<see cref="CarryConfAfterSwapAsync"/>).</summary>
    public const string PreUpgradeConfFileName = "postgresql.conf.pre-upgrade";

    /// <summary>Suffix on the runtime root holding the rescued previous runtime (pg_upgrade's --old-bindir).</summary>
    public const string PreviousRuntimeSuffix = "-prev";

    /// <summary>The marker file inside <see cref="PreviousRuntimeSuffix"/>'s folder. The marker exists exactly while
    /// <c>pg-runtime-prev</c> holds the only runtime known to open this store.</summary>
    public const string RescueMarkerFileName = "rescue-in-progress";

    /// <summary>The path of <see cref="RescueMarkerFileName"/> for a runtime root.</summary>
    internal static string RescueMarkerPath(string runtimeRoot)
    {
        return Path.Combine(PreviousRuntimeRootFor(runtimeRoot), RescueMarkerFileName);
    }

    /// <summary>True when the rescue marker's trimmed content and the trimmed main runtime stamp are both non-empty
    /// and equal. The marker holds the hash of the package whose extract wrote it, and the stamp is written only
    /// after that extract is good, so equality means the update that wrote the marker finished. An empty, torn or
    /// unreadable marker or stamp, or any other content, is not a finished update.</summary>
    private static bool RescueMarkerOutlivedAFinishedUpdate(string runtimeRoot)
    {
        var markerContent = ReadTrimmedOrNull(RescueMarkerPath(runtimeRoot));
        var mainStamp = ReadTrimmedOrNull(Path.Combine(runtimeRoot, RuntimeStampFileName));
        return !string.IsNullOrEmpty(markerContent) && !string.IsNullOrEmpty(mainStamp) &&
               string.Equals(markerContent, mainStamp, StringComparison.OrdinalIgnoreCase);
    }

    /* Every directory naming this class can put BESIDE the data directory lives here, because
       ReportUnmanagedStoreCopies decides what is a stranger's by elimination — anything store-shaped that is
       not one of ours. A new sibling naming that forgets to register here does not fail loudly; it gets
       reported to the operator as something the product did not create, which is the one way that diagnostic
       can lie. DarlingStoreUpgradeSiblingNamesTests pins the pair against the source. The runtime namings
       (PreviousRuntimeSuffix, and the ".failed" move-aside) are deliberately NOT here: they hold binaries,
       never a PG_VERSION, so the structural test cannot reach them. */

    /// <summary>Suffix on the data directory holding a retained pre-upgrade copy, kept for rollback.</summary>
    public const string RetainedDataDirectorySuffix = "-old-";

    /// <summary>Suffix on the data directory holding the new cluster an in-place upgrade builds into.</summary>
    public const string UpgradeStagingDirectorySuffix = "-upgrade-";

    /// <summary>
    /// Service starts the pre-upgrade data directory is kept. Two, so a store that came up, misbehaved and restarted
    /// still has its rollback copy on the second start.
    /// </summary>
    public const int RollbackRetentionStarts = 2;

    /// <summary>Slack above the measured 2x requirement for copy mode, so a copy never fills the volume dead.</summary>
    private const long CopyHeadroomSlackBytes = 1L * 1024 * 1024 * 1024;

    /// <summary>
    /// Wall-clock ceiling for the whole size report at service start, not per directory. When it engages the log says the
    /// number is a lower bound.
    /// </summary>
    private static readonly TimeSpan s_sizeProbeBudget = TimeSpan.FromSeconds(5);

    /* pg_upgrade on a large field store is genuinely long-running in copy mode, and the store is offline
       for the duration — but a partial copy is worse than a slow one, so the budget is generous rather
       than tight. initdb/pg_controldata are quick; the bridge has to tolerate a big catalog rewrite. */
    private static readonly TimeSpan s_pgUpgradeTimeout = TimeSpan.FromHours(4);

    /// <summary>
    /// The dry run runs first with the store already offline and reads catalogs without copying, so a stuck check must not
    /// get the copy's hours-long budget.
    /// </summary>
    private static readonly TimeSpan s_pgUpgradeCheckTimeout = TimeSpan.FromMinutes(15);
    private static readonly TimeSpan s_initDbTimeout = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan s_toolTimeout = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan s_bridgeTimeout = TimeSpan.FromHours(1);
    private static readonly TimeSpan s_analyzeTimeout = TimeSpan.FromHours(2);

    /// <summary>
    /// One <c>postgres -C</c> probe (#4253) reads config files and exits. Kept far short of
    /// <see cref="s_toolTimeout"/> so many carried settings cannot stall an upgrade the store is already offline for.
    /// </summary>
    private static readonly TimeSpan s_confProbeTimeout = TimeSpan.FromSeconds(30);

    private readonly ILogger _logger;

    public DarlingStoreUpgrade(ILogger logger)
        => _logger = logger ?? throw new ArgumentNullException(nameof(logger));

    /// <summary>Test-only seam (#11691): how often a start that outlasted pg_ctl's wait looks at the postmaster it left running.</summary>
    internal TimeSpan TestOnlyRecoveryPollInterval { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Test-only seam (#11691): how often that wait logs its progress.</summary>
    internal TimeSpan TestOnlyRecoveryLogInterval { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>The wait between attempts of a runtime-rescue step. Tests replace it so a retry does not sleep.</summary>
    internal Func<TimeSpan, CancellationToken, Task> RetryDelay { get; set; } = Task.Delay;

    /// <summary>The rename that rescues the live runtime. Tests replace it to stand in for a file lock.</summary>
    internal Action<string, string> MoveRuntimeDirectory { get; set; } = Directory.Move;

    /// <summary>The step that clears the last update's rescued runtime. Tests replace it to stand in for a file lock.</summary>
    internal Action<string> ClearPreviousRuntime { get; set; } = EmptyDirectory;

    /// <summary>
    /// Retries <paramref name="operation"/> after <see cref="s_runtimeRescueRetryDelays"/> waits on <see cref="IOException"/>
    /// and <see cref="UnauthorizedAccessException"/> (an antivirus scan can hold the runtime folder). The last failure is rethrown.
    /// </summary>
    private async Task RetryTransientIoAsync(Action operation, string what, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                operation();
                return;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException
                && attempt <= s_runtimeRescueRetryDelays.Length)
            {
                var delay = s_runtimeRescueRetryDelays[attempt - 1];
                _logger.LogInformation(
                    "Retrying {What} in {DelaySeconds} s after attempt {Attempt} failed ({Message}).",
                    what, delay.TotalSeconds, attempt, ex.Message);
                await RetryDelay(delay, cancellationToken);
            }
        }
    }

    private static readonly TimeSpan[] s_runtimeRescueRetryDelays =
    [
        TimeSpan.FromSeconds(0.5), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(2),
    ];

    /// <summary>
    /// The <c>pg_ctl --version</c> probe behind every runtime-major read. An instance member so a test with no binaries
    /// can answer for a directory.
    /// </summary>
    internal Func<string, CancellationToken, Task<string?>> ReadRuntimeVersionLine { get; set; } = ReadRuntimeVersionLineAsync;

    /// <summary>
    /// Runs inside <see cref="CarryAutoConfAsync"/>'s trial just before its cluster start. Null in production. A test holds
    /// the trial here and cancels so the cancellation meets the start every time.
    /// </summary>
    internal Func<CancellationToken, Task>? BeforeTrialStartForTests { get; set; }

    /* ============================ outcome ============================ */

    internal enum StoreUpgradeStatus
    {
        /// <summary>Nothing to do — the data directory already matches the bundled major.</summary>
        None,

        /// <summary>The data directory was upgraded to the bundled major and verified.</summary>
        Succeeded,

        /// <summary>
        /// A step failed before the commit point. <see cref="StoreUpgradeOutcome.PreUpgradeData"/> and
        /// <see cref="StoreUpgradeOutcome.RuntimeReverted"/> say how much was put back (#3927).
        /// </summary>
        Failed,
    }

    /// <summary>
    /// What one start's upgrade attempt did, carried out of the bootstrap so the worker can raise a self-alert once the
    /// store is up. The store is down during the upgrade, so only the start can be a log line.
    /// </summary>
    internal sealed record StoreUpgradeOutcome(
        StoreUpgradeStatus Status,
        int FromMajor,
        int ToMajor,
        string? FromTimescale,
        string? ToTimescale,
        string? FailedStep,
        string? Message,
        bool UsedLinkMode,
        /* #3927: what a FAILED upgrade actually managed to put back. Failed used to mean "reverted, and the
           store keeps running" unconditionally, and in hard-link mode, or with a server the upgrade could not
           stop, neither half was always true. A Failed outcome whose data directory was NOT put back is one
           no alert ever carries (the store cannot start to send it), so the log is where that case is said
           in full. The defaults are the clean revert, so every outcome built before these existed still
           means what it meant. */
        PreUpgradeDataDirectory PreUpgradeData = PreUpgradeDataDirectory.Untouched,
        bool RuntimeReverted = true)
    {
        public static StoreUpgradeOutcome None { get; } =
            new(StoreUpgradeStatus.None, 0, 0, null, null, null, null, false);
    }

    /// <summary>
    /// Reconciles the EXTRACTED runtime against the SHIPPED zip. A differing hash rescues the current <c>pgsql</c> tree whole
    /// to <c>&lt;runtimeRoot&gt;-prev</c> (the old postmaster resolves <c>$libdir</c> relative to its binaries) and extracts
    /// the new zip. Returns the rescued bin directory, pg_upgrade's <c>--old-bindir</c>.
    /// Refuses to swap under a LIVE postmaster, which holds its binaries open and is not this service's to stop.
    /// </summary>
    internal async Task<RuntimeAdvance> TryAdvanceRuntimeAsync(
        string runtimeRoot,
        string runtimeZipPath,
        string dataDirectory,
        Func<string, CancellationToken, Task<bool>> isServerRunningAsync,
        CancellationToken cancellationToken)
    {
        var pgsqlDirectory = Path.Combine(runtimeRoot, "pgsql");
        var binDirectory = Path.Combine(pgsqlDirectory, "bin");
        var stampPath = Path.Combine(runtimeRoot, RuntimeStampFileName);
        var blockedPath = Path.Combine(runtimeRoot, RuntimeBlockedFileName);

        var zipHash = await Task.Run(() => ComputeFileHash(runtimeZipPath), cancellationToken);
        /* A host's first start of this release has only the legacy stamp, which is its real package hash
           (every 3.3-3.8 host's is LegacyRuntimePackageHash). After that the legacy file is pinned and this
           release reads only its own. */
        var stamp = ReadTrimmedOrNull(stampPath) ?? ReadTrimmedOrNull(Path.Combine(runtimeRoot, LegacyRuntimeStampFileName));

        if (string.Equals(stamp, zipHash, StringComparison.OrdinalIgnoreCase))
        {
            /* A start that died between the stamp write and the same-major marker delete leaves the marker
               behind. When the live runtime has the store's major, pgsql opens the store and the marker is
               stale; a differing major is a major swap still waiting for its in-place upgrade, which keeps it. */
            if (File.Exists(RescueMarkerPath(runtimeRoot)) &&
                await LiveRuntimeOpensStoreAsync(binDirectory, dataDirectory, cancellationToken))
            {
                TryDeleteFile(RescueMarkerPath(runtimeRoot));
                _logger.LogInformation(
                    "Removed the stale rescue marker at {Marker}: the runtime at {Current} opens the store.",
                    RescueMarkerPath(runtimeRoot), pgsqlDirectory);
            }

            return new RuntimeAdvance(false, null, zipHash);
        }

        if (stamp is null)
        {
            /* NO STAMP: this runtime was extracted before stamping existed (every install in the field
               today) or staged by hand. "No stamp" must NOT be read as "the zip is different" — on that
               reading, the first start after upgrading the service would swap the runtime on every host,
               including the overwhelming majority whose runtime already matches the zip byte for byte.
               Compare the actual PostgreSQL majors instead, and ADOPT a runtime that already matches by
               recording the stamp without touching anything. Costs one small extract, once per host,
               because from then on the stamp answers. */
            var installedVersionLine = await ReadRuntimeVersionLine(binDirectory, cancellationToken);
            var installedMajor = ParsePostgresMajor(installedVersionLine);
            var zipMajor = TryReadZipPostgresMajor(runtimeZipPath);

            if (installedMajor is not null && zipMajor is not null && installedMajor == zipMajor)
            {
                /* Equal PostgreSQL majors do NOT mean equal runtimes, and adopting on the major alone would
                   re-open #1705's drift inside the machinery built to end it: a host on PG 18 + TimescaleDB
                   2.24.0 receiving PG 18 + 2.28.1 would be stamped as already-matching and keep 2.24.0
                   forever, because the new versioned library never lands and the same-major extension update
                   can then only reach the version already on disk. So the extension's library version is
                   compared too — same major but a different TimescaleDB means a same-major runtime swap
                   (rescue, extract, no pg_upgrade, extension update), which is a path that already exists.

                   #3906: the same holds for the PostgreSQL MINOR. A host on 18.4 receiving 18.6 with an
                   unchanged TimescaleDB would be stamped as current and keep 18.4, and every CVE 18.6 fixes,
                   until some later package happened to change. A minor release is usually security
                   servicing, so it is compared too, and a difference takes the same same-major swap. */
                var installedVersion = ParsePostgresVersion(installedVersionLine);
                var zipVersion = TryReadZipPostgresVersion(runtimeZipPath);
                var installedTimescale = TryReadInstalledTimescaleVersion(binDirectory);
                var zipTimescale = TryReadZipTimescaleVersion(runtimeZipPath);

                if (ExtractedRuntimeMatchesPackage(installedVersion, zipVersion, installedTimescale, zipTimescale))
                {
                    _logger.LogInformation(
                        "Adopting the already-extracted runtime (PostgreSQL {Version}, TimescaleDB {Timescale}): it matches the shipped package, so nothing is swapped. Recording its stamp so future package changes are detectable.",
                        installedVersion?.ToString() ?? installedMajor.Value.ToString(CultureInfo.InvariantCulture), installedTimescale ?? "(none)");
                    TryWriteStamp(stampPath, zipHash);
                    return new RuntimeAdvance(false, null, zipHash);
                }

                _logger.LogWarning(
                    "The extracted runtime and the shipped package are both PostgreSQL {Major} but are not the same runtime (PostgreSQL {InstalledVersion} + TimescaleDB {Installed} on disk, PostgreSQL {PackageVersion} + TimescaleDB {Package} in the package) — updating the runtime with a same-major swap, which runs no pg_upgrade. This is the drift #1705 and #3906 caught.",
                    installedMajor,
                    installedVersion?.ToString() ?? "(unreadable)", installedTimescale ?? "(none)",
                    zipVersion?.ToString() ?? "(unreadable)", zipTimescale ?? "(none)");
            }

            if (installedMajor is null || zipMajor is null)
            {
                /* Cannot tell them apart — do NOT swap on a guess. Stamp it so this is decided once, and
                   let the data-directory-vs-runtime major check be the authority on any real upgrade. */
                _logger.LogWarning(
                    "Could not determine whether the extracted runtime matches the shipped package (installed major {Installed}, package major {Package}) — leaving the runtime alone rather than swapping on a guess.",
                    installedMajor?.ToString(CultureInfo.InvariantCulture) ?? "unreadable",
                    zipMajor?.ToString(CultureInfo.InvariantCulture) ?? "unreadable");
                TryWriteStamp(stampPath, zipHash);
                return new RuntimeAdvance(false, null, zipHash);
            }

            _logger.LogWarning(
                "The extracted runtime is PostgreSQL {Installed} and the shipped package is PostgreSQL {Package} — this host has never had its runtime updated, and the update proceeds.",
                installedMajor, zipMajor);
        }

        var blocked = ReadTrimmedOrNull(blockedPath);
        if (string.Equals(blocked, zipHash, StringComparison.OrdinalIgnoreCase))
        {
            _logger.LogWarning(
                "The shipped Postgres runtime ({Zip}) is the SAME package whose store upgrade already failed on this host, so it will not be retried — the store keeps running its current runtime. Check the earlier upgrade failure, then ship a corrected package (a different zip re-arms the attempt) or delete {Blocked} to force a retry.",
                runtimeZipPath, blockedPath);
            return new RuntimeAdvance(false, null, zipHash);
        }

        if (await isServerRunningAsync(binDirectory, cancellationToken))
        {
            _logger.LogWarning(
                "The package ships a different Postgres runtime, but a postmaster is already running on {DataDirectory} — this service does not stop a server it did not start, so the runtime update is deferred to the next service-owned start.",
                dataDirectory);
            return new RuntimeAdvance(false, null, zipHash);
        }

        /* DIRECTION CHECK (#1738) — deliberately outside the no-stamp branch, because the stamp only says
           the zip CHANGED, never which way. A stamped host that later receives an older package downgrades
           just as surely as an unstamped one did in #1738. */
        if (IsDowngradeAgainstStore(dataDirectory, runtimeZipPath))
        {
            return new RuntimeAdvance(false, null, zipHash);
        }

        /* #3908: the same refusal for the extension. A package that cannot load the store's recorded TimescaleDB
           is a rollback past what it carries, and the runtime on disk is the one that can open the store. */
        if (PackageCannotLoadStore(dataDirectory, runtimeZipPath))
        {
            return new RuntimeAdvance(false, null, zipHash);
        }

        var previousRoot = PreviousRuntimeRootFor(runtimeRoot);
        var previousPgsql = Path.Combine(previousRoot, "pgsql");

        /* The rescued runtime is the ONLY copy of the store's own major once a runtime update has swapped
           and its in-place upgrade has not finished: the process died between the stamp and the upgrade's
           commit, or the upgrade failed and its revert was refused. Clearing it here to make room for the
           next rescue would delete the one runtime that can open the store, on the very start an operator
           forced by deleting the stamp to get the upgrade retried. So while the store is still on the
           rescued runtime's major and the live runtime is not, nothing is emptied or extracted: the
           rescued runtime is reported as the previous one, and the upgrade resumes from it. */
        var (rescuedBin, rescuedMajor, rescuedStoreMajor) = await FindRescuedRuntimeAsync(runtimeRoot, dataDirectory, cancellationToken);
        if (rescuedBin is not null)
        {
            var liveMajor = ParsePostgresMajor(await ReadRuntimeVersionLine(binDirectory, cancellationToken));
            var storeMajor = TryReadDataDirectoryMajor(dataDirectory);
            if (liveMajor != storeMajor)
            {
                _logger.LogWarning(
                    "Keeping the rescued Postgres runtime at {Previous}: it is PostgreSQL {StoreMajor}, which the store at {DataDirectory} is still on, while the live runtime at {Current} is PostgreSQL {LiveMajor}, so an earlier runtime update did not finish its in-place upgrade. The shipped package is not extracted on this start; the upgrade resumes from the rescued runtime, and the package is compared again on the start after it.",
                    previousPgsql, storeMajor, dataDirectory, pgsqlDirectory,
                    liveMajor?.ToString(CultureInfo.InvariantCulture) ?? "unreadable");
                return new RuntimeAdvance(false, rescuedBin, zipHash);
            }
        }

        /* While the marker exists, pg-runtime-prev holds the only runtime known to open this store: an earlier
           update rescued it and neither finished nor reverted. The marker is stale only when that runtime
           provably cannot open the store, or the update provably finished:
             1. the rescued runtime has no pg_ctl.exe;
             2. the store has no PG_VERSION at all (absent, which is not the same as unreadable);
             3. the rescued runtime answered with a PostgreSQL major, the store's major was read, and they differ;
             4. the rescued runtime lacks libraries for a TimescaleDB version the store can be at;
             5. the marker holds the hash the main runtime stamp holds: the stamp is written only after the
                extract that wrote the marker is good, so that update finished (the probe that removes the
                marker after the stamp was unreadable).
           Anything else defers, a probe that timed out or gave no answer included: a good rescued runtime
           behind a failed probe must survive, so clearing it is an operator's decision. */
        var markerPath = RescueMarkerPath(runtimeRoot);
        if (File.Exists(markerPath))
        {
            string? staleReason = null;
            var markerFinished = RescueMarkerOutlivedAFinishedUpdate(runtimeRoot);
            if (markerFinished)
            {
                staleReason = "the update that wrote it finished (the runtime stamp names its package)";
            }
            else if (!File.Exists(Path.Combine(previousPgsql, "bin", "pg_ctl.exe")))
            {
                staleReason = $"the folder no longer holds a runtime that opens the store at {dataDirectory}";
            }
            else if (!File.Exists(Path.Combine(dataDirectory, "PG_VERSION")))
            {
                staleReason = $"there is no store at {dataDirectory}";
            }
            else if (rescuedMajor is not null && rescuedStoreMajor is not null && rescuedMajor != rescuedStoreMajor)
            {
                staleReason = $"the runtime in that folder is PostgreSQL {rescuedMajor} and the store at {dataDirectory} is on PostgreSQL {rescuedStoreMajor}";
            }
            else if (!RescuedRuntimeCarriesStoreTimescale(dataDirectory, previousPgsql, underMarker: true))
            {
                staleReason = $"the runtime in that folder has no libraries for the TimescaleDB version the store at {dataDirectory} is on";
            }

            if (staleReason is null)
            {
                /* A deferral that leaves the live runtime unable to start the store is an outage until an operator
                   acts, so it is an error; a live runtime that opens the store only waits. */
                var liveOpensStore = rescuedBin is not null ||
                    (File.Exists(Path.Combine(binDirectory, "pg_ctl.exe")) &&
                     await LiveRuntimeOpensStoreAsync(binDirectory, dataDirectory, cancellationToken));
                if (liveOpensStore)
                {
                    _logger.LogWarning(
                        "An earlier runtime update did not finish; the runtime that opens the store is at {Previous}. Nothing is cleared, and the update is deferred. If that runtime can no longer run, delete {Marker} to let the next start clear it.",
                        previousPgsql, markerPath);
                }
                else
                {
                    _logger.LogError(
                        "An earlier runtime update did not finish; the runtime that opens the store is at {Previous}, and the runtime at {Current} cannot start it. Nothing is cleared, and the update is deferred. If that runtime can no longer run, delete {Marker} to let the next start clear the previous runtime and re-extract.",
                        previousPgsql, pgsqlDirectory, markerPath);
                }

                return new RuntimeAdvance(false, null, zipHash);
            }

            TryDeleteFile(markerPath);
            _logger.LogWarning(
                markerFinished ? "Removed the stale rescue marker at {Marker}: {Reason}." : "Removed the rescue marker at {Marker}: {Reason}.",
                markerPath, staleReason);
        }

        _logger.LogWarning(
            "The package ships a different Postgres runtime than the one extracted on this host — rescuing the current runtime to {Previous} and extracting the new one. This is the store runtime update (#1706); if the PostgreSQL major changed, an in-place pg_upgrade follows.",
            previousPgsql);

        try
        {
            /* EmptyDirectory only runs here once the rescued-runtime guard above has decided the folder may be
               cleared, and clearing is idempotent, so running it again after a partial pass is safe. */
            await RetryTransientIoAsync(
                () => ClearPreviousRuntime(previousRoot),
                $"the clear of the previous runtime at {previousRoot}",
                cancellationToken);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* #3919: the rescue's rule below applies here too, and this used to sit outside it. A file held
               open under the last update's rescued runtime (an antivirus scan, an operator shell sitting in
               the folder) makes the delete throw. Re-creating the folder can fail too: a scanner still
               holding the one just deleted leaves it delete-pending, and a stray file by that name blocks
               it outright. Either way there is nowhere to rescue the current runtime to, which is a
               reason to SKIP the update, never a reason to refuse to start. The live runtime has not been
               touched and the stamp is not written, so the next start tries again. */
            _logger.LogWarning(
                "Could not clear the previous runtime at {PreviousRoot} to rescue the current one into it ({Message}). This is usually a file under it held open by an antivirus scan or a shell sitting in the folder. The store starts on its existing runtime and the update is retried on the next start.",
                previousRoot, ex.Message);
            return new RuntimeAdvance(false, null, zipHash);
        }

        /* From here until pgsql is known to open the store again, the rescued copy is the only runtime that
           does. The marker is written BEFORE the rescue move, so no start can find the rescued copy without
           it, and every later start clears nothing under it while that copy still opens the store. Its content
           is diagnostic; its presence is the signal, so a torn write still counts. A failed write moves
           nothing: the update is retried on the next start. A rescue move that fails empties the folder with
           the marker in it, and a crash between the write and the move leaves a marker over a folder with no
           runtime, which the next start removes. */
        try
        {
            File.WriteAllText(markerPath, zipHash);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "Could not write the rescue marker at {Marker} ({Message}). The current runtime has not been touched and the update is retried on the next start.",
                markerPath, ex.Message);
            return new RuntimeAdvance(false, null, zipHash);
        }

        try
        {
            /* A failed Directory.Move leaves the source intact (a same-volume rename is one operation), so
               trying it again after a lock clears is safe. */
            await RetryTransientIoAsync(
                () => MoveRuntimeDirectory(pgsqlDirectory, previousPgsql),
                $"the rescue of the current runtime to {previousPgsql}",
                cancellationToken);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Something holds the runtime open (a postmaster mid-exit, an antivirus scan, a developer's
               shell sitting in bin\). A runtime we cannot rescue is a reason to SKIP the update, never a
               reason to refuse to start — the store runs perfectly well on the runtime already there.
               EnsureRuntimeAsync's contract is throw => the service exits, and a deferred runtime update
               must never spend that. */
            _logger.LogWarning(
                "Could not rescue the current runtime to {Previous} ({Message}) — something is holding it open. The store starts on its existing runtime and the update is retried on the next start.",
                previousPgsql, ex.Message);
            TryEmptyDirectory(previousRoot);
            return new RuntimeAdvance(false, null, zipHash);
        }

        try
        {
            await Task.Run(
                () => System.IO.Compression.ZipFile.ExtractToDirectory(runtimeZipPath, runtimeRoot, overwriteFiles: true),
                cancellationToken);

            if (!File.Exists(Path.Combine(binDirectory, "pg_ctl.exe")))
            {
                throw new InvalidOperationException(
                    $"Extracted {runtimeZipPath} but {binDirectory}\\pg_ctl.exe is missing — the archive does not contain pgsql\\bin.");
            }
        }
        catch (Exception extractFailure)
        {
            /* The new runtime is not usable; put the old one back so the store still boots, and let the
               caller's existing error path report. Nothing has touched the data directory yet. Move-aside
               rather than delete-first, for the reason spelled out in RevertRuntime: a partial delete
               would leave an unbootable runtime behind. The cause is logged first: a revert move that
               still fails after its retries throws in its place, and would hide why the extract failed. */
            _logger.LogWarning(
                "The new Postgres runtime from {Package} could not be extracted to {Runtime}: {Reason}. The previous runtime is being put back.",
                runtimeZipPath, pgsqlDirectory, extractFailure.Message);
            var failedExtract = pgsqlDirectory + ".failed";
            TryDeleteDirectory(failedExtract);

            /* Both moves retry a briefly locked folder like the rescue does: a same-volume rename is atomic,
               so trying again is safe, and a lock here would otherwise leave no runtime at pgsql. The waits
               use CancellationToken.None: if the extract failed because the update was cancelled, the revert
               still has to finish to leave a bootable runtime, and a cancelled wait would throw a new
               OperationCanceledException in place of the original failure. */
            if (Directory.Exists(pgsqlDirectory))
            {
                await RetryTransientIoAsync(
                    () => MoveRuntimeDirectory(pgsqlDirectory, failedExtract),
                    $"the move aside of the failed extract at {pgsqlDirectory}",
                    CancellationToken.None);
            }

            await RetryTransientIoAsync(
                () => MoveRuntimeDirectory(previousPgsql, pgsqlDirectory),
                $"the restore of the previous runtime to {pgsqlDirectory}",
                CancellationToken.None);
            TryDeleteDirectory(failedExtract);
            /* The previous runtime is back at pgsql and opens the store. A restore move that threw never gets
               here, which leaves the marker in place. */
            TryDeleteFile(markerPath);
            TryEmptyDirectory(previousRoot);
            throw;
        }

        File.WriteAllText(stampPath, zipHash);
        PinLegacyRuntimeStamp(runtimeRoot, _logger);

        /* The new runtime has the store's major (or there is no store), so no in-place upgrade follows and
           pgsql opens the store. A different or unreadable major keeps the marker: the in-place upgrade still
           has to run, and until it commits the rescued copy is the runtime that opens the store. */
        if (await LiveRuntimeOpensStoreAsync(binDirectory, dataDirectory, cancellationToken))
        {
            TryDeleteFile(markerPath);
        }

        return new RuntimeAdvance(true, Path.Combine(previousPgsql, "bin"), zipHash);
    }

    /// <summary>
    /// <c>ALTER EXTENSION timescaledb UPDATE</c> as the FIRST and ONLY statement of a fresh session (#3908), the only form
    /// TimescaleDB accepts: its loader loads the installed version's library on the first statement, so an earlier statement
    /// fails with 58P01 when that library is absent, or makes the ALTER refuse ("cannot be updated after the old version has
    /// already been loaded"). Npgsql's type-loading query counts as a first statement, so the data source disables it.
    /// <paramref name="toVersion"/> null targets the control file's default_version, otherwise it must parse because it is
    /// interpolated. Every failure throws, including 42704, which the update script raises for a missing catalog object.
    /// Only the connection is retried, since a statement that may have run for most of an hour is not repeated.
    /// </summary>
    internal static async Task UpdateTimescaleAsFirstStatementAsync(
        string ownerConnectionString, string database, CancellationToken cancellationToken, string? toVersion = null)
    {
        if (toVersion is not null && ParseTimescaleVersion(toVersion) is null)
        {
            throw new ArgumentException($"'{toVersion}' is not a TimescaleDB release version.", nameof(toVersion));
        }

        var connectionString = new NpgsqlConnectionStringBuilder(ownerConnectionString)
        {
            Database = database,
            Pooling = false,
            SearchPath = null,
        }.ConnectionString;

        var sourceBuilder = PostgresTlsChainPolicy.CreateDataSourceBuilder(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.UpgradeApplicationName)));
        sourceBuilder.ConfigureTypeLoading(typeLoading => typeLoading.EnableTypeLoading(false));
        await using var source = sourceBuilder.Build();
        await using var connection = await WithTransportRetryAsync(
            () => source.OpenConnectionAsync(cancellationToken).AsTask(), cancellationToken);
        await using var update = new NpgsqlCommand(
            toVersion is null ? "ALTER EXTENSION timescaledb UPDATE" : $"ALTER EXTENSION timescaledb UPDATE TO '{toVersion}'",
            connection) { CommandTimeout = (int)s_bridgeTimeout.TotalSeconds };
        await update.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task<string?> ReadExtversionAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>
    /// The databases that allow connections, read from <c>postgres</c>. If that read fails (a <c>postgres</c> that
    /// itself carries an unloadable extension), the store database alone is returned: it is the one that matters.
    /// </summary>
    private async Task<IReadOnlyList<string>> ListConnectableDatabasesAsync(string ownerConnectionString, CancellationToken cancellationToken)
    {
        try
        {
            var builder = new NpgsqlConnectionStringBuilder(ownerConnectionString) { Database = "postgres", Pooling = false, SearchPath = null };
            await using var connection = await OpenWithTransportRetryAsync(builder.ConnectionString, cancellationToken);
            await using var command = new NpgsqlCommand(
                "SELECT datname FROM pg_database WHERE datallowconn ORDER BY datname", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var databases = new List<string>();
            while (await reader.ReadAsync(cancellationToken))
            {
                databases.Add(reader.GetString(0));
            }

            return databases;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Could not list the cluster's databases ({Message}); updating TimescaleDB in the store database only.", ex.Message);
            return new[] { DarlingManagedPostgres.DatabaseName };
        }
    }

    internal static string RetainedDataDirectoryFor(string dataDirectory, int oldMajor)
        => Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory)) + RetainedDataDirectorySuffix + oldMajor.ToString(CultureInfo.InvariantCulture);

    /* ============================ the upgrade ============================ */

    /// <summary>Everything the orchestration needs, gathered once so the flow reads as steps rather than plumbing.</summary>
    internal sealed record UpgradeContext(
        string OldBinDirectory,
        string NewBinDirectory,
        string RuntimeRoot,
        string ZipHash,
        string DataDirectory,
        int Port,
        string UserName,
        string Password,
        int OldMajor,
        int NewMajor,
        string BundledTimescaleVersion,
        Action<string> AppendManagedConf,
        Func<string> SslServerOptions);

    /// <summary>
    /// A valid PostgreSQL GUC name, bare or extension-qualified like <c>timescaledb.max_background_workers</c>.
    /// <see cref="ParseAutoConf"/> skips any other line because <see cref="CarryAutoConfAsync"/> embeds the name in a
    /// double-quoted <c>-C "{name}"</c> argument, and a hand-edited file could put a splitting quote there.
    /// </summary>
    private static readonly Regex s_validGucName =
        new("^[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)*$", RegexOptions.Compiled);

    /// <summary>
    /// Carries the pre-upgrade postgresql.auto.conf into the new cluster (#4253): pg_upgrade does not copy it and initdb starts
    /// with none, so every ALTER SYSTEM setting would be lost.
    /// Call AFTER pg_upgrade and the directory swap commit and BEFORE any start of the new cluster, the quiesced TimescaleDB
    /// update (#3908) included.
    /// Each candidate is probed against the NEW binaries with <c>postgres -C &lt;name&gt; -D &lt;newDataDirectory&gt;</c>, which exits
    /// non-zero on an unrecognized name or out-of-range value. A failing setting is left out and logged by name.
    /// <c>-C</c> exits before the checks between settings, <c>shared_preload_libraries</c> and SSL setup (a carried
    /// <c>ssl = on</c> without certificates passes it and stops the next start, #4280). So after every probe passes, a real
    /// start and stop of the NEW cluster runs on loopback (<see cref="StartClusterAsync"/> with
    /// <see cref="QuiescedUpdateServerOptions"/>). If that fails every carried name is dropped and logged and the file is left
    /// header-only.
    /// The untouched original is kept at <see cref="PreUpgradeAutoConfFileName"/> in the new data directory's parent.
    /// A probe that THROWS (<c>TimeoutException</c> past <see cref="s_confProbeTimeout"/>, or a service-stop cancellation) can
    /// leave one unverified line, and the post-commit handler finishes the upgrade regardless, so the file is reset to the safe
    /// header before the rethrow.
    /// </summary>
    internal Task<AutoConfCarryResult> CarryAutoConfAsync(
        string oldDataDirectory,
        string newDataDirectory,
        string newBinDirectory,
        CancellationToken cancellationToken,
        Func<string>? sslServerOptions = null)
        => CarryAutoConfAsync(
            oldDataDirectory, newDataDirectory, newBinDirectory,
            (exePath, arguments, timeout, token) => DarlingManagedPostgres.RunToolAsync(exePath, arguments, timeout, token),
            cancellationToken,
            sslServerOptions);

    /// <summary>
    /// <see cref="CarryAutoConfAsync(string, string, string, CancellationToken, Func{string})"/> with the per-setting
    /// <c>postgres -C</c> probe substitutable, so a test can make one throw. The final real start uses a private loopback port
    /// from <see cref="FindFreeLoopbackPort"/> (#4280). <paramref name="sslServerOptions"/> rides the same trial start, null means none.
    /// </summary>
    internal async Task<AutoConfCarryResult> CarryAutoConfAsync(
        string oldDataDirectory,
        string newDataDirectory,
        string newBinDirectory,
        Func<string, string, TimeSpan, CancellationToken, Task<(int ExitCode, string Output)>> probe,
        CancellationToken cancellationToken,
        Func<string>? sslServerOptions = null)
    {
        var none = new AutoConfCarryResult(Array.Empty<string>(), Array.Empty<string>());

        var sourcePath = Path.Combine(oldDataDirectory, "postgresql.auto.conf");
        if (!File.Exists(sourcePath))
        {
            _logger.LogInformation(
                "No postgresql.auto.conf in the pre-upgrade data directory — nothing to carry into the upgraded store.");
            return none;
        }

        var content = await File.ReadAllTextAsync(sourcePath, cancellationToken);
        var settings = ParseAutoConf(content, out var skippedLines);

        var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(newDataDirectory)))!;
        var preUpgradeCopy = Path.Combine(parent, PreUpgradeAutoConfFileName);
        /* Created with the store's own ACL rather than copied and hardened after: a plain copy took the folder's
           inherited access for the moment before the harden, and the file holds whatever the operator put in
           postgresql.auto.conf. The previous major upgrade's copy is removed first, because the create refuses an
           existing file rather than write through it. A failure fails the carry the way a failed copy always did. */
        File.Delete(preUpgradeCopy);
        using (var source = File.OpenRead(sourcePath))
        using (var copy = DarlingFileSecurity.CreateHardenedFile(preUpgradeCopy, allowInteractiveRead: false))
        {
            await source.CopyToAsync(copy, cancellationToken);
        }

        _logger.LogInformation(
            "Pre-upgrade postgresql.auto.conf saved to {Path} — kept until the NEXT major upgrade replaces " +
            "it, not deleted with the rest of the pre-upgrade data directory.",
            preUpgradeCopy);

        if (skippedLines.Count > 0)
        {
            _logger.LogWarning(
                "NOT carried: {Count} line(s) of the pre-upgrade postgresql.auto.conf skipped (line(s) " +
                "{Lines}) — not a valid PostgreSQL setting name, so skipped rather than risk one splitting " +
                "the \"-C\" probe's argument or logging part of a value. The original file is kept at {Path}.",
                skippedLines.Count, string.Join(", ", skippedLines), preUpgradeCopy);
        }

        if (settings.Count == 0)
        {
            _logger.LogInformation(
                "The pre-upgrade postgresql.auto.conf has no ALTER SYSTEM settings to carry (kept at {Path} for reference).",
                preUpgradeCopy);
            return none;
        }

        var postgresExe = Path.Combine(newBinDirectory, "postgres.exe");
        var newAutoConfPath = Path.Combine(newDataDirectory, "postgresql.auto.conf");

        var carried = new List<string>();
        var rejected = new List<string>();
        var goodLines = new List<string>();

        try
        {
            /* "carrying" before the first candidate write (#4280 item 2/4): the ONLY names known at this
               point are every candidate about to be tried, so that is what a crash mid-loop reports as
               dropped — conservative, matching the combined-check failure path below, which also drops
               everything together rather than guess which ones would have passed. */
            WriteAutoConfCarryMarker(newDataDirectory, AutoConfCarryStateCarrying, settings.Select(s => s.Name));

            foreach (var setting in settings)
            {
                /* One setting at a time: postgres -C fails the WHOLE file on any one bad line (confirmed live —
                   it cannot tell the caller which line without being handed just that line), so isolating each
                   candidate is the only way to identify which ones are bad rather than losing all of them to one. */
                await File.WriteAllTextAsync(newAutoConfPath, AutoConfHeaderOnly + setting.RawLine + "\n", cancellationToken);

                var (exitCode, output) = await probe(
                    postgresExe,
                    $"-C \"{setting.Name}\" -D \"{newDataDirectory}\"",
                    s_confProbeTimeout,
                    cancellationToken);

                if (exitCode == 0)
                {
                    carried.Add(setting.Name);
                    goodLines.Add(setting.RawLine);
                    /* Name only — the value stays out of every log (round-1 security review, #4280 Medium 1).
                       A reader who needs the value has it at preUpgradeCopy, which only SYSTEM, Administrators
                       and the service account can read; this log can reach more accounts than that. */
                    _logger.LogInformation(
                        "Carried {Name} from the pre-upgrade postgresql.auto.conf. Value kept at {Path}.",
                        setting.Name, preUpgradeCopy);
                }
                else
                {
                    rejected.Add(setting.Name);
                    if (NameMayHoldASecret(setting.Name) || setting.Name.Contains('.'))
                    {
                        /* PostgreSQL's own reject reason often repeats the offending value verbatim, so a
                           setting name that looks like it carries a credential gets no reason logged at all —
                           and neither does any extension-qualified name (anything with a dot): we cannot
                           enumerate every extension's own reject-reason wording well enough to know none of
                           them ever echoes a value either (#4280 round-2 Q3 hardening). */
                        _logger.LogWarning(
                            "NOT carried: {Name} — the new PostgreSQL binaries reject it (reason withheld: " +
                            "the name suggests it may hold a credential, or names an extension setting whose " +
                            "reason could). The original setting is kept at {Path}.",
                            setting.Name, preUpgradeCopy);
                    }
                    else
                    {
                        _logger.LogWarning(
                            "NOT carried: {Name} — the new PostgreSQL binaries reject it: {Reason}. " +
                            "The original setting is kept at {Path}.",
                            setting.Name, output, preUpgradeCopy);
                    }
                }
            }

            var finalContent = AutoConfHeaderOnly + string.Join(string.Empty, goodLines.Select(l => l + "\n"));
            await File.WriteAllTextAsync(newAutoConfPath, finalContent, cancellationToken);

            if (goodLines.Count == 0)
            {
                /* Nothing passed its own probe, so there is nothing pending to protect — the "carrying"
                   marker above is now stale rather than in-progress. Clear it so a later crash-recovery read
                   (#4280 item 4) never reports these same rejected names a second time as though the carry
                   itself had been interrupted. */
                TryDeleteAutoConfCarryMarker(newDataDirectory);
            }

            if (goodLines.Count > 0)
            {
                /* Belt-and-braces over the per-setting probes above, but a REAL start and stop, not another
                   -C probe: -C exits right after it reads the config files, before the checks between
                   settings, shared_preload_libraries, and SSL/certificate setup a real start also runs
                   (round-1 security review, #4280 Medium 2 — ssl = on with no certificate files is the
                   concrete case: it passes -C ssl fine and then stops the very next start). A private port,
                   never the store's configured one (round-2 review, #4280 Medium 1): the configured port may
                   still be held by whatever this upgrade is replacing, and a trial proving only the SETTINGS
                   must not fail over a port collision that says nothing about them. */
                if (!await TryStartTrialAsync())
                {
                    /* Header-only FIRST (item 3, round-2 review Medium 2) — the same empty file every other
                       failure path here resets to — so the retry just below starts on nothing the carried
                       settings touched, and proves whether THEY were the cause or something else was.
                       CancellationToken.None: this write is what keeps the store bootable, and a cancellation
                       landing right here must not be able to skip it. Marker deleted here too (#4280 item 2):
                       from this point on nothing this call still holds is unverified. */
                    await File.WriteAllTextAsync(newAutoConfPath, AutoConfHeaderOnly, CancellationToken.None);
                    TryDeleteAutoConfCarryMarker(newDataDirectory);

                    var pgLogPath = Path.Combine(
                        Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(newDataDirectory)))!,
                        DarlingManagedPostgres.ServerLogFileName);

                    if (await TryStartTrialAsync())
                    {
                        /* The empty-file retry started: the settings really were the cause. Never either
                           attempt's own exception message: it can embed the server log tail, and PostgreSQL's
                           own startup error can echo a failing setting's value — logging it here would reopen
                           Medium 1 through this new path (TryStartTrialAsync already swallows it for exactly
                           this reason). Names, and pg.log for whoever wants the detail, only. */
                        _logger.LogWarning(
                            "The carried settings did not let the new cluster start, even though each passed " +
                            "alone — leaving postgresql.auto.conf EMPTY rather than risk the store not starting. " +
                            "Dropped: {Names}. See {Log} for the failing start. The originals are kept at {Path}.",
                            string.Join(", ", carried), pgLogPath, preUpgradeCopy);

                        return new AutoConfCarryResult(Array.Empty<string>(), settings.Select(s => s.Name).ToList());
                    }

                    /* The empty-file retry ALSO failed — nothing about the carried settings explains that, so
                       this is not a reason to drop or blame them; something else about this cluster will not
                       start (round-2 review, #4280 Medium 2, Q3). The file is already header-only. A NEW,
                       fixed message, never either attempt's own exception (same reasoning as above): thrown so
                       the post-commit handler around this call reports a warning on the upgrade's outcome
                       instead of a silent success. This throw passes through the catch below on its way out,
                       which re-runs the same (idempotent) header-only reset and logs its own line again —
                       accepted rather than special-cased around. */
                    throw new InvalidOperationException(
                        $"The new PostgreSQL cluster at {newDataDirectory} would not start even with an empty " +
                        $"postgresql.auto.conf, so this is unrelated to the carried settings — see {pgLogPath} " +
                        "for the failing start.");
                }

                /* Reached only when the FIRST trial (the one WITH the carried settings) started — #4280 item 2:
                   the real start further down this call chain may still fail for a reason the trial's own
                   scope did not cover, and its fallback needs to know these exact names survived an isolated
                   verification, not just that a carry was attempted. */
                WriteAutoConfCarryMarker(newDataDirectory, AutoConfCarryStateTrialPassed, carried);
            }

            /* One private-port start, confirmed-stopped, using the SAME marker/orphan lifecycle
               UpdateTimescaleQuiescedAsync uses (:1769, #3908) — so a trial this call cannot stop is picked up
               and stopped by the next start's StopQuiescedUpdateOrphanAsync call, the same as an interrupted
               TimescaleDB update, rather than left running under a data directory nothing else expects a live
               server on. The marker is written BEFORE the start, so a crash between them still leaves a
               record. A failed stop after a SUCCESSFUL start is never rethrown and never reaches the outer
               catch below: that catch drops the settings this trial just verified, and the leftover marker
               is what carries the failure instead (round-2 review, #4280 Medium 1). A local function, not a
               private method, so a caller that needs to try it more than once still gets one attempt's state
               (trialPort, marker) fully scoped to that attempt. */
            async Task<bool> TryStartTrialAsync()
            {
                var trialPort = FindFreeLoopbackPort();
                var marker = Path.Combine(newDataDirectory, QuiescedUpdateMarkerFileName);
                var started = false;
                try
                {
                    File.WriteAllText(marker, trialPort.ToString(CultureInfo.InvariantCulture));
                    if (BeforeTrialStartForTests is { } beforeTrialStart)
                    {
                        await beforeTrialStart(cancellationToken);
                    }

                    /* QuiescedStartWaitSeconds (900s), not the default 120s (item 3, round-2 review Medium 2):
                       this can be the retry below, on a cluster whose first start already used up part of any
                       generous wait, and a short timeout here would misreport an unrelated slow start as a
                       settings failure. */
                    /* sslServerOptions rides EVERY attempt this local function makes, the header-only retry
                       included (#4280 round-2 part 2, item 2) — the real start further down the call chain
                       always carries it too, so a trial that omitted it could pass on settings the real start
                       would not. Null (every caller before item 2) contributes nothing, same as before. */
                    await StartClusterAsync(
                        newBinDirectory, newDataDirectory, trialPort, cancellationToken,
                        QuiescedUpdateServerOptions + (sslServerOptions?.Invoke() ?? string.Empty), QuiescedStartWaitSeconds);
                    started = true;
                }
                catch (Exception) when (!cancellationToken.IsCancellationRequested)
                {
                    /* A cancellation (service stop mid-trial) is not a failed start — swallowing it here
                       would fall through to the header-only retry and then the fixed "would not start even
                       with an empty postgresql.auto.conf" message, both wrong for a stop that has nothing to
                       do with the carried settings (#4280 round-2 part 2, item 0b). Letting it propagate
                       still runs this finally, which stops the trial server the same as any other exit. */
                    started = false;
                }
                finally
                {
                    if (await StopClusterConfirmedAsync(newBinDirectory, newDataDirectory))
                    {
                        TryDeleteFile(marker);
                    }
                    else
                    {
                        _logger.LogCritical(
                            "The server started on private port {Port} to verify carried postgresql.auto.conf settings would not stop. {Marker} is kept, so the next start recognizes it and stops it rather than adopting it as the store.",
                            trialPort, marker);
                    }
                }

                return started;
            }
        }
        catch (Exception original)
        {
            /* A probe threw instead of returning a bad exit code — TimeoutException past s_confProbeTimeout, or
               OperationCanceledException on a service stop mid-loop — or one of the writes above faulted, or
               the verification start/stop above did. Whatever the cause, postgresql.auto.conf may hold one
               unverified candidate line right now, and the post-commit handler around this call finishes the
               upgrade regardless (see this method's own summary above), so whatever is on disk when this
               throws IS what the next start reads. Put it back to the same empty-but-safe header the
               combined-check failure path above uses. CancellationToken.None, not cancellationToken: the
               caller's own token may already be the reason this threw, and a cancelled token must not be able
               to block the one write that keeps the store bootable. */
            try
            {
                await File.WriteAllTextAsync(newAutoConfPath, AutoConfHeaderOnly, CancellationToken.None);
                _logger.LogWarning(
                    "postgresql.auto.conf carry did not finish — reset to empty rather than leave an unverified " +
                    "setting in place for the next start. The pre-upgrade original is kept at {Path}.",
                    preUpgradeCopy);
            }
            catch (Exception resetEx)
            {
                /* The reset write itself failed. PostgreSQL treats postgresql.auto.conf as an optional file,
                   so deleting it is just as safe as emptying it — try that before giving up. */
                try
                {
                    File.Delete(newAutoConfPath);
                    _logger.LogWarning(
                        "postgresql.auto.conf carry did not finish, and resetting {Path} to empty also failed " +
                        "({ResetReason}) — deleted it instead; PostgreSQL treats a missing postgresql.auto.conf " +
                        "as empty. The pre-upgrade original is kept at {OriginalPath}.",
                        newAutoConfPath, resetEx.Message, preUpgradeCopy);
                }
                catch (Exception deleteEx)
                {
                    /* original.Message joins the other two reasons (round-2 review, Low 1) so this exception's
                       own text is self-contained — an operator, or a log that only shows the top-level
                       message, still sees WHY the carry itself did not finish, not just why the two cleanup
                       attempts after it also failed. Safe here specifically: every exception that can reach
                       this catch (a probe timeout/cancellation, a file I/O fault, item 3's own fixed-message
                       throw — StopClusterConfirmedAsync never throws) is already one this class never lets
                       carry a setting's value or the server log tail, the same guarantee TryStartTrialAsync's
                       own swallow relies on above. */
                    throw new InvalidOperationException(
                        $"postgresql.auto.conf carry did not finish ({original.Message}), and neither resetting " +
                        $"{newAutoConfPath} to empty ({resetEx.Message}) nor deleting it ({deleteEx.Message}) " +
                        "succeeded. It may hold an unverified setting — delete or empty this file by hand before " +
                        "the next start.",
                        original);
                }
            }

            /* Unconditional (#4280 item 2): whichever of the two paths above ran, this call's own carry did
               not finish, so any marker it left behind — "carrying" from the loop above, or "trial-passed"
               from a trial that started before something else in this try block threw — is stale either way. */
            TryDeleteAutoConfCarryMarker(newDataDirectory);

            throw;
        }

        _logger.LogInformation(
            "postgresql.auto.conf carried: {Carried} of {Total} pre-upgrade setting(s) kept, {Rejected} rejected. Originals kept at {Path}.",
            carried.Count, settings.Count, rejected.Count, preUpgradeCopy);

        return new AutoConfCarryResult(carried, rejected);
    }

    private static readonly string[] s_secretNameFragments =
        { "conninfo", "command", "password", "passphrase", "secret", "key", "token", "credential", "auth" };

    /// <summary>The directive names <see cref="ManagedConfMigration.ExtractOperatorLinesBelowInclude"/> can return that are
    /// never probed with <c>postgres -C</c>: an include names a FILE, not a parameter. Carried unconditionally like a comment
    /// or blank line, since a bad include target fails a real start the same way a hand-edited <c>postgresql.conf</c> does
    /// today.</summary>
    private static readonly string[] s_confIncludeDirectiveNames = { "include", "include_if_exists", "include_dir" };

    /// <summary>
    /// The new cluster of a major upgrade: initdb into <paramref name="newDataDirectory"/> beside the data directory, then its
    /// restricted ACL before pg_upgrade copies the store in (#7363). The folder carries its parent's grants and the service
    /// never changes a drive root, so under <c>D:\pg</c> it would stay open to the drive's users. The ACL goes through a handle
    /// opened without following a link, anchored on the parent, as <c>RefuseUntrustedStoreContents</c> does. A refusal throws
    /// into <see cref="RecoverFromPreCommitFailureAsync"/> before anything is copied.
    /// </summary>
    /// <param name="runInitDb">Runs initdb: the real tool runner, or a test's stand-in that makes the folder.</param>
    /// <param name="tightenItem">Applies the ACL to the folder (path, is a directory, anchor): null for the service's own,
    /// or a test's stand-in that refuses.</param>
    internal async Task InitializeNewClusterAsync(
        UpgradeContext context,
        string newDataDirectory,
        string passwordFile,
        ClusterIdentity identity,
        Func<string, string, TimeSpan, CancellationToken, Task<(int ExitCode, string Output)>> runInitDb,
        Func<string, bool, string, string?>? tightenItem,
        CancellationToken cancellationToken)
    {
        TryDeleteDirectory(newDataDirectory);
        /* Created with the store's own ACL, so the superuser password is never in a file the folder's
           inherited access covers; a leftover from an earlier attempt is replaced. */
        DarlingManagedPostgres.WriteHardenedText(passwordFile, context.Password + "\n");

        var newInitDb = Path.Combine(context.NewBinDirectory, "initdb.exe");
        var (initExit, initOutput) = await runInitDb(
            newInitDb,
            BuildInitDbArguments(newDataDirectory, context.UserName, passwordFile, identity, context.NewMajor),
            s_initDbTimeout,
            cancellationToken);
        if (initExit != 0)
        {
            throw new InvalidOperationException(
                $"initdb of the new cluster failed (exit {DarlingToolExitCode.Describe(initExit)}):" +
                DarlingToolExitCode.Diagnose(initExit, newInitDb) +
                $"\n{DarlingToolExitCode.FormatOutput(initOutput, initExit)}");
        }

        var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(newDataDirectory)))!;
        var tighten = tightenItem ?? DarlingManagedPostgres.TightenStoreItem;
        if (tighten(newDataDirectory, true, parent) is { } why)
        {
            throw new InvalidOperationException(
                $"The new cluster folder {newDataDirectory} could not be given a restricted ACL ({why}), so the upgrade stops " +
                "before pg_upgrade copies the store into it: until it is restricted, it carries the access of the folder above it.");
        }

        if (DarlingManagedPostgres.StoreItemExposure(newDataDirectory, isDirectory: true) is { } still)
        {
            throw new InvalidOperationException(
                $"{still}, and still is after its permissions were restricted, so the upgrade stops before pg_upgrade copies the " +
                "store into it.");
        }
    }

    /// <summary>
    /// The in-place major upgrade. ANY failure before the commit point lands in
    /// <see cref="RecoverFromPreCommitFailureAsync"/>, which restores the old data directory and runtime and returns a Failed
    /// outcome so the store keeps its major. Where that cannot be done the outcome and log name the manual step (#3927).
    /// </summary>
    internal async Task<StoreUpgradeOutcome> UpgradeDataDirectoryAsync(UpgradeContext context, CancellationToken cancellationToken)
    {
        var newDataDirectory = Path.TrimEndingDirectorySeparator(Path.GetFullPath(context.DataDirectory))
            + UpgradeStagingDirectorySuffix + context.NewMajor.ToString(CultureInfo.InvariantCulture);
        var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(context.DataDirectory)))!;
        var passwordFile = Path.Combine(parent, "pg-upgrade-pwfile.tmp");

        var step = "preflight";
        var oldStarted = false;

        /* Whether the data directory swap has COMMITTED. Load-bearing: past that point the configured path
           holds the new major and no failure path may revert the runtime, because old binaries in front of a
           new data directory is an unbootable store. See the commit point below. */
        var swapped = false;

        /* Set when the upgrade SUCCEEDS but some post-commit bookkeeping did not. Carried out on the outcome
           so the operator's ALERT says so too — a log line that alarms while the alert reassures is worse
           than either alone, because the alert is the surface someone actually receives. */
        string? postCommitWarning = null;
        string? fromTimescale = null;
        string? restoredTimescale = null;
        var mode = FileTransferMode.Copy;

        _logger.LogWarning(
            "STORE UPGRADE STARTING: PostgreSQL {Old} -> {New} on {DataDirectory}. Collection is paused until this finishes; the store is offline for the duration.",
            context.OldMajor, context.NewMajor, context.DataDirectory);

        try
        {
            /* ---- 1. space + hard-link capability, measured before anything is touched ---- */
            step = "disk-headroom";
            /* The size walk says whether it finished: a walk an error cut short is a floor, and the decision
               treats a floor as unknown rather than as the size. The free space is read for the parent
               directory itself, not its drive letter: a data directory on a volume mounted at a folder is on
               a different volume from its drive root, whose free space says nothing about the room the copy
               will take. */
            var dataBytes = MeasureDirectoryBytes(context.DataDirectory, deadline: null, out var dataMeasured);
            var free = ReadAvailableFreeBytes(parent);
            var decision = DecideTransferMode(dataBytes, free, SupportsHardLinks(parent), dataMeasured);
            mode = decision.Mode;

            if (mode == FileTransferMode.Abort)
            {
                throw new InvalidOperationException(
                    $"not enough disk space to upgrade safely: {decision.Reason}. Free space on the store volume and restart the service.");
            }

            if (mode == FileTransferMode.Link)
            {
                _logger.LogCritical(
                    "STORE UPGRADE USING HARD-LINK MODE: {Reason}. Hard-link mode does NOT leave a usable rollback copy of the pre-upgrade store — once the upgraded server starts, the only way back is a restore from backup. Take one now if you do not have a recent one.",
                    decision.Reason);
            }
            else
            {
                _logger.LogInformation("Store upgrade file transfer: copy mode — {Reason}.", decision.Reason);
            }

            /* ---- 2. start the OLD cluster on its OLD binaries: crash recovery if needed, and the only
                    place the cluster's real locale/encoding/checksum identity and its TimescaleDB version
                    can be read rather than assumed ---- */
            step = "start-old-cluster";
            /* Quiesced, like the TimescaleDB update (#3908): nothing here needs the scheduler or autovacuum, and a
               bridge ALTER must not race a job that loaded the old library. */
            try
            {
                await StartClusterAsync(context.OldBinDirectory, context.DataDirectory, context.Port, cancellationToken, QuiescedUpdateServerOptions);
            }
            catch
            {
                /* #11691: a start that threw can leave its postmaster running (the wait for crash recovery ended by the
                   service stopping, or pg_ctl's own wait timing out). oldStarted stayed false there, so the stop below
                   skipped it and the postmaster ran on. A postmaster that is alive on the data directory is stopped. */
                oldStarted = FindLivePostmaster(context.DataDirectory) is not null;
                throw;
            }

            oldStarted = true;

            step = "read-cluster-identity";
            var ownerConnection = DarlingStoreConnection.WithApplicationName(
                DarlingManagedPostgres.BuildConnectionString(context.Port, context.Password), DarlingManagedPostgres.UpgradeApplicationName);
            var identity = await ReadClusterIdentityAsync(ownerConnection, cancellationToken);
            _logger.LogInformation(
                "Old cluster identity: encoding {Encoding}, collate {Collate}, ctype {Ctype}, locale provider {Provider}, data checksums {Checksums} — the new cluster is initialized to match.",
                identity.Encoding, identity.Collate, identity.Ctype, identity.LocaleProvider ?? "(none)", identity.DataChecksums ? "on" : "off");

            /* ---- 3. the TimescaleDB bridge: pg_upgrade recreates the extension pinned at the version the
                    OLD cluster has, so the NEW runtime must carry that version's libraries. Mismatch here is a
                    guaranteed upgrade failure later, so it is a hard gate, not best-effort. ---- */
            step = "timescaledb-bridge";
            (fromTimescale, restoredTimescale) = await BridgeTimescaleAsync(
                context.Port,
                context.Password,
                TryReadTimescaleLibraryVersions(Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(context.NewBinDirectory))!),
                TryReadInstalledTimescaleVersion(context.OldBinDirectory),
                cancellationToken);

            /* ---- 4. stop the old cluster cleanly — pg_upgrade refuses to run against a live or
                    unclean-shutdown cluster ---- */
            step = "stop-old-cluster";
            await StopClusterAsync(context.OldBinDirectory, context.DataDirectory, cancellationToken);
            oldStarted = false;

            /* ---- 5. initdb the new cluster to the OLD cluster's identity, then give it the managed conf
                    BEFORE pg_upgrade runs: shared_preload_libraries = 'timescaledb' must already be set or
                    pg_upgrade's internal restore cannot load the extension it is restoring ---- */
            step = "initdb-new-cluster";
            await InitializeNewClusterAsync(
                context, newDataDirectory, passwordFile, identity,
                (exePath, arguments, timeout, token) => DarlingManagedPostgres.RunToolAsync(exePath, arguments, timeout, token),
                tightenItem: null, cancellationToken);

            step = "conf-new-cluster";
            context.AppendManagedConf(newDataDirectory);

            /* ---- 6. pg_upgrade: --check first (it validates the locale/encoding/checksum match and the
                    loadable-library set without touching either cluster), then the real pass ---- */
            step = "upgrade-port-preflight";
            AssertUpgradePortsFree();

            step = "pg_upgrade-check";
            var environment = BuildLibpqCredentialEnvironment(context.Password);

            var pgUpgrade = Path.Combine(context.NewBinDirectory, "pg_upgrade.exe");
            var checkExit = await DarlingManagedPostgres.RunDetachingToolAsync(
                pgUpgrade,
                BuildPgUpgradeArguments(
                    context.OldBinDirectory, context.NewBinDirectory, context.DataDirectory, newDataDirectory,
                    context.UserName, mode, checkOnly: true, jobs: 1, QuiesceTimescaleServerOptions),
                s_pgUpgradeCheckTimeout,
                cancellationToken,
                environment,
                parent);
            if (checkExit != 0)
            {
                /* "The clusters are not compatible" is pg_upgrade's verdict, and only pg_upgrade can reach it.
                   A Windows status means pg_upgrade never ran, so the compatibility claim would be invented
                   (#2186) — the same wrong-blame the pg_ctl status message carried. */
                var checkDiagnosis = DarlingToolExitCode.Diagnose(checkExit, pgUpgrade);
                throw new InvalidOperationException(
                    $"pg_upgrade --check failed (exit {DarlingToolExitCode.Describe(checkExit)})" +
                    (checkDiagnosis.Length == 0
                        ? " — the clusters are not compatible and NOTHING has been changed."
                        : ". NOTHING has been changed." + checkDiagnosis) +
                    $"\n{ReadPgUpgradeLogTail(newDataDirectory)}");
            }

            step = "pg_upgrade";
            /* SERIAL, deliberately — but NOT because parallelism was proven harmful. It was suspected (the
               dry run, which never passes --jobs, completed while the real pass did not) and then tested:
               --jobs 1 fails identically, so the suspicion was wrong and is recorded here only so nobody
               re-derives it. Serial stays because a store upgrade is a once-per-major event that already
               has the server offline, and one fewer concurrency mode is one fewer thing that can differ
               between a developer's box and a field install. Revisit if a large store's copy time ever
               becomes the complaint. */
            const int jobs = 1;
            var upgradeExit = await DarlingManagedPostgres.RunDetachingToolAsync(
                pgUpgrade,
                BuildPgUpgradeArguments(
                    context.OldBinDirectory, context.NewBinDirectory, context.DataDirectory, newDataDirectory,
                    context.UserName, mode, checkOnly: false, jobs, QuiesceTimescaleServerOptions),
                s_pgUpgradeTimeout,
                cancellationToken,
                environment,
                parent);
            if (upgradeExit != 0)
            {
                throw new InvalidOperationException(
                    $"pg_upgrade failed (exit {DarlingToolExitCode.Describe(upgradeExit)})." +
                    DarlingToolExitCode.Diagnose(upgradeExit, pgUpgrade) +
                    $"\n{ReadPgUpgradeLogTail(newDataDirectory)}");
            }

            /* ---- 7. swap the directories so the configured path holds the upgraded cluster. The
                    credential/cert/log files live BESIDE the data directory, so they are untouched. ---- */
            step = "swap-data-directories";
            var retained = RetainedDataDirectoryFor(context.DataDirectory, context.OldMajor);
            TryDeleteDirectory(retained);
            Directory.Move(context.DataDirectory, retained);
            try
            {
                Directory.Move(newDataDirectory, context.DataDirectory);
            }
            catch (Exception)
            {
                /* Put the original back rather than leave the configured path empty. */
                Directory.Move(retained, context.DataDirectory);
                throw;
            }

            /* THE COMMIT POINT. The configured path now holds the NEW major's cluster, and from here the
               upgrade is irreversible by any means this method has: PostgreSQL 17 binaries cannot open a
               PostgreSQL 18 data directory, so reverting the runtime past this line would leave the store
               UNBOOTABLE. Everything after this is bookkeeping, and bookkeeping must never be able to undo
               a completed upgrade. */
            swapped = true;

            /* The configured path now holds the new major's cluster, which the rescued runtime cannot open;
               the new runtime at pgsql is the one that does. */
            TryDeleteFile(RescueMarkerPath(context.RuntimeRoot));

            /* ---- 8. carry the pre-upgrade postgresql.auto.conf (#4253) and, alongside it with the same
                    post-swap timing (#4358), the operator lines below the darling-managed.conf include in
                    the OLD cluster's postgresql.conf — BEFORE anything gives the new cluster its first real
                    start, the quiesced TimescaleDB update just below included. Both read from `retained`:
                    the old data directory's content now lives there, since the swap above already moved it.
                    The operator lines are appended to the NEW cluster's postgresql.conf AFTER the legacy
                    blocks context.AppendManagedConf already wrote there (step "conf-new-cluster", above), so
                    an operator's override still wins over the legacy block's own copy of the same key. Any
                    failure here is caught by the post-commit handler below, which keeps the store running on
                    the new major regardless — never a reason to brick it. The old postgresql.conf is saved
                    beside the new data directory first, and in hard-link mode `retained` goes the moment the
                    carries are done with it, whether they returned or threw, once that copy exists
                    (CarryConfAfterSwapAsync says why). ---- */
            await CarryConfAfterSwapAsync(
                mode,
                retained,
                context.DataDirectory,
                name => step = name,
                () => CarryAutoConfAsync(retained, context.DataDirectory, context.NewBinDirectory, cancellationToken, context.SslServerOptions),
                linesPath => CarryOperatorConfLinesAsync(retained, context.DataDirectory, context.NewBinDirectory, linesPath, cancellationToken),
                _logger);

            if (mode != FileTransferMode.Link)
            {
                /* Non-fatal on purpose, and belt-and-braces with the post-commit catch below. The upgrade is
                   already COMMITTED by the time this runs, so a marker file that will not write must not
                   divert out of the happy path — doing so would skip the STORE UPGRADE COMPLETE line the
                   operator looks for, over a countdown file. A missing marker is safe:
                   SweepRetainedDataDirectories parses an absent counter as 1, so the copy is simply kept one
                   start longer and is never deleted early. This is also the likeliest throw site in the whole
                   post-swap window — copy mode just doubled the store's footprint, so free space is at its
                   lowest right here. */
                try
                {
                    File.WriteAllText(retained + ".starts", "0");
                    _logger.LogInformation(
                        "Pre-upgrade data directory kept at {Path} as a rollback copy for {Starts} service starts.",
                        retained, RollbackRetentionStarts);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    postCommitWarning =
                        $"the rollback copy's retention marker could not be written ({ex.Message}), so the pre-upgrade data directory at {retained} will not age out on its own";
                    _logger.LogWarning(
                        "The upgrade is complete, but the rollback copy's retention marker could not be written at {Path} ({Message}). The pre-upgrade data directory is KEPT and will not be deleted automatically — check free disk space and remove it by hand when you are satisfied with the upgraded store.",
                        retained + ".starts", ex.Message);
                }
            }

            _logger.LogWarning(
                "STORE UPGRADE COMPLETE: PostgreSQL {Old} -> {New}, TimescaleDB {FromTs} -> {ToTs}. Verifying the upgraded store now.",
                context.OldMajor, context.NewMajor, fromTimescale ?? "(none)", restoredTimescale ?? "(none)");

            /* ToTimescale is the version pg_upgrade restored. The quiesced update moves it to the runtime's own
               version next, and the bootstrap reports where it ended up (#3908). */
            return new StoreUpgradeOutcome(
                StoreUpgradeStatus.Succeeded, context.OldMajor, context.NewMajor,
                fromTimescale, restoredTimescale, null, postCommitWarning, mode == FileTransferMode.Link);
        }
        catch (OperationCanceledException)
        {
            /* Service shutdown mid-upgrade. Before the commit point the old data directory is put back as it
               was and the revert restores the previous runtime, so the next start tries again. "Put back"
               used to be "untouched", which hard-link mode makes false once pg_upgrade begins linking and
               renames global\pg_control (#3927); the same put-back runs here as on a failure, and before the
               revert. AFTER the commit point the same revert would brick the store, so shutdown must leave the
               new runtime in place and let the next start pick up an already-upgraded cluster — cancellation
               is not a licence to undo a completed upgrade any more than an exception is. */
            await TryStopAsync(context, oldStarted);

            if (!swapped)
            {
                TryDeleteDirectory(newDataDirectory);
                var preUpgradeData = PutBackPreUpgradeDataDirectory(context, mode);
                var reverted = RevertRuntimeForCancel(context);
                ReportRecoveryBeforeCommit(context, preUpgradeData, reverted);
            }
            else
            {
                _logger.LogWarning(
                    "Shutdown interrupted the store upgrade AFTER the data directory swap committed. The store is PostgreSQL {New} and the runtime is NOT being reverted; the next start continues on the upgraded cluster.",
                    context.NewMajor);
            }

            throw;
        }
        catch (Exception ex) when (swapped)
        {
            /* POST-COMMIT failure. The data directory swap succeeded, so the store IS the new major and the
               only honest outcome is Succeeded — with the bookkeeping failure said out loud. Reverting the
               runtime here would put the OLD binaries in front of a NEW data directory and brick the store,
               which is precisely the class of self-inflicted damage the move-aside discipline exists to
               prevent; this is that same lesson applied past the swap. So: no revert, no deletion of the new
               data directory (it is the live store now), and no "nothing was modified" claim. */
            /* Safe here despite pointing at the OLD binaries: oldStarted was set false when the old cluster
               was stopped before initdb, well before the swap, so this is a no-op on every post-commit path.
               Spelled out so a future reader does not have to re-derive it and conclude it is a bug. */
            await TryStopAsync(context, oldStarted);

            var warning =
                $"the upgrade to PostgreSQL {context.NewMajor} COMPLETED, but post-upgrade bookkeeping failed at step '{step}': {ex.Message}";
            _logger.LogCritical(ex, 
                "STORE UPGRADE COMPLETED WITH A WARNING: the data directory swap succeeded, so the store is now PostgreSQL {New} and is NOT being reverted — reverting past this point would leave the old binaries in front of a new data directory and the store would not boot. But post-upgrade bookkeeping failed at step '{Step}': {Message}. Check free disk space on the store volume and the pre-upgrade rollback copy's retention counter by hand.",
                context.NewMajor, step, ex.Message);

            return new StoreUpgradeOutcome(
                StoreUpgradeStatus.Succeeded, context.OldMajor, context.NewMajor,
                fromTimescale, context.BundledTimescaleVersion, null, warning, mode == FileTransferMode.Link);
        }
        catch (Exception ex)
        {
            /* PRE-COMMIT failure: the swap has not committed, so the store goes back to its old cluster on its
               old runtime. What that takes, and what may honestly be claimed once it is done, depends on how
               far the upgrade got. "The pre-upgrade data directory was never modified" used to be logged here
               before anything was put back; it is true in copy mode, and in hard-link mode only until
               pg_upgrade begins linking (#3927). The recovery is its own method so a test can inject exactly
               this failure. */
            return await RecoverFromPreCommitFailureAsync(
                context, mode, oldStarted, newDataDirectory, step, ex.Message, fromTimescale);
        }
        finally
        {
            TryDeleteFile(passwordFile);
        }
    }

    /// <summary>
    /// The two post-swap conf carries, with hard-link mode's removal of the retained pre-upgrade directory bound to them in a
    /// <c>finally</c>. In hard-link mode that directory SHARES files with the upgraded cluster, so it is not a rollback copy and
    /// must go even when a carry throws. Only these two steps are wrapped, never the outer try, since before the swap commits
    /// the directory can be the only copy. <paramref name="setStep"/> names the step in flight for the post-commit handler.
    /// The old postgresql.conf is the only place the operator's lines below the include still exist, and the auto.conf carry
    /// can throw before the operator-lines carry reads it. So in every mode it is first copied beside
    /// <paramref name="newDataDirectory"/> as <see cref="PreUpgradeConfFileName"/>. Hard-link mode removes the retained
    /// directory only once that copy exists. A failed copy keeps the directory with a warning and the retention sweep ages it out.
    /// <paramref name="carryOperatorConfLines"/> gets the path <see cref="TrySavePreUpgradeConf"/> reports as holding the old lines.
    /// </summary>
    internal static async Task CarryConfAfterSwapAsync(
        FileTransferMode mode,
        string retained,
        string newDataDirectory,
        Action<string> setStep,
        Func<Task> carryAutoConf,
        Func<string?, Task> carryOperatorConfLines,
        ILogger logger)
    {
        /* False until the save step has answered, so anything unexpected before that leaves the retained
           directory in place. */
        var saveAnswered = false;
        string? oldConfPath = null;
        try
        {
            oldConfPath = TrySavePreUpgradeConf(retained, newDataDirectory, logger);
            saveAnswered = true;

            setStep("carry-auto-conf");
            await carryAutoConf();

            setStep("carry-operator-conf-lines");
            await carryOperatorConfLines(oldConfPath);
        }
        finally
        {
            if (mode == FileTransferMode.Link)
            {
                /* The retained directory goes once it no longer holds the only copy of the file: the save step
                   reported the saved copy (the file named PreUpgradeConfFileName), or there was none to save
                   (null). Its other answer, the retained directory's own postgresql.conf, keeps it. Read off
                   the file name so the finally has nothing left to compute that could throw. */
                if (saveAnswered
                    && (oldConfPath is null
                        || string.Equals(Path.GetFileName(oldConfPath), PreUpgradeConfFileName, StringComparison.Ordinal)))
                {
                    TryDeleteDirectory(retained);
                    logger.LogWarning(
                        "Removed the pre-upgrade data directory immediately: hard-link mode shares its files with the upgraded cluster, so it was never a usable rollback copy.");
                }
                else
                {
                    logger.LogWarning(
                        "Kept the pre-upgrade data directory at {Path} because the pre-upgrade postgresql.conf could not be " +
                        "saved beside the new data directory, so its operator lines exist only there. Hard-link mode shares " +
                        "its files with the upgraded cluster, so it is not a usable rollback copy: it is kept only for those " +
                        "lines, and the retention sweep removes it after {Starts} service starts.",
                        retained, RollbackRetentionStarts);
                }
            }
        }
    }

    /// <summary>
    /// Where <see cref="PreUpgradeConfFileName"/> lives: the new data directory's parent, beside
    /// <see cref="PreUpgradeAutoConfFileName"/>, the pg-upgrade password file and the retained pre-upgrade directory.
    /// </summary>
    private static string SavedConfPath(string newDataDirectory)
        => Path.Combine(
            Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(newDataDirectory)))!,
            PreUpgradeConfFileName);

    /// <summary>
    /// Copies the old data directory's postgresql.conf to <see cref="SavedConfPath"/> with the store's own ACL, as
    /// <see cref="CarryAutoConfAsync"/> does for auto.conf. Returns the path that holds the old lines: the saved copy, or the
    /// retained directory's own file (after a warning) when the copy failed, or null when there was no postgresql.conf. Never
    /// throws: a failed copy must not stop the upgrade.
    /// </summary>
    private static string? TrySavePreUpgradeConf(string retained, string newDataDirectory, ILogger logger)
    {
        string preUpgradeCopy;
        try
        {
            var sourcePath = Path.Combine(retained, "postgresql.conf");
            if (!File.Exists(sourcePath))
            {
                return null;
            }

            preUpgradeCopy = SavedConfPath(newDataDirectory);

            /* Created with the store's own ACL rather than copied and restricted after. The previous major
               upgrade's copy is removed first, because the create refuses an existing file. */
            File.Delete(preUpgradeCopy);
            using var source = File.OpenRead(sourcePath);
            using var copy = DarlingFileSecurity.CreateHardenedFile(preUpgradeCopy, allowInteractiveRead: false);
            source.CopyTo(copy);
        }
        catch (Exception ex)
        {
            var retainedConf = Path.Combine(retained, "postgresql.conf");
            logger.LogWarning(
                "Could not save the pre-upgrade postgresql.conf beside the new data directory ({Message}). Its " +
                "operator lines below the darling-managed.conf include still exist in {Path}.",
                ex.Message, retainedConf);
            return retainedConf;
        }

        logger.LogInformation(
            "Pre-upgrade postgresql.conf saved to {Path} — kept until the NEXT major upgrade replaces it, not " +
            "deleted with the rest of the pre-upgrade data directory.",
            preUpgradeCopy);
        return preUpgradeCopy;
    }

    private async Task TryStopAsync(UpgradeContext context, bool oldStarted)
    {
        if (!oldStarted)
        {
            return;
        }

        try
        {
            await StopClusterAsync(context.OldBinDirectory, context.DataDirectory, CancellationToken.None);
        }
        catch (Exception ex)
        {
            /* #3927: this used to end "the next start adopts it", as though that were the plan. It is the
               problem: a start that adopts this server is running the old cluster on binaries the revert is
               about to move, so RevertRuntime refuses while it is up and says what to stop. */
            _logger.LogWarning(
                "Could not stop the old cluster after a failed upgrade ({Message}). If it is still running on {DataDirectory} when the runtime is reverted, the revert is refused rather than moving binaries out from under it.",
                ex.Message, context.DataDirectory);
        }
    }

    private bool RevertRuntimeForCancel(UpgradeContext context)
    {
        /* A cancelled upgrade is not a BAD package, so revert the binaries without recording the block —
           the next start should try again. */
        var blockedPath = Path.Combine(context.RuntimeRoot, RuntimeBlockedFileName);
        var reverted = RevertRuntime(context.RuntimeRoot, context.ZipHash, context.DataDirectory, context.OldMajor);
        TryDeleteFile(blockedPath);
        return reverted;
    }

    /// <summary>What a failure before the commit point left of the pre-upgrade data directory (#3927).</summary>
    internal enum PreUpgradeDataDirectory
    {
        /// <summary>Its contents needed nothing undone: copy mode never writes into it, or hard-link mode had not
        /// yet begun linking. The store starts from it exactly as it did before the upgrade.</summary>
        Untouched,

        /// <summary>Hard-link mode had begun linking, and pg_upgrade's rename of <c>global\pg_control</c> was
        /// undone. The new cluster that shared its files was never started outside pg_upgrade, so the old
        /// cluster is intact.</summary>
        ControlFileRestored,

        /// <summary>It could not be put back. The store cannot start on either runtime until someone does it
        /// by hand, and the log has named exactly what to move.</summary>
        NotRestored,
    }

    /// <summary>
    /// Everything a failure BEFORE the commit point does (#3927): stop the old cluster if this upgrade started it, drop the
    /// half-built new cluster, put the data directory back, revert the runtime, and return a Failed outcome saying how much
    /// of that worked. The data directory goes back BEFORE the runtime revert so the revert's guards read the directory the
    /// store will start from. The claims come last, from what happened, since hard-link mode can have modified the directory.
    /// </summary>
    internal async Task<StoreUpgradeOutcome> RecoverFromPreCommitFailureAsync(
        UpgradeContext context,
        FileTransferMode mode,
        bool oldStarted,
        string newDataDirectory,
        string step,
        string failure,
        string? fromTimescale)
    {
        _logger.LogCritical(
            "STORE UPGRADE FAILED at step '{Step}': {Message}. Putting the store back on PostgreSQL {Old}.",
            step, failure, context.OldMajor);

        await TryStopAsync(context, oldStarted);
        TryDeleteDirectory(newDataDirectory);
        var preUpgradeData = PutBackPreUpgradeDataDirectory(context, mode);
        var reverted = RevertRuntime(context.RuntimeRoot, context.ZipHash, context.DataDirectory, context.OldMajor);
        ReportRecoveryBeforeCommit(context, preUpgradeData, reverted);

        return new StoreUpgradeOutcome(
            StoreUpgradeStatus.Failed, context.OldMajor, context.NewMajor,
            fromTimescale, context.BundledTimescaleVersion, step, failure, mode == FileTransferMode.Link,
            preUpgradeData, reverted);
    }

    /// <summary>
    /// Why a start must stop after a failed upgrade, or null when the failure was put back cleanly. A data directory that could
    /// not be put back dies later at the first-run initdb, and a runtime that could not be reverted starts the new major's
    /// binaries on the old cluster. The caller raises it as a failure the worker does not retry.
    /// </summary>
    internal static string? DescribeUnrecoveredUpgrade(StoreUpgradeOutcome outcome, string dataDirectory, string runtimeRoot)
    {
        if (outcome.Status != StoreUpgradeStatus.Failed)
        {
            return null;
        }

        var retained = RetainedDataDirectoryFor(dataDirectory, outcome.FromMajor);
        var pgsqlDirectory = Path.Combine(runtimeRoot, "pgsql");
        var previousPgsql = Path.Combine(PreviousRuntimeRootFor(runtimeRoot), "pgsql");
        var failed = $"The in-place upgrade of the store at {dataDirectory} from PostgreSQL {outcome.FromMajor} to {outcome.ToMajor} failed at step '{outcome.FailedStep}' ({outcome.Message}), and ";

        if (outcome.PreUpgradeData == PreUpgradeDataDirectory.NotRestored)
        {
            var linkedControlFile = File.Exists(Path.Combine(retained, "global", "pg_control.old"))
                && !File.Exists(Path.Combine(retained, "global", "pg_control"));
            return failed +
                   $"the pre-upgrade data directory could not be put back: the store's data is at {retained} and nothing is at {dataDirectory}. " +
                   "The service is stopping here so that no start initializes an empty store at the data directory. " +
                   $"With the service stopped, rename {retained} to {dataDirectory}" +
                   (linkedControlFile
                       ? ", then rename global\\pg_control.old inside it back to global\\pg_control (pg_upgrade renamed it when hard-link mode began linking)"
                       : string.Empty) +
                   (outcome.RuntimeReverted
                       ? string.Empty
                       : $", and put the PostgreSQL {outcome.FromMajor} runtime back (move {pgsqlDirectory} aside and move {previousPgsql} into its place)") +
                   ", then start the service.";
        }

        if (!outcome.RuntimeReverted)
        {
            return failed +
                   $"the runtime could not be reverted: the PostgreSQL {outcome.ToMajor} binaries at {pgsqlDirectory} are in front of the PostgreSQL {outcome.FromMajor} store, which they cannot open. " +
                   "The service is stopping here rather than starting the store on them. The log lines before this one say why the revert was refused and what to do by hand. " +
                   $"Once no server is running on the data directory and the PostgreSQL {outcome.FromMajor} runtime is at {previousPgsql}, starting the service resumes the upgrade from that runtime.";
        }

        return null;
    }

    /// <summary>
    /// Puts the pre-upgrade data directory back where, and as, the old runtime needs it (#3927). Each undo runs only when the
    /// evidence says this upgrade did it:
    /// <list type="bullet">
    /// <item>The directory swap moves it to its retained name and back if the second move fails. Nothing at the configured
    /// path and a cluster under the retained name is that case, and the swap's undo is tried once more. If that fails the
    /// start stops (<see cref="DescribeUnrecoveredUpgrade"/>) and later starts refuse the first-run initdb
    /// (<see cref="FindDisplacedStoreCopies"/>).</item>
    /// <item>In hard-link mode only, <c>global\pg_control</c> is renamed once linking starts (see
    /// <see cref="RestoreLinkedControlFile"/>). A rename this upgrade did not produce is not this service's to undo.</item>
    /// </list>
    /// </summary>
    private PreUpgradeDataDirectory PutBackPreUpgradeDataDirectory(UpgradeContext context, FileTransferMode mode)
    {
        var retained = RetainedDataDirectoryFor(context.DataDirectory, context.OldMajor);
        if (!File.Exists(Path.Combine(context.DataDirectory, "PG_VERSION"))
            && File.Exists(Path.Combine(retained, "PG_VERSION")))
        {
            try
            {
                Directory.Move(retained, context.DataDirectory);
                _logger.LogWarning(
                    "Moved the pre-upgrade data directory back from {Retained} to {DataDirectory}: the directory swap had moved it aside and could not move it back itself.",
                    retained, context.DataDirectory);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                var linkedControlFile = File.Exists(Path.Combine(retained, "global", "pg_control.old"))
                    && !File.Exists(Path.Combine(retained, "global", "pg_control"));
                _logger.LogCritical(
                    "The store's data is at {Retained} and nothing is at {DataDirectory}: the directory swap moved it aside, and neither the swap nor this recovery could move it back ({Message}). Move it back by hand{ControlFileStep}, then restart the service. Until then every start refuses to initialize an empty store at the configured path, and the retention sweep does not count starts against the moved-aside copy.",
                    retained, context.DataDirectory, ex.Message,
                    linkedControlFile
                        ? ", then rename global\\pg_control.old inside it back to global\\pg_control (pg_upgrade renamed it when hard-link mode began linking)"
                        : string.Empty);
                return PreUpgradeDataDirectory.NotRestored;
            }
        }

        return mode == FileTransferMode.Link
            ? RestoreLinkedControlFile(context.DataDirectory, _logger)
            : PreUpgradeDataDirectory.Untouched;
    }

    /// <summary>
    /// Undoes the one change pg_upgrade makes to the OLD cluster in hard-link mode (#3927): once linking starts it renames
    /// <c>global\pg_control</c> to <c>pg_control.old</c>. pg_upgrade's documentation gives the way back (remove the suffix if
    /// the new cluster never started), and this service never starts the new cluster before the commit point.
    /// Acts only on exactly that rename (<c>pg_control.old</c> present, <c>pg_control</c> absent) so it never overwrites a
    /// control file. Static with the logger passed in so tests pin it on a planted directory.
    /// </summary>
    internal static PreUpgradeDataDirectory RestoreLinkedControlFile(string dataDirectory, ILogger logger)
    {
        var controlFile = Path.Combine(dataDirectory, "global", "pg_control");
        var renamed = controlFile + ".old";

        if (File.Exists(controlFile) || !File.Exists(renamed))
        {
            logger.LogInformation(
                "Nothing to restore in {Global}: pg_upgrade had not renamed the control file, so hard-link mode had not begun linking.",
                Path.GetDirectoryName(controlFile));
            return PreUpgradeDataDirectory.Untouched;
        }

        try
        {
            File.Move(renamed, controlFile);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogCritical(
                "Could not rename {Renamed} back to {ControlFile} ({Message}). pg_upgrade renamed it when hard-link mode began linking, and until it is renamed back the store CANNOT start on either runtime. Rename it by hand before restarting the service. The new cluster that shared its files was never started outside pg_upgrade, so the old cluster is intact once the file is back.",
                renamed, controlFile, ex.Message);
            return PreUpgradeDataDirectory.NotRestored;
        }

        logger.LogWarning(
            "Renamed {Renamed} back to {ControlFile}. pg_upgrade renames it when hard-link mode begins linking, so the old cluster cannot be started while it shares files with the new one. The new cluster was never started outside pg_upgrade, so the old cluster is intact and starts again.",
            renamed, controlFile);
        return PreUpgradeDataDirectory.ControlFileRestored;
    }

    /// <summary>
    /// The last word on a failure before the commit point (#3927), said only from what happened. Only a store with its data
    /// directory back and runtime reverted is described as back. Every other shape is CRITICAL because it needs a person.
    /// </summary>
    private void ReportRecoveryBeforeCommit(UpgradeContext context, PreUpgradeDataDirectory preUpgradeData, bool runtimeReverted)
    {
        if (preUpgradeData == PreUpgradeDataDirectory.NotRestored)
        {
            _logger.LogCritical(
                "The store CANNOT start on either runtime until its pre-upgrade data directory is put back by hand, as the CRITICAL entry above describes{RuntimeStep}. The data itself is intact on disk; nothing needs restoring from a backup.",
                runtimeReverted ? string.Empty : ", and the previous runtime has to be put back by hand as well");
            return;
        }

        if (!runtimeReverted)
        {
            _logger.LogCritical(
                "The store was NOT put back on PostgreSQL {Old}: the previous runtime could not be restored, and the CRITICAL entry above says why and what to do. {Current} still holds the PostgreSQL {New} binaries, which cannot open this data directory, so the next service start fails until the runtime is put back by hand. The data directory itself is intact.",
                context.OldMajor, Path.Combine(context.RuntimeRoot, "pgsql"), context.NewMajor);
            return;
        }

        _logger.LogWarning(
            "The store is back on PostgreSQL {Old}, and NO data has been lost: {Reason}.",
            context.OldMajor,
            preUpgradeData == PreUpgradeDataDirectory.ControlFileRestored
                ? "hard-link mode had begun linking, and pg_upgrade's rename of global\\pg_control has been undone; the new cluster that shared the old cluster's files was never started outside pg_upgrade"
                : "the pre-upgrade data directory was never modified");
    }

    /// <summary>
    /// The PID of a PostgreSQL server still running on <paramref name="dataDirectory"/>, or null (#3927): the first line of
    /// <c>postmaster.pid</c> when that process is alive AND named <c>postgres</c>. Windows reuses PIDs, so a crashed
    /// postmaster's pid file can name an unrelated process and refuse a revert nothing blocks.
    /// </summary>
    internal static int? FindLivePostmaster(string dataDirectory)
    {
        string? firstLine;
        try
        {
            var pidFile = Path.Combine(dataDirectory, "postmaster.pid");
            if (!File.Exists(pidFile))
            {
                return null;
            }

            /* Shared for writing and deletion too, so a postmaster updating the file never blocks the read. */
            using var stream = new FileStream(pidFile, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var reader = new StreamReader(stream);
            firstLine = reader.ReadLine();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return null;
        }

        /* A standalone (single-user) backend records its PID negated, and holds the directory just the same. */
        if (!long.TryParse(firstLine?.Trim(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var recorded)
            || recorded == 0
            || recorded > int.MaxValue
            || recorded < -int.MaxValue)
        {
            return null;
        }

        var pid = (int)Math.Abs(recorded);
        try
        {
            using var process = System.Diagnostics.Process.GetProcessById(pid);
            return string.Equals(process.ProcessName, "postgres", StringComparison.OrdinalIgnoreCase) ? pid : null;
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
        {
            /* Not running (ArgumentException), or it exited between the lookup and the name. */
            return null;
        }
    }

    /// <summary>
    /// Starts a cluster with a specific runtime, loopback-only with no network or TLS overrides. Uses the detaching runner
    /// because pg_ctl's postmaster outlives it and inherits redirected handles (the redirect-on-start hang).
    /// </summary>
    internal async Task StartClusterAsync(
        string binDirectory,
        string dataDirectory,
        int port,
        CancellationToken cancellationToken,
        string extraServerOptions = "",
        int waitSeconds = 120)
    {
        var serverLog = Path.Combine(
            Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory)))!,
            DarlingManagedPostgres.ServerLogFileName);

        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
        var exitCode = await DarlingManagedPostgres.RunDetachingToolAsync(
            pgCtl,
            $"-D \"{dataDirectory}\" -o \"-p {port} -c listen_addresses=127.0.0.1{extraServerOptions}\" -l \"{serverLog}\" -w -t {waitSeconds} start",
            TimeSpan.FromSeconds(waitSeconds + 180),
            cancellationToken);

        if (exitCode != 0)
        {
            /* #11691: pg_ctl's -w wait ending is not the postmaster ending. Crash recovery after an unclean shutdown can
               outlast any fixed wait, and the postmaster pg_ctl left behind then ran on with nothing to stop it while the
               upgrade failed. Wait for it, the way the managed start does. The callers stop the cluster on every exit,
               a throw from this wait (the service stopping) included. */
            if (await DarlingManagedPostgres.WaitForRecoveringPostmasterAsync(
                    dataDirectory, serverLog, _logger, waitSeconds, TestOnlyRecoveryPollInterval, TestOnlyRecoveryLogInterval,
                    setOwned: null, cancellationToken))
            {
                return;
            }

            throw new InvalidOperationException(
                $"could not start the cluster in {dataDirectory} with the runtime at {binDirectory} (pg_ctl exit {DarlingToolExitCode.Describe(exitCode)})" +
                DarlingToolExitCode.Diagnose(exitCode, pgCtl) +
                $"\nServer log tail:\n{ReadLogTail(DarlingManagedPostgres.PickNewestServerLog(serverLog, dataDirectory) ?? serverLog)}");
        }
    }

    /// <summary>
    /// The last lines of a server log, where PostgreSQL explains a failed start. Reads only the file's end, since
    /// the store's log is long-lived, and shares the file with the server that may still be writing it.
    /// </summary>
    private static string ReadLogTail(string logPath)
    {
        try
        {
            using var stream = new FileStream(logPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            stream.Seek(Math.Max(0, stream.Length - 16384), SeekOrigin.Begin);
            using var reader = new StreamReader(stream);
            var lines = reader.ReadToEnd().Split('\n');
            return string.Join('\n', lines[Math.Max(0, lines.Length - 20)..]).TrimEnd();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return $"(could not read {logPath}: {ex.Message})";
        }
    }

    private async Task StopClusterAsync(string binDirectory, string dataDirectory, CancellationToken cancellationToken)
    {
        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
        var (exitCode, output) = await DarlingManagedPostgres.RunToolAsync(
            pgCtl,
            $"stop -D \"{dataDirectory}\" -m fast -w -t 120",
            s_toolTimeout,
            cancellationToken);

        if (exitCode != 0)
        {
            throw new InvalidOperationException(
                $"could not cleanly stop the cluster in {dataDirectory} (pg_ctl exit {DarlingToolExitCode.Describe(exitCode)}): {DarlingToolExitCode.FormatOutput(output, exitCode)}" +
                DarlingToolExitCode.Diagnose(exitCode, pgCtl));
        }
    }

    /// <summary>
    /// Reads the cluster's locale, encoding and checksum identity from the LIVE server's <c>template0</c>, the pristine record
    /// of what initdb was told. The <c>to_jsonb</c> lookups tolerate columns that exist in only some majors (<c>datlocale</c>
    /// in 17+, <c>daticulocale</c> in 15/16).
    /// </summary>
    internal static async Task<ClusterIdentity> ReadClusterIdentityAsync(string ownerConnectionString, CancellationToken cancellationToken)
    {
        var builder = new NpgsqlConnectionStringBuilder(ownerConnectionString) { Database = "postgres", Pooling = false };
        await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(builder.ConnectionString));
        await connection.OpenAsync(cancellationToken);

        await using var command = new NpgsqlCommand(
            """
            SELECT pg_encoding_to_char(d.encoding) AS encoding,
                   d.datcollate,
                   d.datctype,
                   to_jsonb(d) ->> 'datlocprovider' AS locprovider,
                   COALESCE(to_jsonb(d) ->> 'datlocale', to_jsonb(d) ->> 'daticulocale') AS locale,
                   current_setting('data_checksums') AS data_checksums
            FROM pg_database AS d
            WHERE d.datname = 'template0'
            """,
            connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("template0 is missing from pg_database — the cluster's locale identity cannot be read.");
        }

        return new ClusterIdentity(
            reader.GetString(0),
            reader.GetString(1),
            reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            !reader.IsDBNull(5) && string.Equals(reader.GetString(5), "on", StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// Makes every database's TimescaleDB extension one the NEW runtime can restore, before pg_upgrade runs (#1706, #3908):
    /// pg_upgrade recreates it at the OLD cluster's version in each database, template1 included. When the new runtime carries
    /// the installed version nothing moves here. Otherwise the database moves to <see cref="PlanTimescaleBridge"/>'s target
    /// with the ALTER first on a fresh session. Every probe uses <c>timescaledb.disable_load</c>, since probing and updating on
    /// one session loads the old library and TimescaleDB refuses the update (0A000). Returns the store database's version
    /// before and after (null without the extension). A hard gate: any failure throws, because pg_upgrade would only fail later.
    /// </summary>
    internal async Task<(string? Before, string? After)> BridgeTimescaleAsync(
        int port,
        string password,
        IReadOnlyCollection<string> newRuntimeLibraries,
        string? oldRuntimeDefaultVersion,
        CancellationToken cancellationToken)
    {
        var ownerConnection = DarlingStoreConnection.WithApplicationName(
            DarlingManagedPostgres.BuildConnectionString(port, password), DarlingManagedPostgres.UpgradeApplicationName);
        var databases = new List<string>();

        var listBuilder = new NpgsqlConnectionStringBuilder(ownerConnection) { Database = "postgres", Pooling = false };
        await using (var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(listBuilder.ConnectionString)))
        {
            await connection.OpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand(
                "SELECT datname FROM pg_database WHERE datallowconn ORDER BY datname", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                databases.Add(reader.GetString(0));
            }
        }

        string? before = null;
        string? after = null;

        foreach (var database in databases)
        {
            var isStore = string.Equals(database, DarlingManagedPostgres.DatabaseName, StringComparison.Ordinal);
            var installed = await ReadTimescaleVersionUnloadedAsync(ownerConnection, database, cancellationToken);
            if (isStore)
            {
                before = installed;
                after = installed;
            }

            if (installed is null)
            {
                continue;
            }

            var plan = PlanTimescaleBridge(installed, newRuntimeLibraries, oldRuntimeDefaultVersion);
            if (!plan.Needed)
            {
                _logger.LogInformation(
                    "TimescaleDB in database '{Database}' is {Version}, which the new runtime carries: pg_upgrade restores it as it is, and it moves to the runtime's own version after the upgrade commits.",
                    database, installed);
                continue;
            }

            if (plan.Target is null)
            {
                throw new InvalidOperationException(
                    $"TimescaleDB in database '{database}' is {installed}. The new runtime carries libraries for {Describe(newRuntimeLibraries)}, and this one can update to {oldRuntimeDefaultVersion ?? "nothing it can name"}, " +
                    $"and no version both carry is one {installed} can update to, so pg_upgrade could not restore the extension. The upgrade stops here.");
            }

            _logger.LogWarning(
                "Bridging TimescaleDB in database '{Database}': {From} -> {To}. This must happen on the OLD cluster: pg_upgrade recreates the extension at whatever version is installed, and the new runtime does not carry {From}.",
                database, installed, plan.Target, installed);

            await UpdateTimescaleAsFirstStatementAsync(ownerConnection, database, cancellationToken, plan.Target);
            var moved = await ReadTimescaleVersionLoadedAsync(ownerConnection, database, cancellationToken);
            if (!string.Equals(moved, plan.Target, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    $"TimescaleDB in database '{database}' is {moved ?? "(absent)"} after ALTER EXTENSION UPDATE TO '{plan.Target}'. " +
                    "pg_upgrade would fail on the version-suffixed library, so the upgrade stops here.");
            }

            if (isStore)
            {
                after = moved;
            }

            _logger.LogInformation("TimescaleDB in database '{Database}' is now {Version}.", database, moved);
        }

        return (before, after);

        static string Describe(IReadOnlyCollection<string> versions)
            => versions.Count == 0 ? "no TimescaleDB version" : string.Join(", ", versions);
    }

    /// <summary>
    /// The credential every libpq tool in the upgrade authenticates with, handed over as <c>PGPASSWORD</c> in the child's
    /// environment. Not <c>PGPASSFILE</c>: pg_upgrade re-execs under a RESTRICTED token on Windows, and a hardened file failed
    /// with "password authentication failed" on a CI runner. Reading another user's environment block needs SeDebugPrivilege,
    /// and the environment never touches disk. pg_dump, pg_restore and psql inherit it.
    /// Set on the CHILD's <c>ProcessStartInfo.Environment</c>, never via <c>Environment.SetEnvironmentVariable</c>, so the
    /// service's own environment never carries it.
    /// </summary>
    private static Dictionary<string, string> BuildLibpqCredentialEnvironment(string password)
        => new(StringComparer.OrdinalIgnoreCase) { ["PGPASSWORD"] = password };

    /// <summary>
    /// pg_upgrade's own logs, under the NEW data directory and removed on success. Console output is not captured because its
    /// child postmasters inherit redirected handles and never close them, so these files are the whole diagnostic.
    /// </summary>
    private static string ReadPgUpgradeLogTail(string newDataDirectory)
    {
        try
        {
            var outputRoot = Path.Combine(newDataDirectory, "pg_upgrade_output.d");
            if (!Directory.Exists(outputRoot))
            {
                return "(pg_upgrade left no output directory)";
            }

            var builder = new StringBuilder();
            foreach (var file in Directory.GetFiles(outputRoot, "*.txt", SearchOption.AllDirectories))
            {
                AppendTail(builder, file);
            }

            foreach (var file in Directory.GetFiles(outputRoot, "*.log", SearchOption.AllDirectories))
            {
                AppendTail(builder, file);
            }

            return builder.Length == 0 ? $"(no readable logs under {outputRoot})" : builder.ToString();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return $"(could not read the pg_upgrade logs: {ex.Message})";
        }

        static void AppendTail(StringBuilder builder, string file)
        {
            try
            {
                var lines = File.ReadAllLines(file);
                if (lines.Length == 0)
                {
                    return;
                }

                var take = Math.Min(30, lines.Length);
                builder.Append("--- ").Append(file).Append(" ---\n");
                builder.Append(string.Join('\n', lines[^take..])).Append('\n');
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* One unreadable log does not hide the others. */
            }
        }
    }

    /* ============================ post-start: verify, update, analyze ============================ */

    /// <summary>
    /// Everything a major upgrade needs from a LIVE server, run once the normal bootstrap has started it, so the server is
    /// owned by this process (starting it here would make it an "adopted" store this service refuses to stop).
    /// It VERIFIES the upgrade landed (server major and a real read of a collector table, since "pg_upgrade exited 0" does not
    /// mean the store works) and runs the post-upgrade analyze staging. The same-major TimescaleDB update (#1705, #3908) runs
    /// earlier, in <see cref="UpdateTimescaleQuiescedAsync"/>.
    /// </summary>
    internal async Task<StoreUpgradeOutcome> CompleteAfterStartAsync(
        StoreUpgradeOutcome outcome,
        string ownerConnectionString,
        string newBinDirectory,
        int port,
        string userName,
        string password,
        int bundledMajor,
        CancellationToken cancellationToken)
    {
        if (outcome.Status != StoreUpgradeStatus.Succeeded)
        {
            return outcome;
        }

        try
        {
            var builder = new NpgsqlConnectionStringBuilder(ownerConnectionString) { Pooling = false };
            await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(builder.ConnectionString));
            await connection.OpenAsync(cancellationToken);

            await using (var version = new NpgsqlCommand("SHOW server_version_num", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
            {
                var raw = await version.ExecuteScalarAsync(cancellationToken) as string;
                var liveMajor = int.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out var num) ? num / 10000 : 0;
                if (liveMajor != bundledMajor)
                {
                    _logger.LogCritical(
                        "Store upgrade verification: the running server reports major {Live}, not the expected {Expected}. The data directory swap may not have taken.",
                        liveMajor, bundledMajor);
                }
                else
                {
                    _logger.LogInformation("Store upgrade verified: the running server is PostgreSQL major {Major}.", liveMajor);
                }
            }

            /* Read for the line below only: the quiesced update already ran, and VerifyTimescaleAfterStartAsync
               records and reports the extension. */
            string? installed;
            await using (var probe = new NpgsqlCommand(
                "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
            {
                installed = await probe.ExecuteScalarAsync(cancellationToken) as string;
            }

            await VerifySentinelReadAsync(connection, cancellationToken);

            _logger.LogInformation(
                "Store runtime is current: PostgreSQL major {Major}, TimescaleDB {Timescale}.",
                bundledMajor, installed ?? "(not installed)");
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Verification is diagnosis, not a gate: the data is already migrated and the server is up, so
               a failed check must not take collection down — it must be LOUD. */
            _logger.LogCritical(ex, 
                "Post-upgrade store verification failed ({Message}). The store is running; confirm its version and TimescaleDB state by hand.",
                ex.Message);
        }

        await RunAnalyzeInStagesAsync(newBinDirectory, port, userName, password, bundledMajor, cancellationToken);
        return outcome;
    }

    /// <summary>
    /// Proves the upgraded store can be READ, not merely connected to: a collector table's row count exercises the restored
    /// catalog, the TimescaleDB chunk machinery and the search path in one query.
    /// </summary>
    private async Task VerifySentinelReadAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var exists = new NpgsqlCommand("SELECT to_regclass('collect.collection_log') IS NOT NULL", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
        {
            _logger.LogWarning(
                "Post-upgrade sentinel read skipped: collect.collection_log does not exist yet (a store upgraded before its first migration).");
            return;
        }

        await using var count = new NpgsqlCommand("SELECT count(*) FROM collect.collection_log", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        var rows = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken) ?? 0L, CultureInfo.InvariantCulture);
        _logger.LogInformation(
            "Post-upgrade sentinel read OK: collect.collection_log returned {Rows:N0} rows through the upgraded cluster.", rows);
    }

    /// <summary>
    /// The documented post-pg_upgrade statistics step. <c>--missing-stats-only</c> touches only relations that came across
    /// without statistics. Best-effort: a slow analyze must never look like a failed upgrade.
    /// </summary>
    private async Task RunAnalyzeInStagesAsync(
        string newBinDirectory, int port, string userName, string password, int bundledMajor, CancellationToken cancellationToken)
    {
        var vacuumdb = Path.Combine(newBinDirectory, "vacuumdb.exe");
        if (!File.Exists(vacuumdb))
        {
            _logger.LogWarning("vacuumdb.exe is not in the bundled runtime — skipping the post-upgrade analyze; the planner will catch up via autovacuum.");
            return;
        }

        try
        {

            var arguments = new StringBuilder();
            arguments.Append("--host 127.0.0.1 --port ").Append(port.ToString(CultureInfo.InvariantCulture));
            arguments.Append(" --username ").Append(userName);
            arguments.Append(" --all --analyze-in-stages");
            if (bundledMajor >= 18)
            {
                /* --missing-stats-only arrived with the statistics-preserving pg_upgrade in 18; on anything
                   older the staged analyze has to do the whole store. */
                arguments.Append(" --missing-stats-only");
            }

            _logger.LogInformation("Running the post-upgrade analyze staging (statistics PostgreSQL {Major} did not carry across).", bundledMajor);

            var (exitCode, output) = await DarlingManagedPostgres.RunToolAsync(
                vacuumdb,
                arguments.ToString(),
                s_analyzeTimeout,
                cancellationToken,
                BuildLibpqCredentialEnvironment(password));

            if (exitCode == 0)
            {
                _logger.LogInformation("Post-upgrade analyze complete.");
            }
            else
            {
                _logger.LogWarning(
                    "Post-upgrade analyze reported exit {ExitCode} ({ExitCodeMeaning}): {Output}. The store is fully usable; autovacuum will build the remaining statistics.",
                    exitCode,
                    DarlingToolExitCode.Describe(exitCode),
                    DarlingToolExitCode.FormatOutput(output, exitCode));
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Post-upgrade analyze could not run ({Message}); autovacuum will build the statistics.", ex.Message);
        }
    }
}
