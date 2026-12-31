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

internal sealed partial class DarlingStoreUpgrade
{
    /* ============================ runtime advance (called from EnsureRuntimeAsync) ============================ */

    /// <summary>What <see cref="TryAdvanceRuntimeAsync"/> did with the shipped zip.</summary>
    internal sealed record RuntimeAdvance(bool Swapped, string? PreviousBinDirectory, string? ZipHash);

    /// <summary>
    /// The store's PostgreSQL major from <c>PG_VERSION</c>, read without executing anything (#1738: the extracted 17
    /// binaries could not launch while the data directory answered "18").
    /// </summary>
    internal static int? TryReadDataDirectoryMajor(string dataDirectory)
    {
        try
        {
            var pgVersion = Path.Combine(dataDirectory, "PG_VERSION");
            return File.Exists(pgVersion) ? ParseDataDirectoryMajor(File.ReadAllText(pgVersion)) : null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>
    /// The bin directory of the rescued runtime under <see cref="PreviousRuntimeRootFor"/> when it runs and reports the
    /// store's major, else null. An update interrupted after the rescue leaves the store's binaries only there.
    /// </summary>
    internal async Task<string?> FindRescuedRuntimeBinAsync(string runtimeRoot, string dataDirectory, CancellationToken cancellationToken)
    {
        return (await FindRescuedRuntimeAsync(runtimeRoot, dataDirectory, cancellationToken)).Bin;
    }

    /// <summary>
    /// <see cref="FindRescuedRuntimeBinAsync"/> with the majors it compared (null when unread). <c>Bin</c> is set only when
    /// both were read and are equal.
    /// </summary>
    internal async Task<(string? Bin, int? PreviousMajor, int? StoreMajor)> FindRescuedRuntimeAsync(
        string runtimeRoot, string dataDirectory, CancellationToken cancellationToken)
    {
        var storeMajor = TryReadDataDirectoryMajor(dataDirectory);
        if (storeMajor is null)
        {
            return (null, null, null);
        }

        var previousBin = Path.Combine(PreviousRuntimeRootFor(runtimeRoot), "pgsql", "bin");
        if (!File.Exists(Path.Combine(previousBin, "pg_ctl.exe")))
        {
            return (null, null, storeMajor);
        }

        var previousMajor = ParsePostgresMajor(await ReadRuntimeVersionLine(previousBin, cancellationToken));
        return (previousMajor == storeMajor ? previousBin : null, previousMajor, storeMajor);
    }

    /// <summary>
    /// True when the runtime at <paramref name="previousPgsql"/> carries every TimescaleDB library the store can be at. No
    /// record means 2.28.1, except under the rescue marker, which proves the rescued runtime was the live one.
    /// </summary>
    internal static bool RescuedRuntimeCarriesStoreTimescale(string dataDirectory, string previousPgsql, bool underMarker)
    {
        var storeVersions = ReadTimescaleRecord(dataDirectory)?.StoreVersions ?? (underMarker ? [] : ["2.28.1"]);
        return !storeVersions.Except(TryReadTimescaleLibraryVersions(previousPgsql), StringComparer.Ordinal).Any();
    }

    /// <summary>
    /// Puts the rescued runtime back at <c>pgsql</c> when an INTERRUPTED update left no <c>bin\pg_ctl.exe</c> there and the
    /// copy under <see cref="PreviousRuntimeRootFor"/> last opened the store. True when moved back (a failed move is logged and
    /// the first-run branch runs). An interrupted update leaves the OLD stamp, since the advance writes it after a good
    /// extract. A finished host that loses <c>pgsql</c> must re-extract, not restore an older runtime.
    /// Under the rescue marker (<see cref="RescueMarkerFileName"/>) it also fires when <c>pgsql</c> holds a <c>pg_ctl.exe</c> or
    /// no stamp exists. The same-major, live-postmaster, TimescaleDB, package and stamp gates still apply. Cheapest checks
    /// first, the package hashed last, as the same-major probe can take the tool timeout.
    /// </summary>
    internal async Task<bool> TryRestoreRescuedRuntimeAsync(
        string runtimeRoot, string runtimeZipPath, string dataDirectory, CancellationToken cancellationToken)
    {
        var pgsqlDirectory = Path.Combine(runtimeRoot, "pgsql");

        /* Under the rescue marker the runtime in pg-runtime-prev is the only one known to open the store, so a
           pgsql that already holds pg_ctl.exe is no proof of a finished update: a re-extract that died part
           way can leave one. Without the marker a live pg_ctl.exe ends the restore. */
        /* A marker whose content equals the main stamp outlived a FINISHED update: it protects nothing, so the
           restore treats it as no marker (a live pg_ctl.exe refuses, the 2.28.1 default applies) and the swap's
           own guard removes it. */
        var underMarker = File.Exists(RescueMarkerPath(runtimeRoot)) && !RescueMarkerOutlivedAFinishedUpdate(runtimeRoot);
        if (!underMarker && File.Exists(Path.Combine(pgsqlDirectory, "bin", "pg_ctl.exe")))
        {
            return false;
        }

        if (await FindRescuedRuntimeBinAsync(runtimeRoot, dataDirectory, cancellationToken) is null)
        {
            return false;
        }

        /* Only a MISSING main stamp falls back to the legacy one. A main stamp file that exists but cannot be
           read is no proof of an interrupted update, so nothing is restored. */
        var mainStampPath = Path.Combine(runtimeRoot, RuntimeStampFileName);
        var legacyStampPath = Path.Combine(runtimeRoot, LegacyRuntimeStampFileName);
        var stamp = ReadTrimmedOrNull(mainStampPath);
        if (stamp is null && !File.Exists(mainStampPath))
        {
            stamp = ReadTrimmedOrNull(legacyStampPath);
        }

        /* Under the marker the interrupted update is already proven, so a store with no stamp file at all still
           restores, and so does one whose stamp reads empty: a stamp write that was cut short leaves a
           zero-length file, and the swap's own guard defers on it for ever, because that stamp never equals the
           package and the rescued runtime still opens the store. A restore there costs at most one extract:
           before the swap commits, the same-major test passes only while the data is still on the rescued
           runtime's major, and the advance then swaps again in the same start; after the commit that test
           refuses. A stamp that exists but cannot be read still refuses, because a read fault that persists
           would only turn the old failure into a swap that repeats on every start, and one that is transient
           clears by itself. Without the marker an existing-but-empty stamp refuses too, and once the main
           stamp file exists the legacy stamp is not consulted. */
        var noStampAtAll = underMarker
            && (stamp == string.Empty || (!File.Exists(mainStampPath) && !File.Exists(legacyStampPath)));
        if (string.IsNullOrEmpty(stamp) && !noStampAtAll)
        {
            return false;
        }

        /* Windows lets a folder be moved while an exe inside it runs, so a server started by hand from the
           rescued runtime would lose its binaries. The same guard RevertRuntime uses. */
        var livePostmaster = FindLivePostmaster(dataDirectory);
        if (livePostmaster is not null)
        {
            _logger.LogWarning(
                "The Postgres runtime at {Runtime} had no pg_ctl.exe, but a PostgreSQL server (PID {Pid}) is running on {DataDirectory}, so the rescued runtime was not moved.",
                pgsqlDirectory, livePostmaster, dataDirectory);
            return false;
        }

        /* In an interrupted update the store is still on the rescued runtime's extension, because the extension
           moves only after a good swap, so the rescued runtime carries every version the store records. A
           finished host that later receives a newer package also passes the stamp test below; its rescued
           runtime predates the store's extension, and putting it back would leave a runtime that cannot load
           TimescaleDB in front of the store. A store with no record is taken to be on TimescaleDB 2.28.1:
           every 3.2-3.8 release shipped 2.28.1, the only extension a store with no record (a 3.x store) can
           be on. Under the marker a store with no record abstains instead: the marker proves the rescued
           runtime was this store's live runtime just before the rescue, so it carries the store's extension
           whatever that is. */
        var previousPgsql = Path.Combine(PreviousRuntimeRootFor(runtimeRoot), "pgsql");
        if (!RescuedRuntimeCarriesStoreTimescale(dataDirectory, previousPgsql, underMarker))
        {
            return false;
        }

        if (!File.Exists(runtimeZipPath))
        {
            return false;
        }

        string zipHash;
        try
        {
            zipHash = await Task.Run(() => ComputeFileHash(runtimeZipPath), cancellationToken);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
        }

        /* A major swap that is waiting for its data upgrade has a stamp that names the package and must resume,
           not restore; only a store with no stamp at all has nothing to compare. */
        if (stamp is not null && string.Equals(stamp, zipHash, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        /* A partial pgsql goes aside before the restore, exactly as the extract-failure revert does it: a
           move is one operation, a recursive delete is not, and a half-deleted folder is no runtime. */
        var failedExtract = pgsqlDirectory + ".failed";
        var movedAside = false;
        var pgsqlHeldPgCtl = File.Exists(Path.Combine(pgsqlDirectory, "bin", "pg_ctl.exe"));
        try
        {
            TryDeleteDirectory(failedExtract);
            if (Directory.Exists(pgsqlDirectory))
            {
                movedAside = true;
                await RetryTransientIoAsync(
                    () => MoveRuntimeDirectory(pgsqlDirectory, failedExtract),
                    $"the move aside of the incomplete runtime at {pgsqlDirectory}",
                    cancellationToken);
            }

            await RetryTransientIoAsync(
                () => MoveRuntimeDirectory(previousPgsql, pgsqlDirectory),
                $"the restore of the rescued runtime to {pgsqlDirectory}",
                cancellationToken);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "The rescued Postgres runtime at {Previous} could not be put back at {Runtime}: {Reason}. The runtime is extracted from the package instead.",
                previousPgsql, pgsqlDirectory, ex.Message);
            return false;
        }

        TryDeleteDirectory(failedExtract);

        /* The rescued runtime, which last opened the store, is back at pgsql, so the marker's invariant no
           longer holds; the swap is retried below and writes the marker again if it moves the runtime aside. */
        TryDeleteFile(RescueMarkerPath(runtimeRoot));

        /* The stamp still names the runtime that was live before the interrupted update: the advance writes it
           only after a good extract (File.WriteAllText(stampPath, zipHash) in TryAdvanceRuntimeAsync). So the
           normal path that follows compares the package against that stamp, sees the difference, and retries
           the update. */
        if (movedAside && underMarker && pgsqlHeldPgCtl)
        {
            _logger.LogWarning(
                "An earlier Postgres runtime update did not finish: the runtime at {Runtime} was incomplete although it held pg_ctl.exe, and the runtime that last opened the store at {DataDirectory} was found at {Previous}. The incomplete runtime was moved aside and deleted, the rescued runtime was put back, and the runtime update is retried on this start.",
                pgsqlDirectory, dataDirectory, previousPgsql);
        }
        else if (movedAside)
        {
            _logger.LogWarning(
                "The Postgres runtime at {Runtime} had no pg_ctl.exe, and the runtime that last opened the store at {DataDirectory} was found at {Previous}. The incomplete runtime was moved aside and deleted, the rescued runtime was put back, and the runtime update is retried on this start.",
                pgsqlDirectory, dataDirectory, previousPgsql);
        }
        else
        {
            _logger.LogWarning(
                "The Postgres runtime at {Runtime} had no pg_ctl.exe, and the runtime that last opened the store at {DataDirectory} was found at {Previous}. The rescued runtime was put back, and the runtime update is retried on this start.",
                pgsqlDirectory, dataDirectory, previousPgsql);
        }

        return true;
    }

    /// <summary>
    /// Whether an unidentifiable runtime must STOP the service: true only when the store's major is KNOWN and the runtime
    /// cannot say its own (#1738: the bootstrap died on STATUS_DLL_NOT_FOUND right after "unreadable, skipping"). Pure so
    /// deleting the guard inline fails a test.
    /// </summary>
    internal static bool MustRefuseUnidentifiableRuntime(int? dataMajor, int? runtimeMajor)
        => dataMajor is not null && runtimeMajor is null;

    /// <summary>
    /// The direction decision, pure so it is pinned without a fixture (#1738). True only for a PROVEN downgrade. An unknown
    /// major abstains, and the post-extraction data-directory check is the backstop.
    /// </summary>
    internal static bool IsDowngrade(int? storeMajor, int? packageMajor)
        => storeMajor is not null && packageMajor is not null && packageMajor < storeMajor;

    /// <summary>
    /// Whether the shipped package would take the store BACKWARDS. A lower PostgreSQL major is never valid, since pg_upgrade
    /// only goes up (#1738). Refusing keeps the matching runtime and does not write the stamp, so the refusal stays loud.
    /// </summary>
    private bool IsDowngradeAgainstStore(string dataDirectory, string runtimeZipPath)
    {
        var storeMajor = TryReadDataDirectoryMajor(dataDirectory);
        if (storeMajor is null)
        {
            /* No cluster yet (a fresh install), or an unreadable PG_VERSION. Nothing to downgrade. */
            return false;
        }

        var zipMajor = TryReadZipPostgresMajor(runtimeZipPath);
        if (zipMajor is null)
        {
            /* Cannot identify the package. Not provably a downgrade, so this gate abstains rather than
               blocking a legitimate update on a missing version resource — the no-stamp branch above already
               refuses to swap when it cannot tell the runtimes apart, and the data-directory-vs-runtime check
               after extraction is the backstop. */
            _logger.LogWarning(
                "Could not read the shipped package's PostgreSQL major from {Zip}, so it cannot be checked against the store's own major ({Store}). Proceeding, but a package whose version cannot be identified is worth verifying before it ships.",
                runtimeZipPath, storeMajor);
            return false;
        }

        if (!IsDowngrade(storeMajor, zipMajor))
        {
            return false;
        }

        _logger.LogCritical(
            "REFUSING the shipped Postgres runtime at {Zip}: the package is PostgreSQL {Package} but this store's data directory is PostgreSQL {Store}. A lower major is never a valid update — pg_upgrade only moves forward, so the data directory can never come back to meet it, and an older postmaster cannot open a newer cluster. The runtime is left exactly as it is, so the store keeps running on the binaries that match its data. Replace that zip with one whose PostgreSQL major is at least the store's. Its hash is deliberately NOT recorded, so this repeats on every start until it is fixed.",
            runtimeZipPath, zipMajor, storeMajor);

        /* Deliberately no TryWriteStamp: see the summary. A refusal that goes quiet is a refusal nobody acts on. */
        return true;
    }

    /// <summary>True when there is no store to open, or the runtime at <paramref name="binDirectory"/> answers with
    /// the store's PostgreSQL major. An unreadable runtime answers false.</summary>
    private async Task<bool> LiveRuntimeOpensStoreAsync(
        string binDirectory, string dataDirectory, CancellationToken cancellationToken)
    {
        var storeMajor = TryReadDataDirectoryMajor(dataDirectory);
        if (storeMajor is null)
        {
            return true;
        }

        var liveMajor = ParsePostgresMajor(await ReadRuntimeVersionLine(binDirectory, cancellationToken));
        return liveMajor == storeMajor;
    }

    /// <summary>
    /// Restores the rescued runtime over the new one, the revert half of <see cref="TryAdvanceRuntimeAsync"/>.
    /// Refuses once the data directory has moved forward (#1737, #1738): old binaries cannot start on it.
    /// <paramref name="expectedDataMajor"/> (pre-upgrade) is compared against <c>PG_VERSION</c> as the binaries may not run.
    /// Refuses while a server runs on the data directory (#3927): Windows lets a directory holding a RUNNING executable move,
    /// which put an old backend under a newer postmaster. Returns whether the previous runtime is in place, and every false has
    /// logged a CRITICAL naming the manual step. <paramref name="blockPackage"/> records the package so no later start tries it.
    /// Without it the next start tries again (#14277).
    /// </summary>
    internal bool RevertRuntime(string runtimeRoot, string zipHash, string dataDirectory, int expectedDataMajor, bool blockPackage)
    {
        var pgsqlDirectory = Path.Combine(runtimeRoot, "pgsql");
        var previousRoot = PreviousRuntimeRootFor(runtimeRoot);
        var previousPgsql = Path.Combine(previousRoot, "pgsql");

        var actualDataMajor = TryReadDataDirectoryMajor(dataDirectory);
        if (actualDataMajor is not null && actualDataMajor != expectedDataMajor)
        {
            _logger.LogCritical(
                "REFUSING to revert the store runtime: the data directory {DataDirectory} is PostgreSQL {Actual}, not the PostgreSQL {Expected} this revert assumes. Restoring the older binaries now would leave them in front of a newer cluster and the store would not start. The current runtime is left in place. The data directory was upgraded after this revert was planned, so the store cannot be reverted. Restore a backup taken before the upgrade if you need the old version, and report this with the service log if you did not expect an upgrade.",
                dataDirectory, actualDataMajor, expectedDataMajor);
            return false;
        }

        var livePostmaster = FindLivePostmaster(dataDirectory);
        if (livePostmaster is not null)
        {
            _logger.LogCritical(
                "REFUSING to revert the store runtime: a PostgreSQL server (PID {Pid}) is still running on {DataDirectory}. Moving the runtime now would leave that server unable to start new backends, and the next service start would attach to it anyway. The runtime is left as it is. Stop that server first ({StopCommand}, or end the process), then move {Current} aside and move {Previous} into its place by hand before restarting the service.",
                livePostmaster, dataDirectory,
                $"\"{Path.Combine(previousPgsql, "bin", "pg_ctl.exe")}\" stop -D \"{dataDirectory}\" -m fast",
                pgsqlDirectory, previousPgsql);
            return false;
        }

        if (!Directory.Exists(previousPgsql))
        {
            _logger.LogCritical(
                "Cannot revert the store runtime: the rescued copy {Previous} is gone. The service will start whatever is in {Current}.",
                previousPgsql, pgsqlDirectory);
            return false;
        }

        /* MOVE the failed runtime aside, never delete-then-move. A delete can partially succeed — a
           postmaster that has not finished exiting still holds its binaries — and the swallowed
           failure would leave a half-emptied pgsql directory that the following Move then refuses to
           overwrite. The store is then left with a runtime missing pg_ctl.exe: a self-inflicted
           unbootable install, produced by the very path that exists to make failure safe. A rename
           either works completely or fails without touching anything. */
        var failedRuntime = pgsqlDirectory + ".failed";
        var movedAside = false;
        try
        {
            TryDeleteDirectory(failedRuntime);
            if (Directory.Exists(pgsqlDirectory))
            {
                Directory.Move(pgsqlDirectory, failedRuntime);
                movedAside = true;
            }

            Directory.Move(previousPgsql, pgsqlDirectory);
        }
        catch (Exception ex)
        {
            if (!movedAside)
            {
                _logger.LogCritical(ex, 
                    "Could not revert the store runtime ({Message}). Restore {Previous} over {Current} by hand before restarting the service.",
                    ex.Message, previousPgsql, pgsqlDirectory);
                return false;
            }

            /* #3927: each rename is all-or-nothing, but the PAIR is not. The first one had happened, so there
               is no runtime at pgsql at all, which is worse than either runtime, and this catch used to stop at
               logging. Put back the one that was there: the store is then exactly as it was before the revert
               was tried, and the rescued copy is still where a hand revert needs it. */
            try
            {
                Directory.Move(failedRuntime, pgsqlDirectory);
                _logger.LogCritical(ex, 
                    "Could not revert the store runtime ({Message}), so the runtime it had moved aside was put back at {Current} rather than leave no runtime there at all. The revert did not happen: restore {Previous} over it by hand before restarting the service.",
                    ex.Message, pgsqlDirectory, previousPgsql);
            }
            catch (Exception undo)
            {
                _logger.LogCritical(ex, 
                    "Could not revert the store runtime ({Message}), and could not put back the runtime it had moved aside either ({UndoMessage}): there is NO runtime at {Current}. Move {Previous} to that path by hand before restarting the service; the runtime that was moved aside is at {Failed}.",
                    ex.Message, undo.Message, pgsqlDirectory, previousPgsql, failedRuntime);
            }

            return false;
        }

        TryDeleteDirectory(failedRuntime);

        /* The rescued runtime is back at pgsql and opens the store. */
        TryDeleteFile(RescueMarkerPath(runtimeRoot));
        TryEmptyDirectory(previousRoot);

        /* Record a package that failed itself so the next start does not run the same doomed upgrade again, and
           drop the stamp so the runtime on disk is not claimed to be the shipped one. #3927: this is
           bookkeeping AFTER the revert, so a marker that will not write no longer reports the revert itself
           as failed. It did not fail, and the hand restore that message named would have pointed at a
           rescued copy that is already gone. The stamp stays in that case: it still names the package that
           failed, which is what keeps the next start from retrying it. */
        var blockedPath = Path.Combine(runtimeRoot, RuntimeBlockedFileName);
        var stampPath = Path.Combine(runtimeRoot, RuntimeStampFileName);
        try
        {
            if (blockPackage)
            {
                File.WriteAllText(blockedPath, zipHash);
            }
            else if (string.Equals(ReadTrimmedOrNull(blockedPath), zipHash, StringComparison.OrdinalIgnoreCase))
            {
                TryDeleteFile(blockedPath);
            }

            TryDeleteFile(stampPath);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "Reverted the store runtime, but could not record the failed package at {Blocked} ({Message}). The runtime stamp is left in place instead, which also keeps the next start from retrying this package; delete {Stamp} to force a retry.",
                blockedPath, ex.Message, stampPath);
        }

        _logger.LogWarning("Reverted to the previous Postgres runtime, for PostgreSQL {Major}.", expectedDataMajor);
        return true;
    }

    /// <summary>
    /// The PostgreSQL major inside a runtime zip, read from the <c>pg_ctl.exe</c> version resource without executing it.
    /// Null when missing or unusable, so the caller never acts on a guess.
    /// </summary>
    internal static int? TryReadZipPostgresMajor(string zipPath)
    {
        var info = TryReadZipPgCtlVersionInfo(zipPath);
        if (info is null)
        {
            return null;
        }

        return info.FileMajorPart > 0
            ? info.FileMajorPart
            : ParsePostgresMajor(info.ProductVersion ?? info.FileVersion);
    }

    /// <summary>
    /// The full PostgreSQL version inside a runtime zip (18.6). Reads the version STRING because EDB's <c>pg_ctl.exe</c>
    /// encodes 18.0.4 in the fixed block, so <c>FileMinorPart</c> is 0 on every release.
    /// </summary>
    internal static Version? TryReadZipPostgresVersion(string zipPath)
    {
        var info = TryReadZipPgCtlVersionInfo(zipPath);
        return info is null ? null : ParsePostgresVersion(info.ProductVersion) ?? ParsePostgresVersion(info.FileVersion);
    }

    /// <summary>
    /// Pulls <c>pgsql/bin/pg_ctl.exe</c> out of a runtime zip to a temp file and reads its version resource. Null when the
    /// entry is missing or the archive cannot be read.
    /// </summary>
    private static System.Diagnostics.FileVersionInfo? TryReadZipPgCtlVersionInfo(string zipPath)
    {
        var temp = Path.Combine(Path.GetTempPath(), $"pm-runtime-probe-{Guid.NewGuid():N}.exe");
        try
        {
            using (var archive = System.IO.Compression.ZipFile.OpenRead(zipPath))
            {
                var entry = archive.GetEntry("pgsql/bin/pg_ctl.exe")
                    ?? archive.GetEntry("pgsql\\bin\\pg_ctl.exe");
                if (entry is null)
                {
                    return null;
                }

                using var source = entry.Open();
                using var destination = File.Create(temp);
                source.CopyTo(destination);
            }

            return System.Diagnostics.FileVersionInfo.GetVersionInfo(temp);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException or NotSupportedException)
        {
            return null;
        }
        finally
        {
            TryDeleteFile(temp);
        }
    }

    /// <summary>
    /// The TimescaleDB version from a versioned library filename: <c>timescaledb-2.28.1.dll</c> yields <c>2.28.1</c>. The
    /// TSL sibling and the unversioned loader are deliberately not matched. Pure.
    /// </summary>
    internal static string? ParseTimescaleLibraryVersion(string fileName)
    {
        const string prefix = "timescaledb-";
        const string suffix = ".dll";
        var name = Path.GetFileName(fileName);
        if (!name.StartsWith(prefix, StringComparison.OrdinalIgnoreCase)
            || !name.EndsWith(suffix, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var version = name[prefix.Length..^suffix.Length];
        /* Reject the -tsl- variant and anything that is not a version. */
        return version.Length > 0 && char.IsDigit(version[0]) ? version : null;
    }

    /// <summary>
    /// The TimescaleDB version the extracted runtime installs: its <c>timescaledb.control</c> <c>default_version</c>. Not the
    /// versioned library, since a runtime also carries older releases' libraries (#3908).
    /// </summary>
    internal static string? TryReadInstalledTimescaleVersion(string binDirectory)
    {
        try
        {
            var pgsql = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(binDirectory));
            var control = pgsql is null ? null : Path.Combine(pgsql, "share", "extension", "timescaledb.control");
            return control is not null && File.Exists(control)
                ? ParseTimescaleDefaultVersion(File.ReadAllText(control))
                : null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Unreadable control file answers "unknown", which the caller treats as a difference. */
            return null;
        }
    }

    /// <summary>
    /// The TimescaleDB version a runtime ZIP installs and updates to, from its control file entry, read without
    /// extracting. See <see cref="TryReadInstalledTimescaleVersion"/> for why this is not a library name.
    /// </summary>
    internal static string? TryReadZipTimescaleVersion(string zipPath)
    {
        try
        {
            using var archive = System.IO.Compression.ZipFile.OpenRead(zipPath);
            var control = archive.GetEntry("pgsql/share/extension/timescaledb.control")
                ?? archive.GetEntry("pgsql\\share\\extension\\timescaledb.control");
            if (control is null)
            {
                return null;
            }

            using var reader = new StreamReader(control.Open());
            return ParseTimescaleDefaultVersion(reader.ReadToEnd());
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException)
        {
            /* Unreadable archive answers "unknown". */
            return null;
        }
    }

    /// <summary>
    /// Every TimescaleDB version the extracted runtime has both versioned libraries for: its default plus the carried older
    /// builds (#3908). Empty when the directory cannot be read.
    /// </summary>
    internal static IReadOnlyList<string> TryReadTimescaleLibraryVersions(string pgsqlDirectory)
    {
        var names = new List<string>();
        try
        {
            foreach (var file in Directory.EnumerateFiles(Path.Combine(pgsqlDirectory, "lib"), "timescaledb-*.dll"))
            {
                names.Add(file);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* An unreadable lib directory carries nothing anyone can rely on. */
        }

        return CompleteTimescaleLibraryVersions(names);
    }

    /// <summary>
    /// <see cref="TryReadTimescaleLibraryVersions"/> for a runtime ZIP, from its entry names alone.
    /// </summary>
    internal static IReadOnlyList<string> TryReadZipTimescaleLibraryVersions(string zipPath)
    {
        var names = new List<string>();
        try
        {
            using var archive = System.IO.Compression.ZipFile.OpenRead(zipPath);
            foreach (var entry in archive.Entries)
            {
                if (entry.FullName.Replace('\\', '/').StartsWith("pgsql/lib/", StringComparison.OrdinalIgnoreCase))
                {
                    names.Add(entry.Name);
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException)
        {
            /* Unreadable archive carries nothing anyone can rely on. */
        }

        return CompleteTimescaleLibraryVersions(names);
    }

    /// <summary>
    /// The versions with BOTH <c>timescaledb-V.dll</c> and <c>timescaledb-tsl-V.dll</c> among <paramref name="fileNames"/>
    /// (#3908), since compression and continuous aggregates live in the TSL library.
    /// </summary>
    internal static IReadOnlyList<string> CompleteTimescaleLibraryVersions(IEnumerable<string> fileNames)
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var fileName in fileNames)
        {
            names.Add(Path.GetFileName(fileName));
        }

        var versions = new List<string>();
        foreach (var name in names)
        {
            if (ParseTimescaleLibraryVersion(name) is { } version
                && names.Contains(string.Concat("timescaledb-tsl-", version, ".dll")))
            {
                versions.Add(version);
            }
        }

        versions.Sort(StringComparer.Ordinal);
        return versions;
    }

    /// <summary>
    /// A TimescaleDB release version ("2.30.1"), or null for anything else, prerelease tags included. Strict because the
    /// bridge interpolates it into <c>ALTER EXTENSION ... UPDATE TO</c>.
    /// </summary>
    internal static Version? ParseTimescaleVersion(string? text)
    {
        var parts = text?.Split('.');
        if (parts is not { Length: 3 })
        {
            return null;
        }

        foreach (var part in parts)
        {
            if (part.Length is 0 or > 4)
            {
                return null;
            }

            foreach (var character in part)
            {
                if (!char.IsAsciiDigit(character))
                {
                    return null;
                }
            }
        }

        return new Version(text!);
    }
}
