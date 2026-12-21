/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    /// <summary>
    /// The runtime-swap gate's view of "is anything running here" (#1706): TRUE only for an unambiguous running postmaster. Unlike
    /// <see cref="IsRunningAsync"/> it never throws, because it runs BEFORE the data directory is known to exist. "Cannot tell" and "not
    /// running" have the same safe answer for the swap: nobody is holding the binaries open.
    /// </summary>
    private async Task<bool> TryIsRunningAsync(string binDirectory, CancellationToken cancellationToken)
    {
        try
        {
            var (exitCode, _) = await RunToolAsync(
                Path.Combine(binDirectory, "pg_ctl.exe"),
                $"status -D \"{_dataDirectory}\"",
                s_statusTimeout,
                cancellationToken);
            return exitCode == 0;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>
    /// Detects and, when required, performs the in-place major upgrade of an EXISTING data directory (#1706). The same major does nothing.
    /// An older one runs the orchestrated pg_upgrade, or on any failure reverts and keeps the old major. A newer one than the bundled runtime
    /// REFUSES to start, because older binaries cannot open a newer cluster and starting anyway is how a downgrade corrupts a store.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task EnsureDataDirectoryMajorAsync(string binDirectory, Lazy<NetworkPlan> networkPlan, CancellationToken cancellationToken)
    {
        var dataMajor = DarlingStoreUpgrade.ParseDataDirectoryMajor(
            await File.ReadAllTextAsync(Path.Combine(_dataDirectory, "PG_VERSION"), cancellationToken));
        var (bundledMajor, probeExitCode) = await ReadRuntimeMajorAsync(binDirectory, cancellationToken);

        if (DarlingStoreUpgrade.MustRefuseUnidentifiableRuntime(dataMajor, bundledMajor))
        {
            /* #1738: this exact pairing — the store's need KNOWN, the runtime unidentifiable — was logged
               as "skipping the runtime version check. The store starts normally." and was followed
               one second later by the bootstrap dying on exit code -1073741515 (STATUS_DLL_NOT_FOUND). The
               degrade was backwards: the version check could not run BECAUSE the binaries could not run, which
               is the strongest possible evidence they must not be used, not a reason to wave them through.
               Refusing here costs nothing that proceeding would have saved — the start was going to fail
               regardless — and it converts a cryptic Win32 status code into a message naming the rescued
               runtime to restore. #2186 finished the thought: the refusal used to assert that the binaries
               did not run without ever saying HOW it knew, so the one piece of evidence it held — the probe's
               own exit code — died in a local variable. It is now quoted, decoded, and diagnosed. */
            throw new InvalidOperationException(
                $"The store's data directory {_dataDirectory} is PostgreSQL {dataMajor}, but the runtime at {binDirectory} could not be identified — pg_ctl --version exited {DarlingToolExitCode.Describe(probeExitCode)} instead of reporting a version. " +
                "A runtime that cannot report its own version cannot start this store either, so the service is stopping here rather than failing deeper with a Win32 error code. " +
                $"This usually means the wrong package was deployed. Restore the previous runtime from {PreviousRuntimeHint()} over {Path.GetDirectoryName(binDirectory)}, or redeploy a package whose PostgreSQL major is {dataMajor} or newer, then restart the service. " +
                "The data directory has not been touched." +
                DarlingToolExitCode.Diagnose(probeExitCode, Path.Combine(binDirectory, "pg_ctl.exe")));
        }

        if (dataMajor is null || bundledMajor is null)
        {
            _logger.LogWarning(
                "Could not determine the store's PostgreSQL major (data directory: {Data}, bundled runtime: {Bundled}) — skipping the runtime version check. The store starts normally.",
                dataMajor?.ToString(CultureInfo.InvariantCulture) ?? "unreadable",
                bundledMajor?.ToString(CultureInfo.InvariantCulture) ?? "unreadable");
            return;
        }

        _bundledMajor = bundledMajor.Value;
        _bundledTimescaleVersion = ReadBundledTimescaleVersion(binDirectory);

        if (dataMajor == bundledMajor)
        {
            return;
        }

        if (dataMajor > bundledMajor)
        {
            throw new InvalidOperationException(
                $"The store data directory {_dataDirectory} was created by PostgreSQL {dataMajor}, but this package bundles PostgreSQL {bundledMajor}. " +
                "PostgreSQL cannot open a newer cluster with older binaries, and there is no supported downgrade. " +
                "Install the newer package again, or restore the store from a backup taken with a matching runtime.");
        }

        /* The runtime advance reports a previous runtime only on the start that swapped. After an interrupted
           upgrade (the process died between the stamp write and the commit, or the revert was refused), the
           next start's stamp matches the package and nothing is reported, although the store's binaries are
           still in the rescued copy. Ask for them there before declaring them gone; a runtime restored by
           hand at that path is found the same way, which is what the refusal below tells the operator to do. */
        var previousBin = _runtimeAdvance?.PreviousBinDirectory
            ?? await _storeUpgrade.FindRescuedRuntimeBinAsync(_runtimeRoot, _dataDirectory, cancellationToken);
        if (previousBin is null || !File.Exists(Path.Combine(previousBin, "pg_ctl.exe")))
        {
            throw new InvalidOperationException(
                $"The store data directory {_dataDirectory} was created by PostgreSQL {dataMajor} and this package bundles PostgreSQL {bundledMajor}, " +
                $"but the PostgreSQL {dataMajor} binaries are not on this host, so an in-place upgrade is impossible " +
                "(pg_upgrade needs both runtimes). This happens when the pg-runtime directory was deleted before the upgrade ran. " +
                $"Put a PostgreSQL {dataMajor} runtime at {PreviousRuntimeHint()}, so that {Path.Combine(PreviousRuntimeHint(), "bin", "pg_ctl.exe")} runs; " +
                "every start looks there for the store's own binaries when the live runtime is newer than the store, and the next one upgrades from them. " +
                "Or restore the store from backup.");
        }

        var outcome = await _storeUpgrade.UpgradeDataDirectoryAsync(
            new DarlingStoreUpgrade.UpgradeContext(
                previousBin,
                binDirectory,
                _runtimeRoot,
                _runtimeAdvance!.ZipHash ?? string.Empty,
                _dataDirectory,
                _config.Port,
                UserName,
                ReadStoredPassword(),
                dataMajor.Value,
                bundledMajor.Value,
                _bundledTimescaleVersion ?? string.Empty,
                EnsureConfAppended,
                /* Func<string>, never the NetworkPlan/NetworkMode types themselves — both are private to this
                   class, and UpgradeContext is read by DarlingStoreUpgrade (#4280 round-2 part 2, item 2). The
                   auto.conf carry trial appends this to its own start so a carried setting that only fails
                   under SSL (the round-1 review's ssl_ca_file example) is caught before the real start ever
                   sees it, not just before an SSL-less trial would have. */
                () => networkPlan.Value.Mode == NetworkMode.Exposed
                    ? BuildSslServerOptions(networkPlan.Value.CertPath, networkPlan.Value.KeyPath)
                    : string.Empty),
            cancellationToken);

        LastUpgradeOutcome = outcome;

        /* A failure that could not put the data directory back, or could not revert the runtime, leaves no
           store this start can run: going on would reach the first-run initdb with the store sitting beside
           an empty data directory, or start the new binaries on the old cluster. Stop here, and for good: a
           retry in the same process would reach the same two places. The worker does not retry an
           InvalidOperationException, and the message names the hand step. */
        if (DarlingStoreUpgrade.DescribeUnrecoveredUpgrade(outcome, _dataDirectory, _runtimeRoot) is { } unrecovered)
        {
            throw new InvalidOperationException(unrecovered);
        }

        if (outcome.Status == DarlingStoreUpgrade.StoreUpgradeStatus.Failed)
        {
            /* The revert put the PREVIOUS runtime back behind the same bin path, so the identity read
               above now describes binaries that are no longer there. Re-read it, or the post-start
               completion would try to move the extension to a version this runtime does not ship. */
            _bundledMajor = (await ReadRuntimeMajorAsync(binDirectory, cancellationToken)).Major ?? 0;
            _bundledTimescaleVersion = ReadBundledTimescaleVersion(binDirectory);
        }
    }

    /// <summary>The refusal when a server a quiesced start (TimescaleDB update or auto.conf trial) left running
    /// on its private port will not stop (#3908, #4280).</summary>
    private string QuiescedOrphanMessage(string binDirectory)
        => $"The store at {_dataDirectory} is running on a private port, left there by a quiesced start (a TimescaleDB update or an auto.conf carry-forward trial) this service started, and it would not stop. " +
           $"Stop it with \"{Path.Combine(binDirectory, "pg_ctl.exe")}\" stop -D \"{_dataDirectory}\" -m immediate, then restart the service. The store's data is not affected.";

    [SupportedOSPlatform("windows")]
    private string PreviousRuntimeHint()
        => Path.Combine(DarlingStoreUpgrade.PreviousRuntimeRootFor(_runtimeRoot), "pgsql");

    /// <summary>The bundled runtime's PostgreSQL major, from the binaries themselves rather than from a
    /// manifest that could disagree with what is on disk. The probe's exit code rides out alongside it
    /// (#2186): when the answer is "unidentifiable", that code is the ONLY evidence of why, and the
    /// refusal that consumes it used to have to assert the reason instead of showing it.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task<(int? Major, int ExitCode)> ReadRuntimeMajorAsync(string binDirectory, CancellationToken cancellationToken)
    {
        var (exitCode, output) = await RunToolAsync(
            Path.Combine(binDirectory, "pg_ctl.exe"), "--version", s_statusTimeout, cancellationToken);
        return (exitCode == 0 ? DarlingStoreUpgrade.ParsePostgresMajor(output) : null, exitCode);
    }

    /// <summary>
    /// The TimescaleDB version the bundled runtime ships, read from <c>share\extension\timescaledb.control</c>. The store's extension must reach
    /// it, because every TimescaleDB function resolves to a version-suffixed library and the runtime carries exactly one.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private static string? ReadBundledTimescaleVersion(string binDirectory)
    {
        try
        {
            var pgsql = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(binDirectory));
            if (pgsql is null)
            {
                return null;
            }

            var control = Path.Combine(pgsql, "share", "extension", "timescaledb.control");
            return File.Exists(control)
                ? DarlingStoreUpgrade.ParseTimescaleDefaultVersion(File.ReadAllText(control))
                : null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>pg_ctl status: 0 = a postmaster is running on this data directory, 3 = not running, 4 = bad/inaccessible data directory.</summary>
    private async Task<bool> IsRunningAsync(string binDirectory, CancellationToken cancellationToken)
    {
        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
        var (exitCode, output) = await RunToolAsync(
            pgCtl,
            $"status -D \"{_dataDirectory}\"",
            s_statusTimeout,
            cancellationToken);

        return exitCode switch
        {
            0 => true,
            3 => false,
            _ => throw new InvalidOperationException(BuildStatusFailureMessage(exitCode, pgCtl, _dataDirectory, output)),
        };
    }

    /// <summary>
    /// The pg_ctl status failure (#2186). The data-directory verdict is CONDITIONAL: pg_ctl's own codes (4 = bad or inaccessible directory)
    /// say the directory is unusable, but a Windows status says only that pg_ctl never ran, and blaming the directory would send an operator
    /// to delete a good store over a missing DLL.
    /// </summary>
    internal static string BuildStatusFailureMessage(int exitCode, string exePath, string dataDirectory, string output)
    {
        var diagnosis = DarlingToolExitCode.Diagnose(exitCode, exePath);
        return $"pg_ctl status reported exit code {DarlingToolExitCode.Describe(exitCode)} for {dataDirectory}" +
               (diagnosis.Length == 0 ? " — the data directory is not usable." : ".") +
               diagnosis +
               $"\nOutput:\n{DarlingToolExitCode.FormatOutput(output, exitCode)}";
    }

    /// <summary>
    /// pg_ctl start, windowed (-w): returns only when the server accepts connections. The <c>-o</c> override carries the port, listen_addresses
    /// (always <c>127.0.0.1</c>, plus the network IP when exposed: <c>-c</c> outranks postgresql.auto.conf, so this forces loopback even
    /// against a hand-edited <c>ALTER SYSTEM</c>) and the ssl trio when exposed (darling-network-endpoints). pg_ctl handles a stale
    /// postmaster.pid itself. A failed start surfaces the server log tail.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal async Task StartServerAsync(string binDirectory, NetworkPlan networkPlan, CancellationToken cancellationToken)
    {
        var exposed = networkPlan.Mode == NetworkMode.Exposed;
        var runtimeOptions = BuildServerRuntimeOptions(
            _config.Port,
            exposed ? networkPlan.ListenIp : null,
            exposed ? networkPlan.CertPath : null,
            exposed ? networkPlan.KeyPath : null);

        _logger.LogInformation(
            "Starting managed Postgres (listen_addresses={Listen}, ssl={Ssl}, port {Port}, log: {Log})",
            BuildListenAddresses(exposed ? networkPlan.ListenIp : null),
            exposed ? "on" : "off",
            _config.Port, _serverLogPath);

        /* #1652: on clusters that grew a large pre-rotation pg.log, roll it aside ONCE so the
           legacy file stays bounded too. Going forward the v6 logging collector owns the server
           log and pg.log gains only pg_ctl chatter + pre-collector startup lines. Runs while the
           server is down (this method only runs when nothing is listening), so nothing holds the file. */
        CapLegacyServerLog(_serverLogPath, LegacyServerLogCapBytes, _logger);

        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
        var exitCode = await RunDetachingToolAsync(
            pgCtl,
            $"-D \"{_dataDirectory}\" -o \"{runtimeOptions}\" -l \"{_serverLogPath}\" -w -t {PgCtlWaitSeconds} start",
            s_pgCtlTimeout,
            cancellationToken);

        if (exitCode != 0)
        {
            /* #11691: pg_ctl's -w wait ending is not the postmaster ending. After an unclean shutdown the store's crash
               recovery (a data-directory fsync, then redo) can outlast the 60 s wait by half an hour, and the postmaster
               pg_ctl left behind is still working toward ready. Giving up here stopped collection for good and left that
               postmaster running with nothing to stop it. While the postmaster named by postmaster.pid is alive and
               still starting, this process owns it and waits for it. No live starting postmaster: the failure below, as before. */
            if (await WaitForRecoveringPostmasterAsync(
                    _dataDirectory, _serverLogPath, _logger, PgCtlWaitSeconds, TestOnlyRecoveryPollInterval, TestOnlyRecoveryLogInterval,
                    owned =>
                    {
                        _startedByThisProcess = owned;
                        if (owned)
                        {
                            /* Recorded before the wait, which can run for half an hour: a service that dies in it leaves this postmaster (#12009). */
                            RecordOwnedPostmaster();
                        }
                    },
                    cancellationToken))
            {
                _logger.LogInformation("Managed Postgres started");
                return;
            }

            var message = BuildStartFailureMessage(exitCode, pgCtl, _dataDirectory, ReadServerLogTail());
            var interrupted = InterruptedRuntimeUpdateHint(_runtimeRoot);
            if (interrupted is not null)
            {
                _logger.LogError("pg_ctl start failed while a runtime update is unfinished.{Hint}", interrupted);
                message += interrupted;
            }

            throw new InvalidOperationException(message);
        }

        _logger.LogInformation("Managed Postgres started");
    }

    /// <summary>What <c>postmaster.pid</c> says about the server on a data directory (#11691).</summary>
    internal enum PostmasterState
    {
        /// <summary>No live postgres process on the pid file, or it says the server is stopping.</summary>
        Gone,

        /// <summary>A live postmaster that is not accepting connections yet: starting, or in crash recovery.</summary>
        Starting,

        /// <summary>A live postmaster that accepts connections.</summary>
        Ready,
    }

    /// <summary>
    /// The state of the postmaster on <paramref name="dataDirectory"/> (#11691). Liveness is <see cref="DarlingStoreUpgrade.FindLivePostmaster"/>.
    /// The status is the pid file's eighth line: <c>starting</c>, <c>ready</c> once it accepts connections, <c>stopping</c> on the way down.
    /// No status line yet is a postmaster that has only just begun.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static PostmasterState ReadPostmasterState(string dataDirectory)
    {
        if (DarlingStoreUpgrade.FindLivePostmaster(dataDirectory) is null)
        {
            return PostmasterState.Gone;
        }

        string[] lines;
        try
        {
            using var stream = new FileStream(
                Path.Combine(dataDirectory, "postmaster.pid"), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var reader = new StreamReader(stream);
            lines = reader.ReadToEnd().Split('\n');
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Deleted between the liveness check and this read: the postmaster is going away. */
            return PostmasterState.Gone;
        }

        var status = lines.Length > 7 ? lines[7].Trim() : string.Empty;
        return status switch
        {
            "ready" or "standby" => PostmasterState.Ready,
            "stopping" => PostmasterState.Gone,
            _ => PostmasterState.Starting,
        };
    }

    /// <summary>
    /// #11691: called when <c>pg_ctl start -w</c> ended without a ready server. When the postmaster is still alive and starting (crash
    /// recovery outlasts the pg_ctl wait), the caller takes ownership (<paramref name="setOwned"/>(true), before the first wait, so a cancelled
    /// wait keeps it) and this waits with no fixed cap while it lives, logging elapsed time and the newest log line every
    /// <paramref name="logInterval"/>.
    ///
    /// <para>A postmaster already ready at the first look finished recovering after pg_ctl's last poll, so it is taken, not failed. True when
    /// ready. False when there was no live postmaster or it exited while waited on (<paramref name="setOwned"/>(false) then). A cancelled
    /// wait throws with ownership kept, so the caller's stop path stops it.</para>
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static async Task<bool> WaitForRecoveringPostmasterAsync(
        string dataDirectory,
        string serverLogPath,
        ILogger logger,
        int pgCtlWaitSeconds,
        TimeSpan pollInterval,
        TimeSpan logInterval,
        Action<bool>? setOwned,
        CancellationToken cancellationToken)
    {
        var first = ReadPostmasterState(dataDirectory);
        if (first == PostmasterState.Gone)
        {
            return false;
        }

        setOwned?.Invoke(true);
        if (first == PostmasterState.Ready)
        {
            logger.LogWarning(
                "pg_ctl start gave up after {Seconds} s, but its postmaster finished starting before it was looked at again. Taking it.",
                pgCtlWaitSeconds);
            return true;
        }

        logger.LogWarning(
            "pg_ctl start gave up after {Seconds} s, but its postmaster is still running and has not finished starting (crash recovery after an unclean shutdown can take a long while). Waiting for it, with no fixed limit, for as long as it lives. Newest server log line: {LogLine}",
            pgCtlWaitSeconds, ReadNewestServerLogLine(serverLogPath, dataDirectory));

        var elapsed = Stopwatch.StartNew();
        var lastLogged = TimeSpan.Zero;
        while (true)
        {
            await Task.Delay(pollInterval, cancellationToken);

            switch (ReadPostmasterState(dataDirectory))
            {
                case PostmasterState.Ready:
                    logger.LogInformation(
                        "The managed Postgres that was still starting is ready after {Elapsed:hh\\:mm\\:ss}",
                        elapsed.Elapsed);
                    return true;

                case PostmasterState.Gone:
                    setOwned?.Invoke(false);
                    logger.LogError(
                        "The managed Postgres that was still starting exited after {Elapsed:hh\\:mm\\:ss}; the start failed.",
                        elapsed.Elapsed);
                    return false;
            }

            if (elapsed.Elapsed - lastLogged >= logInterval)
            {
                lastLogged = elapsed.Elapsed;
                logger.LogInformation(
                    "Managed Postgres is still starting, {Elapsed:hh\\:mm\\:ss} so far. Newest server log line: {LogLine}",
                    elapsed.Elapsed, ReadNewestServerLogLine(serverLogPath, dataDirectory));
            }
        }
    }

    /// <summary>The last non-empty line of the newest server log (#11691), where PostgreSQL reports fsync and redo
    /// progress. Reads only the end of the file, which the server still has open.</summary>
    private static string ReadNewestServerLogLine(string serverLogPath, string dataDirectory)
    {
        var newest = PickNewestServerLog(serverLogPath, dataDirectory);
        if (newest is null)
        {
            return "(no server log written)";
        }

        try
        {
            using var stream = new FileStream(newest, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            stream.Seek(Math.Max(0, stream.Length - 8192), SeekOrigin.Begin);
            using var reader = new StreamReader(stream);
            var last = reader.ReadToEnd().Split('\n').LastOrDefault(line => line.Trim().Length > 0);
            return last?.TrimEnd() ?? "(the server log is empty)";
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return $"(could not read server log {newest}: {ex.Message})";
        }
    }

    /// <summary>
    /// When the rescue marker exists, a previous runtime update never finished and a failed start is likely its consequence. Names the marker
    /// to delete and the runtime that last opened the store. Read-only. Null when there is no marker.
    /// </summary>
    internal static string? InterruptedRuntimeUpdateHint(string runtimeRoot)
    {
        /* The two path helpers are pure string math; their class carries the platform attribute for its other members. */
#pragma warning disable CA1416
        var marker = DarlingStoreUpgrade.RescueMarkerPath(runtimeRoot);
        if (!File.Exists(marker))
        {
            return null;
        }

        var previous = Path.Combine(DarlingStoreUpgrade.PreviousRuntimeRootFor(runtimeRoot), "pgsql");
#pragma warning restore CA1416
        return $"\nAn earlier runtime update did not finish; the runtime that last opened the store is at {previous}. "
            + $"Delete {marker} to let the next start clear it and re-extract.";
    }

    /// <summary>
    /// The pg_ctl start failure (#2186). A loader status means pg_ctl died before it could start a postmaster, so the log tail reads
    /// "(no server log written)", which misleads about where to look. The diagnosis names which situation this is before the tail.
    /// </summary>
    internal static string BuildStartFailureMessage(int exitCode, string exePath, string dataDirectory, string serverLogTail)
        => $"pg_ctl start failed (exit code {DarlingToolExitCode.Describe(exitCode)}) for {dataDirectory}." +
           DarlingToolExitCode.Diagnose(exitCode, exePath) +
           $"\nServer log tail:\n{serverLogTail}";

    /// <summary>The one-time cap on the legacy pre-rotation <c>pg.log</c> (#1652): past this size it is
    /// rolled to <c>pg.log.old</c> (replacing any previous roll) before the next start. Two files, bounded
    /// forever; small files are left alone so a healthy post-rotation pg.log is never churned.</summary>
    internal const long LegacyServerLogCapBytes = 10L * 1024 * 1024;

    /// <summary>
    /// Rolls an oversized <c>pg.log</c> to <c>pg.log.old</c> (replace-existing, so the pair never grows past two files). A locked or missing
    /// file logs a warning and never blocks the start: the cap is hygiene, not a precondition.
    /// </summary>
    internal static void CapLegacyServerLog(string serverLogPath, long capBytes, ILogger? logger)
    {
        try
        {
            var info = new FileInfo(serverLogPath);
            if (!info.Exists || info.Length <= capBytes)
            {
                return;
            }

            File.Move(serverLogPath, serverLogPath + ".old", overwrite: true);
            logger?.LogInformation(
                "Rolled the {Size:N0}-byte pre-rotation pg.log to pg.log.old (one-time cap; the v6 logging collector owns the server log now)",
                info.Length);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger?.LogWarning("Could not roll the oversized pg.log aside — it stays in place until the next start retries: {Message}", ex.Message);
        }
    }

    private string ReadServerLogTail()
    {
        var newest = PickNewestServerLog(_serverLogPath, _dataDirectory);
        if (newest is null)
        {
            return "(no server log written)";
        }

        try
        {
            var lines = File.ReadAllLines(newest);
            var take = Math.Min(40, lines.Length);
            return $"({newest})\n" + string.Join('\n', lines[^take..]);
        }
        catch (IOException ex)
        {
            return $"(could not read server log {newest}: {ex.Message})";
        }
    }

    /// <summary>
    /// The NEWEST-modified of the pg_ctl <c>pg.log</c> and the v6 logging collector's ring files (<c>&lt;data&gt;\log\*.log</c>), since a start
    /// that fails before the collector comes up wrote to pg.log. Null when nothing exists yet.
    /// </summary>
    internal static string? PickNewestServerLog(string serverLogPath, string dataDirectory)
    {
        string? newest = null;
        var newestWrite = DateTime.MinValue;

        void Consider(string path)
        {
            try
            {
                var info = new FileInfo(path);
                if (info.Exists && info.LastWriteTimeUtc > newestWrite)
                {
                    newest = path;
                    newestWrite = info.LastWriteTimeUtc;
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* An unreadable candidate just isn't chosen. */
            }
        }

        Consider(serverLogPath);

        try
        {
            var ringDirectory = Path.Combine(dataDirectory, "log");
            if (Directory.Exists(ringDirectory))
            {
                foreach (var file in Directory.GetFiles(ringDirectory, "*.log"))
                {
                    Consider(file);
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Ring directory unreadable — pg.log (if any) still answers. */
        }

        return newest;
    }

    /// <summary>
    /// CREATE DATABASE darling if missing, via the maintenance database. It is the first real connection with the derived credential, so a
    /// stale credential fails HERE with a clear Postgres auth error instead of inside the migration path.
    /// </summary>
    private async Task EnsureDatabaseAsync(string connectionString, CancellationToken cancellationToken)
    {
        await using var connection = await OpenProbedMaintenanceConnectionAsync(connectionString, cancellationToken);
        if (connection is null)
        {
            return;
        }

        _logger.LogInformation("Creating the '{Database}' database", DatabaseName);

        /* Once, on the connection whose backend just answered the probe, and outside the retry (#4352).
           The retry is for the post-start race, and that race kills a backend on its FIRST query, which is
           the probe; this backend has already survived it. A CREATE DATABASE timeout means the template
           copy is slow, and retrying cannot help: the timeout cancels the statement, the server rolls the
           partial copy back, and a new attempt copies template1 from the start under the same deadline, so
           a copy slower than the deadline never finishes. Un-retried, it takes the bootstrap group's
           deadline; if that fires too, the bootstrap throws and the worker's startup triage retries the
           whole start.
           Identifier from the class constant, never from input — same interpolation reasoning
           as TimescaleSupport/DarlingRetention. CREATE DATABASE cannot run in a transaction;
           plain ExecuteNonQuery is the correct shape. */
        using var create = new NpgsqlCommand($"CREATE DATABASE {DatabaseName}", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        await create.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Opens the maintenance database and asks whether the store's database exists. Returns null when it
    /// does, and otherwise the open connection, whose backend has answered its first query.
    /// </summary>
    private async Task<NpgsqlConnection?> OpenProbedMaintenanceConnectionAsync(string connectionString, CancellationToken cancellationToken)
    {
        /* The connect and the first query retry as one unit. A backend that loses the post-start race dies
           AFTER authenticating, so the Open succeeds and the first QUERY is what fails — retrying only the
           Open would never have helped. Each attempt gets a fresh connection because the old one's
           connector is dead. */
        var builder = new NpgsqlConnectionStringBuilder(connectionString) { Database = "postgres" };
        for (var attempt = 1; ; attempt++)
        {
            var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(builder.ConnectionString));
            try
            {
                await connection.OpenAsync(cancellationToken);
                using var exists = new NpgsqlCommand($"SELECT 1 FROM pg_database WHERE datname = '{DatabaseName}'", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapConnectProbeSeconds };
                if (await exists.ExecuteScalarAsync(cancellationToken) is not null)
                {
                    await connection.DisposeAsync();
                    return null;
                }

                return connection;
            }
            catch (Exception ex) when (ex is not OperationCanceledException && attempt < FirstConnectionAttempts && IsTransientConnectionFault(ex))
            {
                await connection.DisposeAsync();
                _logger.LogWarning(
                    "The store dropped the first connection after start ({Message}) — attempt {Attempt} of {Total}. A backend that loses the shared-memory reservation race just after start does this; retrying.",
                    ex.Message, attempt, FirstConnectionAttempts);
                await Task.Delay(s_firstConnectionRetryDelay, cancellationToken);
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }
        }
    }

    /// <summary>
    /// Attempts for the first store interaction after a server start, and the pause between them.
    ///
    /// <para><c>pg_ctl -w</c> returns when the postmaster accepts connections, but on Windows every backend must re-reserve the shared-memory
    /// region at the postmaster's base address (the error-487 surface behind the 1 GB <c>shared_buffers</c> cap, #1559). Losing that race
    /// reaches Npgsql as a connection that authenticates and then dies on its first query (<c>Exception while writing to stream</c>).</para>
    /// </summary>
    internal const int FirstConnectionAttempts = 6;

    /// <summary>
    /// Whether an exception is a transport-level fault worth retrying (socket reset, stream write failure, timeout) rather than a definitive
    /// answer from a working server (bad password, missing role). <see cref="PostgresException"/> is never transient by this test. The
    /// predicate lives in <see cref="PostgresTransportFault"/>, shared with the collector runner's store-write re-attempt. The retry policy
    /// stays here, sized for the post-start shared-memory race above.
    /// </summary>
    private static bool IsTransientConnectionFault(Exception exception)
        => PostgresTransportFault.IsTransportFault(exception);

    /// <summary>
    /// Runs a PowerShell command with captured, interleaved stdout+stderr and a timeout. <c>internal</c> so the elevated
    /// <c>--configure-firewall</c> verb and the runtime check (<see cref="DarlingFirewallCheck"/>) share it. <paramref name="timeout"/>
    /// defaults to <see cref="s_statusTimeout"/>. A token already cancelled at the call throws before powershell.exe starts (see
    /// <see cref="RunToolAsync"/>).
    /// </summary>
    internal static async Task<(int ExitCode, string Output)> RunPowerShellAsync(
        string command, CancellationToken cancellationToken, TimeSpan? timeout = null)
    {
        /* WaitForExitAsync does not check its token for a child that has already exited, so a cancellation
           that came before this call is checked here, before anything starts. A cancelled caller now fails
           the same way whether its child is instant or slow. */
        cancellationToken.ThrowIfCancellationRequested();

        /* Full path (not the bare name) — avoid a PATH/CWD hijack of "powershell.exe", matching the house
           style of full-pathing every PG tool. */
        var powershellPath = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.System), "WindowsPowerShell", "v1.0", "powershell.exe");

        using var process = new Process();
        process.StartInfo = new ProcessStartInfo
        {
            FileName = powershellPath,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        process.StartInfo.ArgumentList.Add("-NoProfile");
        process.StartInfo.ArgumentList.Add("-NonInteractive");
        process.StartInfo.ArgumentList.Add("-Command");
        process.StartInfo.ArgumentList.Add(command);

        var output = new StringBuilder();
        var outputLock = new object();
        process.OutputDataReceived += (_, e) => { if (e.Data is not null) { lock (outputLock) { output.AppendLine(e.Data); } } };
        process.ErrorDataReceived += (_, e) => { if (e.Data is not null) { lock (outputLock) { output.AppendLine(e.Data); } } };

        if (!process.Start())
        {
            return (-1, "could not start powershell.exe");
        }

        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutSource.CancelAfter(timeout ?? s_statusTimeout);
        try
        {
            await process.WaitForExitAsync(timeoutSource.Token);
        }
        catch (OperationCanceledException)
        {
            /* The status text keeps its "timed out:" shape, so a tree kill that fell short is not added to it. */
            _ = KillTreeAfterWait(process, killTree: null);

            cancellationToken.ThrowIfCancellationRequested();
            string soFar;
            lock (outputLock) { soFar = output.ToString().Trim(); }
            return (-1, $"timed out: {soFar}");
        }

        lock (outputLock)
        {
            return (process.ExitCode, output.ToString().Trim());
        }
    }

    /// <summary>
    /// Applies the optional per-invocation environment and working directory shared by both process runners. Values are ADDED to the inherited
    /// environment (a PG tool still needs PATH and TEMP), and an existing name is overwritten so a caller's PGPASSFILE wins.
    /// </summary>
    private static void ApplyProcessEnvironment(
        ProcessStartInfo startInfo, IReadOnlyDictionary<string, string>? environment, string? workingDirectory)
    {
        if (environment is not null)
        {
            foreach (var pair in environment)
            {
                startInfo.Environment[pair.Key] = pair.Value;
            }
        }

        if (!string.IsNullOrWhiteSpace(workingDirectory))
        {
            startInfo.WorkingDirectory = workingDirectory;
        }
    }

    /// <summary>
    /// Runs one PG tool with captured, interleaved stdout+stderr and a hard timeout. The service's stopping token cancels a bootstrap
    /// mid-flight, and the shutdown stop path passes CancellationToken.None because its token is already cancelled.
    ///
    /// <para><paramref name="environment"/> carries per-invocation variables such as <c>PGPASSFILE</c> for the store-upgrade path (#1706).
    /// <c>internal</c> so <see cref="DarlingStoreUpgrade"/> does not grow a second runner.</para>
    ///
    /// <para>A token already cancelled at the call throws <see cref="OperationCanceledException"/> before anything starts, because the wait on
    /// an already-exited child does not look at its token. Cleanup that runs while a cancellation unwinds therefore passes
    /// <c>CancellationToken.None</c> or a fresh timeout token.</para>
    ///
    /// <para>After a cancelled or timed-out wait the child's tree is killed through <see cref="KillTreeAfterWait"/>, so a failed kill never
    /// replaces the cancellation or timeout (#10880). <paramref name="killTree"/> stands in for it in tests.</para>
    /// </summary>
    internal static async Task<(int ExitCode, string Output)> RunToolAsync(
        string exePath,
        string arguments,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, string>? environment = null,
        string? workingDirectory = null,
        Action<Process>? killTree = null)
    {
        /* WaitForExitAsync does not check its token for a child that has already exited, so a cancellation
           that came before this call is checked here, before anything starts. A cancelled caller now fails
           the same way whether its child is instant or slow. */
        cancellationToken.ThrowIfCancellationRequested();

        if (!File.Exists(exePath))
        {
            throw new InvalidOperationException(
                $"{exePath} is missing — the pg-runtime directory is incomplete. Rebuild pg-runtime.zip with " +
                "Darling\\tools\\fetch-pg-runtime.ps1 and redeploy (deleting the pg-runtime directory makes the " +
                "service re-extract the zip on its next start).");
        }

        using var process = new Process();
        process.StartInfo = new ProcessStartInfo
        {
            FileName = exePath,
            Arguments = arguments,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };

        ApplyProcessEnvironment(process.StartInfo, environment, workingDirectory);

        var output = new StringBuilder();
        var outputLock = new object();
        process.OutputDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (outputLock) { output.AppendLine(e.Data); }
            }
        };
        process.ErrorDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (outputLock) { output.AppendLine(e.Data); }
            }
        };

        if (!process.Start())
        {
            throw new InvalidOperationException($"Could not start {exePath}.");
        }

        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutSource.CancelAfter(timeout);
        try
        {
            await process.WaitForExitAsync(timeoutSource.Token);
        }
        catch (OperationCanceledException)
        {
            var killFellShort = KillTreeAfterWait(process, killTree);

            cancellationToken.ThrowIfCancellationRequested();

            string capturedSoFar;
            lock (outputLock) { capturedSoFar = output.ToString().Trim(); }
            throw new TimeoutException(
                $"{Path.GetFileName(exePath)} {arguments} did not finish within {timeout.TotalSeconds:0}s.{KillFellShortNote(killFellShort)} Output so far:\n{capturedSoFar}");
        }

        lock (outputLock)
        {
            return (process.ExitCode, output.ToString().Trim());
        }
    }

    /// <summary>
    /// Runs the ONE tool whose spawned server outlives it, pg_ctl start, with NO output redirection, waiting on process exit alone.
    /// Redirecting hangs on SUCCESS: the postmaster inherits the pipe write-ends for its lifetime, and
    /// <see cref="Process.WaitForExitAsync(CancellationToken)"/> waits for redirected output to drain (dotnet/runtime#42556). The caller
    /// surfaces the -l server log through <see cref="ReadServerLogTail"/>. initdb and pg_ctl stop/status stay on <see cref="RunToolAsync"/>.
    ///
    /// <para>pg_upgrade rides this runner too (#1706), because it starts each cluster's postmaster through pg_ctl. Its diagnostics come from
    /// the log files it writes under the new data directory. The early cancelled-token check, tree kill and <paramref name="killTree"/>
    /// stand-in match <see cref="RunToolAsync"/>.</para>
    /// </summary>
    internal static async Task<int> RunDetachingToolAsync(
        string exePath,
        string arguments,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        IReadOnlyDictionary<string, string>? environment = null,
        string? workingDirectory = null,
        Action<Process>? killTree = null)
    {
        /* WaitForExitAsync does not check its token for a child that has already exited, so a cancellation
           that came before this call is checked here, before anything starts. A cancelled caller now fails
           the same way whether its child is instant or slow. */
        cancellationToken.ThrowIfCancellationRequested();

        if (!File.Exists(exePath))
        {
            throw new InvalidOperationException(
                $"{exePath} is missing — the pg-runtime directory is incomplete. Rebuild pg-runtime.zip with " +
                "Darling\\tools\\fetch-pg-runtime.ps1 and redeploy (deleting the pg-runtime directory makes the " +
                "service re-extract the zip on its next start).");
        }

        using var process = new Process();
        process.StartInfo = new ProcessStartInfo
        {
            FileName = exePath,
            Arguments = arguments,
            UseShellExecute = false,
            CreateNoWindow = true,
        };

        ApplyProcessEnvironment(process.StartInfo, environment, workingDirectory);

        if (!process.Start())
        {
            throw new InvalidOperationException($"Could not start {exePath}.");
        }

        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutSource.CancelAfter(timeout);
        try
        {
            await process.WaitForExitAsync(timeoutSource.Token);
        }
        catch (OperationCanceledException)
        {
            /* A start stuck past pg_ctl's own -w -t budget is a real failure; the tree kill
               reaps the half-started postmaster while it is still pg_ctl's child. */
            var killFellShort = KillTreeAfterWait(process, killTree);

            cancellationToken.ThrowIfCancellationRequested();
            throw new TimeoutException(
                $"{Path.GetFileName(exePath)} {arguments} did not finish within {timeout.TotalSeconds:0}s.{KillFellShortNote(killFellShort)}");
        }

        return process.ExitCode;
    }

    /// <summary>
    /// Ends a runner's child and every process it started, once the wait on the child was cancelled or timed out. <see cref="Process.Kill(bool)"/>
    /// throws several exception types in partial-kill states. None may replace the cancellation or the <see cref="TimeoutException"/> the
    /// runner throws next (#10880), so all are caught. Returns the reason a kill fell short for the timeout's message, or null when it went
    /// through or the child has exited. <paramref name="killTree"/> stands in for the tree kill in tests.
    /// </summary>
    private static string? KillTreeAfterWait(Process process, Action<Process>? killTree)
    {
        try
        {
            if (killTree is null)
            {
                process.Kill(entireProcessTree: true);
            }
            else
            {
                killTree(process);
            }

            return null;
        }
        catch (InvalidOperationException ex)
        {
            /* Also thrown when listing the tree failed before any kill, so only a child that has exited
               leaves nothing to report. */
            return ChildHasExited(process) ? null : ex.Message;
        }
        catch (AggregateException ex)
        {
            /* The inner exceptions say why a process in the tree outlived the kill. .NET puts their messages in
               the aggregate's own, so the first is added only when it is missing there. */
            var inner = ex.InnerExceptions.Count > 0 ? ex.InnerExceptions[0].Message : null;
            return inner is null || ex.Message.Contains(inner, StringComparison.Ordinal)
                ? ex.Message
                : $"{ex.Message} {inner}";
        }
        catch (Exception ex) when (ex is System.ComponentModel.Win32Exception or NotSupportedException)
        {
            return ex.Message;
        }
    }

    private static bool ChildHasExited(Process process)
    {
        try
        {
            return process.HasExited;
        }
        catch (Exception ex) when (ex is InvalidOperationException or System.ComponentModel.Win32Exception or NotSupportedException)
        {
            /* Its state cannot be read, so it is not known to have exited. */
            return false;
        }
    }

    private static string KillFellShortNote(string? killFellShort)
        => killFellShort is null ? "" : $" Ending its process tree fell short: {killFellShort}";
}
