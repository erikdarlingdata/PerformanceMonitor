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

    /// <summary>The refusal when a server a quiesced start (TimescaleDB update or auto.conf trial) left running
    /// on its private port will not stop (#3908, #4280).</summary>
    private string QuiescedOrphanMessage(string binDirectory)
        => $"The store at {_dataDirectory} is running on a private port, left there by a quiesced start (a TimescaleDB update or an auto.conf carry-forward trial) this service started, and it would not stop. " +
           $"Stop it with \"{Path.Combine(binDirectory, "pg_ctl.exe")}\" stop -D \"{_dataDirectory}\" -m immediate, then restart the service. The store's data is not affected.";

    [SupportedOSPlatform("windows")]
    private string PreviousRuntimeHint()
        => Path.Combine(DarlingStoreUpgrade.PreviousRuntimeRootFor(_runtimeRoot), "pgsql");

    /// <summary>
    /// <see cref="RunToolAsync"/> for a step of the bootstrap: a held program file throws a failure the bootstrap retries
    /// (#14080). The major upgrade calls <see cref="RunToolAsync"/> itself, because it reverts on any failed tool.
    /// </summary>
    private static async Task<(int ExitCode, string Output)> RunBootstrapToolAsync(
        string exePath, string arguments, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var result = await RunToolAsync(exePath, arguments, timeout, cancellationToken);
        if (DarlingToolExitCode.IsFileHeld(result.ExitCode))
        {
            throw new ManagedStoreStartException(
                $"{Path.GetFileName(exePath)} could not run (exit code {DarlingToolExitCode.Describe(result.ExitCode)})." +
                DarlingToolExitCode.Diagnose(result.ExitCode, exePath),
                mayPass: true);
        }

        return result;
    }

    /// <summary>The bundled runtime's PostgreSQL major, from the binaries themselves rather than from a
    /// manifest that could disagree with what is on disk. The probe's exit code rides out alongside it
    /// (#2186): when the answer is "unidentifiable", that code is the ONLY evidence of why, and the
    /// refusal that consumes it used to have to assert the reason instead of showing it.</summary>
    [SupportedOSPlatform("windows")]
    internal static async Task<(int? Major, int ExitCode)> ReadRuntimeMajorAsync(string binDirectory, CancellationToken cancellationToken)
    {
        var (exitCode, output) = await RunBootstrapToolAsync(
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
    internal async Task<bool> IsRunningAsync(string binDirectory, CancellationToken cancellationToken)
    {
        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
        var (exitCode, output) = await RunBootstrapToolAsync(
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
    /// #11691: called when <c>pg_ctl start -w</c> ended without a ready server. When the postmaster is alive and still
    /// starting (crash recovery outlasts the pg_ctl wait), ownership is taken (<paramref name="setOwned"/>(true) before the
    /// first wait, so a cancelled wait keeps it) and this waits with no cap while it lives, logging every
    /// <paramref name="logInterval"/>.
    /// <para>A postmaster already ready at the first look finished after pg_ctl's last poll, so it is taken. True when
    /// ready. False when there was no live postmaster or it exited (<paramref name="setOwned"/>(false) then). A cancelled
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
    /// Attempts and pause for the first store interaction after a server start.
    /// <para><c>pg_ctl -w</c> returns once connections are accepted, but on Windows each backend must re-reserve the
    /// shared-memory region at the postmaster's address (error 487, #1559). Losing that race gives Npgsql a connection that
    /// authenticates and then dies on its first query.</para>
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
