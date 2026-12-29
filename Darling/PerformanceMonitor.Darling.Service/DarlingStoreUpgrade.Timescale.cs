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
    /* ============================ the store's TimescaleDB extension (#3908) ============================ */

    /// <summary>
    /// A database's installed TimescaleDB version, read on a session with <c>timescaledb.disable_load</c> so it works without
    /// that version's library. Null when the extension is absent. Any failure throws, because "unreadable" is not "absent".
    /// </summary>
    internal static async Task<string?> ReadTimescaleVersionUnloadedAsync(
        string ownerConnectionString, string database, CancellationToken cancellationToken)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(ownerConnectionString)
        {
            Database = database,
            Pooling = false,
            SearchPath = null,
            Options = "-c timescaledb.disable_load=on",
        }.ConnectionString;

        await using var connection = await OpenWithTransportRetryAsync(connectionString, cancellationToken);
        return await ReadExtversionAsync(connection, cancellationToken);
    }

    /// <summary>
    /// The same read on an ordinary session, whose first statement loads the installed version's library, so a successful
    /// read also proves the database opens on this runtime, which a verify must show.
    /// </summary>
    internal static async Task<string?> ReadTimescaleVersionLoadedAsync(
        string ownerConnectionString, string database, CancellationToken cancellationToken)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(ownerConnectionString)
        {
            Database = database,
            Pooling = false,
            SearchPath = null,
        }.ConnectionString;

        await using var connection = await OpenWithTransportRetryAsync(connectionString, cancellationToken);
        return await ReadExtversionAsync(connection, cancellationToken);
    }

    /// <summary>
    /// The TimescaleDB version the runtime installs by default (<c>pg_available_extensions</c>), read like
    /// <see cref="ReadTimescaleVersionUnloadedAsync"/>. Null when the runtime has no TimescaleDB.
    /// </summary>
    internal static async Task<string?> ReadTimescaleDefaultVersionUnloadedAsync(
        string ownerConnectionString, string database, CancellationToken cancellationToken)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(ownerConnectionString)
        {
            Database = database,
            Pooling = false,
            SearchPath = null,
            Options = "-c timescaledb.disable_load=on",
        }.ConnectionString;

        await using var connection = await OpenWithTransportRetryAsync(connectionString, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT default_version FROM pg_available_extensions WHERE name = 'timescaledb'", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>
    /// Gives a store the service does not own (compose or operator-run PostgreSQL) the extension update the managed runtime gets
    /// (<see cref="UpdateTimescaleQuiescedAsync"/>, #12010): an image bump moves the runtime's TimescaleDB while the extension stays
    /// at its creation version. Runs before any other session, as <see cref="UpdateTimescaleAsFirstStatementAsync"/> needs a fresh one.
    /// Silent when there is no extension, it is at or above the runtime's version, or a version cannot be compared. Throws only on
    /// cancellation. A failed version read is one Debug line, a failed update one Warning naming both versions and the manual command.
    /// <paramref name="update"/> is replaceable so a test can make it fail.
    /// </summary>
    internal static async Task UpdateExternalStoreTimescaleAsync(
        string storeConnectionString, ILogger logger, CancellationToken cancellationToken,
        Func<string, string, CancellationToken, Task>? update = null)
    {
        string installed;
        string runtime;
        string database;
        try
        {
            database = new NpgsqlConnectionStringBuilder(storeConnectionString).Database ?? string.Empty;
            if (await ReadTimescaleVersionUnloadedAsync(storeConnectionString, database, cancellationToken) is not { } installedRead)
            {
                return;
            }

            installed = installedRead;
            runtime = await ReadTimescaleDefaultVersionUnloadedAsync(storeConnectionString, database, cancellationToken) ?? string.Empty;
            if (ParseTimescaleVersion(installed) is not { } installedVersion
                || ParseTimescaleVersion(runtime) is not { } runtimeVersion
                || installedVersion >= runtimeVersion)
            {
                return;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A pooler (PgBouncer, RDS Proxy) refuses the startup options the unloaded read sends (08P01), and then
            // nothing says an update is due, so this is not a Warning on every start (#12010).
            logger.LogDebug(ex, "Could not read the store's TimescaleDB versions, so no extension update was tried (#12010).");
            return;
        }

        try
        {
            await (update ?? ((owner, db, token) => UpdateTimescaleAsFirstStatementAsync(owner, db, token)))(
                storeConnectionString, database, cancellationToken);
            var after = await ReadTimescaleVersionUnloadedAsync(storeConnectionString, database, cancellationToken);
            if (!string.Equals(after, runtime, StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"the extension reads {after ?? "(absent)"} after the update");
            }

            logger.LogInformation(
                "The store's TimescaleDB extension was updated from {From} to {To} on this start (#12010).", installed, after);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(
                "Could not update the store's TimescaleDB extension from {From} to the runtime's {To} ({Message}). The store keeps working while the runtime still ships the old version's library, and fails with 58P01 once it does not. To update it by hand, run ALTER EXTENSION timescaledb UPDATE as the first statement of a fresh psql -X session, as the extension's owner.",
                installed, runtime, ex.Message);
        }
    }

    private static Task<NpgsqlConnection> OpenWithTransportRetryAsync(string connectionString, CancellationToken cancellationToken)
        => WithTransportRetryAsync(
            async () =>
            {
                var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(connectionString));
                try
                {
                    await connection.OpenAsync(cancellationToken);
                    return connection;
                }
                catch
                {
                    await connection.DisposeAsync();
                    throw;
                }
            },
            cancellationToken);

    /* ---- the data directory's record of it ---- */

    /// <summary>
    /// The file in the data directory recording the store database's TimescaleDB version as last READ (#3908). It moves with
    /// a restored or copied store, and a cluster pg_upgrade produces starts without one.
    /// An ABSENT extension is recorded with the runtime version it was read under and means "nothing to move" only while that
    /// runtime ships.
    /// </summary>
    internal const string TimescaleRecordFileName = "darling-timescaledb.version";

    internal enum TimescaleRecordState
    {
        /// <summary>The store database's extension was read at <see cref="TimescaleRecord.Version"/>.</summary>
        Current,

        /// <summary>
        /// An update from <see cref="TimescaleRecord.Version"/> to <see cref="TimescaleRecord.PendingTo"/> started
        /// and nothing has read the result, so the store is at one of the two.
        /// </summary>
        Pending,

        /// <summary>
        /// The store database had no timescaledb extension when read under the runtime whose TimescaleDB is
        /// <see cref="TimescaleRecord.Version"/>. It carries no library requirement.
        /// </summary>
        Absent,
    }

    internal sealed record TimescaleRecord(TimescaleRecordState State, string? Version = null, string? PendingTo = null)
    {
        /// <summary>The versions the store database can be at: what a runtime must carry libraries for to open it.</summary>
        public IReadOnlyList<string> StoreVersions => State switch
        {
            TimescaleRecordState.Current => [Version!],
            TimescaleRecordState.Pending => [Version!, PendingTo!],
            _ => [],
        };

        public string Format() => State switch
        {
            TimescaleRecordState.Current => Version!,
            TimescaleRecordState.Pending => $"pending {Version} {PendingTo}",
            _ => $"absent {Version}",
        };
    }

    /// <summary>The record's one line, parsed. Null for anything malformed, which every caller treats as no record.</summary>
    internal static TimescaleRecord? ParseTimescaleRecord(string? text)
    {
        var parts = text?.Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries) ?? Array.Empty<string>();
        return parts switch
        {
            [var version] when ParseTimescaleVersion(version) is not null
                => new TimescaleRecord(TimescaleRecordState.Current, version),
            ["pending", var from, var to] when ParseTimescaleVersion(from) is not null && ParseTimescaleVersion(to) is not null
                => new TimescaleRecord(TimescaleRecordState.Pending, from, to),
            ["absent", var runtime] when ParseTimescaleVersion(runtime) is not null
                => new TimescaleRecord(TimescaleRecordState.Absent, runtime),
            _ => null,
        };
    }

    internal static TimescaleRecord? ReadTimescaleRecord(string dataDirectory)
        => ParseTimescaleRecord(ReadTrimmedOrNull(Path.Combine(dataDirectory, TimescaleRecordFileName)));

    /// <summary>Writes the record. Bookkeeping, so never a failure: one that will not write is logged and the start goes on.</summary>
    internal static void WriteTimescaleRecord(string dataDirectory, TimescaleRecord record, ILogger logger)
    {
        var path = Path.Combine(dataDirectory, TimescaleRecordFileName);
        try
        {
            File.WriteAllText(path, record.Format());
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogWarning(
                "Could not record the store's TimescaleDB state in {Path} ({Message}). The next start reads it again, at the cost of one extra start and stop of the store.",
                path, ex.Message);
        }
    }

    /// <summary>
    /// Whether this start runs the quiesced update (#3908), pure so the gate is pinned without a cluster. It runs unless the
    /// record says the store is at the runtime's version or had no extension under this same runtime.
    /// </summary>
    internal static bool NeedsQuiescedTimescaleUpdate(TimescaleRecord? record, string? bundledTimescaleVersion)
    {
        if (string.IsNullOrEmpty(bundledTimescaleVersion))
        {
            return false;
        }

        return record is not { State: TimescaleRecordState.Current or TimescaleRecordState.Absent }
            || !string.Equals(record.Version, bundledTimescaleVersion, StringComparison.Ordinal);
    }

    /* ---- what a start did to it ---- */

    internal enum TimescaleUpdateStatus
    {
        /// <summary>Nothing to report: already current, no extension, or nothing ran and nothing needed to.</summary>
        None,

        /// <summary>The extension moved to the runtime's version before the store opened.</summary>
        Updated,

        /// <summary>
        /// The update ran and did not reach the runtime's version. The store opens on the version it had, whose
        /// library the runtime carries.
        /// </summary>
        Failed,

        /// <summary>After start, the extension is not the runtime's version, and no update ran this start.</summary>
        Behind,
    }

    /// <summary>
    /// What this start did to the store database's TimescaleDB extension (#3908). Carried out of the bootstrap like
    /// <see cref="StoreUpgradeOutcome"/> but alerted separately, since a start can upgrade the major and then fail to move it.
    /// </summary>
    internal sealed record TimescaleUpdateOutcome(TimescaleUpdateStatus Status, string? From, string? To, string? Message)
    {
        public static TimescaleUpdateOutcome None { get; } = new(TimescaleUpdateStatus.None, null, null, null);
    }

    /* ---- the quiesced update ---- */

    /// <summary>
    /// Exists while a quiesced start (<see cref="UpdateTimescaleQuiescedAsync"/> or <see cref="CarryAutoConfAsync"/>'s trial)
    /// may have a server on its private port. See <see cref="StopQuiescedUpdateOrphanAsync"/>.
    /// </summary>
    internal const string QuiescedUpdateMarkerFileName = "darling-timescaledb-update.port";

    /// <summary>
    /// The quiesced start's server options. Background workers off so the scheduler cannot load the old library or run a job
    /// mid-update. Autovacuum off because its one-second naptime otherwise fires many times inside the window. Autoprewarm off (#13984)
    /// so this short start does not read the store's pages back only to stop: its page list stays for the real start.
    /// </summary>
    private const string QuiescedUpdateServerOptions =
        " -c timescaledb.max_background_workers=0 -c autovacuum=off -c pg_prewarm.autoprewarm=off";

    /// <summary>
    /// How long the quiesced start may take to accept connections. Generous, because crash recovery lands here
    /// now: this is the first start after whatever stopped the store last.
    /// </summary>
    private const int QuiescedStartWaitSeconds = 900;

    /// <summary>
    /// Moves the store's TimescaleDB extension to the runtime's version while nothing else can reach the store (#3908). The cluster
    /// starts from <paramref name="binDirectory"/> on a private loopback port with background workers and autovacuum off, each
    /// database's version is read on a session that loads nothing, one behind gets <see cref="UpdateTimescaleAsFirstStatementAsync"/>,
    /// an ordinary session verifies, and the cluster is stopped and confirmed.
    /// <para>Not after the normal start: sessions that touched the old library die on their next statement, and the pre-update step
    /// kills running jobs, which the scheduler holds in crash backoff for up to an hour.</para>
    /// <para>The STORE database (<see cref="DarlingManagedPostgres.DatabaseName"/>) decides the outcome, another database's failure is
    /// logged and ignored. A failure reverts nothing, as the runtime carries every shipped library. Never throws except on
    /// cancellation. The record is written "pending" before the store's ALTER so an interrupted start still names both versions for
    /// the rollback guard.</para>
    /// </summary>
    internal async Task<TimescaleUpdateOutcome> UpdateTimescaleQuiescedAsync(
        string binDirectory, string dataDirectory, string password, string bundledTimescaleVersion, CancellationToken cancellationToken)
    {
        var marker = Path.Combine(dataDirectory, QuiescedUpdateMarkerFileName);
        int port;
        try
        {
            port = FindFreeLoopbackPort();

            /* Without the marker, a server this start could not stop would be adopted as the store. */
            File.WriteAllText(marker, port.ToString(CultureInfo.InvariantCulture));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or System.Net.Sockets.SocketException)
        {
            _logger.LogCritical(
                "The TimescaleDB update did not start: {Message}. Nothing was touched, and the store opens on the version it has; the update is retried on the next service start.",
                ex.Message);
            return new TimescaleUpdateOutcome(
                TimescaleUpdateStatus.Failed, null, bundledTimescaleVersion,
                $"the update could not prepare its private start ({ex.Message})");
        }

        var owner = DarlingStoreConnection.WithApplicationName(
            DarlingManagedPostgres.BuildConnectionString(port, password), DarlingManagedPostgres.UpgradeApplicationName);

        string? before = null;
        try
        {
            _logger.LogInformation(
                "Checking the store's TimescaleDB against the runtime's {Version} before the store opens (#3908): starting it on private port {Port} with background workers off.",
                bundledTimescaleVersion, port);
            await StartClusterAsync(binDirectory, dataDirectory, port, cancellationToken, QuiescedUpdateServerOptions, QuiescedStartWaitSeconds);

            string? after = null;
            foreach (var database in await ListConnectableDatabasesAsync(owner, cancellationToken))
            {
                var isStore = string.Equals(database, DarlingManagedPostgres.DatabaseName, StringComparison.Ordinal);
                string? found = null;
                try
                {
                    found = await ReadTimescaleVersionUnloadedAsync(owner, database, cancellationToken);
                    if (isStore)
                    {
                        before = found;
                        after = found;
                    }

                    if (found is null || string.Equals(found, bundledTimescaleVersion, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    if (isStore)
                    {
                        WriteTimescaleRecord(
                            dataDirectory, new TimescaleRecord(TimescaleRecordState.Pending, found, bundledTimescaleVersion), _logger);
                    }

                    await UpdateTimescaleAsFirstStatementAsync(owner, database, cancellationToken);
                    var moved = await ReadTimescaleVersionLoadedAsync(owner, database, cancellationToken);
                    if (!string.Equals(moved, bundledTimescaleVersion, StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException(
                            $"TimescaleDB in database '{database}' is {moved ?? "(absent)"} after ALTER EXTENSION UPDATE, not the runtime's {bundledTimescaleVersion}");
                    }

                    if (isStore)
                    {
                        after = moved;
                    }

                    _logger.LogWarning(
                        "TimescaleDB in database '{Database}' updated {From} -> {To} before the store opened (#3908).",
                        database, found, moved);
                }
                catch (Exception ex) when (ex is not OperationCanceledException && !isStore)
                {
                    _logger.LogWarning(
                        "Could not update TimescaleDB in database '{Database}' ({Message}). It is not the store database, so the store opens regardless; '{Database}' keeps TimescaleDB {Found}, and opens only while the runtime carries that version's libraries.",
                        database, ex.Message, database, found ?? "(unread)");
                }
            }

            return before is not null && !string.Equals(before, after, StringComparison.Ordinal)
                ? new TimescaleUpdateOutcome(TimescaleUpdateStatus.Updated, before, after, null)
                : TimescaleUpdateOutcome.None;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogCritical(ex, 
                "Could not update the store's TimescaleDB from {From} to {To} ({Message}). Nothing is reverted: the store opens on the version it has, whose library the runtime carries. The update is retried on the next service start.",
                before ?? "(unread)", bundledTimescaleVersion, ex.Message);
            return new TimescaleUpdateOutcome(TimescaleUpdateStatus.Failed, before, bundledTimescaleVersion, ex.Message);
        }
        finally
        {
            /* Whatever happened, cancellation included, and whether or not the start reported success: a start
               that timed out may still have a postmaster recovering behind it. */
            if (await StopClusterConfirmedAsync(binDirectory, dataDirectory))
            {
                TryDeleteFile(marker);
            }
            else
            {
                _logger.LogCritical(
                    "The server started on private port {Port} to update TimescaleDB would not stop. {Marker} is kept, so the next start recognizes the server and stops it rather than adopting it as the store.",
                    port, marker);
            }
        }
    }

    /// <summary>
    /// Stops a server a quiesced start left on its private port when the process died or the stop failed. The marker holds the
    /// port and the postmaster must be on it (<c>postmaster.pid</c>'s fourth line), else the server is someone else's.
    /// Otherwise the normal start adopts the orphan (<c>pg_ctl status</c> answers "running" on any port) and defers every
    /// runtime update. Returns false only when such an orphan will not stop.
    /// </summary>
    internal async Task<bool> StopQuiescedUpdateOrphanAsync(string binDirectory, string dataDirectory)
    {
        var marker = Path.Combine(dataDirectory, QuiescedUpdateMarkerFileName);
        var markedPort = ReadTrimmedOrNull(marker);
        if (markedPort is null)
        {
            return true;
        }

        if (string.Equals(TryReadPostmasterPort(dataDirectory), markedPort, StringComparison.Ordinal))
        {
            _logger.LogWarning(
                "Found the store on private port {Port}, where a quiesced start (TimescaleDB update or auto.conf trial) this service started left it. Stopping it before the normal start.",
                markedPort);
            if (!await StopClusterConfirmedAsync(binDirectory, dataDirectory))
            {
                return false;
            }
        }

        TryDeleteFile(marker);
        return true;
    }

    /// <summary>The port a <c>postmaster.pid</c> records (its fourth line), or null when there is no readable file.</summary>
    internal static string? TryReadPostmasterPort(string dataDirectory)
    {
        try
        {
            using var stream = new FileStream(
                Path.Combine(dataDirectory, "postmaster.pid"), FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            using var reader = new StreamReader(stream);
            for (var line = 1; ; line++)
            {
                var text = reader.ReadLine();
                if (text is null)
                {
                    return null;
                }

                if (line == 4)
                {
                    return text.Trim();
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>
    /// Stops the cluster on <paramref name="dataDirectory"/> and CONFIRMS it is down: fast, then immediate, and
    /// <c>pg_ctl status</c> must answer 3. Never throws. A runtime directory moves under a live postmaster on Windows, and a
    /// postmaster left on a private port is adopted by the next start, which cannot reach it.
    /// </summary>
    private async Task<bool> StopClusterConfirmedAsync(string binDirectory, string dataDirectory)
    {
        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
        foreach (var mode in new[] { "fast", "immediate" })
        {
            if (await IsStoppedAsync())
            {
                return true;
            }

            try
            {
                var (exitCode, output) = await DarlingManagedPostgres.RunToolAsync(
                    pgCtl, $"stop -D \"{dataDirectory}\" -m {mode} -w -t 120", s_toolTimeout, CancellationToken.None);
                if (exitCode != 0)
                {
                    _logger.LogWarning(
                        "pg_ctl stop -m {Mode} reported exit code {ExitCode}: {Output}",
                        mode, exitCode, DarlingToolExitCode.FormatOutput(output, exitCode));
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning("pg_ctl stop -m {Mode} failed: {Message}", mode, ex.Message);
            }
        }

        return await IsStoppedAsync();

        async Task<bool> IsStoppedAsync()
        {
            try
            {
                var (exitCode, _) = await DarlingManagedPostgres.RunToolAsync(
                    pgCtl, $"status -D \"{dataDirectory}\"", s_toolTimeout, CancellationToken.None);
                return exitCode == 3;
            }
            catch (Exception)
            {
                return false;
            }
        }
    }

    /// <summary>
    /// The store's TimescaleDB after the normal start (#3908): read on an ordinary session, recorded, and settled into this
    /// start's report. The record is written from what was READ, so a stale one corrects itself. Never throws except on cancellation.
    /// </summary>
    internal async Task<(TimescaleUpdateOutcome Outcome, string? Installed)> VerifyTimescaleAfterStartAsync(
        string ownerConnectionString,
        string dataDirectory,
        string bundledTimescaleVersion,
        TimescaleUpdateOutcome quiesced,
        CancellationToken cancellationToken)
    {
        string? installed;
        try
        {
            installed = await ReadTimescaleVersionLoadedAsync(ownerConnectionString, DarlingManagedPostgres.DatabaseName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogCritical(ex, 
                "Could not read the store's TimescaleDB version after start ({Message}). The store is running; check its extension with SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'.",
                ex.Message);
            return (quiesced, null);
        }

        if (installed is null)
        {
            /* Recorded under this runtime (see TimescaleRecordFileName), so the next start on it has nothing to
               read, and the first start after a runtime change reads it again. */
            WriteTimescaleRecord(dataDirectory, new TimescaleRecord(TimescaleRecordState.Absent, bundledTimescaleVersion), _logger);
            return (TimescaleUpdateOutcome.None, null);
        }

        WriteTimescaleRecord(dataDirectory, new TimescaleRecord(TimescaleRecordState.Current, installed), _logger);

        if (string.Equals(installed, bundledTimescaleVersion, StringComparison.Ordinal))
        {
            if (quiesced.Status != TimescaleUpdateStatus.Failed)
            {
                return (quiesced, installed);
            }

            /* A reported failure, and yet the store is current: either its ALTER committed and a later step
               failed (an update that landed), or the step failed before it read anything and the store was
               already current (nothing moved). Neither is anything to alert on, and the log says which. */
            if (quiesced.From is not null && !string.Equals(quiesced.From, installed, StringComparison.Ordinal))
            {
                _logger.LogWarning(
                    "The TimescaleDB update reported a failure after its ALTER committed ({Message}); the store is on {Installed}, the runtime's version, so the update {From} -> {Installed} landed.",
                    quiesced.Message, installed, quiesced.From, installed);
                return (quiesced with { Status = TimescaleUpdateStatus.Updated, To = installed, Message = null }, installed);
            }

            _logger.LogInformation(
                "The store's TimescaleDB is already {Installed}, the runtime's version; the update step that failed ({Message}) had nothing to move.",
                installed, quiesced.Message);
            return (TimescaleUpdateOutcome.None, installed);
        }

        if (quiesced.Status == TimescaleUpdateStatus.Failed)
        {
            return (quiesced with { From = installed }, installed);
        }

        _logger.LogCritical(
            "The store's TimescaleDB is {Installed}, but this runtime ships {Bundled}, and no update ran this start. It moves the next time this service starts the store itself, before anything can connect; a server started by something else, or one this service adopted, keeps this version until then.",
            installed, bundledTimescaleVersion);
        return (new TimescaleUpdateOutcome(TimescaleUpdateStatus.Behind, installed, bundledTimescaleVersion, null), installed);
    }

    /// <summary>
    /// Whether the shipped package cannot open this store's TimescaleDB (#3908's rollback guard). The record names the versions
    /// the store can be at, and a package missing either library for one would take the store down with no alert able to say
    /// why. Refusing keeps the runtime that opened the store and does not write the stamp, so the refusal repeats. No record abstains.
    /// </summary>
    private bool PackageCannotLoadStore(string dataDirectory, string runtimeZipPath)
    {
        var missing = MissingTimescaleLibraries(dataDirectory, runtimeZipPath);
        if (missing.Count == 0)
        {
            return false;
        }

        var record = ReadTimescaleRecord(dataDirectory)!;
        var carried = TryReadZipTimescaleLibraryVersions(runtimeZipPath);

        _logger.LogWarning(
            "Keeping the extracted Postgres runtime instead of the shipped one at {Zip}: this store's TimescaleDB is {Store} (recorded in {Record}), and the package has no libraries for {Missing} (it carries {Carried}), so it could not open the store. This is what installing an older release over a newer one looks like. The runtime on disk, which opened the store last, stays until a package that carries TimescaleDB {Missing} ships.",
            runtimeZipPath,
            string.Join(" or ", record.StoreVersions),
            Path.Combine(dataDirectory, TimescaleRecordFileName),
            string.Join(" and ", missing),
            carried.Count == 0 ? "none" : string.Join(", ", carried),
            string.Join(" and ", missing));
        return true;
    }

    /// <summary>
    /// The store's recorded TimescaleDB versions that <paramref name="runtimeZipPath"/> has no libraries for (#3908). Empty when
    /// there is no record. Shared by the swap refusal and the first-extraction guard.
    /// </summary>
    internal static IReadOnlyList<string> MissingTimescaleLibraries(string dataDirectory, string runtimeZipPath)
    {
        var record = ReadTimescaleRecord(dataDirectory);
        if (record is null || record.StoreVersions.Count == 0)
        {
            return [];
        }

        var carried = TryReadZipTimescaleLibraryVersions(runtimeZipPath);
        var missing = new List<string>();
        foreach (var version in record.StoreVersions)
        {
            if (!carried.Contains(version, StringComparer.Ordinal))
            {
                missing.Add(version);
            }
        }

        return missing;
    }

    /// <summary>
    /// What the bridge does to one database's extension before pg_upgrade (#3908). <see cref="Needed"/> false: the new runtime
    /// carries the installed version's libraries. Otherwise <see cref="Target"/> is the version to move it to, or null when none
    /// exists and the upgrade cannot proceed.
    /// </summary>
    internal sealed record TimescaleBridgePlan(bool Needed, string? Target);

    /// <summary>
    /// The bridge decision, pure (#3908). The one version the OLD runtime can update to is its own default, since a version it
    /// merely carries has no update scripts. It is the target when above the installed version and the new runtime carries it.
    /// </summary>
    internal static TimescaleBridgePlan PlanTimescaleBridge(
        string installed, IReadOnlyCollection<string> newRuntimeLibraries, string? oldRuntimeDefaultVersion)
    {
        if (newRuntimeLibraries.Contains(installed, StringComparer.Ordinal))
        {
            return new TimescaleBridgePlan(false, null);
        }

        var target = ParseTimescaleVersion(oldRuntimeDefaultVersion);
        var floor = ParseTimescaleVersion(installed);
        var reachable = target is not null
            && (floor is null || target > floor)
            && newRuntimeLibraries.Contains(oldRuntimeDefaultVersion!, StringComparer.Ordinal);

        return new TimescaleBridgePlan(true, reachable ? oldRuntimeDefaultVersion : null);
    }

    /// <summary>
    /// Retries <paramref name="action"/> on a TRANSPORT fault only (#2185), the classification
    /// <c>OpenProbedMaintenanceConnectionAsync</c> uses. Callers wrap only a connection OPEN, so a retry never repeats a
    /// statement. A PostgreSQL error propagates at once.
    /// </summary>
    private static async Task<T> WithTransportRetryAsync<T>(Func<Task<T>> action, CancellationToken cancellationToken)
    {
        const int attempts = 6;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await action();
            }
            catch (Exception ex) when (attempt < attempts && PostgresTransportFault.IsTransportFault(ex))
            {
                await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken);
            }
        }
    }

    /// <summary>A loopback TCP port nothing is listening on right now, for a cluster only this process will use.</summary>
    internal static int FindFreeLoopbackPort()
    {
        var listener = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
        finally
        {
            listener.Stop();
        }
    }
}
