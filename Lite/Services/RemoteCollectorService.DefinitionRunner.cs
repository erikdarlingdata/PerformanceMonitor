/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /// <summary>Replaces the Azure per-database list lookup. Null in production.</summary>
    internal Func<ServerConnection, CancellationToken, Task<List<string>>>? AzureDatabaseListOverrideForTests { get; set; }

    /// <summary>Throws from directly before a database's store write, on both per-database paths. Null in production.</summary>
    internal Action<string>? PerDatabaseWriteFaultForTests { get; set; }

    /// <summary>The same fault for a run that is stored in one write: asked for each database the write holds.</summary>
    private void InvokePassWriteFaultForTests(List<string> databases)
    {
        if (PerDatabaseWriteFaultForTests is { } fault)
        {
            databases.ForEach(fault);
        }
    }

    /* #13667: each database's last session rows, for a pass that did not read every database. */
    private readonly PassRowMemory _passRowMemory = new();

    /// <summary>The clock a pass budget is measured on. Null in production: the system clock.</summary>
    internal TimeProvider? PassBudgetClockForTests { get; set; }

    /* #13661: the last database a pass started before its budget ran out, per (server, collector). In memory: a restart
       begins at the first database. Darling's twin is DarlingCollectorRunner._passResumeAfter. */
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(int ServerId, string Collector), string> _passResumeAfter = new();

    /// <summary>Supplies a database's reader instead of a live connection. Null in production.</summary>
    internal Func<string, CollectorQuery, DbDataReader>? AzureDatabaseReaderOverrideForTests { get; set; }

    /// <summary>
    /// Supplies the primary reader of the server-wide single-query path instead of a live connection (#5320, the twin of
    /// <see cref="AzureDatabaseReaderOverrideForTests"/>), and the enumeration and per-item readers of the enumerated arm (#5813).
    /// Null in production.
    /// </summary>
    internal Func<CollectorQuery, DbDataReader>? ServerReaderOverrideForTests { get; set; }

    /// <summary>
    /// One Azure database's open connection, command and reader, disposed in that order. The command and connection are null
    /// when a test supplied the reader.
    /// </summary>
    private sealed class AzureDatabaseRead(DbDataReader reader, DbCommand? command, DbConnection? connection) : IDisposable
    {
        public DbDataReader Reader { get; } = reader;

        public void Dispose()
        {
            Reader.Dispose();
            command?.Dispose();
            connection?.Dispose();
        }
    }

    private async Task<AzureDatabaseRead> OpenAzureDatabaseReadAsync(
        ServerConnection server, string databaseName, CollectorQuery plan, int commandTimeout, CancellationToken cancellationToken, bool retriesOwnDatabase = false)
    {
        if (AzureDatabaseReaderOverrideForTests is { } readerOverride)
        {
            return new AzureDatabaseRead(readerOverride(databaseName, plan), null, null);
        }

        /* The registration's own database is the whole server here (#13661), so its open keeps the server's retry and connect place. */
        var connection = retriesOwnDatabase && string.Equals(server.DatabaseName, databaseName, StringComparison.OrdinalIgnoreCase)
            ? await CreateConnectionAsync(server, cancellationToken)
            : await OpenAzureDatabaseConnectionAsync(server, databaseName, cancellationToken);
        try
        {
            var command = CreateCollectorCommand(plan, connection, commandTimeout);
            try
            {
                var reader = await command.ExecuteReaderAsync(cancellationToken);
                return new AzureDatabaseRead(reader, command, connection);
            }
            catch
            {
                command.Dispose();
                throw;
            }
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    /// <summary>The <c>collection_log</c> status of a run the app's close cut off. It is history only, never a last run (#14060).</summary>
    internal const string CancelledStatus = "CANCELLED";

    /// <summary>
    /// Runs a shared collector definition (PerformanceMonitor.Collectors) against one server. The SQL phase and the storage phase
    /// (appender write with the standard prefix columns) are timed separately (#1180).
    /// </summary>
    internal async Task<int> RunCollectorDefinitionAsync<TRow>(
        ICollectorDefinition<TRow> definition,
        ServerConnection server,
        CancellationToken cancellationToken)
    {
        var serverId = GetServerId(server);
        /* #3936: nudged forward (by, in practice, a handful of ticks) rather than a bare DateTime.UtcNow
           when it would collide with this SAME (server, collector) pair's last stamp — see
           CollectionTimeClock's own remarks for the run-overlap and clock-resolution cases that used to
           store two different snapshots under one collection_time, making "the newest reading" ambiguous
           for every reader downstream. Darling's twin is DarlingCollectorRunner.RunAsync. */
        var collectionTime = CollectionTimeClock.NextStrictlyAfter(serverId, definition.Name, DateTime.UtcNow);
        /* #12648: a Query Store run writes one batch per database under one stamp. Its stamp is in flight from here to every exit of
           this method, so a read bounded by the newest stamp leaves it out until the last batch has landed. */
        using var inFlight = string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
            ? _duckDb.QueryStoreRuns.Enter(serverId, collectionTime)
            : null;

        /* This server's slot, not a shared field: servers collect in parallel (see RunTelemetry). */
        var telemetry = TelemetryFor(serverId);
        telemetry.SqlMs = 0;
        telemetry.StorageMs = 0;
        telemetry.ResetNote();
        telemetry.Fanout = null;

        /* The per-database rollup (#2472), fed by both fan-out shapes — the Azure per-database connection
           loop and the enumeration driver's onItemComplete hook — through the same shared accumulator the
           Darling runner uses, so the two SKUs cannot come to disagree about what a slow database is. */
        var fanout = new FanoutCostAccumulator();

        var status = _serverManager.GetConnectionStatus(server.Id);
        var target = new CollectorTargetInfo
        {
            IsAzureSqlDb = status.SqlEngineEdition == 5,
            IsAzureManagedInstance = status.SqlEngineEdition == 8,
            IsAwsRds = status.IsAwsRds,
            IsAwsRdsWebOrExpress = status.IsAwsRdsWebOrExpress,
            IsCloudSql = status.IsCloudSql,
            SqlMajorVersion = status.SqlMajorVersion,
            HasMsdbAccess = status.HasMsdbAccess,
        };

        /* Some collectors don't exist on some targets (e.g. ring buffers on Azure SQL DB) —
           skip the cycle entirely, matching the original hand-rolled collectors. */
        if (!CollectorCatalog.AppliesTo(definition, target))
        {
            return 0;
        }

        /* An interactive sign-in gets no background connection check, so its value can predate a restart and counts as unknown. */
        var isHadrEnabled = AuthenticationTypes.RequiresInteractiveSignIn(server.AuthenticationType) ? null : status.IsHadrEnabled;
        if (AlwaysOnOffRule.AnswerIsKnownEmpty(definition.Name, isHadrEnabled, target))
        {
            return 0;
        }

        /* Watermark = the host store's latest already-collected value of the definition's time
           column (Darling reads Postgres here instead) — feeds server-side filters + client dedup. */
        DateTime? watermark;
        var watermarkFromUtcColumn = false;
        if (definition.WatermarkColumn is null)
        {
            watermark = null;
        }
        else if (definition.UtcWatermarkColumn is null)
        {
            watermark = await GetLastCollectedTimeAsync(serverId, definition.TargetTable, definition.WatermarkColumn, cancellationToken);
        }
        else
        {
            /* #3778: a definition with a UTC twin beside its watermark column (cpu_utilization's sample_time_utc
               beside the server-LOCAL sample_time) gets the pair read in one round trip and the FRAME of what
               came back, so its dedup compares like with like: the twin where the store has one, the local
               stamp until the first post-upgrade run has stored one. Its own method rather than a parameter on
               the read above, so every other definition's watermark SQL is the byte-identical string it was
               (TimeHonestyRungTests pins the branch and both reads). Mirrors Darling's runner. */
            (watermark, watermarkFromUtcColumn) = await GetLastCollectedTimeWithFrameAsync(
                serverId, definition.TargetTable, definition.WatermarkColumn, definition.UtcWatermarkColumn, cancellationToken);
        }

        /* Numeric (bigint) watermark = the host store's latest already-collected value of the definition's
           monotonic identity column (job_history's instance_id) — the bigint twin of the timestamp watermark
           above, for exact-and-complete dedup that survives server-side purges. Null for every collector that
           declares no numeric watermark (the common case), so no extra query runs for them. */
        long? numericWatermark = definition.NumericWatermarkColumn is null
            ? null
            : await GetLastCollectedInstanceIdAsync(serverId, definition.TargetTable, definition.NumericWatermarkColumn, cancellationToken);

        /* Only when the watermark came back null (hot store empty): tell a TRUE first run from a store merely
           emptied by archival, so a definition like default_trace_events doesn't re-scan source data already
           in the parquet archive (CollectorContext.HasCollectedBefore). Skipped in the common (non-null
           watermark) path — no extra query. */
        bool hasCollectedBefore = definition.WatermarkColumn is not null
            && watermark is null
            && await HasPriorCollectorSuccessAsync(serverId, definition.Name, cancellationToken);

        /* Per-server state the definition declared keys for — the watermark's sibling for facts no MAX()
           over the collected rows can produce (default_trace_events' last-seen trace FILE, #1962). No
           declared keys (every other collector) means no query runs. */
        var collectorState = definition.StateKeys.Count == 0
            ? null
            : await GetCollectorStateAsync(serverId, definition.Name, cancellationToken);

        /* #2312: the open-interval refresh stamps, HOST-owned under their own state owner — the same
           pattern as Darling's plan/text watermarks: the definition cannot declare these keys (one per
           DATABASE, only known at runtime). Read unconditionally for query_store and merged into the
           same flat State; a store predating this owner has no rows, and absent keys read as "include
           the open interval", which is today's behavior exactly. */
        if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
        {
            /* #9359: the clamp memory a previous process stored, before any clamp decision of this server. */
            await SeedQueryStoreClampReportsAsync(serverId, cancellationToken);

            var openIntervalState = await GetCollectorStateAsync(
                serverId, QueryStoreOpenIntervalState.StateCollectorName, cancellationToken);

            if (openIntervalState is { Count: > 0 })
            {
                var merged = new Dictionary<string, string>(StringComparer.Ordinal);
                if (collectorState is not null)
                {
                    foreach (var entry in collectorState)
                    {
                        merged[entry.Key] = entry.Value;
                    }
                }

                foreach (var entry in openIntervalState)
                {
                    merged[entry.Key] = entry.Value;
                }

                collectorState = merged;
            }
        }

        /* #2188: retire the per-database state rows of databases that no longer exist. Lite's backfill
           worker writes done: and hole: per database and only ever deletes a hole it SERVICES or expires,
           so a dropped database's markers were kept forever — the same defect as Darling's watermark rows,
           in Lite's own collector_state. Same trigger and same placement as Darling's, before the state
           load, so the two hosts cannot drift on when they prune.

           Gated on the SAME AppliesTo that decides whether database_states is collected at all: on Azure
           SQL DB there is no snapshot by design, so this would otherwise be a guaranteed no-op every cycle
           and #2191's boundary would be emergent rather than stated. */
        if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
            && DatabaseStateCollector.Instance.AppliesTo(target))
        {
            await PruneOrphanedQueryStoreDatabaseStateIfDueAsync(serverId, cancellationToken);
        }
        else if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
                 && target.IsAzureSqlDb)
        {
            /* #2191's boundary, now crossable. Azure SQL DB has no database_states snapshot by design, which
               is why the arm above states it as a no-op — but after #2220 a registration that names a database
               sweeps only that database, so its one legitimate key is the connection string's own catalog. A
               registration naming NO database is still skipped: it is a registration of the logical SERVER,
               and a single-name prune there would delete every live watermark it has. */
            var ownDatabase = new SqlConnectionStringBuilder(
                _serverManager.CredentialResolver.GetConnectionString(server)).InitialCatalog;
            if (AzureSweepScope.OwnDatabaseOrEmpty(ownDatabase).Count > 0)
            {
                await PruneForeignQueryStoreDatabaseStateAsync(serverId, ownDatabase, cancellationToken);
            }
        }

        /* #8146, #13667: the deadlocks collector (no ring-buffer loss accounting for a logical-server registration) and the session collector (the time of
           its first run over all databases) read this flag. The catalog is the one the connection string gets (ServerConnection.BuildConnectionString: DatabaseName, else
           master), read off the server itself: the credential resolver throws for an unconfirmed host, and that must not fail every
           collector's run. */
        var registeredAsLogicalServer = target.IsAzureSqlDb
            && (string.Equals(definition.Name, DeadlocksCollector.Instance.Name, StringComparison.Ordinal)
                || string.Equals(definition.Name, SessionStatsCollector.Instance.Name, StringComparison.Ordinal))
            && AzureSweepScope.IsLogicalServerRegistration(
                target, string.IsNullOrWhiteSpace(server.DatabaseName) ? "master" : server.DatabaseName);

        var context = new CollectorContext
        {
            AzureRegistrationIsLogicalServer = registeredAsLogicalServer,
            RingBufferMaxEvents = App.XeRingBufferMaxEvents,
            ServerId = serverId,
            ServerName = GetServerNameForStorage(server),
            CollectionTime = collectionTime,
            Deltas = _deltaCalculator,
            Target = target,
            Watermark = watermark,
            WatermarkFromUtcColumn = watermarkFromUtcColumn,
            NumericWatermark = numericWatermark,
            HasCollectedBefore = hasCollectedBefore,
            State = collectorState ?? CollectorContext.NoState,
            IgnoredWaitTypes = _ignoredWaitTypes.Value,
            ExcludedDatabases = server.ExcludedDatabases?.ToArray() ?? Array.Empty<string>(),
            PerfmonCounterOverride = GetPerfmonCounterOverride(),
            /* #4961: the long-query definition reads this install's own session, so its context carries the name. */
            LongQuerySessionName = definition is LongQueryCompletionsCollector ? LongQuerySessionName() : null,
            /* #9895: the client-timeout read names this install's own session on every engine; the Azure per-database loop sets it again, to the same name. */
            AlwaysOnSessionName = definition is AttentionCollector ? AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.Attention) : null,
            /* #9529: only query_snapshots reads it. The scheduled run reuses the plans it holds. The live snapshot
               button builds its own command with no context, so it holds nothing and fetches under the cap. */
            SnapshotPlanCache = _snapshotPlanCache,
        };

        if (definition is AgentPermissionSnapshotsCollector)
        {
            context.AgentIdentities = await new PerformanceMonitorLite.Database.AgentIdentityStore(_duckDb).ReadForServerAsync(serverId);
        }

        /* Two accumulators, not one contiguous read-then-write pair: the enumeration and Azure paths now
           FLUSH each database's rows before reading the next (#1556), so SQL and storage slices interleave.
           The telemetry slot's SqlMs / StorageMs stay the #1180 fetch/store split — now sums of
           interleaved slices. */
        long sqlMs = 0;
        long storageMs = 0;
        var rowsWritten = 0;
        /* #13785: the databases of an enumerated run and those it read. Both stay empty when one statement reads the server. */
        IReadOnlyList<string> itemsListed = [];
        IReadOnlyList<string> itemsRead = [];

        if (definition.RunsPerDatabase(context.Target))
        {
            /* Azure SQL DB scopes some DMVs to the connected database — run the query once per
               database, skipping (and debug-logging) databases that error, matching the original
               hand-rolled collectors.

               Definitions with a database-scoped watermark (the XE ring-buffer collectors, whose
               per-database sessions dispatch independently) get the query rebuilt per database
               against that database's own newest already-collected value — the single server-wide
               watermark would let one busy database's newer event silence another database's older
               event still sitting in its ring buffer. Everything else keeps the build-once plan. */
            var plan = definition.PerDatabaseWatermarkColumn is null || definition.WatermarkColumn is null
                ? definition.BuildQuery(context)
                : null;
            var commandTimeout = definition.CommandTimeoutSecondsOverride ?? CommandTimeoutSeconds;
            var databases = AzureDatabaseListOverrideForTests is { } databaseListOverride
                ? await databaseListOverride(server, cancellationToken)
                : await GetAzureDatabaseListAsync(server, cancellationToken);

            /* A logical server lists master beside its user databases. A collector that skips master takes it out first
               and does not count it as listed: the note below speaks of user databases, and a list of master alone has
               none to blame it on (#4961). A collector that skips the databases monitored as their own servers leaves
               them to those registrations. Mirrors Darling. */
            var listedDatabaseCount = databases.Count;

            /* #6312: an XE read (attention, blocked_process_report, long_query_completions) is of a database-scoped session, which an
               Azure SQL Database master cannot host. Reading it answered "XE session is not running" on every sweep and
               counted master as a failed database, so a healthy server carried a failure note and a real failure hid
               behind it. Mirrors Darling. */
            if (definition.SkipsMasterDatabase)
            {
                databases = AzureSweepScope.WithoutMaster(databases);
                listedDatabaseCount = databases.Count;
            }

            if (definition.SkipsSeparatelyMonitoredDatabases)
            {
                databases = WithoutSeparatelyMonitoredDatabases(server, databases);
            }

            /* #4961: a list with nothing left to read used to record SUCCESS, 0 rows and no note, which reads as
               "nothing ran". The note names why nothing was read (every user database monitored as its own server,
               or every database excluded). The status stays SUCCESS: nothing failed. It is held here and merged
               into the assignment that follows the loop, because that assignment is unconditional and would erase
               a note put on the telemetry now. Lite has no database scope. Mirrors Darling. */
            var emptyListNote = EmptyDatabaseListNote.For(
                listedDatabaseCount,
                databases.Count,
                definition.SkipsSeparatelyMonitoredDatabases,
                exclusionsConfigured: server.ExcludedDatabases is { Count: > 0 },
                databaseScoped: false);

            var attempted = 0;
            var failed = 0;
            Exception? firstFailure = null;

            /* #2623: the names, not just the count. A partial loss composes a note naming which databases
               were skipped, because the count alone does not tell an operator whether the ONE database
               that matters is in the collected set or the skipped one. Mirrors Darling. */
            var failedDatabases = new List<string>();

            /* #10202: the grant probe's accounting. master's missing grant is not a failed database, and the run is all-failed
               when every user database lacks it. Mirrors Darling. */
            var grantFanout = new AzureGrantFanout(SqlErrorNumbersOf);

            /* #1875: this path reads the trailing probe-failure set once PER DATABASE, so the note and the
               log cap are decided for the cycle after the loop rather than inside it — see
               CycleProbeFailures for why neither generalizes from the single-read plain path. */
            var cycleProbeFailures = new CycleProbeFailures(CollectorTargetInfo.ServiceWithoutConnectAnyDatabase(context.Target));

            /* One DuckDB connection for the whole body; one appender per database on it, or one per run (StoresPassAsOneBatch) (disposing an
               appender flushes that database — commit-1..N-1 semantics on abort). */
            using var duckConnection = _duckDb.CreateConnection();
            await duckConnection.OpenAsync(cancellationToken);

            /* #9359: the stored clamp entry changes the landed databases call for, written once after the loop. */
            var azureLandedChanges = new List<QueryStoreLandedChange>();

            /* #13661: a definition with a pass budget stops starting databases once it is spent, and the next pass
               starts after the last one read. Mirrors Darling. */
            var passKey = (serverId, definition.Name);
            var passBudget = definition.PassWallClockBudget is { } passSpan ? new PassBudget(passSpan, PassBudgetClockForTests) : null;
            if (passBudget is not null)
            {
                _passResumeAfter.TryGetValue(passKey, out var resumeAfter);
                databases = PassBudget.ResumeOrder(databases, resumeAfter);
            }

            string? lastStarted = null;
            string? passNote = null;
            List<TRow>? passRows = definition.StoresPassAsOneBatch ? [] : null;
            var passReached = new List<string>();
            var passRowsByDatabase = passRows is not null && definition.CompletesPartialPass
                ? new Dictionary<string, List<TRow>>(StringComparer.OrdinalIgnoreCase)
                : null;
            var passStarted = new List<string>();

            var newestQueryStoreRun = new NewestQueryStoreRun();
            foreach (var databaseName in databases)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (lastStarted is not null && passBudget is { Spent: true })
                {
                    passNote = PassBudget.StopNote(passBudget.BudgetSeconds, attempted, databases.Count);
                    break;
                }

                lastStarted = databaseName;
                passStarted.Add(databaseName);
                attempted++;
                grantFanout.Attempted(databaseName);

                /* #2150: THE path the field report is on — Azure SQL DB collects query_store per database
                   here, not through the enumerated driver, so the wall-clock ceiling has to be applied on
                   both. Null for every collector that declares none, in which case dbToken IS
                   cancellationToken and this loop is byte-for-byte what it was. Darling's twin is the same
                   shape in DarlingCollectorRunner. */
                using var dbBudget = EnumeratedCollectorDriver.StartItemBudget(
                    definition.PerItemWallClockBudget, cancellationToken);
                var dbToken = dbBudget?.Token ?? cancellationToken;

                /* #2312: this database's open-interval stamp, staged at decision time and landed only
                   after its read and flush succeed — per iteration, so a fault cannot leak a stamp
                   into a sibling database's landing. Mirrors Darling. */
                string? stagedOpenIntervalStamp = null;
                /* #9088: the raw watermark this database's cycle clamped, landed in _queryStoreClampReports only
                   once its read and flush succeed. Mirrors Darling. */
                DateTime? stagedClampRaw = null;

                /* The definition's own per-item staged state (CollectorContext.StagedItemState), cleared per
                   iteration so a fault cannot leak this database's staged cursor into a sibling's landing.
                   It lands below, after this database's flush, and nowhere else. Mirrors Darling. */
                context.DropStagedItemState();

                /* #5813 review: hoisted so the catch arms can fold a failed database's SQL slice into sqlMs, as the
                   enumerated driver's finally does for every item. The fan-out counts that database (a timed-out one
                   at the budget's milliseconds), so leaving its SQL time out would put the item count and
                   sql_duration_ms on different denominators, the #2472 shape. Null means the fault came before the
                   timed region; sliceFolded means the straight path already added it. Mirrors Darling. */
                Stopwatch? sqlSlice = null;
                var sliceFolded = false;
                try
                {
                    /* The authoritative database_name for XE rows read on this path — see
                       CollectorContext.CurrentDatabaseName. */
                    context.CurrentDatabaseName = databaseName;

                    /* #4961: the deadlock and blocked-process reads name the session the ensure chose for THIS database, so
                       the name is set per database, beside the database name. Every other definition leaves it null. */
                    context.AlwaysOnSessionName = definition switch
                    {
                        DeadlocksCollector => AlwaysOnReadSessionName(server, databaseName, AlwaysOnXeSessionKind.Deadlock),
                        BlockedProcessReportCollector => AlwaysOnReadSessionName(server, databaseName, AlwaysOnXeSessionKind.BlockedProcess),
                        AttentionCollector => AlwaysOnReadSessionName(server, databaseName, AlwaysOnXeSessionKind.Attention),
                        _ => null,
                    };

                    var dbPlan = plan;
                    if (dbPlan is null)
                    {
                        /* Null (no rows for this database yet, or for query_store no skipped range) falls back to the definition's
                           documented first-run window, per database. No clamp is applied HERE because
                           this branch also serves the XE ring-buffer collectors (deadlocks / BPR),
                           where flooring a stale watermark would WRONGLY truncate legitimate catch-up
                           — those sources roll past the catch-up horizon on their own. query_store also
                           branch on Azure SQL DB (#1836) and does need the bound, so it applies
                           WatermarkPolicy.ClampCatchup inside its own cutoff computation: the clamp
                           travels with the collector that needs it instead of with the path. */
                    /* dbToken throughout this branch (#2150 review catch): the interface contract says the
                       budget covers "the watermark refresh, the command, and the whole drain", and the
                       enumerated path's perItemWatermark delegate already honours that. Leaving these three
                       store round-trips on cancellationToken made THIS loop — the one the field report is
                       actually on — the only place the promise was not kept, and a store that has stopped
                       answering is exactly the stall the budget exists to bound. Safe for the hole records
                       specifically: a budget expiry abandons the whole pass, so the watermark does not
                       advance, the clamp is re-derived next cycle, and the hole is re-recorded (merged wider
                       with any already pending) rather than lost. */
                        /* #2344: same bound as the enumerated arm, safe by the other route — this
                           branch does not clamp itself, but query_store's BuildCutoffParameters does. */
                        var azureReadFloor = string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
                            ? WatermarkPolicy.ReadFloor(collectionTime)
                            : null;
                        context.Watermark = azureReadFloor is DateTime azureFloor
                            ? await GetQueryStoreWatermarkOrSkippedAsync(
                                serverId, definition.TargetTable, definition.WatermarkColumn!,
                                definition.PerDatabaseWatermarkColumn!, databaseName, azureFloor, collectionTime, newestQueryStoreRun, dbToken)
                            : await GetLastCollectedTimeForDatabaseAsync(
                                serverId, definition.TargetTable, definition.WatermarkColumn!,
                                definition.PerDatabaseWatermarkColumn!, databaseName, dbToken);

                        /* #2111 adaptive shrink, Azure arm — tighten BEFORE BuildQuery: the
                           definition's own clamp only floors OLDER watermarks, so a tighter one
                           passes through untouched; the skipped range rides the backfill hole. */
                        var azureFailures = ConsecutiveQueryStoreItemFailures(serverId, databaseName);
                        if (azureFailures > 0
                            && string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                        {
                            var adaptiveSpan = QueryStoreBackfillState.AdaptiveSpan(WatermarkPolicy.MaxCatchup, azureFailures);
                            var tighterFloor = collectionTime - adaptiveSpan;
                            if (context.Watermark is DateTime azureRaw)
                            {
                                if (azureRaw < tighterFloor)
                                {
                                    _logger?.LogWarning(
                                        "query_store on '{Server}' database [{Database}] adaptive catch-up shrink: {Failures} consecutive failed cycles — window narrowed to {Minutes:F0}m; the skipped range rides the backfill hole.",
                                        server.DisplayName, databaseName, azureFailures, adaptiveSpan.TotalMinutes);
                                    await RecordQueryStoreBackfillHoleAsync(serverId, databaseName, azureRaw, tighterFloor, dbToken);
                                    context.Watermark = tighterFloor;
                                }
                            }
                            else
                            {
                                /* Never-succeeded database: tighten the first-run fallback too (the
                                   review catch); no hole — pre-watermark history is the tail's job. */
                                _logger?.LogWarning(
                                    "query_store on '{Server}' database [{Database}] adaptive first-contact shrink: {Failures} consecutive failed cycles — first-run window narrowed to {Minutes:F0}m.",
                                    server.DisplayName, databaseName, azureFailures, adaptiveSpan.TotalMinutes);
                                context.Watermark = tighterFloor;
                            }
                        }

                        /* #2312, Azure arm: same per-database open-interval decision as the enumerated
                           delegate, BEFORE BuildQuery bakes the predicate. Staged into the local, landed
                           only in the post-flush success block below — a per-database fault this loop
                           tolerates must re-include next cycle, not spend the refresh window. Mirrors
                           Darling. */
                        if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                        {
                            var includeOpen = QueryStoreOpenIntervalState.ShouldIncludeOpenInterval(
                                context.State, databaseName, collectionTime);
                            context.IncludeOpenInterval = includeOpen;
                            if (includeOpen)
                            {
                                stagedOpenIntervalStamp = QueryStoreOpenIntervalState.Format(collectionTime);
                            }
                        }

                        dbPlan = definition.BuildQuery(context);

                        /* The definition clamped its own cutoff — surface the same WARNING the
                           enumeration path emits, so the bounded history hole stays LOGGED and does
                           not become the one silent hole in a policy whose whole premise is that it
                           is visible. */
                        /* #9088: a database whose Query Store has nothing new never advances its stored watermark, so
                           the same clamp repeats every cycle. Once an earlier successful cycle reported this raw
                           watermark and read everything the new floor skips, the warning and the hole stay quiet. */
                        if (context.CatchupClampApplied
                            && context.Watermark is DateTime clampedRaw)
                        {
                            stagedClampRaw = clampedRaw;
                        }

                        if (context.CatchupClampApplied
                            && !(context.Watermark is DateTime seenRaw
                                 && WatermarkPolicy.ClampCatchup(seenRaw, collectionTime) is DateTime seenFloor
                                 && _queryStoreClampReports.AlreadyReported(serverId, databaseName, seenRaw, seenFloor)))
                        {
                            _logger?.LogWarning(
                                "{Collector} on '{Server}' database [{Database}] catch-up clamped to {Hours}h (stored watermark {Raw:o} is older) — a bounded, logged history hole.",
                                definition.Name, server.DisplayName, databaseName, WatermarkPolicy.MaxCatchup.TotalHours, context.Watermark);

                            /* #2058: record the hole for the backfill worker — context.Watermark still
                               holds the RAW value here (the definition clamped only its own cutoff), so
                               the hole is (raw, re-derived clamp floor); merged wider on repeat. The
                               name guard keeps the XE collectors sharing this branch from growing
                               backfill state they have no worker for. */
                            if (context.Watermark.HasValue
                                && string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
                                && WatermarkPolicy.ClampCatchup(context.Watermark, collectionTime) is DateTime azureClampedFloor)
                            {
                                await RecordQueryStoreBackfillHoleAsync(
                                    serverId, databaseName, _queryStoreClampReports.HoleFloor(serverId, databaseName, context.Watermark.Value), azureClampedFloor, dbToken);
                            }
                        }
                    }

                    sqlSlice = Stopwatch.StartNew();
                    List<TRow> batch;
                    /* dbToken, not cancellationToken (#2150): connect, execute and drain are the phases the
                       budget bounds. The FLUSH below deliberately stays on cancellationToken — abandoning a
                       write already in flight would trade a slow cycle for a partially-written one. */
                    /* #5813: the per-database budget on the Query Store runtime-stats read, the same as Darling's (null
                       for every other collector). Here it also covers the per-database connect, which this host
                       opens inside the read. Linked to dbToken, so the #2150 budget and shutdown win their own cases. */
                    using var readBudget = QueryStoreReadBudget.Start(definition.Name, QueryStoreReadBudgetSpan, dbToken);
                    var readToken = readBudget?.Token ?? dbToken;
                    AzureDatabaseRead? openedRead = null;
                    try
                    {
                        openedRead = await OpenAzureDatabaseReadAsync(server, databaseName, dbPlan, commandTimeout, readToken, retriesOwnDatabase: definition.StoresPassAsOneBatch);
                        batch = await definition.ReadAsync(openedRead.Reader, context, readToken);
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException && QueryStoreReadBudget.Expired(readBudget, dbToken))
                    {
                        openedRead?.Dispose();
                        throw new QueryStoreReadTimeoutException(databaseName, QueryStoreReadBudgetSpan, ex);
                    }
                    catch
                    {
                        openedRead?.Dispose();
                        throw;
                    }

                    using (var dbRead = openedRead!)
                    {
                        var dbReader = dbRead.Reader;

                        /* #1875: the payload path's probe-failure contract, on the path that used to
                           ignore it. blocked_process_report is the declaring collector that also runs per
                           database (Azure SQL DB, #1535), so before this its batch produced the trailing
                           set and the loop simply never advanced the reader to it — the rows were built
                           and dropped. Read HERE, still inside the reader and inside the per-database
                           try, so a diagnostics fault stays a one-database skip like any other. */
                        if (definition.EmitsProbeFailures)
                        {
                            cycleProbeFailures.Add(
                                await EnumeratedCollectorDriver.ReadPayloadProbeFailuresAsync(dbReader, dbToken, CollectorTargetInfo.ServiceWithoutConnectAnyDatabase(context.Target)));
                        }
                    }
                    /* Read ONCE: the stopwatch is still running, so a second read a few statements later
                       returns a larger number and the per-item total would exceed the blended total it is
                       a ratio against (#2472). */
                    var dbSqlMs = sqlSlice.ElapsedMilliseconds;
                    sqlMs += dbSqlMs;
                    sliceFolded = true;

                    /* Flush this database before reading the next — peak memory is one database's rows. A snapshot
                       is held for the one write after the loop (#13661). */
                    long dbStorageMs = 0;
                    if (passRows is not null)
                    {
                        passRows.AddRange(batch);
                        passRowsByDatabase?.TryAdd(databaseName, batch);
                    }
                    else if (batch.Count > 0)
                    {
                        var storageSlice = Stopwatch.StartNew();
                        PerDatabaseWriteFaultForTests?.Invoke(databaseName);
                        rowsWritten += WriteBatch(duckConnection, definition, batch, serverId, context.ServerName, collectionTime, context);
                        dbStorageMs = storageSlice.ElapsedMilliseconds;
                        storageMs += dbStorageMs;
                    }

                    passReached.Add(databaseName);

                    /* #2472: this database's slice, counted even when its batch was empty — an empty batch
                       still paid for its read, and that read is in the blended total the rollup is a ratio
                       against. */
                    fanout.Observe(databaseName, dbSqlMs + dbStorageMs);

                    /* Same per-database bounded-cycle WARNING the enumeration path emits from
                       onItemComplete. Reachable here since #1836 put query_store — the only collector
                       that declares either bound — on this branch for Azure SQL DB; without it a
                       database whose cycle was cut at the bound would look like a clean collection.
                       Since #1960 a bound DEFERS the backlog to the next cycle's resume from the
                       shipped boundary rather than dropping it — this log is how a long catch-up
                       stays observable. Read after the flush, as on the other path: the context
                       signal stays this database's until the next read resets it. */
                    /* #2111: success resets the adaptive-shrink count on the Azure arm too. */
                    if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                    {
                        OnQueryStoreItemSucceeded(serverId, databaseName);
                        if (_queryStoreClampReports.Land(serverId, databaseName, stagedClampRaw, collectionTime) is { } azureLandedChange)
                        {
                            azureLandedChanges.Add(azureLandedChange);
                        }

                        /* #2312: read and flush both landed — the staged open-interval stamp may too. */
                        if (stagedOpenIntervalStamp is not null)
                        {
                            context.PendingState[QueryStoreOpenIntervalState.KeyFor(databaseName)] = stagedOpenIntervalStamp;
                        }
                    }

                    /* The read AND the flush both succeeded: only now may the state the definition staged for
                       this database (a telemetry cursor, the shred gate's execution count) be saved. A failed
                       write throws past this line into the per-database catch, which skips the database while
                       a sibling's success still saves PendingState. Mirrors Darling. */
                    context.LandStagedItemState();

                    var capHit = definition.PerItemRowCountWarnThreshold is int cap && batch.Count >= cap;
                    if (capHit || context.PerItemTextBudgetExceeded)
                    {
                        _logger?.LogWarning(
                            "{Collector} on '{Server}' database [{Database}] hit its per-database collection bound ({Reason}) — shipped {ShippedMB:F1}MB up to {Boundary}; the backlog resumes from that boundary next cycle.",
                            definition.Name, server.DisplayName, databaseName,
                            capHit ? $"row cap {definition.PerItemRowCountWarnThreshold}" : "text byte budget",
                            context.PerItemTextBytesShipped / (1024.0 * 1024.0),
                            context.PerItemShippedBoundary?.ToString("o") ?? "n/a");
                    }
                }
                catch (OutOfMemoryException)
                {
                    /* AHEAD of the budget arm, because ItemBudgetExpired classifies on the TOKENS and never
                       looks at the exception type (review catch). Without this, an OOM thrown while the
                       budget's timer had already fired — materializing a large batch, or inside the store
                       write — would be caught by that arm and logged as a routine per-database timeout,
                       silently breaking the invariant the generic catch below states outright. The shared
                       EnumeratedCollectorDriver already orders it this way; these two loops did not. */
                    throw;
                }
                catch (Exception ex) when (DuckDbInitializer.IsDatabaseInvalidated(ex))
                {
                    /* A fatal DuckDB error invalidated the local database, so every later database would be read
                       from its server and then fail to store. The run ends here and closes its connection, which
                       the reopen waits for, and RunCollectorAsync reports the error. Ahead of the budget arm for
                       the same reason as the OOM arm above. */
                    throw;
                }
                catch (Exception ex) when (EnumeratedCollectorDriver.ItemBudgetExpired(dbBudget, cancellationToken))
                {
                    /* #2150: this database ran out of wall clock. Counted as a per-database failure so the
                       cycle moves on — one database must not be able to starve the rest, which is the harm
                       the field report describes, and it bites hardest on Lite because its live collectors
                       run strictly one after another. Ahead of the generic catch because a cancelled command
                       does not reliably arrive as an OperationCanceledException, so that filter cannot be
                       trusted to claim it; the token check is what keeps a real shutdown out of this arm. */
                    _ = ex;
                    var budgetFailure = EnumeratedCollectorDriver.ItemBudgetException(
                        definition.PerItemWallClockBudget!.Value);
                    failed++;
                    failedDatabases.Add(databaseName);
                    grantFanout.Failed(databaseName, budgetFailure);
                    firstFailure ??= budgetFailure;

                    /* Same #2111 stamp the generic arm makes, and it MATTERS more here: this is what turns
                       the bound from a cut that repeats forever into one that converges. The consecutive
                       count narrows this database's next catch-up window, so a database that cannot finish
                       in the budget keeps halving until it can. */
                    if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                    {
                        OnQueryStoreItemFailed(serverId, databaseName);
                    }

                    /* WARNING, not Debug, unlike the routine per-database skip beside it: an offline
                       database is ordinary and this is a collector that could not finish its work. */
                    _logger?.LogWarning(
                        "{Collector} on '{Server}' database [{Database}] {Message}",
                        definition.Name, server.DisplayName, databaseName, budgetFailure.Message);
                    FoldFailedSlice(sqlSlice, sliceFolded, ref sqlMs);
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException
                                           && cancellationToken.IsCancellationRequested)
                {
                    /* Collection is stopping, and the read's cancellation arrived as the PROVIDER's exception
                       rather than an OperationCanceledException (SqlClient reports a cancelled command as a
                       SqlException). Surfaced as the cancellation it is, so RunCollectorAsync records CANCELLED:
                       the skip arm below would count a stop as a failed database and, on the last database,
                       rethrow it as an ERROR run. The same arm the shared driver has. */
                    throw new OperationCanceledException(ex.Message, ex, cancellationToken);
                }
                catch (Exception ex) when (AzureGrantFanout.IsMastersMissingGrant(databaseName, ex))
                {
                    /* #10202: master holds no user objects there, so its missing grant hides nothing and is no failure: not counted
                       as a failed database, not as an attempt, and not in the note. Mirrors Darling. */
                    attempted--;
                    FoldFailedSlice(sqlSlice, sliceFolded, ref sqlMs);
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
                {
                    /* OOM is filtered OUT of this per-database skip and propagates: it is fatal, not a
                       routine one-database miss. */
                    failed++;
                    failedDatabases.Add(databaseName);
                    grantFanout.Failed(databaseName, ex);
                    /* #6312: a connection failure outranks the others, so an outage (a firewall rule, a paused database)
                       is not reported as the missing XE session some other database answered first. */
                    firstFailure = AzureSweepScope.PreferConnectionFailure(firstFailure, ex, SqlErrorNumbersOf);

                    /* #2111: the yield-to-live stamp + adaptive-shrink count for the Azure SQL DB
                       arm — query_store reaches THIS per-database loop there, not the enumeration
                       path's onItemError, and without the stamp the backfill worker would never
                       yield on an Azure target (the review catch on #2112). Same query_store-only
                       guard as the hole recording above. */
                    if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                    {
                        OnQueryStoreItemFailed(serverId, databaseName);
                    }

                    /* #5813: a Query Store read that ran out of its budget is the run's slowest item under its marked
                       name and warns once per database per UTC day; anything else is the routine skip. */
                    if (!NoteQueryStoreReadTimeout(server, serverId, ex, fanout))
                    {
                        _logger?.LogDebug("Skipping database '{Database}' for {Collector}: {Error}", databaseName, definition.Name, ex.Message);
                    }

                    FoldFailedSlice(sqlSlice, sliceFolded, ref sqlMs);
                }
            }

            context.CurrentDatabaseName = null;

            /* Each collector has its own record: another collector's pass must not stand for the last read of a database. */
            var reach = SnapshotPassReach.For(definition.Name);
            if (passRows is not null && passReached.Count < databases.Count)
            {
                reach?.PartialPassWrites(serverId);
            }

            if (passRows is not null && passRowsByDatabase is not null)
            {
                var (remembered, mayStore) = _passRowMemory.Complete(
                    definition.Name, serverId, databases, passRowsByDatabase, passStarted.Except(passReached), collectionTime);
                passRows = mayStore ? [.. passRows, .. remembered] : [];
            }

            /* #10202: a run that read no user database and met a missing grant stores nothing, master's rows included. */
            var grantRunFailure = grantFanout.RunFailure(passStopped: passNote is not null);
            if (passRows is { Count: > 0 } && grantRunFailure is null)
            {
                passRows = definition.MergePassRows(passRows);
                var passStorage = Stopwatch.StartNew();
                InvokePassWriteFaultForTests(passReached);
                rowsWritten += WriteBatch(duckConnection, definition, passRows, serverId, context.ServerName, collectionTime, context);
                storageMs += passStorage.ElapsedMilliseconds;
            }

            /* An empty list is no read for an event collector, except the two that sample what runs now. */
            if (databases.Count > 0 || definition.Name is "query_snapshots" or "dmv_blocking_snapshot")
            {
                reach?.PassEnded(serverId, databases, passReached, collectionTime, storedRows: passRows is { Count: > 0 });
            }

            if (passNote is null)
            {
                _passResumeAfter.TryRemove(passKey, out _);
            }
            else
            {
                _passResumeAfter[passKey] = lastStarted!;
            }

            await PersistQueryStoreLandedAsync(serverId, azureLandedChanges, cancellationToken);

            /* #1875: ONE note for the cycle and ONE capped log burst, composed from every database's
               failures together. Assigned unconditionally — a cycle where nothing failed composes null,
               which is exactly what this path carried before. The empty-list note (#4961) rides in this
               assignment: it is the one place the note is set, so nothing assigned earlier can be erased. */
            telemetry.HostNote = EnumeratedCollectorDriver.MergeNotes(
                emptyListNote,
                EnumeratedCollectorDriver.MergeNotes(
                    cycleProbeFailures.Note,
                    EnumeratedCollectorDriver.MergeNotes(
                        EnumeratedCollectorDriver.BuildPartialFailureNote(
                            failed, attempted, failedDatabases, firstFailure?.Message, passStopped: passNote is not null),
                        passNote)));
            LogEnumerationProbeFailures(definition, server, cycleProbeFailures.Failures);

            /* One database failing is routine (offline, mid-restore, a permissions oddity) and stays a
               debug-logged skip. EVERY database failing is a systemic fault — before this check the
               cycle recorded SUCCESS with zero rows, the silent-empty shape this codebase keeps paying
               for (#1506's empty-list finding, #1535's invisible sessions). Rethrow the first failure so
               RunCollectorAsync classifies it (PERMISSIONS / transient / ERROR) instead. */
            /* #10202: or no USER database was read and one lacks the grant, whatever master answered. */
            /* #13661: a pass its budget stopped did not ask every database, so its notes tell it and the next pass goes on. */
            var allFailed = grantRunFailure ?? (attempted > 0 && failed == attempted && passNote is null ? firstFailure : null);
            if (allFailed is not null)
            {
                _logger?.LogWarning("{Collector} failed in all {Count} database(s) on '{Server}'; surfacing the first failure",
                    definition.Name, attempted, server.DisplayName);

                /* #5813: the fan-out onto this server's telemetry slot, which RunCollectorAsync's ERROR arm writes, so a
                   one-database server whose Query Store read timed out names that database in slowest_item. Darling
                   carries it on the exception (CollectorFaultFanout); Lite's row already reads this slot. */
                telemetry.Fanout = fanout.Result;
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(allFailed).Throw();
            }
        }
        else
        {
            /* An unopened connection stands in when a test supplies the reader: nothing below touches it then. */
            using var sqlConnection = ServerReaderOverrideForTests is null
                ? await CreateConnectionAsync(server, cancellationToken)
                : new SqlConnection();

            /* #6254, #6279: Query Store reads from a readable replica, and the look-back for a database a capturing
               secondary feeds. With no replica set nothing opens, except that a database with a capturing
               secondary still gets the look-back and the ship guard. Azure SQL Database never reaches this arm
               (it runs per database) and never reads a replica. */
            var isQueryStore = string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal);
            var qsState = isQueryStore ? QueryStoreStateFor(serverId) : null;
            var replicaConfigured = isQueryStore && !target.IsAzureSqlDb && !string.IsNullOrWhiteSpace(server.QueryStoreReplica);
            context.QueryStoreReplicaConfigured = replicaConfigured;
            if (qsState is not null)
            {
                await SeedQueryStoreTrackerAsync(serverId, qsState, collectionTime, cancellationToken);
            }

            var enumerationPlan = definition.BuildEnumerationQuery(context);
            if (enumerationPlan is not null)
            {
                /* Enumeration shape (the [db].sys.sp_executesql idiom): list items first, then
                   run one query per item ON THE SAME CONNECTION; an item that fails with a
                   SqlException is skipped with a warning, matching the original collectors. */
                var listSlice = Stopwatch.StartNew();
                EnumerationOutcome enumeration;
                IReadOnlyList<QueryStorePrimaryDatabaseState> primaryFacts = Array.Empty<QueryStorePrimaryDatabaseState>();
                /* Enumeration always uses the host default timeout, matching the originals —
                   the per-collector override applies only to the heavy per-item commands. */
                using (var enumerationCommand = CreateCollectorCommand(enumerationPlan, sqlConnection, CommandTimeoutSeconds))
                using (var enumerationReader = ServerReaderOverrideForTests is { } enumerationOverride
                    ? enumerationOverride(enumerationPlan)
                    : await enumerationCommand.ExecuteReaderAsync(cancellationToken))
                {
                    /* Shared read (#1837): the item list, then the OPTIONAL second result set of items the
                       enumeration could not probe. Both hosts route through it so the item read, the
                       failure read, and the note wording cannot drift. */
                    enumeration = await EnumeratedCollectorDriver.ReadEnumerationAsync(enumerationReader, cancellationToken, CollectorTargetInfo.ServiceWithoutConnectAnyDatabase(context.Target));

                    /* #6254: the third result set (each database's flush interval), present only with a replica set. */
                    if (replicaConfigured)
                    {
                        primaryFacts = await QueryStoreCollector.ReadPrimaryFactsAsync(enumerationReader, cancellationToken);
                    }
                }
                sqlMs += listSlice.ElapsedMilliseconds;

                var items = enumeration.Items;

                /* Null on the ordinary path; the empty-enumeration breadcrumb, the probe-failure summary,
                   or both otherwise. Assigned BEFORE the zero-item early return so that cycle — the one
                   that used to log a bare SUCCESS indistinguishable from healthy — carries it too. */
                telemetry.HostNote = enumeration.Note;
                LogEnumerationProbeFailures(definition, server, enumeration.ProbeFailures);
                itemsListed = [.. items, .. enumeration.ProbeFailures.Select(f => f.Item)];

                if (items.Count == 0)
                {
                    /* No items → no storage phase, matching the original's early return. The cycle still
                       records SUCCESS/0 rows (nothing failed outright), and the note above is what makes
                       that row distinguishable from a healthy collector whose databases were just quiet —
                       the silent-empty shape this codebase keeps paying for (#1837). */
                    SnapshotPassReach.For(definition.Name)?.PassEnded(serverId, itemsListed, [], collectionTime, storedRows: false);
                    return 0;
                }

                /* Optional quick scalar probe (e.g. query_store's live PRODUCTVERSION check,
                   deliberately probed per cycle rather than trusting cached status). Best-effort
                   on a 10-second budget, matching the original; failure leaves the definition on
                   its documented default via a null EnumerationProbeResult. */
                var probeSlice = Stopwatch.StartNew();
                var probePlan = definition.BuildEnumerationProbe(context);
                if (probePlan is not null)
                {
                    try
                    {
                        using var probeCommand = CreateCollectorCommand(probePlan, sqlConnection, 10);
                        object? probeResult;
                        if (replicaConfigured && ServerReaderOverrideForTests is { } probeOverride)
                        {
                            /* A test's reader seam answers the version probe too, when a replica is set (#6254): the
                               routing compares the two sides' versions. Every other run keeps the command below. */
                            using var probeReader = probeOverride(probePlan);
                            probeResult = await probeReader.ReadAsync(cancellationToken) ? probeReader.GetValue(0) : null;
                        }
                        else
                        {
                            probeResult = await probeCommand.ExecuteScalarAsync(cancellationToken);
                        }

                        if (probeResult is not null && probeResult != DBNull.Value)
                        {
                            context.EnumerationProbeResult = probeResult;
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        _logger?.LogDebug("Enumeration probe for {Collector} failed; using defaults: {Error}",
                            definition.Name, ex.Message);
                    }
                }
                sqlMs += probeSlice.ElapsedMilliseconds;

                /* #6254: the replica side. A failure to open, enumerate or probe it is `replica_unavailable` for every
                   database this run (the primary reads all of them); it is never an error of the run. */
                var replicaSlice = Stopwatch.StartNew();
                using var replicaConnection = replicaConfigured
                    ? await TryOpenQueryStoreReplicaAsync(server, cancellationToken)
                    : null;
                var replicaUnavailable = replicaConfigured && replicaConnection is null;
                var primaryMajor = 0;
                var replicaMajor = 0;
                IReadOnlyList<QueryStoreReplicaDatabaseState> replicaDatabases = Array.Empty<QueryStoreReplicaDatabaseState>();
                IReadOnlyDictionary<string, QueryStoreAgRedoState> primaryRedo = new Dictionary<string, QueryStoreAgRedoState>();
                IReadOnlyDictionary<string, QueryStoreAgRedoState> replicaRedo = new Dictionary<string, QueryStoreAgRedoState>();

                async Task<T> ReadOnAsync<T>(bool onReplica, CollectorQuery query, int timeoutSeconds, Func<DbDataReader, Task<T>> read, CancellationToken ct)
                {
                    var readerOverride = onReplica ? ReplicaReaderOverrideForTests : ServerReaderOverrideForTests;
                    using var command = CreateCollectorCommand(query, onReplica ? replicaConnection! : sqlConnection, timeoutSeconds);
                    using var reader = readerOverride is { } supplied ? supplied(query) : await command.ExecuteReaderAsync(ct);
                    return await read(reader);
                }

                if (replicaConfigured)
                {
                    try
                    {
                        primaryMajor = context.EnumerationProbeResult is null
                            ? 0
                            : Convert.ToInt32(context.EnumerationProbeResult, CultureInfo.InvariantCulture);
                        primaryRedo = await ReadOnAsync(false, QueryStoreCollector.BuildRedoStateQuery(), 10,
                            reader => QueryStoreCollector.ReadRedoStatesAsync(reader, cancellationToken), cancellationToken);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        _logger?.LogDebug("Query Store redo read on the primary of '{Server}' failed; no database is treated as availability-group: {Error}",
                            server.DisplayName, ex.Message);
                    }

                    if (replicaConnection is not null)
                    {
                        try
                        {
                            var replicaPlan = QueryStoreCollector.Instance.BuildReplicaEnumerationQuery(context)
                                ?? throw new InvalidOperationException("No replica enumeration for this target.");
                            var replicaEnumeration = await ReadOnAsync(true, replicaPlan, CommandTimeoutSeconds,
                                reader => QueryStoreCollector.ReadReplicaEnumerationAsync(reader, cancellationToken), cancellationToken);
                            replicaDatabases = replicaEnumeration.Databases;
                            replicaMajor = await ReadOnAsync(true, new CollectorQuery(QueryStoreCollector.ProductVersionProbeText), 10,
                                async reader => await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0)
                                    ? Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture)
                                    : 0, cancellationToken);
                            replicaRedo = await ReadOnAsync(true, QueryStoreCollector.BuildRedoStateQuery(), 10,
                                reader => QueryStoreCollector.ReadRedoStatesAsync(reader, cancellationToken), cancellationToken);
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            replicaUnavailable = true;
                            _logger?.LogWarning("Query Store replica '{Replica}' of '{Server}' could not be enumerated; every database reads the primary this run: {Error}",
                                server.QueryStoreReplica, server.DisplayName, ex.Message);
                        }
                    }
                    else
                    {
                        _logger?.LogWarning("Query Store replica '{Replica}' of '{Server}' could not be opened; every database reads the primary this run.",
                            server.QueryStoreReplica, server.DisplayName);
                    }
                }

                sqlMs += replicaSlice.ElapsedMilliseconds;

                var decisions = new Dictionary<string, QueryStoreRouteDecision>(StringComparer.OrdinalIgnoreCase);
                var itemReads = new Dictionary<string, QueryStoreItemRead>(StringComparer.OrdinalIgnoreCase);
                string? currentItem = null;

                /* #14196: the rows of every item, held for the one write after the loop. */
                List<TRow>? passRows = definition.StoresPassAsOneBatch ? [] : null;
                var passItems = new List<string>();
                qsState?.Guard.RetainDatabases(items);

                QueryStoreRoutingInput RoutingInputFor(string item, bool unavailable) => new(
                    item,
                    replicaConfigured,
                    target.IsAzureSqlDb,
                    unavailable || replicaUnavailable,
                    primaryMajor,
                    replicaMajor,
                    primaryFacts.FirstOrDefault(f => string.Equals(f.Name, item, StringComparison.OrdinalIgnoreCase)),
                    replicaDatabases.FirstOrDefault(f => string.Equals(f.Name, item, StringComparison.OrdinalIgnoreCase)),
                    primaryRedo.GetValueOrDefault(item),
                    replicaRedo.GetValueOrDefault(item),
                    qsState!.Tracker.HasCapturingSecondary(item, collectionTime));

                var itemTimeout = definition.CommandTimeoutSecondsOverride ?? CommandTimeoutSeconds;

                /* One DuckDB connection for the whole body; unless the run is one write (StoresPassAsOneBatch), the driver writes one appender per database
                   on it, flushing each before reading the next. */
                using var duckConnection = _duckDb.CreateConnection();
                await duckConnection.OpenAsync(cancellationToken);

                /* #2312: open-interval stamps STAGED at decision time (perItemWatermark, below), landed
                   into PendingState only from onItemComplete — after the item's read AND flush succeeded.
                   A per-item fault the driver tolerates must re-include next cycle, not spend the
                   15-minute refresh window on a cycle that captured nothing. Mirrors Darling. */
                var stagedOpenIntervalStamps = new Dictionary<string, string>(StringComparer.Ordinal);

                /* #9088: the raw watermark each database's cycle clamped, staged at decision time and landed in
                   _queryStoreClampReports from onItemComplete, after the read and flush succeeded. */
                var stagedClampRaws = new Dictionary<string, DateTime>(StringComparer.Ordinal);

                /* #9359: the stored clamp entry changes the landed items call for. onItemComplete cannot await, so they are written once the
                   driver returns. */
                var landedClampChanges = new List<QueryStoreLandedChange>();

                var newestQueryStoreRun = new NewestQueryStoreRun();

                /* One database's cutoff, hole records and open-interval decision for the given routing decision (null for every
                   collector but query_store). Also the retry on the primary after a replica read fails (#6254). */
                async Task PrepareItemAsync(string item, QueryStoreRouteDecision? decision, CancellationToken ct)
                {
                    /* #2344: bound the read for the ONE collector whose value is clamped on the
                       next line. Name-guarded rather than applied to every enumerating definition:
                       a ring-buffer source whose legitimate catch-up spans days must keep reading
                       its whole history, so the clamp and the bound travel together. */
                    var readFloor = string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
                        ? WatermarkPolicy.ReadFloor(collectionTime)
                        : null;
                    var raw = readFloor is DateTime floor
                        ? await GetQueryStoreWatermarkOrSkippedAsync(
                            serverId, definition.TargetTable, definition.WatermarkColumn!,
                            definition.PerDatabaseWatermarkColumn!, item, floor, collectionTime, newestQueryStoreRun, ct)
                        : await GetLastCollectedTimeForDatabaseAsync(
                            serverId, definition.TargetTable, definition.WatermarkColumn!,
                            definition.PerDatabaseWatermarkColumn!, item, ct);
                    /* #6254: the cutoff is decided on the RAW watermark. With no look-back (every read but a replica read, a
                       primary fallback in an availability group of a server with a replica set, and a database a capturing
                       secondary feeds) this is ClampCatchup and its hole exactly as before. */
                    var cutoff = QueryStoreReplicaRouting.ComputeCutoff(
                        raw, collectionTime, decision?.LookBack ?? TimeSpan.Zero, qsState?.Guard.WasCut(item) ?? false);
                    var clamped = cutoff.Cutoff;
                    stagedClampRaws.Remove(item);
                    if (cutoff.ClampFired && raw is DateTime clampedRaw)
                    {
                        stagedClampRaws[item] = clampedRaw;
                    }

                    /* #9088: a database with nothing new in its Query Store keeps the same stale raw watermark, so the clamp
                       repeats every cycle. Once an earlier successful cycle reported this raw watermark and read everything
                       the new floor skips, the warning and the hole stay quiet. */
                    if (cutoff.ClampFired
                        && !(raw is DateTime seenRaw
                             && clamped is DateTime seenFloor
                             && _queryStoreClampReports.AlreadyReported(serverId, item, seenRaw, seenFloor)))
                    {
                        _logger?.LogWarning(
                            "{Collector} on '{Server}' database [{Database}] catch-up clamped to {Hours}h (stored watermark {Raw:o} is older) — a bounded, logged history hole.",
                            definition.Name, server.DisplayName, item, WatermarkPolicy.MaxCatchup.TotalHours, raw!.Value);

                        /* #2058: the clamp opens a hole (raw, clamped) the live path never
                           revisits — record it for the backfill worker, merged wider with any
                           hole already pending. Name-guarded like the Azure site. */
                        if (clamped.HasValue
                            && string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                        {
                            await RecordQueryStoreBackfillHoleAsync(
                                serverId, item, _queryStoreClampReports.HoleFrom(serverId, item, raw!.Value, cutoff), cutoff.HoleTo ?? clamped.Value, ct);
                        }
                    }

                    /* #2111 adaptive shrink — see Darling's twin; the skipped range rides the
                       same hole records the clamp writes, deferred to the trickle, never
                       dropped. Success resets the count via onItemComplete. */
                    var failures = ConsecutiveQueryStoreItemFailures(serverId, item);
                    if (failures > 0
                        && string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                    {
                        var span = QueryStoreBackfillState.AdaptiveSpan(WatermarkPolicy.MaxCatchup, failures);
                        var tighterFloor = collectionTime - span;
                        if (clamped is DateTime current)
                        {
                            if (current < tighterFloor)
                            {
                                _logger?.LogWarning(
                                    "query_store on '{Server}' database [{Database}] adaptive catch-up shrink: {Failures} consecutive failed cycles — window narrowed to {Minutes:F0}m; the skipped range rides the backfill hole.",
                                    server.DisplayName, item, failures, span.TotalMinutes);
                                await RecordQueryStoreBackfillHoleAsync(serverId, item, current, tighterFloor, ct);
                                clamped = tighterFloor;
                            }
                        }
                        else
                        {
                            /* Never-succeeded database (null watermark): tighten the 60-minute
                               first-run fallback the same way — the review catch; see Darling's
                               twin. No hole: pre-watermark history is the tail's job. */
                            _logger?.LogWarning(
                                "query_store on '{Server}' database [{Database}] adaptive first-contact shrink: {Failures} consecutive failed cycles — first-run window narrowed to {Minutes:F0}m.",
                                server.DisplayName, item, failures, span.TotalMinutes);
                            clamped = tighterFloor;
                        }
                    }

                    context.Watermark = clamped;

                    /* #2312: decide per database whether this cycle reads the OPEN interval. The
                       stamp is only STAGED here — it lands in PendingState from onItemComplete,
                       after this item's read and flush actually succeeded, so a per-item fault
                       (which this driver swallows by design) re-includes next time instead of
                       spending the refresh window on a cycle that captured nothing. Mirrors
                       Darling. */
                    if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                    {
                        if (decision is { IncludeOpenIntervalEveryRun: true })
                        {
                            /* #6254: a replica read takes the open interval every run and stages NO stamp, so a later primary
                               fallback is not made to skip the open interval on top of a replica snapshot. */
                            context.IncludeOpenInterval = true;
                            context.StageQueryStoreOpenIntervalStamp = false;
                            stagedOpenIntervalStamps.Remove(QueryStoreOpenIntervalState.KeyFor(item));
                        }
                        else
                        {
                            var includeOpen = QueryStoreOpenIntervalState.ShouldIncludeOpenInterval(
                                context.State, item, collectionTime);
                            context.IncludeOpenInterval = includeOpen;
                            context.StageQueryStoreOpenIntervalStamp = true;
                            if (includeOpen)
                            {
                                stagedOpenIntervalStamps[QueryStoreOpenIntervalState.KeyFor(item)] =
                                    QueryStoreOpenIntervalState.Format(collectionTime);
                            }
                        }
                    }
                }

                /* #6254: after a database's write succeeded (or when it had nothing to write): commit the ship guard, record
                   whether the read was cut by the row cap or byte budget, and open the (W - L, W) hole a cut look-back
                   read leaves, because the next read starts at W. */
                async Task FinishQueryStoreLookBackItemAsync(string item, CancellationToken ct)
                {
                    if (qsState is null || !itemReads.Remove(item, out var read) || !read.Decision.UsesLookBack)
                    {
                        return;
                    }

                    qsState.Guard.Commit(item, read.NewWatermark, read.Decision.LookBack);
                    qsState.Guard.MarkCut(item, read.Cut);
                    if (read.Cut && read.NewWatermark is DateTime cutWatermark)
                    {
                        var (holeFrom, holeTo) = QueryStoreReplicaRouting.CutHole(cutWatermark, read.Decision.LookBack);
                        await RecordQueryStoreBackfillHoleAsync(serverId, item, holeFrom, holeTo, ct);
                    }
                }

                var driverResult = await EnumeratedCollectorDriver.RunAsync<TRow>(
                    items,
                    /* Per-database watermark refresh + the catch-up clamp, computed INSIDE the loop —
                       this is the per-item cutoff site the plan's LOUD FLAG requires the clamp to live at.
                       Only query_store (the sole enumeration collector with a per-database timestamp
                       watermark) reaches this; the two snapshot collectors are watermark-less. */
                    perItemWatermark: definition.PerDatabaseWatermarkColumn is null || definition.WatermarkColumn is null
                        ? null
                        : async (item, ct) =>
                        {
                            QueryStoreRouteDecision? decision = null;
                            if (isQueryStore)
                            {
                                decision = QueryStoreReplicaRouting.Decide(RoutingInputFor(item, false));
                                decisions[item] = decision;
                            }

                            await PrepareItemAsync(item, decision, ct);
                        },
                    readItem: async (item, ct) =>
                    {
                        var batch = new List<TRow>();
                        context.DropStagedItemState();
                        currentItem = item;

                        /* One read of this database's statement on the given connection (the replica's or the primary's). */
                        async Task ReadOnceAsync(bool onReplica)
                        {
                            /* #10800: a divide by zero raised inside a Query Store view fails the normal read for the whole database. The read
                               runs once more in the shape where that average reads as NULL, so the database ships its rows. A second failure,
                               or any other one, fails the database as before. The normal read's text is unchanged. */
                            try
                            {
                                await ReadInShapeAsync(onReplica, divideByZeroTolerant: false);
                                return;
                            }
                            catch (Exception ex) when (isQueryStore && !ct.IsCancellationRequested && QueryStoreReadFault.IsDivideByZero(ex)
                                && QueryStoreReadFault.Stage(ex) is not null)
                            {
                                /* Only a fault the open and drain stamped with its stage is read again, the same rule as Darling's. */
                                _logger?.LogWarning(
                                    "query_store on '{Server}' database [{Database}]: the {Stage} stage raised a divide by zero inside a Query Store view; reading once more with each average taken over the slices Query Store can compute.",
                                    server.DisplayName, item, QueryStoreReadFault.Stage(ex));
                                batch.Clear();
                                context.DropStagedItemState();
                            }

                            await ReadInShapeAsync(onReplica, divideByZeroTolerant: true);
                            _logger?.LogWarning(
                                "query_store on '{Server}' database [{Database}]: read {Rows} row(s) on the retry, before the store write; each average is the mean of the slices Query Store could compute, and 0 where it could compute none.",
                                server.DisplayName, item, batch.Count);
                        }

                        async Task ReadInShapeAsync(bool onReplica, bool divideByZeroTolerant)
                        {
                            var itemPlan = divideByZeroTolerant
                                ? QueryStoreCollector.Instance.BuildDivideByZeroTolerantPerItemQuery(item, context)
                                : definition.BuildPerItemQuery(item, context);
                            using var itemCommand = CreateCollectorCommand(itemPlan, onReplica ? replicaConnection! : sqlConnection, itemTimeout);
                            /* #5813: the per-database budget on this one statement, open through drain (null for every
                               collector but query_store). A timed-out read ships nothing, so this database's DuckDB
                               watermark stays and the next pass reads from it; the driver moves on to the next database. */
                            using var readBudget = QueryStoreReadBudget.Start(definition.Name, QueryStoreReadBudgetSpan, ct);
                            var readToken = readBudget?.Token ?? ct;
                            try
                            {
                                var itemOverride = onReplica ? ReplicaReaderOverrideForTests : ServerReaderOverrideForTests;
                                using var itemReader = itemOverride is not null
                                    ? itemOverride(itemPlan)
                                    : await itemCommand.ExecuteReaderAsync(readToken);
                                await definition.ReadItemAsync(item, itemReader, batch, context, readToken);
                            }
                            catch (Exception ex) when (ex is not OutOfMemoryException && QueryStoreReadBudget.Expired(readBudget, ct))
                            {
                                throw new QueryStoreReadTimeoutException(item, QueryStoreReadBudgetSpan, ex);
                            }
                            catch (Exception ex) when (isQueryStore)
                            {
                                /* #10800: the stage the server's error line falls in, for the failure line. */
                                QueryStoreReadFault.StampStage(ex, itemPlan);
                                throw;
                            }
                        }

                        decisions.TryGetValue(item, out var decision);
                        if (decision is { Source: QueryStoreReadSource.Replica })
                        {
                            try
                            {
                                await ReadOnceAsync(true);
                            }
                            catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException and not QueryStoreReadTimeoutException)
                            {
                                /* #6254: this database's replica read failed mid-run. Retry it on the primary in the same
                                   run, with the primary's own cutoff, and count the failure toward nothing. */
                                _logger?.LogWarning("Query Store replica read of [{Database}] on '{Server}' failed; reading the primary this run: {Error}",
                                    item, server.DisplayName, ex.Message);
                                batch.Clear();
                                context.DropStagedItemState();
                                decision = QueryStoreReplicaRouting.FallbackAfterReplicaReadFailure(RoutingInputFor(item, true));
                                decisions[item] = decision;
                                await PrepareItemAsync(item, decision, ct);
                                await ReadOnceAsync(false);
                            }
                        }
                        else
                        {
                            await ReadOnceAsync(false);
                        }

                        if (isQueryStore && decision is not null && (object)batch is List<QueryStoreCollector.Row> qsRows)
                        {
                            /* The tracker sees the whole read, before the ship guard filters it, so a capturing
                               secondary is noticed on every path including a server with no replica set (#6279). */
                            qsState!.Tracker.Observe(item, qsRows, collectionTime);

                            DateTime? newWatermark = null;
                            foreach (var row in qsRows)
                            {
                                if (newWatermark is null || row.LastExecutionTime > newWatermark)
                                {
                                    newWatermark = row.LastExecutionTime;
                                }
                            }

                            var cut = (definition.PerItemRowCountWarnThreshold is int rowCap && qsRows.Count >= rowCap)
                                || context.PerItemTextBudgetExceeded;
                            itemReads[item] = new QueryStoreItemRead(decision, newWatermark, cut);

                            if (decision.UsesLookBack)
                            {
                                var shipped = qsState.Guard.Filter(item, qsRows);
                                qsRows.Clear();
                                qsRows.AddRange(shipped);
                                if (qsRows.Count == 0)
                                {
                                    /* Nothing to write, so nothing to wait for: the guard commits now. */
                                    await FinishQueryStoreLookBackItemAsync(item, ct);
                                }
                            }
                        }

                        return batch;
                    },
                    writeBatch: async (batch, ct) =>
                    {
                        if (passRows is not null)
                        {
                            passRows.AddRange(batch);
                            passItems.Add(currentItem!);
                            return;
                        }

                        try
                        {
                            PerDatabaseWriteFaultForTests?.Invoke(currentItem!);
                            WriteBatch(duckConnection, definition, batch, serverId, context.ServerName, collectionTime, context);
                        }
                        catch
                        {
                            /* #6254: a failed write commits nothing to the ship guard, so the rows ship next run. */
                            if (currentItem is not null)
                            {
                                qsState?.Guard.Discard(currentItem);
                            }

                            throw;
                        }

                        if (currentItem is not null)
                        {
                            await FinishQueryStoreLookBackItemAsync(currentItem, ct);
                        }
                    },
                    onItemComplete: (item, batchCount, itemSqlMs, itemStorageMs) =>
                    {
                        /* #2472: the per-database cost the blended collection_log row cannot carry.
                           Counted for every completed item, including the quiet ones the log line below
                           skips — their read time is in the blended total too. */
                        fanout.Observe(item, itemSqlMs + itemStorageMs);

                        /* #2111: a completed item resets the adaptive-shrink count — recovery returns
                           the member to the full catch-up width on its next cycle. */
                        if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal))
                        {
                            /* #6254: a replica read says nothing about the primary's contention, so it resets no count. */
                            if (!decisions.TryGetValue(item, out var completed) || completed.FailureCountsTowardShrink)
                            {
                                OnQueryStoreItemSucceeded(serverId, item);
                            }

                            if (_queryStoreClampReports.Land(
                                    serverId, item, stagedClampRaws.Remove(item, out var landedClampRaw) ? landedClampRaw : null, collectionTime)
                                is { } landedClampChange)
                            {
                                landedClampChanges.Add(landedClampChange);
                            }

                            /* #2312: NOW the open-interval stamp may land — this hook only fires after
                               the item's read and flush both succeeded. Remove, not read: a stamp left
                               staged (read faulted) must not leak into a later run's landing. */
                            if (stagedOpenIntervalStamps.Remove(QueryStoreOpenIntervalState.KeyFor(item), out var landedStamp))
                            {
                                context.PendingState[QueryStoreOpenIntervalState.KeyFor(item)] = landedStamp;
                            }
                        }

                        /* Enumerated items stage no definition state today; landed here so the rule holds for
                           any that start to: this hook fires only after the item's read and flush succeeded. */
                        context.LandStagedItemState();

                        /* Per-DATABASE line for non-empty batches (#1565): the per-server summary blends
                           every database into one number, hiding a single busy database's burst behind
                           quiet siblings. Quiet databases (0 rows) stay silent.

                           At Debug, matching Darling's twin timing lines (#3102) and this file's own
                           per-collector summary: it is per-database-per-cycle accounting of a run that
                           SUCCEEDED, so there is no error beside it that it could be decomposing, and it
                           crowds out the collection failures the log is opened for. The sample is not lost
                           — raise log_minimum_level to Debug and every one of them is back, unchanged. */
                        if (batchCount > 0)
                        {
                            _logger?.LogDebug("  [{Server}] {Collector} [{Database}] => {Rows} rows (sql:{SqlMs}ms, duckdb:{DuckMs}ms)",
                                server.DisplayName, definition.Name, item, batchCount, itemSqlMs, itemStorageMs);
                        }

                        var capHit = definition.PerItemRowCountWarnThreshold is int cap && batchCount >= cap;
                        if (capHit || context.PerItemTextBudgetExceeded)
                        {
                            _logger?.LogWarning(
                                "{Collector} on '{Server}' database [{Database}] hit its per-database collection bound ({Reason}) — shipped {ShippedMB:F1}MB up to {Boundary}; the backlog resumes from that boundary next cycle.",
                                definition.Name, server.DisplayName, item,
                                capHit ? $"row cap {definition.PerItemRowCountWarnThreshold}" : "text byte budget",
                                context.PerItemTextBytesShipped / (1024.0 * 1024.0),
                                context.PerItemShippedBoundary?.ToString("o") ?? "n/a");
                        }
                    },
                    onItemError: (item, ex) =>
                    {
                        /* A fatal DuckDB error invalidated the local database (the per-database watermark read
                           sees it first). Thrown from here, it leaves the driver's loop at once instead of
                           trying every remaining database, the same as the Azure per-database loop above. */
                        if (DuckDbInitializer.IsDatabaseInvalidated(ex))
                        {
                            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw();
                        }

                        /* #2111: stamp the yield-to-live signal (any database's live failure vouches
                           for the whole replica being contended) + the per-database adaptive-shrink
                           count. */
                        if (string.Equals(definition.Name, QueryStoreCollector.Instance.Name, StringComparison.Ordinal)
                            && (!decisions.TryGetValue(item, out var failedDecision) || failedDecision.FailureCountsTowardShrink))
                        {
                            OnQueryStoreItemFailed(serverId, item);
                        }

                        /* #5813: a read that ran out of its budget is the run's slowest item under its plain name,
                           and warns once per database per UTC day rather than on every pass. */
                        if (NoteQueryStoreReadTimeout(server, serverId, ex, fanout))
                        {
                            return;
                        }

                        /* #10800: a query_store read names the stage of its batch that threw. */
                        if (QueryStoreReadFault.Stage(ex) is string stage)
                        {
                            _logger?.LogWarning("Failed to collect {Collector} from [{Database}] on '{Server}' in the {Stage} stage: {Message}",
                                definition.Name, item, server.DisplayName, stage, ex.Message);
                            return;
                        }

                        _logger?.LogWarning("Failed to collect {Collector} from [{Database}] on '{Server}': {Message}",
                            definition.Name, item, server.DisplayName, ex.Message);
                    },
                    cancellationToken,
                    /* #2150: the per-database wall-clock ceiling. Null for every collector but
                       query_store, so this argument leaves every other cycle untouched. */
                    perItemBudget: definition.PerItemWallClockBudget);

                /* #3754: the enumerated fan-out's failure account, treated exactly as the Azure per-database
                   loop above treats its own (#2623) — and for the first time on this path. The driver used
                   to hand each per-item exception to onItemError, that closure logged one warning per
                   database, and nothing else happened: a collector whose every item threw returned Rows = 0
                   and the cycle recorded SUCCESS with zero rows, the silent-empty shape this codebase keeps
                   paying for (#1506, #1535, #2622). On Azure SQL DB database_scoped_config did exactly that
                   on every monitored database every cycle.

                   Same two outcomes as the sibling loop, from the driver's shared numbers rather than a
                   second hand-rolled count: SOME items lost composes the partial note (the names, the
                   count, the first error) onto the SUCCESS row, merged with whatever probe-failure note the
                   enumeration already left; EVERY item lost rethrows the first failure so RunCollectorAsync
                   classifies the cycle from the real exception (PERMISSIONS / transient / ERROR). Mirrors
                   Darling's runner. */
                await PersistQueryStoreLandedAsync(serverId, landedClampChanges, cancellationToken);

                telemetry.HostNote = EnumeratedCollectorDriver.MergeNotes(telemetry.HostNote, driverResult.PartialFailureNote);

                /* #6254: where this run read Query Store (null with no replica set). */
                telemetry.ReadSource = QueryStoreReplicaRouting.Summarize(decisions.Values, replicaConfigured);

                if (driverResult.AllItemsFailed)
                {
                    _logger?.LogWarning("{Collector} failed in all {Count} database(s) on '{Server}'; surfacing the first failure",
                        definition.Name, driverResult.Attempted, server.DisplayName);
                    telemetry.Fanout = fanout.Result; // #5813, as the Azure loop's rethrow
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(driverResult.FirstError!).Throw();
                }

                itemsRead = driverResult.ItemsRead(items);
                rowsWritten = driverResult.Rows;
                sqlMs += driverResult.SqlMs;
                storageMs += driverResult.StorageMs;

                if (passRows is { Count: > 0 })
                {
                    var passStorage = Stopwatch.StartNew();
                    InvokePassWriteFaultForTests(passItems);
                    rowsWritten = WriteBatch(
                        duckConnection, definition, definition.MergePassRows(passRows), serverId, context.ServerName, collectionTime, context);
                    storageMs += passStorage.ElapsedMilliseconds;
                }
            }
            else
            {
                /* Plain single-query path (server-scoped): read all rows, then write them in one batch
                   (supplemental never runs for per-database collectors). Routed through WriteBatch so
                   all three paths share one writer.

                   #2673: the primary read + DRAIN is bounded by the collector's PerItemWallClockBudget (one
                   item = the whole server). The 60s per-command timeout covers only execution, not the drain
                   of a large result set, so a heavy server-scoped collector (procedure_stats, query_stats)
                   could occupy the monitored server for minutes. Bites hardest on Lite, whose live collectors
                   run strictly one after another. Null budget = itemToken IS cancellationToken and this block
                   is byte-for-byte what it was. */
                var sqlSlice = Stopwatch.StartNew();
                var plan = definition.BuildQuery(context);
                List<TRow> rows;
                IBaselineRollback? baselineRollback = null;
                using var itemBudget = EnumeratedCollectorDriver.StartItemBudget(definition.PerItemWallClockBudget, cancellationToken);
                var itemToken = itemBudget?.Token ?? cancellationToken;
                try
                {
                    using var command = CreateCollectorCommand(plan, sqlConnection, definition.CommandTimeoutSecondsOverride ?? CommandTimeoutSeconds);
                    using var reader = ServerReaderOverrideForTests is { } serverReader
                        ? serverReader(plan)
                        : await command.ExecuteReaderAsync(itemToken);
                    rows = await definition.ReadAsync(reader, context, itemToken);

                    /* #7419: the read has advanced the delta baselines of rows it may not store. Every end of the run
                       before the write (the probe read below, the budget, a stop, the store connection) hands them back. */
                    baselineRollback = rows as IBaselineRollback;

                    /* #1851: a definition that declares it may hand back an OPTIONAL trailing
                       (item_name, error_text) result set naming items its own server-side cursor
                       reached but could not probe — database_size_stats' mid-restore / inaccessible
                       databases, which used to vanish into an empty CATCH. Read through the SAME
                       shared machinery as the enumeration path's failures (#1837), so the note wording
                       and the log cap cannot drift between the two channels or between the two hosts.
                       Read HERE, still inside the reader, and before the storage phase below: it
                       touches only the note, never `rows`, so the payload and its delta ordering are
                       exactly what they were. */
                    if (definition.EmitsProbeFailures)
                    {
                        var probes = await EnumeratedCollectorDriver.ReadPayloadProbeFailuresAsync(reader, itemToken, CollectorTargetInfo.ServiceWithoutConnectAnyDatabase(context.Target));
                        telemetry.HostNote = EnumeratedCollectorDriver.MergeNotes(telemetry.HostNote, probes.Note);
                        LogEnumerationProbeFailures(definition, server, probes.ProbeFailures);
                    }
                }
                catch (Exception ex) when (EnumeratedCollectorDriver.ItemBudgetExpired(itemBudget, cancellationToken))
                {
                    /* #2673: this server-scoped collector blew its wall-clock budget mid read/drain. Abandon
                       the cycle WITHOUT advancing any watermark — ship nothing, retry next — so no single
                       collector runs minutes on a monitored server. Returning skips the storage phase and the
                       state-persistence at the method tail, which is what keeps the watermark from moving. */
                    _ = ex;
                    baselineRollback?.RollBackBaselines();
                    var budgetSeconds = (int)definition.PerItemWallClockBudget!.Value.TotalSeconds;
                    telemetry.SqlMs = sqlSlice.ElapsedMilliseconds;
                    telemetry.HostNote = EnumeratedCollectorDriver.WholeCycleBudgetNote(budgetSeconds);
                    telemetry.Abandoned = true;
                    _logger?.LogWarning(
                        "{Collector} on '{Server}' reached its {Budget}s wall-clock budget mid-collection — abandoned this cycle, will retry next (#2673).",
                        definition.Name, context.ServerName, budgetSeconds);
                    return 0;
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException
                                           && cancellationToken.IsCancellationRequested)
                {
                    /* Collection is stopping, and the read's cancellation arrived as the PROVIDER's exception rather
                       than an OperationCanceledException (SqlClient reports a cancelled command as a SqlException).
                       Surfaced as the cancellation it is, so RunCollectorAsync's cancellation arm records CANCELLED:
                       left as the provider's exception, it reaches the SQL error arm first and is recorded as ERROR.
                       The same arm the Azure per-database loop has. Stores nothing, like the arm below. */
                    baselineRollback?.RollBackBaselines();
                    throw new OperationCanceledException(ex.Message, ex, cancellationToken);
                }
                catch
                {
                    /* #7419: any other end of the read before the store (a stop, a fault in the probe read) stores nothing.
                       Darling's runner has the same arm. */
                    baselineRollback?.RollBackBaselines();
                    throw;
                }

                /* Optional best-effort second query on the same connection (e.g. server_properties'
                   WS5 health probe). Failure-isolated: it can never fail the primary rows. Skipped
                   when the primary produced no rows, matching the originals (which only ran their
                   second query after a successful primary read). */
                var supplementalPlan = definition.BuildSupplementalQuery(context);
                if (supplementalPlan is not null && rows.Count > 0)
                {
                    try
                    {
                        using var supplementalCommand = CreateCollectorCommand(supplementalPlan, sqlConnection, CommandTimeoutSeconds);
                        using var supplementalReader = await supplementalCommand.ExecuteReaderAsync(cancellationToken);
                        await definition.ApplySupplementalAsync(rows, supplementalReader, context, cancellationToken);
                    }
                    catch (Exception ex)
                    {
                        _logger?.LogDebug(ex, "Supplemental query for {Collector} failed; continuing without it", definition.Name);
                    }
                }
                sqlMs += sqlSlice.ElapsedMilliseconds;

                var storageSlice = Stopwatch.StartNew();
                DuckDBConnection? openingConnection = null;
                IReadOnlySet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)>? archivedKeys;
                try
                {
                    /* Before the write's connection opens: the archive read takes its limiter first, then the read lock (#5377). */
                    archivedKeys = await ReadArchivedNaturalKeysAsync(definition, rows, serverId, context, cancellationToken);
                    openingConnection = _duckDb.CreateConnection();
                    await openingConnection.OpenAsync(cancellationToken);
                }
                catch
                {
                    /* #7419: the store cannot be opened, so nothing is stored. The write's own rollback never runs. */
                    openingConnection?.Dispose();
                    baselineRollback?.RollBackBaselines();
                    throw;
                }

                using (openingConnection)
                {
                    rowsWritten = WriteBatch(openingConnection, definition, rows, serverId, context.ServerName, collectionTime, context, archivedKeys);
                }

                storageMs += storageSlice.ElapsedMilliseconds;

                /* The single item's write returned: land what the definition staged for it. A throw above
                   never reaches here, and a cycle that throws saves no state at all. */
                context.LandStagedItemState();
            }
        }

        /* Persist what the definition observed, AFTER the cycle completed — including a cycle that wrote
           zero rows, which is exactly the case a row-derived watermark cannot cover (#1962). A cycle that
           threw never reaches here, so the older state survives and the next run takes its conservative
           path. Outside the storage-phase timer: this is host bookkeeping, not collected data. */
        if (context.PendingState.Count > 0)
        {
            /* #2312: the open-interval stamps belong to their OWN state owner, not the definition's name
               — a row written under "query_store" would load back (nothing reads that owner here) but the
               shared prune set pairs qsowm: with query_store_open_interval, and a prefix pruned under the
               wrong owner deletes nothing. Split by prefix on the way out, like Darling's runner. */
            var openIntervalKeys = context.PendingState
                .Where(entry => entry.Key.StartsWith(QueryStoreOpenIntervalState.WatermarkKeyPrefix, StringComparison.Ordinal))
                .ToDictionary(entry => entry.Key, entry => entry.Value, StringComparer.Ordinal);

            if (openIntervalKeys.Count > 0)
            {
                var others = context.PendingState
                    .Where(entry => !openIntervalKeys.ContainsKey(entry.Key))
                    .ToDictionary(entry => entry.Key, entry => entry.Value, StringComparer.Ordinal);

                await SaveCollectorStateAsync(
                    serverId, QueryStoreOpenIntervalState.StateCollectorName, openIntervalKeys, cancellationToken);

                if (others.Count > 0)
                {
                    await SaveCollectorStateAsync(serverId, definition.Name, others, cancellationToken);
                }
            }
            else
            {
                await SaveCollectorStateAsync(serverId, definition.Name, context.PendingState, cancellationToken);
            }
        }

        /* #8146: the long-query read found this install's own session below the setting in an item it landed. Its rows and
           position are stored above, so the session can be recreated with the setting now. Never fails the run. */
        if (context.SessionRecreates.Count > 0)
        {
            await RecreateLongQuerySessionsBelowSettingAsync(server, context.Target.IsAzureSqlDb, context.SessionRecreates, cancellationToken);
        }

        telemetry.SqlMs = sqlMs;
        telemetry.StorageMs = storageMs;
        telemetry.Fanout = fanout.Result;

        /* #3161: the counts the DEFINITION measured on the target, onto this run's collection_log row. The
           only site that copies them — the early returns above are runs that never reached a definition's
           read (an AppliesTo miss, an enumeration that listed nothing) or that threw their read away (the
           wall-clock abandonment), and an empty list is their correct answer. Darling's twin is the single
           `context.Measurements` argument on DarlingCollectorRunner's success return; the argument there is
           REQUIRED so the compiler names every sibling site, and this assignment is the reason Note is a
           computed property here rather than a settable one. */
        telemetry.Measurements.AddRange(context.Measurements);

        /* #13784: the whole server was read in one statement, or item by item (#13785), and stored. An abandoned or failed run does not get here. */
        if (!definition.RunsPerDatabase(context.Target))
        {
            SnapshotPassReach.For(definition.Name)?.PassEnded(serverId, itemsListed, itemsRead, collectionTime, storedRows: rowsWritten > 0);
        }

        _logger?.LogDebug("Collected {RowCount} {Collector} rows for server '{Server}'", rowsWritten, definition.Name, server.DisplayName);
        return rowsWritten;
    }

    /// <summary>
    /// Writes per-item app-log lines for probe failures, capped at <see cref="EnumeratedCollectorDriver.MaxLoggedProbeFailures"/>
    /// with the rest counted. The collection_log note says "see the app log" because the error text lands here.
    /// Serves an enumeration's second result set (#1837) and a payload collector's trailing one (#1851).
    /// Darling's twin is <c>DarlingCollectorRunner.LogEnumerationProbeFailures</c>.
    /// </summary>
    internal void LogEnumerationProbeFailures<TRow>(
        ICollectorDefinition<TRow> definition,
        ServerConnection server,
        IReadOnlyList<EnumerationProbeFailure> probeFailures)
    {
        if (probeFailures.Count == 0)
        {
            return;
        }

        /* #6889: a login with no user in a database is a posture that does not change, so those rows get ONE Information
           line per run (the same ten names the SUCCESS-row note uses) and never a Warning. Every other probe failure keeps
           the capped per-item Warning below. */
        var (noAccess, others) = NoDatabaseAccessNote.Partition(probeFailures);
        if (noAccess.Count > 0)
        {
            _logger?.LogInformation(NoDatabaseAccessNote.NoAccessLogTemplate,
                definition.Name, server.DisplayName, noAccess.Count, NoDatabaseAccessNote.NamedList(noAccess));
        }

        var shown = Math.Min(others.Count, EnumeratedCollectorDriver.MaxLoggedProbeFailures);
        for (var i = 0; i < shown; i++)
        {
            _logger?.LogWarning(EnumeratedCollectorDriver.ProbeFailureLogTemplate,
                definition.Name, server.DisplayName, others[i].Item, others[i].Error);
        }

        if (others.Count > shown)
        {
            _logger?.LogWarning(EnumeratedCollectorDriver.ProbeFailureOverflowLogTemplate,
                definition.Name, server.DisplayName, others.Count, others.Count - shown, shown);
        }
    }

    /// <summary>
    /// The SQL error numbers a failure carries: its own and those of the exceptions it wraps. The shared project has no
    /// SqlClient, so each app reads them off its own exception (#6312).
    /// </summary>
    internal static List<int> SqlErrorNumbersOf(Exception? ex)
    {
        var numbers = new List<int>();
        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is SqlException sql)
            {
                numbers.AddRange(sql.Errors.Cast<SqlError>().Select(e => e.Number));
            }
        }

        return numbers;
    }

    /// <summary>
    /// Adds a failed database's SQL slice to the run's blended SQL time on the Azure per-database loop, when the fault came
    /// before the straight path folded it (#5813). Darling's <c>FoldFailedSlice</c> twin. Null means the fault came before the
    /// timed region began.
    /// </summary>
    private static void FoldFailedSlice(Stopwatch? sqlSlice, bool sliceFolded, ref long sqlMs)
    {
        if (sqlSlice is null || sliceFolded)
        {
            return;
        }

        sqlSlice.Stop();
        sqlMs += sqlSlice.ElapsedMilliseconds;
    }

    /// <summary>
    /// Writes one batch (one enumerated item or database, or the whole result set for a plain collector) to DuckDB via a single
    /// appender on the caller's open connection (#1556). Disposing the appender flushes the batch, so on a mid-run abort the
    /// batches already written stay committed. An empty batch opens no appender and returns 0. Synchronous, since the DuckDB
    /// appender API is. <paramref name="archivedKeys"/> is what <see cref="ReadArchivedNaturalKeysAsync"/> returned.
    /// </summary>
    internal static int WriteBatch<TRow>(
        DuckDBConnection duckConnection,
        ICollectorDefinition<TRow> definition,
        List<TRow> rows,
        int serverId,
        string serverName,
        DateTime collectionTime,
        CollectorContext context,
        IReadOnlySet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)>? archivedKeys = null)
    {
        if (rows.Count == 0)
        {
            return 0;
        }

        /* #4487: job_history's failback lookback can honestly re-read up to FailbackLookbackDays of an
           epoch this server already stored — see PerformanceMonitor.Collectors.JobHistoryCollector's
           class remarks. Read the batch's own natural keys back from the store ONCE, here, before the
           appender opens, and keep only the rows not already stored. Every other collector's definition
           does not implement the contract, so this is a null check and nothing else for them. No chunk
           bound needed here (unlike Darling): DuckDB is not partitioned, and job_history is small. */
        if (definition is INaturalKeyDedupedCollector<TRow> dedupe)
        {
            rows = DropAlreadyStoredJobHistoryRows(duckConnection, definition, dedupe, rows, serverId, archivedKeys);
            dedupe.MeasureUnstored(rows, context);

            if (rows.Count == 0)
            {
                return 0;
            }
        }

        /* A deadlock both of an Azure master registration's reads return is stored once: read the batch's
           own identities (time and full graph text) back from the store ONCE, before the appender opens,
           and keep only the rows it does not already hold. Every other definition skips this null check. */
        if (definition is IStoredIdentityDedupedCollector<TRow> identityDedupe)
        {
            rows = DropAlreadyStoredIdentityRows(duckConnection, definition, identityDedupe, rows, serverId);

            if (rows.Count == 0)
            {
                return 0;
            }
        }

        /* #14085: only the identities whose grant set changed, or whose newest capture is a day old, are stored, with their change rows. */
        if ((object)rows is List<AgentPermissionSnapshotsCollector.Row> grantRows)
        {
            return PerformanceMonitorLite.Database.AgentPermissionGate.Store(duckConnection, grantRows, serverId, serverName, collectionTime, context);
        }

        var rowsWritten = 0;

        /* #9241: a table that has a digest column goes through a TEMP stage: its text is kept once in the dimension, in one
           transaction, or inline when the store has no vh_ view for it. A failure anywhere stores nothing, so the whole batch counts
           as not written and the baselines go back. */
        var plan = TextDimensionWriter.PlanFor(duckConnection, definition.TargetTable);
        if (plan != TextDimensionWriter.WritePlan.Plain)
        {
            try
            {
                TextDimensionWriter.CreateStage(duckConnection, definition.TargetTable);
                using (var appender = duckConnection.CreateAppender("temp", "main", TextDimensionWriter.StageName(definition.TargetTable)))
                {
                    AppendRows(appender, definition, rows, serverId, serverName, collectionTime, context, false, ref rowsWritten);
                }

                TextDimensionWriter.Publish(duckConnection, definition.TargetTable, plan);
            }
            catch
            {
                (rows as IBaselineRollback)?.RollBackBaselines();
                throw;
            }
            finally
            {
                TextDimensionWriter.DropStage(duckConnection, definition.TargetTable);
            }

            _queryTagSightings.Append(definition, rows, serverId, s_queryTagFlushDb);
            return rowsWritten;
        }

        /* #11244, #11498: a system_health_events row carries its plain notification after the payload the definition shares with Darling. The
           column is there on every store that finished its start; a store without it (an add that failed and retries next start) takes the
           payload alone. The table's physical order is not the order the rows are built in (a payload column a later version adds through
           AddedColumns sits after plain_notification on an upgraded store and before it on a fresh one), so this table is written by name:
           the rows go to a stage whose columns are in the order AppendRows fills them, and one INSERT ... BY NAME moves them in. The batch
           is stored whole or not at all. */
        if (definition is SystemHealthEventsCollector)
        {
            try
            {
                var storePlainNotification = DuckDbInitializer.TableHasColumn(duckConnection, definition.TargetTable, DuckDbInitializer.StoredPlainNotificationColumn);
                rowsWritten = WriteByNameThroughStage(duckConnection, definition, rows, serverId, serverName, collectionTime, context, storePlainNotification);
            }
            catch
            {
                (rows as IBaselineRollback)?.RollBackBaselines();
                throw;
            }

            _queryTagSightings.Append(definition, rows, serverId, s_queryTagFlushDb);
            return rowsWritten;
        }

        try
        {
            /* #9994 part 2: this write never reaches TextDimensionWriter.Publish, so its Query Store rows skip the pending table the
               newest-row refresh merges. Say so first: the store is not ready until a rebuild reads them from the hot table, and a refresh
               waits for the digest columns before it rebuilds. Marked before the write so a crash between the two cannot leave rows missing. */
            if (string.Equals(definition.TargetTable, "query_store_stats", StringComparison.Ordinal))
            {
                PerformanceMonitorLite.Database.QueryStoreIntervalNewest.MarkNotReadyIfReady(duckConnection);
            }

            /* #14196: a large appender flushes part of its rows before the end, and outside a transaction each flush is a commit.
               A snapshot that is read as complete must be visible whole or not at all. */
            using var transaction = definition.StoresPassAsOneBatch ? duckConnection.BeginTransaction() : null;
            using (var appender = duckConnection.CreateAppender(definition.TargetTable))
            {
                AppendRows(appender, definition, rows, serverId, serverName, collectionTime, context, false, ref rowsWritten);
            }

            transaction?.Commit();
        }
        catch when (rowsWritten == 0 || definition.StoresPassAsOneBatch)
        {
            /* #7419: a read that advanced baselines for rows it then failed to store (the appender never opened, or the first
               row failed) hands them back, so the next run's delta covers both intervals. Once a row is appended the
               appender may flush it, so the baselines stay advanced as they always did. */
            (rows as IBaselineRollback)?.RollBackBaselines();
            throw;
        }

        /* #5990: the batch's query-tag sightings go to an in-memory buffer. No store write happens here; the map pass
           flushes the buffer in one upsert. */
        _queryTagSightings.Append(definition, rows, serverId, s_queryTagFlushDb);

        return rowsWritten;
    }

    /// <summary>
    /// #11498: the column names <see cref="AppendRows"/> fills, in the order it fills them: the prefix id (when the definition has one), the
    /// prefix time, server_id, server_name, the payload, then the stored plain notification when it is stored.
    /// </summary>
    internal static List<string> AppendOrderColumns(ICollectorSchemaInfo definition, bool storePlainNotification)
    {
        var names = new List<string>();

        if (definition.IncludesCollectionId)
        {
            names.Add(definition.PrefixIdColumnName);
        }

        names.Add(definition.PrefixTimeColumnName);
        names.Add("server_id");
        names.Add("server_name");
        names.AddRange(definition.PayloadColumns.Select(c => c.Name));

        if (storePlainNotification)
        {
            names.Add(DuckDbInitializer.StoredPlainNotificationColumn);
        }

        return names;
    }

    /// <summary>
    /// #11498: writes a batch independent of the table's physical column order. A TEMP stage takes the columns in
    /// <see cref="AppendOrderColumns"/> order, the appender fills it by position, and one <c>INSERT ... BY NAME</c> moves the batch
    /// into the table, so a column the stage lacks takes its default. One statement, so the batch is stored whole or not at all.
    /// Returns the rows appended.
    /// </summary>
    private static int WriteByNameThroughStage<TRow>(
        DuckDBConnection duckConnection,
        ICollectorDefinition<TRow> definition,
        List<TRow> rows,
        int serverId,
        string serverName,
        DateTime collectionTime,
        CollectorContext context,
        bool storePlainNotification)
    {
        var table = definition.TargetTable;
        var stage = "pm_named_stage_" + table;
        var columns = string.Join(", ", AppendOrderColumns(definition, storePlainNotification));
        var rowsWritten = 0;

        ExecuteStatement(duckConnection, $"CREATE OR REPLACE TEMP TABLE {stage} AS SELECT {columns} FROM {table} LIMIT 0");
        try
        {
            using (var appender = duckConnection.CreateAppender("temp", "main", stage))
            {
                AppendRows(appender, definition, rows, serverId, serverName, collectionTime, context, storePlainNotification, ref rowsWritten);
            }

            ExecuteStatement(duckConnection, $"INSERT INTO {table} BY NAME SELECT * FROM {stage}");
        }
        finally
        {
            try
            {
                ExecuteStatement(duckConnection, $"DROP TABLE IF EXISTS {stage}");
            }
            catch (DuckDBException)
            {
                /* The connection is unusable, and the stage dies with it. */
            }
        }

        return rowsWritten;
    }

    private static void ExecuteStatement(DuckDBConnection duckConnection, string sql)
    {
        using var command = duckConnection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    /// <summary>Appends a batch's rows, prefix columns first and then the definition's payload, counting each row as it is appended.</summary>
    internal static void AppendRows<TRow>(
        DuckDBAppender appender,
        ICollectorDefinition<TRow> definition,
        List<TRow> rows,
        int serverId,
        string serverName,
        DateTime collectionTime,
        CollectorContext context,
        bool storePlainNotification,
        ref int rowsWritten)
    {
        var writer = new AppenderCollectorRowWriter();

        foreach (var item in rows)
        {
            var row = appender.CreateRow();

            if (definition.IncludesCollectionId)
            {
                row.AppendValue(GenerateCollectionId()); /* collection_id BIGINT */
            }

            row.AppendValue(collectionTime)              /* collection_time TIMESTAMP */
               .AppendValue(serverId)                    /* server_id INTEGER */
               .AppendValue(serverName);                 /* server_name VARCHAR */

            writer.CurrentRow = row;
            definition.WritePayload(item, writer, context);

            /* plain_notification VARCHAR: read from the event XML as it is stored (the scrubbed text), never NULL. */
            if (storePlainNotification && item is SystemHealthEventsCollector.Row healthEvent)
            {
                writer.Value(SystemHealthSignificance.StoredPlainNotification(healthEvent.EventXml));
            }

            row.EndRow();

            rowsWritten++;
        }
    }

    /// <summary>
    /// The keyed pre-insert dedupe (#4487), the twin of Darling's <c>DarlingCollectorRunner.DropAlreadyStoredJobHistoryRowsAsync</c>.
    /// One keyed query against <c>job_history</c> (only <see cref="PerformanceMonitor.Collectors.JobHistoryCollector"/>
    /// implements <see cref="INaturalKeyDedupedCollector{TRow}"/>) drops any row this server already stored under the current
    /// epoch or a returning one, before the appender opens. Rows in <paramref name="archivedKeys"/> are stored too.
    /// </summary>
    private static List<TRow> DropAlreadyStoredJobHistoryRows<TRow>(
        DuckDBConnection duckConnection,
        ICollectorDefinition<TRow> definition,
        INaturalKeyDedupedCollector<TRow> dedupe,
        List<TRow> rows,
        int serverId,
        IReadOnlySet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)>? archivedKeys)
    {
        var storedKeys = ReadStoredNaturalKeys(duckConnection, definition.TargetTable, dedupe, rows, serverId);
        if (archivedKeys is not null)
        {
            storedKeys.UnionWith(archivedKeys);
        }

        return dedupe.DropAlreadyStored(rows, storedKeys);
    }

    /// <summary>
    /// The batch's natural keys that the archive view holds (#14332): the size reset moves the live rows to Parquet, and the
    /// collector reads its last day again when the target's newest ids are gone. Null, with no archive read, unless the batch
    /// holds a row at or below the watermark. The caller holds no lock.
    /// </summary>
    private async Task<IReadOnlySet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)>?> ReadArchivedNaturalKeysAsync<TRow>(
        ICollectorDefinition<TRow> definition,
        List<TRow> rows,
        int serverId,
        CollectorContext context,
        CancellationToken cancellationToken)
    {
        if (definition is not INaturalKeyDedupedCollector<TRow> dedupe
            || context.NumericWatermark is not { } watermark
            || !rows.Exists(row => dedupe.GetNaturalKey(row).InstanceId <= watermark))
        {
            return null;
        }

        try
        {
            return await RunArchiveReadAsync(
                (connection, _) => Task.FromResult(
                    ReadStoredNaturalKeys(connection, $"v_{definition.TargetTable}", dedupe, rows, serverId)),
                cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* An unreadable archive must not stop the collection: the live table still dedupes the batch. */
            LogWatermarkReadFailure("Archived job history key read", definition.TargetTable, serverId, ex);
            return null;
        }
    }

    /// <summary>
    /// The natural keys of <paramref name="rows"/> that <paramref name="relation"/> holds for this server. The time range
    /// repeats what the join says, so that a read of the archive view can skip Parquet row groups.
    /// </summary>
    private static HashSet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)> ReadStoredNaturalKeys<TRow>(
        DuckDBConnection duckConnection,
        string relation,
        INaturalKeyDedupedCollector<TRow> dedupe,
        List<TRow> rows,
        int serverId)
    {
        var keys = rows.ConvertAll(dedupe.GetNaturalKey);
        var storedKeys = new HashSet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)>();

        using (var command = duckConnection.CreateCommand())
        {
            command.CommandText =
                $"SELECT jh.instance_id, jh.job_id, jh.step_id, jh.run_datetime " +
                $"FROM {relation} AS jh " +
                "JOIN (SELECT UNNEST($2) AS run_datetime, UNNEST($3) AS instance_id, " +
                "             UNNEST($4) AS job_id, UNNEST($5) AS step_id) AS k " +
                "ON jh.run_datetime = k.run_datetime AND jh.instance_id = k.instance_id " +
                "AND jh.job_id = k.job_id AND jh.step_id = k.step_id " +
                "WHERE jh.server_id = $1 AND jh.run_datetime >= $6 AND jh.run_datetime <= $7";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = keys.Select(k => k.RunDateTime).ToArray() });
            command.Parameters.Add(new DuckDBParameter { Value = keys.Select(k => k.InstanceId).ToArray() });
            command.Parameters.Add(new DuckDBParameter { Value = keys.Select(k => k.JobId).ToArray() });
            command.Parameters.Add(new DuckDBParameter { Value = keys.Select(k => k.StepId).ToArray() });
            command.Parameters.Add(new DuckDBParameter { Value = keys.Min(k => k.RunDateTime) });
            command.Parameters.Add(new DuckDBParameter { Value = keys.Max(k => k.RunDateTime) });

            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                storedKeys.Add((
                    reader.GetInt64(0),
                    reader.GetString(1),
                    reader.GetInt32(2),
                    JobHistoryCollector.ToMicroseconds(reader.GetDateTime(3))));
            }
        }

        return storedKeys;
    }

    /// <summary>
    /// The exact-identity pre-insert dedupe, the twin of Darling's <c>DarlingCollectorRunner.DropAlreadyStoredIdentityRowsAsync</c>.
    /// One query drops any row whose time and full graph text a stored row already carries, before the appender opens.
    /// </summary>
    private static List<TRow> DropAlreadyStoredIdentityRows<TRow>(
        DuckDBConnection duckConnection,
        ICollectorDefinition<TRow> definition,
        IStoredIdentityDedupedCollector<TRow> dedupe,
        List<TRow> rows,
        int serverId)
    {
        var times = rows.Select(dedupe.GetIdentity)
            .Where(identity => identity is not null)
            .Select(identity => identity!.Value.Time)
            .Distinct()
            .ToArray();

        if (times.Length == 0)
        {
            return rows;
        }

        var collectionTimeFloor = times.Min().AddDays(-1);
        var stored = new HashSet<(DateTime Time, string Graph)>();

        using (var command = duckConnection.CreateCommand())
        {
            command.CommandText = StoredIdentitySql(definition.TargetTable);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = times });
            command.Parameters.Add(new DuckDBParameter { Value = collectionTimeFloor });

            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                stored.Add((JobHistoryCollector.ToMicroseconds(reader.GetDateTime(0)), reader.GetString(1)));
            }
        }

        return dedupe.DropAlreadyStored(rows, stored);
    }

    /// <summary>
    /// The stored identities of one server at a set of event times (a null or empty graph is never an identity), floored on
    /// <c>collection_time</c> as Darling's <c>StoredDeadlockIdentitySql</c> is: the earliest batch event time minus one day.
    /// </summary>
    internal static string StoredIdentitySql(string targetTable) =>
        $"SELECT deadlock_time, {DeadlocksCollector.StoredGraphIdentitySql} FROM {targetTable} " +
        "WHERE server_id = $1 AND deadlock_graph_xml IS NOT NULL AND deadlock_graph_xml <> '' " +
        "AND deadlock_time IN (SELECT UNNEST($2)) AND collection_time >= $3";

    private static SqlCommand CreateCollectorCommand(CollectorQuery plan, SqlConnection connection, int commandTimeoutSeconds)
    {
        var command = new SqlCommand(plan.Text, connection) { CommandTimeout = commandTimeoutSeconds };

        foreach (var parameter in plan.Parameters)
        {
            command.Parameters.Add(ToSqlParameter(parameter));
        }

        return command;
    }

    private static SqlParameter ToSqlParameter(CollectorParameter parameter) => parameter.Type switch
    {
        CollectorParameterType.DateTime2 => new SqlParameter(parameter.Name, SqlDbType.DateTime2) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.NVarChar128 => new SqlParameter(parameter.Name, SqlDbType.NVarChar, 128) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.NVarChar260 => new SqlParameter(parameter.Name, SqlDbType.NVarChar, 260) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.Int32 => new SqlParameter(parameter.Name, SqlDbType.Int) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.BigInt => new SqlParameter(parameter.Name, SqlDbType.BigInt) { Value = parameter.Value ?? DBNull.Value },
        _ => throw new ArgumentOutOfRangeException(nameof(parameter), parameter.Type, "Unmapped collector parameter type"),
    };
}
