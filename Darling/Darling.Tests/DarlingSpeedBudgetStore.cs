/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// The raw seed of the Darling speed-budget store (#11715 phase 2): a migrated store, built the way the service builds it
/// (<see cref="ProductStoreObjects"/>), holding 7 days of raw collector rows for five servers, one server-side
/// <c>INSERT ... SELECT FROM generate_series</c> per table, server and day, so no row crosses the socket.
///
/// <para>The tables are found from the catalog: every hypertable in <c>collect</c> plus the partitioned
/// <c>query_store_interval_wide</c>, so a table added later gets rows with no edit here. The values come from each column's name
/// and type (<see cref="ValueExpression"/>). The volumes are our own round numbers (plan section 6), never a field measurement.
/// The service-state steps (rollups, compression, builders, VACUUM) are not here: <see cref="IDarlingSeedPhases"/> runs them.</para>
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>Days the store holds.</summary>
    internal const int Days = 7;

    /// <summary>
    /// #11715: the days of Query Store history held before the seeded week. The budget measures a mature store, whose Query Store wide table keeps
    /// <see cref="QueryStoreIntervalPartitions.WideHorizonDays"/> (10) days, so the 7 day window clears clause 3 of <see cref="QueryStoreIntervalWide.UseTable"/>:
    /// the window's start less <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> (about 27 hours) must sit at or above the table's floor. A table that
    /// began with the window has its floor at the window's start, so the 7 day window reads raw. Two days put the floor 9 days back, inside the horizon
    /// and about 20 hours clear of the clause. Only <see cref="QueryStoreFamily"/> holds them: a field store holds each table to its own retention, and
    /// the other reads must not slow down for history their tables would not hold.
    /// </summary>
    internal const int QueryStoreExtraDays = 2;

    /// <summary>
    /// #11715: how far before the Query Store history the wide table's fill began, as the writer's clock the seed prepares the server at. A mature
    /// server's coverage claim (<c>filled_since</c>) is older than the table's floor, because the purge has cut the oldest intervals since. With the
    /// claim at the history's own start the floor sits within <see cref="QueryStoreIntervalWide.YoungFloorSpan"/> (about 51 hours) of it, which is a young
    /// server (<see cref="QueryStoreIntervalWide.IsYoungFloor"/>): clause 3 then lowers the floor by the whole table's. Three days put the claim past that span.
    /// </summary>
    internal const int QueryStoreFilledBeforeDays = 3;

    /// <summary>
    /// The seeded tables the longer Query Store span covers: the raw rows the wide table's fill reads. With the service-state steps the wide table is
    /// filled from them, so it follows. Without them the seed writes it directly and it takes the span as well.
    /// </summary>
    private static bool QueryStoreFamily(string table, bool filledByService) =>
        table == "query_store_stats" || (!filledByService && table == "query_store_interval_wide");

    /// <summary>Insert statements in flight at once.</summary>
    private const int Connections = 4;

    /// <summary>Distinct query hashes a server's query families draw from.</summary>
    private const int HashPool = 10_000;

    /// <summary>Distinct query ids a PostgreSQL target's statement stats draw from.</summary>
    private const int PgQueryIdPool = 5_000;

    /// <summary>Databases the per-query rows spread across, and the databases a per-database collector lists.</summary>
    private const int QueryDatabases = 20;

    private const int ListedDatabases = 300;

    /// <summary>The key the value of every <c>queryid</c> column is salted with, so one id means one statement in every PostgreSQL table.</summary>
    private const string PgQueryIdSaltKey = "pg_statement_stats.queryid";

    /// <summary>Tables per database and views per database the schema inventory holds: the <c>Orders0</c> to <c>Orders399</c> and <c>Customers</c> tables and
    /// <c>VOrders0</c> to <c>VOrders9</c> views the query text names, so a name in the text is a name in the inventory.</summary>
    private const int InventoryTablesPerDatabase = 401;

    private const int InventoryViewsPerDatabase = 10;

    /// <summary>The tables <see cref="WriteInventoryAsync"/> writes, left out of the generic catalog seed.</summary>
    private static readonly HashSet<string> InventoryTables = new(StringComparer.Ordinal)
    {
        "object_inventory", "object_dependencies", "schema_capture_passes", "column_stats_runs",
    };

    /// <summary>
    /// Rows a server writes in one day at scale 1.0, for the high-volume tables (plan section 6). #11715: the three busiest tables are a test store's busiest
    /// server as measured over a day (about 23,000, 30,000 and 28,000 rows an hour), where the plan's figures were 1.9, 1.4 and 1.5 times that, so a raw read of a
    /// day scanned more blocks than a real store's does.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, long> BusyRowsPerDay = new Dictionary<string, long>(StringComparer.Ordinal)
    {
        ["query_stats"] = 552_000,
        ["procedure_stats"] = 720_000,
        ["query_store_stats"] = 672_000,
        ["query_store_interval_wide"] = 500_000,
        ["wait_stats"] = 500_000,
        ["query_snapshots"] = 5_000,
        ["session_stats"] = 5_000,
        ["waiting_tasks"] = 500,
        ["pg_statement_stats"] = 500_000,
        ["pg_wait_sampling"] = 100_000,
    };

    /// <summary>The tables a blocking-heavy server writes at its 0.25 scale (the query and wait families).</summary>
    private static readonly HashSet<string> QueryAndWaitFamilies = new(StringComparer.Ordinal)
    {
        "query_stats", "procedure_stats", "query_store_stats", "query_store_interval_wide", "wait_stats",
    };

    /// <summary>Events a day, by server kind, for the three blocking tables: busy, blocking, then the two quiet servers (plan section 6).</summary>
    private static readonly IReadOnlyDictionary<string, int[]> EventsPerDay = new Dictionary<string, int[]>(StringComparer.Ordinal)
    {
        // busy, blocking, quiet 1, quiet 2. The busy server's deadlocks are two a day, not one: a day's events start at its midnight, so one a day put the newest one exactly 24 hours
        // before the seed's end and a 24-hour trend window read just after it found none (the Viewer and web Overview deadlock trends answered hollow, #11715).
        ["blocked_process_reports"] = [2, 100, 3, 7],
        ["deadlocks"] = [2, 100, 0, 2],
        ["dmv_blocking_snapshots"] = [1, 10, 1, 0],
    };

    /// <summary>Rows one collection writes at scale 1.0 for the tables that differ from <see cref="DefaultRowsPerCollection"/>.</summary>
    private static readonly IReadOnlyDictionary<string, int> RowsPerCollection = new Dictionary<string, int>(StringComparer.Ordinal)
    {
        ["latch_stats"] = 30, ["cpu_scheduler_stats"] = 16, ["plan_cache_stats"] = 8, ["cpu_utilization_stats"] = 1,
        ["file_io_stats"] = 200, ["memory_stats"] = 1, ["memory_clerks"] = 50, ["memory_pressure_events"] = 2, ["tempdb_stats"] = 1,
        ["perfmon_stats"] = 100, ["server_config"] = 80, ["database_config"] = 300, ["database_states"] = ListedDatabases,
        ["memory_grant_stats"] = 10, ["attention_events"] = 5, ["long_query_completions"] = 3, ["system_health_events"] = 10,
        ["default_trace_events"] = 10, ["running_jobs"] = 15, ["database_size_stats"] = 600, ["index_object_stats"] = 20_000,
        ["server_properties"] = 1, ["session_summary_stats"] = 40, ["job_history"] = 3, ["agent_status"] = 3,
        ["ag_replica_states"] = 4, ["ag_database_replica_states"] = 20, ["plan_correction"] = 25, ["pvs_stats"] = 300,
        ["query_store_health"] = 300, ["database_scoped_config"] = 6000, ["trace_flags"] = 6, ["spinlock_stats"] = 30,
    };

    private const int DefaultRowsPerCollection = 20;

    /// <summary>The cadence, in minutes, when the store's schedule has no row for a table.</summary>
    private const int DefaultCadenceMinutes = 15;

    private static readonly string[] WaitTypes =
    [
        "PAGEIOLATCH_SH", "PAGEIOLATCH_EX", "PAGEIOLATCH_UP", "WRITELOG", "LCK_M_S", "LCK_M_X", "LCK_M_U", "LCK_M_IX", "LCK_M_IS",
        "CXPACKET", "CXCONSUMER", "SOS_SCHEDULER_YIELD", "ASYNC_NETWORK_IO", "RESOURCE_SEMAPHORE", "THREADPOOL", "IO_COMPLETION",
        "ASYNC_IO_COMPLETION", "BACKUPIO", "BACKUPBUFFER", "LATCH_EX", "LATCH_SH", "PAGELATCH_EX", "PAGELATCH_SH", "PAGELATCH_UP",
        "TRACEWRITE", "SLEEP_TASK", "HADR_SYNC_COMMIT", "HADR_CLUSAPI_CALL", "DTC", "MSQL_XP", "OLEDB", "EXECSYNC", "CMEMTHREAD",
        "SOS_PHYS_PAGE_CACHE", "WRITE_COMPLETION", "LOGBUFFER", "LOGMGR_RESERVE_APPEND", "PREEMPTIVE_OS_WRITEFILEGATHER",
        "PREEMPTIVE_OS_FLUSHFILEBUFFERS", "QDS_ASYNC_QUEUE", "RESOURCE_SEMAPHORE_QUERY_COMPILE", "SOS_WORK_DISPATCHER",
        "PWAIT_EXTENSIBILITY_CLEANUP_TASK", "BROKER_RECEIVE_WAITFOR", "HADR_WORK_QUEUE", "XE_TIMER_EVENT", "LAZYWRITER_SLEEP",
        "CHECKPOINT_QUEUE", "REQUEST_FOR_DEADLOCK_SEARCH", "DIRTY_PAGE_POLL", "SQLTRACE_INCREMENTAL_FLUSH_SLEEP",
        "PARALLEL_REDO_WORKER_WAIT_WORK", "LCK_M_SCH_M", "LCK_M_SCH_S", "LCK_M_RS_S", "LCK_M_RIn_NL", "PAGEIOLATCH_NL",
    ];

    /// <summary>A small showplan document: a seek with a missing index, so a read that parses plans parses this one.</summary>
    private const string FixturePlan =
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\"><BatchSequence><Batch><Statements>" +
        "<StmtSimple StatementText=\"SELECT o.col FROM dbo.Orders0 AS o WHERE o.k = @k\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"0.5\">" +
        "<QueryPlan CachedPlanSize=\"24\" CompileTime=\"2\" CompileCPU=\"2\" CompileMemory=\"120\"><MissingIndexes><MissingIndexGroup Impact=\"45\">" +
        "<MissingIndex Database=\"[SeedDb]\" Schema=\"[dbo]\" Table=\"[Orders0]\"><ColumnGroup Usage=\"EQUALITY\"><Column Name=\"[k]\" ColumnId=\"1\"/></ColumnGroup></MissingIndex></MissingIndexGroup></MissingIndexes>" +
        "<RelOp NodeId=\"0\" PhysicalOp=\"Index Seek\" LogicalOp=\"Index Seek\" EstimateRows=\"100\" EstimateIO=\"0.2\" EstimateCPU=\"0.05\" AvgRowSize=\"12\" EstimatedTotalSubtreeCost=\"0.5\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">" +
        "<OutputList/><IndexScan Ordered=\"1\" ScanDirection=\"FORWARD\" ForcedIndex=\"0\" ForceSeek=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/>" +
        "<Object Database=\"[SeedDb]\" Schema=\"[dbo]\" Table=\"[Orders0]\" Index=\"[IX_Orders0_k]\" IndexKind=\"NonClustered\" Alias=\"[o]\"/></IndexScan></RelOp></QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    private const string QueryTextExpression =
        "'SELECT o.col_' || (g % 20) || ', c.name FROM dbo.Orders' || (g % 400) || ' AS o JOIN dbo.Customers AS c ON c.id = o.customer_id WHERE o.k = ' || g";

    private const string BlockedProcessXml =
        "<blocked-process-report monitorLoop=\"332\"><blocked-process><process id=\"process1\" spid=\"55\" ecid=\"0\" waittime=\"12345\" waitresource=\"KEY: 5:72057594046185472 (abc123)\" lockMode=\"U\" status=\"suspended\" clientapp=\"App.Service1\" hostname=\"APPHOST01\" loginname=\"app_login_1\" isolationlevel=\"read committed (2)\">" +
        "<executionStack><frame line=\"5\" stmtstart=\"100\" stmtend=\"300\" sqlhandle=\"0x01\"/></executionStack><inputbuf>UPDATE dbo.Orders SET status = 1 WHERE id = 1;</inputbuf></process></blocked-process>" +
        "<blocking-process><process spid=\"66\" ecid=\"0\" status=\"sleeping\" isolationlevel=\"read committed (2)\" clientapp=\"App.Service2\" hostname=\"APPHOST02\" loginname=\"app_login_2\" trancount=\"1\">" +
        "<executionStack/><inputbuf>BEGIN TRAN; UPDATE dbo.Orders SET status = 2 WHERE id = 1;</inputbuf></process></blocking-process></blocked-process-report>";

    private const string DeadlockXml =
        "<deadlock><victim-list><victimProcess id=\"process1\"/></victim-list><process-list>" +
        "<process id=\"process1\" taskpriority=\"0\" logused=\"10000\" waitresource=\"KEY: 5:72057594038386688 (8194443284a0)\" waittime=\"2500\" ownerId=\"1\" transactionname=\"user_transaction\" status=\"suspended\" spid=\"55\" clientapp=\"App.Service1\" hostname=\"APPHOST01\" loginname=\"app_login_1\" isolationlevel=\"read committed (2)\">" +
        "<executionStack><frame procname=\"dbo.UpdateOrders\" line=\"12\" stmtstart=\"400\" stmtend=\"600\" sqlhandle=\"0x01\">UPDATE dbo.Orders SET status = 1 WHERE id = @id</frame></executionStack><inputbuf>EXEC dbo.UpdateOrders @id = 1</inputbuf></process>" +
        "<process id=\"process2\" taskpriority=\"0\" logused=\"10000\" waitresource=\"KEY: 5:72057594038452224 (9194443284b1)\" waittime=\"2400\" ownerId=\"2\" transactionname=\"user_transaction\" status=\"suspended\" spid=\"66\" clientapp=\"App.Service2\" hostname=\"APPHOST02\" loginname=\"app_login_2\" isolationlevel=\"read committed (2)\">" +
        "<executionStack><frame procname=\"dbo.UpdateCustomers\" line=\"9\" stmtstart=\"300\" stmtend=\"500\" sqlhandle=\"0x02\">UPDATE dbo.Customers SET name = @n WHERE id = @id</frame></executionStack><inputbuf>EXEC dbo.UpdateCustomers @id = 1</inputbuf></process>" +
        "</process-list><resource-list></resource-list></deadlock>";

    private static readonly System.Text.RegularExpressions.Regex CumulativeName =
        new(@"^(total_|execution_count$|waiting_tasks_count$|wait_time_ms$|signal_wait_time_ms$|num_of_|io_stall)", System.Text.RegularExpressions.RegexOptions.Compiled);

    /// <summary>One column of a seeded table.</summary>
    private sealed record Column(string Name, string Type, bool NotNull, bool HasDefault);

    /// <summary>A table the seed writes, with the column that holds its time.</summary>
    private sealed record SeedTable(string Name, string TimeColumn, IReadOnlyList<Column> Columns, bool PostgresOnly);

    private sealed record ServerSpec(string Name, DarlingSeededServerKind Kind, double Scale);

    private static readonly ServerSpec[] ServerSpecs =
    [
        new("SeedBusy01", DarlingSeededServerKind.Busy, 1.0),
        new("SeedBlocking01", DarlingSeededServerKind.Blocking, 0.25),
        new("SeedQuiet01", DarlingSeededServerKind.Quiet, 0.05),
        new("SeedQuiet02", DarlingSeededServerKind.Quiet, 0.05),
        new("SeedPg01", DarlingSeededServerKind.PostgreSql, 1.0),
    ];

    private const int FirstServerId = 9001;

    /// <summary>The seeded server's UTC offset in minutes: 0 for every server but the first quiet one, which sits five hours behind UTC.</summary>
    internal static int UtcOffsetMinutes(DarlingSeededServer server) => server.ServerName == "SeedQuiet01" ? -300 : 0;

    /// <summary>
    /// Creates a database on the cluster <paramref name="adminConnectionString"/> names, builds the product's store in it, registers the five
    /// servers and writes the 7 days ending at <paramref name="endUtc"/>, oldest day first. <paramref name="scale"/> multiplies every server's
    /// volume except the daily event counts of the blocking tables, which are the plan's own small numbers. The phases, when given, run
    /// before the first day, after each day and at the end. A <paramref name="subset"/> writes less, for a test that reads only part of the store.
    /// </summary>
    internal static async Task<DarlingSeeded> SeedAsync(
        string adminConnectionString, DateTime endUtc, double scale, IDarlingSeedPhases? phases, CancellationToken ct, DarlingSeedSubset? subset = null)
    {
        subset ??= new DarlingSeedSubset();
        var timings = new Dictionary<string, TimeSpan>(StringComparer.Ordinal);
        var rows = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);

        var databaseName = "pm_speedbudget_" + Guid.NewGuid().ToString("N")[..12];
        var adminBuilder = new NpgsqlConnectionStringBuilder(adminConnectionString) { Pooling = false };
        await using (var admin = new NpgsqlConnection(adminBuilder.ConnectionString))
        {
            await admin.OpenAsync(ct);
            await ExecuteAsync(admin, $"CREATE DATABASE \"{databaseName}\"", ct);
            await ExecuteAsync(admin, $"ALTER DATABASE \"{databaseName}\" SET search_path = {PgSchemaGenerator.SearchPath}", ct);
        }

        var ownerBuilder = new NpgsqlConnectionStringBuilder(adminBuilder.ConnectionString) { Database = databaseName, Pooling = true, MaxPoolSize = 16 };
        var connectionString = DarlingStoreConnection.PinSessionTimeZoneUtc(ownerBuilder.ConnectionString);

        try
        {
            await ProductStoreObjects.BuildAsync(connectionString, ct);
            await NarrowRawChunkIntervalsAsync(connectionString, ct);

            /* #11715: the day statements write whole-second TIMESTAMP literals, so a day's first collection sits just before a day bound that carries a fraction. It then
               belongs to the previous day's range, which was processed before the row existed, and no day step counts it. Every day bound is the whole second. */
            var end = DateTime.SpecifyKind(new DateTime(endUtc.Ticks - endUtc.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
            var start = end.AddDays(-Days);
            var servers = await RegisterServersAsync(connectionString, ct);

            await using var dataSource = NpgsqlDataSource.Create(connectionString);
            var tables = await ReadCatalogAsync(dataSource, ct);

            /* #11715: with the service-state steps the Query Store wide table is written from the raw rows by the service's own fill (DarlingSpeedBudgetState), so it
               holds what a fill produces and the coverage ledger covers it. Without them nothing fills it, and the seed writes it directly. */
            if (phases is not null)
            {
                tables = tables.Where(t => t.Name != "query_store_interval_wide").ToList();
            }

            /* #11775: PM_SEED_ONLY=query_stats,procedure_stats seeds only the named collect tables (the day statements and the day steps over them), for a lab of one read:
               the seed at scale 0.25 took 1,315 s. Unset, nothing changes. A store seeded this way is for a lab and is not the first-call pass's store. */
            if (Environment.GetEnvironmentVariable("PM_SEED_ONLY") is { Length: > 0 } only)
            {
                var named = only.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries).ToHashSet(StringComparer.Ordinal);
                tables = tables.Where(t => named.Contains(t.Name)).ToList();
            }

            var allFamilies = subset.Tables is null;
            if (subset.Tables is { } wanted)
            {
                var missing = wanted.Except(tables.Select(t => t.Name), StringComparer.Ordinal).ToList();
                if (missing.Count > 0)
                {
                    throw new ArgumentException("The seed writes no day rows for: " + string.Join(", ", missing), nameof(subset));
                }

                tables = tables.Where(t => wanted.Contains(t.Name, StringComparer.Ordinal)).ToList();
            }

            var unknown = (subset.ServerNames ?? []).Except(servers.Select(s => s.ServerName), StringComparer.Ordinal).ToList();
            if (unknown.Count > 0)
            {
                throw new ArgumentException("The seed registers no server named: " + string.Join(", ", unknown), nameof(subset));
            }

            var dayServers = subset.ServerNames is { } names ? servers.Where(s => names.Contains(s.ServerName, StringComparer.Ordinal)).ToList() : servers;

            var cadences = await ReadCadencesAsync(dataSource, ct);

            if (phases is not null)
            {
                await TimedAsync(timings, "BeforeInsertsAsync", () => phases.BeforeInsertsAsync(connectionString, start, end, ct));
            }

            var filledByService = phases is not null;

            await WriteDimensionsAsync(dataSource, servers, end, rows, ct);
            if (allFamilies)
            {
                await WriteInventoryAsync(dataSource, servers, start, end, rows, ct);
                await WriteStoreAndServiceFamiliesAsync(dataSource, servers, start, end, rows, ct);
                await WriteSqlServerStateAsync(dataSource, servers, start, end, rows, ct);
                await WriteSqlServerEventsAsync(dataSource, servers, start, end, scale, rows, ct);
            }

            var insertWatch = Stopwatch.StartNew();
            var collectorNames = cadences.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray();
            var queryStoreTables = tables.Where(t => QueryStoreFamily(t.Name, filledByService)).ToList();

            /* #11715: the Query Store history before the week, written first and closed by the same day steps, so the wide table is filled and the chunks
               compressed as they would be. Their day index is 0 (BuildDayStatements), so the week's rows keep the counters they had without them. */
            for (var day = -QueryStoreExtraDays; day < 0 && subset.Days == Days; day++)
            {
                var dayStart = start.AddDays(day);
                var dayEnd = dayStart.AddDays(1);
                var statements = BuildDayStatements(queryStoreTables, dayServers, cadences, scale, dayStart, day, collectorNames, filledByService);
                await RunStatementsAsync(dataSource, statements, rows, ct);

                if (phases is not null)
                {
                    insertWatch.Stop();
                    await TimedAsync(timings, "AfterDayAsync", () => phases.AfterDayAsync(connectionString, dayStart, dayEnd, ct));
                    insertWatch.Start();
                }
            }

            for (var day = Days - subset.Days; day < Days; day++)
            {
                var dayStart = start.AddDays(day);
                var dayEnd = dayStart.AddDays(1);
                var statements = BuildDayStatements(tables, dayServers, cadences, scale, dayStart, day, collectorNames, filledByService);
                await RunStatementsAsync(dataSource, statements, rows, ct);

                if (phases is not null)
                {
                    insertWatch.Stop();
                    await TimedAsync(timings, "AfterDayAsync", () => phases.AfterDayAsync(connectionString, dayStart, dayEnd, ct));
                    insertWatch.Start();
                }
            }

            if (allFamilies)
            {
                await WritePgTargetFamiliesAsync(dataSource, servers, end, rows, ct);
            }

            insertWatch.Stop();
            timings["inserts"] = insertWatch.Elapsed;
            if (allFamilies)
            {
                await WriteSqlServerChangesAsync(dataSource, servers, end, rows, ct);
                await WriteSqlServerAgentAsync(dataSource, servers, end, scale, rows, ct);
                if (subset.TagsAndSchemaVersions)
                {
                    await WriteSqlServerObjectsAsync(dataSource, servers, end, scale, rows, ct);
                }
            }

            if (phases is not null)
            {
                await TimedAsync(timings, "FinishAsync", () => phases.FinishAsync(connectionString, end, ct));
            }

            return new DarlingSeeded(connectionString, databaseName, start, end, servers, new Dictionary<string, long>(rows), timings);
        }
        catch
        {
            await DropDatabaseAsync(adminBuilder.ConnectionString, databaseName);
            throw;
        }
    }

    /// <summary>The raw tables a busy store's ingest rate has taken to the narrowest rung of <see cref="RawChunkIntervalPlanner.RungHours"/>.</summary>
    private static readonly string[] NarrowedRawTables = ["query_stats", "procedure_stats", "query_store_stats"];

    /// <summary>
    /// #11715: on a real store the chunks of these tables that touch the last day are 6 hour chunks, because the service's daily reconcile
    /// (<see cref="RawChunkIntervalReconciler"/>) narrows a table one rung a day by its ingest rate, and a fresh seed has no compressed chunk for it to read a rate
    /// from. So the seed sets the rung the reconcile ends on, with the reconcile's own statement, before the first row is written: the newest day is four chunks
    /// a table, not one daily chunk that holds every server's rows.
    /// </summary>
    private static async Task NarrowRawChunkIntervalsAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        foreach (var table in NarrowedRawTables)
        {
            await using var command = new NpgsqlCommand(RawChunkIntervalReconciler.SetChunkTimeIntervalSql, connection);
            command.Parameters.AddWithValue(table);
            command.Parameters.AddWithValue(RawChunkIntervalPlanner.RungHours[^1]);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>Drops the seeded database.</summary>
    internal static async Task DropAsync(DarlingSeeded seeded, CancellationToken ct)
    {
        var current = new NpgsqlConnectionStringBuilder(seeded.ConnectionString);
        NpgsqlConnection.ClearPool(new NpgsqlConnection(seeded.ConnectionString));
        current.Database = "postgres";
        current.Pooling = false;
        await DropDatabaseAsync(current.ConnectionString, seeded.DatabaseName, ct);
    }

    private static async Task DropDatabaseAsync(string adminConnectionString, string databaseName, CancellationToken ct = default)
    {
        try
        {
            await using var admin = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(adminConnectionString) { Database = "postgres", Pooling = false }.ConnectionString);
            await admin.OpenAsync(ct);
            /* The store has TimescaleDB job workers: let the running ones finish before the FORCE drop (ScratchPostgres.QuiesceTimescaleJobsAsync). */
            await ScratchPostgres.QuiesceTimescaleJobsAsync(adminConnectionString, databaseName, ct);
            await ExecuteAsync(admin, $"DROP DATABASE IF EXISTS \"{databaseName}\" WITH (FORCE)", ct);
        }
        catch when (ct == default)
        {
            // The seed's own failure is the one to report.
        }
    }

    private static async Task TimedAsync(Dictionary<string, TimeSpan> timings, string name, Func<Task> body)
    {
        var watch = Stopwatch.StartNew();
        await body();
        timings[name] = (timings.TryGetValue(name, out var before) ? before : TimeSpan.Zero) + watch.Elapsed;
    }

    /* ---------------- registry ---------------- */

    private static async Task<IReadOnlyList<DarlingSeededServer>> RegisterServersAsync(string connectionString, CancellationToken ct)
    {
        var result = new List<DarlingSeededServer>();
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        var utcNow = DateTime.UtcNow;
        var now = DateTime.SpecifyKind(new DateTime(utcNow.Ticks - utcNow.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
        var id = FirstServerId;
        foreach (var spec in ServerSpecs)
        {
            var postgres = spec.Kind == DarlingSeededServerKind.PostgreSql;

            /* The registry write the service makes at a connect (DarlingObservability.UpsertServerSql), then the configured entry. */
            await using (var upsert = new NpgsqlCommand(DarlingObservability.UpsertServerSql, connection))
            {
                upsert.Parameters.AddWithValue(id);
                upsert.Parameters.AddWithValue(spec.Name);
                upsert.Parameters.AddWithValue(spec.Name);
                upsert.Parameters.AddWithValue(postgres ? DBNull.Value : 3);
                upsert.Parameters.AddWithValue(postgres ? DBNull.Value : 16);
                upsert.Parameters.AddWithValue(postgres ? "postgres" : "sqlserver");
                upsert.Parameters.AddWithValue(now);
                upsert.Parameters.AddWithValue(0m);
                upsert.Parameters.AddWithValue(postgres ? 17 : DBNull.Value);
                upsert.Parameters.AddWithValue(DBNull.Value);
                upsert.Parameters.AddWithValue(postgres ? DBNull.Value : false);
                upsert.Parameters.AddWithValue(postgres ? DBNull.Value : false);
                upsert.Parameters.AddWithValue(postgres ? false : DBNull.Value);
                upsert.Parameters.AddWithValue(postgres ? DBNull.Value : false);
                await upsert.ExecuteNonQueryAsync(ct);
            }

            await using (var config = new NpgsqlCommand(
                "INSERT INTO config.config_monitored_servers (server_id, name, host, engine, port) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (server_id) DO NOTHING", connection))
            {
                config.Parameters.AddWithValue(id);
                config.Parameters.AddWithValue(spec.Name);
                config.Parameters.AddWithValue("seed-" + spec.Name.ToLowerInvariant() + ".invalid");
                config.Parameters.AddWithValue(postgres ? "postgres" : "sqlserver");
                config.Parameters.AddWithValue(postgres ? 5432 : 0);
                await config.ExecuteNonQueryAsync(ct);
            }

            result.Add(new DarlingSeededServer(id, spec.Name, spec.Kind, spec.Scale));
            id++;
        }

        return result;
    }

    /* ---------------- catalog ---------------- */

    /// <summary>The tables to seed: every hypertable in collect, plus the partitioned Query Store interval table.</summary>
    private static async Task<IReadOnlyList<SeedTable>> ReadCatalogAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        const string sql = """
            SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, (a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> '')
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'collect'
            JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
            WHERE c.relkind IN ('r', 'p')
              AND (c.relname = 'query_store_interval_wide'
                   OR EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = 'collect' AND h.hypertable_name = c.relname))
            ORDER BY c.relname, a.attnum
            """;
        var byTable = new Dictionary<string, List<Column>>(StringComparer.Ordinal);
        await using (var command = dataSource.CreateCommand(sql))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var table = reader.GetString(0);
                if (!byTable.TryGetValue(table, out var list))
                {
                    byTable[table] = list = [];
                }

                list.Add(new Column(reader.GetString(1), reader.GetString(2), reader.GetBoolean(3), reader.GetBoolean(4)));
            }
        }

        var tables = new List<SeedTable>();
        foreach (var (name, columns) in byTable)
        {
            /* The inventory tables are written by WriteInventoryAsync, with names that match the query text and each other. */
            if (InventoryTables.Contains(name) || AgentSeededTables.Contains(name))
            {
                continue;
            }

            var timeColumn = columns.FirstOrDefault(c => c.Name == "collection_time") ?? columns.FirstOrDefault(c => c.Name == "capture_time");
            if (timeColumn is null || columns.All(c => c.Name != "server_id"))
            {
                continue;
            }

            tables.Add(new SeedTable(name, timeColumn.Name, columns, name.StartsWith("pg_", StringComparison.Ordinal)));
        }

        return tables.OrderBy(t => t.Name, StringComparer.Ordinal).ToList();
    }

    /// <summary>The store's collector cadence in minutes, by collector name: the shortest enabled interval.</summary>
    private static async Task<IReadOnlyDictionary<string, int>> ReadCadencesAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        /* The shipped schedule, then the fleet-wide rows the store holds over it (a fresh store holds none). */
        var result = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, entry) in PerformanceMonitor.Collectors.CollectorScheduleDefaults.All.Where(e => e.Value.DefaultEnabled))
        {
            result[name] = entry.FrequencyMinutes <= 0 ? 1440 : entry.FrequencyMinutes;
        }

        await using var command = dataSource.CreateCommand(
            "SELECT collector_name, min(frequency_minutes) FILTER (WHERE frequency_minutes > 0) FROM config.config_collector_schedules WHERE enabled IS NOT FALSE AND server_id IS NULL GROUP BY collector_name");
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (!reader.IsDBNull(1))
            {
                result[reader.GetString(0)] = Math.Max(1, reader.GetInt32(1));
            }
        }

        return result;
    }

    /* ---------------- generator ---------------- */

    private sealed record Statement(string Table, string Sql);

    private static List<Statement> BuildDayStatements(
        IReadOnlyList<SeedTable> tables, IReadOnlyList<DarlingSeededServer> servers, IReadOnlyDictionary<string, int> cadences,
        double scale, DateTime dayStart, int dayIndex, string[] collectorNames, bool filledByService)
    {
        var statements = new List<Statement>();
        foreach (var table in tables)
        {
            foreach (var server in servers)
            {
                var postgres = server.Kind == DarlingSeededServerKind.PostgreSql;
                if (table.PostgresOnly != postgres)
                {
                    continue;
                }

                var plan = Plan(table, server, cadences, scale);
                if (plan.RowsPerCollection <= 0 || plan.Collections <= 0)
                {
                    continue;
                }

                /* #11715: the week keeps its own day index, so its cumulative counters (ord) and the rates the regression reads compare are the week's as they
                   were before the extra days. A day before the week has a negative index and takes 0: its counters start from the bottom, as the week's first day's do. */
                var index = QueryStoreFamily(table.Name, filledByService) ? Math.Max(dayIndex, 0) : dayIndex;
                statements.Add(new Statement(table.Name, InsertSql(table, server, plan, dayStart, index, collectorNames)));
            }
        }

        return statements;
    }

    /// <summary>The collector's cadence for a table: the collector is named like the table, singular or plural.</summary>
    internal static int CadenceOf(string table, IReadOnlyDictionary<string, int> cadences)
    {
        foreach (var candidate in new[] { table, table.TrimEnd('s'), table + "s", table.Replace("_stats", string.Empty), table.Replace("_events", string.Empty) })
        {
            if (cadences.TryGetValue(candidate, out var minutes))
            {
                return minutes;
            }
        }

        return DefaultCadenceMinutes;
    }

    private sealed record VolumePlan(long Collections, long RowsPerCollection, int CadenceMinutes, int Pool);

    private static VolumePlan Plan(SeedTable table, DarlingSeededServer server, IReadOnlyDictionary<string, int> cadences, double scale)
    {
        var cadence = CadenceOf(table.Name, cadences);
        var collections = Math.Max(1, 1440 / cadence);
        var pool = table.Name == "pg_statement_stats" ? PgQueryIdPool : HashPool;

        if (EventsPerDay.TryGetValue(table.Name, out var events))
        {
            var count = events[server.Kind switch
            {
                DarlingSeededServerKind.Busy => 0,
                DarlingSeededServerKind.Blocking => 1,
                _ => server.ServerId == FirstServerId + 2 ? 2 : 3,
            }];
            return new VolumePlan(count, 1, count > 0 ? Math.Max(1, 1440 / count) : 1440, pool);
        }

        var serverScale = server.Kind == DarlingSeededServerKind.Blocking && !QueryAndWaitFamilies.Contains(table.Name) ? 1.0 : server.Scale;
        long perCollection;
        if (BusyRowsPerDay.TryGetValue(table.Name, out var perDay))
        {
            perCollection = (long)Math.Max(1, Math.Round(perDay * serverScale * scale / collections));
        }
        else if (table.PostgresOnly)
        {
            var name = table.Name;
            var objects = name.Contains("database", StringComparison.Ordinal) ? 20
                : name.Contains("table", StringComparison.Ordinal) || name.Contains("index", StringComparison.Ordinal)
                  || name.Contains("autovacuum", StringComparison.Ordinal) || name.Contains("column", StringComparison.Ordinal)
                  || name.Contains("predicate", StringComparison.Ordinal) ? 300 : 5;
            perCollection = (long)Math.Max(1, Math.Round(objects * scale));
        }
        else
        {
            var perCollectionBase = RowsPerCollection.TryGetValue(table.Name, out var r) ? r : DefaultRowsPerCollection;
            perCollection = (long)Math.Max(1, Math.Round(perCollectionBase * serverScale * scale));
        }

        return new VolumePlan(collections, perCollection, cadence, pool);
    }

    private static string InsertSql(SeedTable table, DarlingSeededServer server, VolumePlan plan, DateTime dayStart, int dayIndex, string[] collectorNames)
    {
        var names = table.Columns.Select(c => c.Name).ToHashSet(StringComparer.Ordinal);
        var hasHash = names.Contains("query_hash") || names.Contains("query_plan_hash") || names.Contains("sql_handle") || names.Contains("plan_handle")
                      || (names.Contains("query_id") && table.Name != "query_store_interval_wide") || names.Contains("queryid");
        var keyExpression = hasHash ? "g % " + plan.Pool : "g % " + plan.RowsPerCollection;

        var columnList = new List<string>();
        var valueList = new List<string>();
        foreach (var column in table.Columns)
        {
            var forced = column.Name == table.TimeColumn || column.Name == "server_id" || column.Name == "server_name";
            if (column.HasDefault && !forced)
            {
                continue;
            }

            var expression = ValueExpression(table, column, names, server, plan, collectorNames);
            if (expression is null)
            {
                if (column.NotNull)
                {
                    throw new InvalidOperationException($"The seed has no value for NOT NULL column {table.Name}.{column.Name} ({column.Type}).");
                }

                continue;
            }

            columnList.Add("\"" + column.Name + "\"");
            valueList.Add(expression);
        }

        var total = plan.Collections * plan.RowsPerCollection;
        var sb = new StringBuilder();
        sb.Append("INSERT INTO collect.\"").Append(table.Name).Append("\" (").Append(string.Join(", ", columnList)).Append(") SELECT ")
          .Append(string.Join(", ", valueList)).Append(" FROM (SELECT g AS i, g / ").Append(plan.RowsPerCollection).Append(" AS c, g % ").Append(plan.RowsPerCollection)
          .Append(" AS j, ").Append(keyExpression).Append(" AS k, TIMESTAMP '").Append(dayStart.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture))
          .Append("' + (g / ").Append(plan.RowsPerCollection).Append(") * ").Append(plan.CadenceMinutes).Append(" * INTERVAL '1 minute' AS ts, ")
          .Append((long)dayIndex * plan.Collections).Append(" + g / ").Append(plan.RowsPerCollection).Append(" AS ord FROM generate_series(0::bigint, ")
          .Append(total - 1).Append("::bigint) AS g) s");
        return sb.ToString();
    }

    private static string Hash(string expression) => "(hashint8((" + expression + ")::bigint)::bigint & 2147483647)";

    /// <summary>The SQL expression for one column of one row, from its name and type; null when the column is left to its default or NULL.</summary>
    private static string? ValueExpression(
        SeedTable table, Column column, HashSet<string> names, DarlingSeededServer server, VolumePlan plan, string[] collectorNames)
    {
        var name = column.Name;
        var type = column.Type.ToLowerInvariant();
        /* A PostgreSQL query id is one value set wherever it appears, so pg_statement_text (WriteInventoryAsync) joins every table that carries it. */
        var salt = Math.Abs(StableHash(name == "queryid" ? PgQueryIdSaltKey : table.Name + "." + name)) % 100000;
        var h = Hash("k * 131 + " + salt);

        if (name == table.TimeColumn) return "ts";
        if (name == "server_id") return server.ServerId.ToString(CultureInfo.InvariantCulture);
        if (name == "server_name") return "'" + server.ServerName + "'";

        /* The server's clock offset in whole minutes (#11715 phase 2): the reads that turn a server-local event time into UTC subtract it, and a hashed value
           up to 99999 minutes put every such event outside any window. */
        if (table.Name == "server_properties" && name == "utc_offset_minutes") return "(" + UtcOffsetMinutes(server).ToString(CultureInfo.InvariantCulture) + ")::" + column.Type;
        /* F3 (#11715): values a real server reports where the generic number would fail a read (DarlingSpeedBudgetStore.SqlServerState.cs). */
        if (SqlServerStateValue(table.Name, name, "k") is { } serverState) return serverState;

        if (table.Name == "collection_log")
        {
            switch (name)
            {
                case "collector_name": return collectorNames.Length == 0 ? "'wait_stats'" : "(ARRAY[" + string.Join(", ", collectorNames.Select(n => "'" + n + "'")) + "])[1 + (j % " + collectorNames.Length + ")::int]";
                case "status": return "CASE WHEN " + h + " % 200 = 0 THEN 'ERROR' ELSE 'SUCCESS' END";
                case "error_message": return "CASE WHEN " + h + " % 200 = 0 THEN 'Timeout expired.' END";
                case "duration_ms": return "(" + h + " % 900)::int + 20";
                case "rows_collected": return "(" + h + " % 500)::int";
            }
        }

        /* A diverted payload: the row carries the content digest and no inline text, as the collector writes it. */
        if (names.Contains(name + "_digest") && (name == "query_text" || name == "query_plan_xml")) return null;
        if (name == "query_text_digest") return "sha256(convert_to('qt' || (k % " + HashPool + "), 'UTF8'))";
        if (name == "query_plan_digest" || (name == "digest" && table.Name == "query_store_plan_map")) return "sha256(convert_to('qp' || (k % " + HashPool + "), 'UTF8'))";

        if (table.Name == "blocked_process_reports" && name == "blocked_process_report_xml") return "'" + BlockedProcessXml.Replace("'", "''") + "'";
        if (table.Name == "deadlocks" && name == "deadlock_graph_xml") return "'" + DeadlockXml.Replace("'", "''") + "'";

        var isNumber = type is "bigint" or "integer" or "smallint";
        if (isNumber)
        {
            if (name == "query_id" || name == "plan_id") return "j + 1";
            if (name == "runtime_stats_interval_id") return "(extract(epoch FROM ts)::bigint / 3600)";
            if (name == "database_id") return "(5 + k % " + QueryDatabases + ")::" + column.Type;
            /* A delta column is what the collector computes between two snapshots: positive on most rows, zero on an idle one. */
            if (name.StartsWith("delta_", StringComparison.Ordinal) || name.Contains("_delta", StringComparison.Ordinal))
            {
                return "(CASE WHEN " + Hash("i * 977") + " % 5 = 0 THEN 0 ELSE 1 + " + h + " % 997 END)::" + column.Type;
            }

            /* A cumulative counter is the key's rate times the collections so far, so it never falls and each step is that rate (previous plus delta). */
            if (type == "bigint" && CumulativeName.IsMatch(name))
            {
                return "(1 + " + h + " % 997) * (ord + 1)";
            }

            return type switch
            {
                "smallint" => "(" + h + " % 100)::smallint",
                "integer" => "(" + h + " % 100000)::int",
                _ => "(" + h + " % 1000000)::bigint",
            };
        }

        if (type.StartsWith("timestamp", StringComparison.Ordinal))
        {
            if (name == "interval_start_time_utc") return "date_trunc('hour', ts) - INTERVAL '1 hour'";
            if (name == "interval_end_time_utc") return "date_trunc('hour', ts)";
            /* The interval table's unique key holds first_execution_time, and a cadence under an hour writes several collections into one runtime-stats
               interval, so its rows carry the collection's own time. */
            if (name == "first_execution_time") return table.Name == "query_store_interval_wide" ? "ts" : "date_trunc('hour', ts)";
            if (name == "creation_time") return "ts - INTERVAL '30 days'";
            return "ts - (" + h + " % 3600) * INTERVAL '1 second'";
        }

        if (type == "text" || type.StartsWith("character varying", StringComparison.Ordinal) || type.StartsWith("character(", StringComparison.Ordinal))
        {
            if (name == "execution_type_desc") return "CASE WHEN " + h + " % 20 = 0 THEN 'Aborted' ELSE 'Regular' END";
            if (name == "replica_role") return "'PRIMARY'";
            if (name == "database_name" || name == "datname")
            {
                if (names.Contains("query_id")) return "'SeedDb' || lpad((j % " + QueryDatabases + ")::text, 3, '0')";
                return "'SeedDb' || lpad(((CASE WHEN " + (ListedDatabasesTable(table.Name) ? "TRUE" : "FALSE") + " THEN j % " + ListedDatabases + " ELSE k % " + QueryDatabases + " END))::text, 3, '0')";
            }

            if (name == "wait_type" || name == "wait_type_desc" || name.EndsWith("_wait_type", StringComparison.Ordinal))
            {
                return "CASE WHEN j < " + WaitTypes.Length + " THEN (ARRAY[" + string.Join(", ", WaitTypes.Select(w => "'" + w + "'")) + "])[1 + (j % " + WaitTypes.Length + ")::int] ELSE 'SEED_WAIT_' || j END";
            }

            if (name.EndsWith("_xml", StringComparison.Ordinal) || name == "query_plan" || name == "query_plan_text")
            {
                return "replace('" + FixturePlan + "', 'Orders0', 'Orders' || (k % 40))";
            }

            if (name == "query_text" || name == "sql_text" || name == "statement_text" || name == "query" || name.EndsWith("_query_text", StringComparison.Ordinal))
            {
                return QueryTextExpression.Replace("g %", "k %").Replace("|| g", "|| k");
            }

            if (name == "query_hash" || name.EndsWith("_hash", StringComparison.Ordinal) || name.EndsWith("_handle", StringComparison.Ordinal))
            {
                return "'0x' || upper(substr(md5(k::text || '" + name + "'), 1, 16))";
            }

            /* #12292: a procedure name carries one object type, as a real server's does (a schema's object names are unique across procedures, triggers and functions),
               so the type is drawn from the name's own hash and the same 25 values. */
            if (table.Name == "procedure_stats" && name == "object_type")
            {
                return "'object_type_' || (" + Hash("k * 131 + " + Math.Abs(StableHash(table.Name + ".object_name")) % 100000) + " % 25)";
            }

            if (name == "login_name" || name == "usename") return "'app_login_' || (k % 20)";
            if (name == "host_name" || name == "client_addr") return "'APPHOST' || lpad((k % 40)::text, 2, '0')";
            if (name == "program_name" || name == "application_name") return "'App.Service' || (k % 15)";
            return "'" + name + "_' || (" + h + " % 25)";
        }

        if (type == "boolean") return "(" + h + " % 5 = 0)";
        if (type == "uuid") return "md5(i::text || '" + name + "')::uuid";
        if (type == "bytea") return "sha256(convert_to(k::text || '" + name + "', 'UTF8'))";
        if (type == "jsonb" || type == "json") return "'{}'::" + type;
        if (type == "double precision" || type == "real") return "(" + h + " % 10000) / 100.0";
        if (type.StartsWith("numeric", StringComparison.Ordinal)) return "((" + h + " % 100000) / 100.0)::" + column.Type;

        return null;
    }

    private static bool ListedDatabasesTable(string table) =>
        table is "database_states" or "database_size_stats" or "database_config" or "database_scoped_config" or "query_store_health";

    private static int StableHash(string text)
    {
        var hash = 17;
        foreach (var ch in text)
        {
            hash = unchecked(hash * 31 + ch);
        }

        return hash;
    }

    /* ---------------- dimensions ---------------- */

    /// <summary>The text and plan dimensions the digests point at, and the Query Store text and plan map per server.</summary>
    private static async Task WriteDimensionsAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        var last = "TIMESTAMP '" + end.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";
        var statements = new List<Statement>
        {
            new("query_text_dim",
                "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) SELECT sha256(convert_to('qt' || g, 'UTF8')), " + QueryTextExpression + ", " + last +
                " FROM generate_series(0, " + (HashPool - 1) + ") AS g ON CONFLICT DO NOTHING"),
            new("query_plan_dim",
                "INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) SELECT sha256(convert_to('qp' || g, 'UTF8')), replace('" + FixturePlan +
                "', 'Orders0', 'Orders' || (g % 40)), " + last + " FROM generate_series(0, " + (HashPool - 1) + ") AS g ON CONFLICT DO NOTHING"),
        };

        foreach (var server in servers.Where(s => s.Kind != DarlingSeededServerKind.PostgreSql))
        {
            const int queries = 5000;
            statements.Add(new Statement("query_store_text",
                "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen, query_hash) SELECT " + server.ServerId +
                ", 'SeedDb' || lpad((g % " + QueryDatabases + ")::text, 3, '0'), g + 1, " + QueryTextExpression + ", " + last +
                ", '0x' || upper(substr(md5((g % " + HashPool + ")::text || 'query_hash'), 1, 16)) FROM generate_series(0, " + (queries - 1) + ") AS g ON CONFLICT DO NOTHING"));
            statements.Add(new Statement("query_store_plan_map",
                "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) SELECT " + server.ServerId +
                ", 'SeedDb' || lpad((g % " + QueryDatabases + ")::text, 3, '0'), g + 1, sha256(convert_to('qp' || (g % " + HashPool + "), 'UTF8')), '0x' || upper(substr(md5((g % " + HashPool +
                ")::text || 'query_plan_hash'), 1, 16)), " + last + " FROM generate_series(0, " + (queries - 1) + ") AS g ON CONFLICT DO NOTHING"));
        }

        await RunStatementsAsync(dataSource, statements, rows, ct);
    }

    /* ---------------- inventory ---------------- */

    /// <summary>
    /// The inventory the schema, column-statistics, object-usage and object-reference reads answer from, and the PostgreSQL statement text (#11715).
    /// Each SQL Server database holds <see cref="InventoryTablesPerDatabase"/> tables and <see cref="InventoryViewsPerDatabase"/> views named as the
    /// query text names them (<c>dbo.Orders17</c>, <c>dbo.Customers</c>) in the databases the per-query rows spread across (<c>SeedDb000</c> up), so a
    /// name in one table is a name in the others. A server holds as many of those databases as its scale says (20 for the busy server, 5, then 1).
    /// The text of every PostgreSQL query id is written with the id the statement tables carry (<see cref="PgQueryIdSaltKey"/>). The counts do not
    /// follow <c>scale</c>: they are small beside the raw rows and a read of them has to find them at any scale.
    /// </summary>
    private static async Task WriteInventoryAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<DarlingSeededServer> servers, DateTime start, DateTime end, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        string Ts(DateTime value) => "TIMESTAMP '" + value.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";
        var startTs = Ts(start);
        var endTs = Ts(end);
        var altered = Ts(start.AddDays(3));

        var parents = new List<Statement>();
        var children = new List<Statement>();

        var queryIdPool = Math.Max(PgQueryIdPool, HashPool);
        var queryIdSalt = Math.Abs(StableHash(PgQueryIdSaltKey)) % 100000;
        foreach (var server in servers.Where(s => s.Kind == DarlingSeededServerKind.PostgreSql))
        {
            /* #12172: the text carries its fingerprint, as a store has it after a text fetch, so the fingerprint rollup's fill builds every hour of the seed. */
            parents.Add(new Statement("pg_statement_text",
                "INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, statement_fingerprint) SELECT " + server.ServerId + ", q, min(t), " + startTs + ", " + endTs +
                ", " + PgStatementFingerprint.Expression("min(t)") +
                " FROM (SELECT " + Hash("k * 131 + " + queryIdSalt) + " % 1000000 AS q, 'SELECT o.col_' || (k % 20) || ', c.name FROM public.orders_' || (k % 400) || ' AS o JOIN public.customers AS c ON c.id = o.customer_id WHERE o.k = $1' AS t" +
                " FROM generate_series(0, " + (queryIdPool - 1) + ") AS k) AS ids GROUP BY q ON CONFLICT DO NOTHING"));
        }

        foreach (var server in servers.Where(s => s.Kind != DarlingSeededServerKind.PostgreSql))
        {
            var id = server.ServerId.ToString(CultureInfo.InvariantCulture);
            var name = "'" + server.ServerName + "'";
            var databases = Math.Max(1, (int)Math.Round(QueryDatabases * server.Scale));
            var key = "'server:" + id + "'";
            var db = "'SeedDb' || lpad(d.n::text, 3, '0')";
            var objectName = "CASE WHEN o.i < 400 THEN 'Orders' || o.i WHEN o.i = 400 THEN 'Customers' ELSE 'VOrders' || (o.i - 401) END";
            var grid = " FROM generate_series(0, " + (databases - 1) + ") AS d(n) CROSS JOIN generate_series(0, " + (InventoryTablesPerDatabase + InventoryViewsPerDatabase - 1) + ") AS o(i)";
            var hasAlter = "(o.i < 400 AND o.i % 50 = 0)";

            /* Versions: every object has its baseline, and every 50th table was altered on the third day, so the baseline version is closed and a second is current. */
            parents.Add(new Statement("schema_objects",
                "INSERT INTO collect.schema_objects (server_id, database_name, object_id, schema_name, object_name, object_type, valid_from, valid_to, change_kind, detected_by, " +
                "detected_on_server_id, modify_date, definition_hash, change_login, change_app, change_host, temporal_type, is_memory_optimized, durability, lock_escalation, " +
                "is_schema_bound, is_indexed, view_definition) SELECT " + id + ", " + db + ", 1000 + o.i, 'dbo', " + objectName + ", CASE WHEN o.i < " + InventoryTablesPerDatabase +
                " THEN 'U' ELSE 'V' END, CASE WHEN v.ver = 1 THEN " + altered + " ELSE " + startTs + " END, CASE WHEN v.ver = 0 AND " + hasAlter + " THEN " + altered +
                " END, CASE WHEN v.ver = 1 THEN 'altered' ELSE 'baseline' END, 'reconcile', " + id + ", CASE WHEN v.ver = 1 THEN " + altered + " ELSE " + startTs +
                " - INTERVAL '30 days' END, sha256(convert_to(" + objectName + " || v.ver, 'UTF8')), CASE WHEN v.ver = 1 THEN 'app_login_' || (o.i % 20) END, " +
                "CASE WHEN v.ver = 1 THEN 'App.Service' || (o.i % 15) END, CASE WHEN v.ver = 1 THEN 'APPHOST' || lpad((o.i % 40)::text, 2, '0') END, " +
                "CASE WHEN o.i < " + InventoryTablesPerDatabase + " THEN 'NON_TEMPORAL_TABLE' END, CASE WHEN o.i < " + InventoryTablesPerDatabase + " THEN FALSE END, " +
                "CASE WHEN o.i < " + InventoryTablesPerDatabase + " THEN 'SCHEMA_AND_DATA' END, CASE WHEN o.i < " + InventoryTablesPerDatabase + " THEN 'TABLE' END, " +
                "CASE WHEN o.i >= " + InventoryTablesPerDatabase + " THEN FALSE END, CASE WHEN o.i >= " + InventoryTablesPerDatabase + " THEN FALSE END, " +
                "CASE WHEN o.i >= " + InventoryTablesPerDatabase + " THEN 'CREATE VIEW dbo.VOrders' || (o.i - 401) || ' AS SELECT o.k, o.customer_id FROM dbo.Orders' || (o.i - 401) || ' AS o' END" +
                grid + " CROSS JOIN generate_series(0, 1) AS v(ver) WHERE v.ver = 0 OR " + hasAlter));

            /* The child rows of each version: eight columns, a clustered primary key and a nonclustered index on k (the index the fixture plan names), the keys, and a trigger on every twentieth table. */
            var versions = " FROM collect.schema_objects AS o WHERE o.server_id = " + id;
            children.Add(new Statement("schema_columns",
                "INSERT INTO collect.schema_columns (version_id, is_current, ordinal, name, type_name, max_length, precision, scale, is_nullable) SELECT o.version_id, o.valid_to IS NULL, c.ord, " +
                "(ARRAY['id','k','customer_id','name','col_0','col_1','col_2','col_3'])[c.ord], (ARRAY['int','int','int','nvarchar','int','int','datetime2','money'])[c.ord], " +
                "(ARRAY[4,4,4,200,4,4,8,8])[c.ord], (ARRAY[10,10,10,0,10,10,27,19])[c.ord], (ARRAY[0,0,0,0,0,0,7,4])[c.ord], c.ord > 1" + versions.Replace("FROM collect.schema_objects AS o", "FROM collect.schema_objects AS o CROSS JOIN generate_series(1, 8) AS c(ord)")));
            children.Add(new Statement("schema_indexes",
                "INSERT INTO collect.schema_indexes (version_id, is_current, index_id, name, type_desc, is_unique, is_primary_key, key_columns, included_columns, data_compression) SELECT o.version_id, o.valid_to IS NULL, x.n, " +
                "CASE WHEN x.n = 1 THEN 'PK_' || o.object_name ELSE 'IX_' || o.object_name || '_k' END, CASE WHEN x.n = 1 THEN 'CLUSTERED' ELSE 'NONCLUSTERED' END, x.n = 1, x.n = 1, " +
                "CASE WHEN x.n = 1 THEN 'id' ELSE 'k' END, CASE WHEN x.n = 2 THEN 'customer_id' END, 'NONE'" +
                versions.Replace("FROM collect.schema_objects AS o", "FROM collect.schema_objects AS o CROSS JOIN generate_series(1, 2) AS x(n)") + " AND o.object_type = 'U'"));
            children.Add(new Statement("schema_constraints",
                "INSERT INTO collect.schema_constraints (version_id, is_current, kind, name, definition, fk_columns, referenced_schema, referenced_table, referenced_columns, delete_action, update_action) SELECT o.version_id, o.valid_to IS NULL, " +
                "CASE WHEN x.n = 1 THEN 'P' ELSE 'F' END, CASE WHEN x.n = 1 THEN 'PK_' || o.object_name ELSE 'FK_' || o.object_name || '_Customers' END, CASE WHEN x.n = 1 THEN '(id)' END, " +
                "CASE WHEN x.n = 2 THEN 'customer_id' END, CASE WHEN x.n = 2 THEN 'dbo' END, CASE WHEN x.n = 2 THEN 'Customers' END, CASE WHEN x.n = 2 THEN 'id' END, " +
                "CASE WHEN x.n = 2 THEN 'NO_ACTION' END, CASE WHEN x.n = 2 THEN 'NO_ACTION' END" +
                versions.Replace("FROM collect.schema_objects AS o", "FROM collect.schema_objects AS o CROSS JOIN generate_series(1, 2) AS x(n)") +
                " AND o.object_type = 'U' AND (x.n = 1 OR o.object_name <> 'Customers')"));
            children.Add(new Statement("schema_triggers",
                "INSERT INTO collect.schema_triggers (version_id, is_current, name, is_instead_of, events) SELECT o.version_id, o.valid_to IS NULL, 'TR_' || o.object_name || '_audit', FALSE, 'INSERT,UPDATE'" +
                versions + " AND o.object_type = 'U' AND o.object_name <> 'Customers' AND o.object_id % 20 = 0"));

            /* The per-database cursors and pass logs of the capture, and the column-statistics runs, cursors and rows. */
            parents.Add(new Statement("schema_capture_state",
                "INSERT INTO collect.schema_capture_state (server_id, database_name, session_ensured_at, last_event_sequence, last_event_time, total_events_processed, dropped_event_count, history_server_id, was_primary, " +
                "baseline_at, last_complete_read_at, last_seen_in_scope_at, last_reconcile_at, last_reconcile_reason) SELECT " + id + ", " + db + ", " + endTs + ", 0, " + endTs + ", 0, 0, " + id + ", TRUE, " +
                startTs + ", " + endTs + ", " + endTs + ", " + endTs + ", 'scheduled' FROM generate_series(0, " + (databases - 1) + ") AS d(n)"));
            parents.Add(new Statement("schema_capture_passes",
                "INSERT INTO collect.schema_capture_passes (collection_id, collection_time, server_id, server_name, database_name, history_key, pass_kind, reason, events_read, objects_read, versions_written, drops_written, complete) SELECT " +
                "d.n * 100 + p.day, " + startTs + " + p.day * INTERVAL '1 day', " + id + ", " + name + ", " + db + ", " + key + ", 'reconcile', 'scheduled', 0, " + (InventoryTablesPerDatabase + InventoryViewsPerDatabase) +
                ", CASE WHEN p.day = 0 THEN " + (InventoryTablesPerDatabase + InventoryViewsPerDatabase) + " WHEN p.day = 3 THEN 8 ELSE 0 END, 0, TRUE FROM generate_series(0, " + (databases - 1) +
                ") AS d(n) CROSS JOIN generate_series(0, " + (Days - 1) + ") AS p(day)"));
            parents.Add(new Statement("column_stats_runs",
                "INSERT INTO collect.column_stats_runs (collection_id, collection_time, server_id, server_name, database_name, history_key, kind, checked, read, deleted, skipped_filtered, skipped_memory_optimized, " +
                "skipped_xml_spatial_columnstore, skipped_never_updated, skipped_locked, skipped_over_cap, errors, complete) SELECT d.n * 100 + p.day, " + startTs + " + p.day * INTERVAL '1 day' + INTERVAL '1 hour', " + id + ", " + name +
                ", " + db + ", " + key + ", CASE WHEN p.day = 0 THEN 'baseline' ELSE 'incremental' END, " + (InventoryTablesPerDatabase - 1) + ", CASE WHEN p.day = 0 THEN " + ((InventoryTablesPerDatabase - 1) * 3) +
                " ELSE 0 END, 0, 0, 0, 0, 0, 0, 0, 0, TRUE FROM generate_series(0, " + (databases - 1) + ") AS d(n) CROSS JOIN generate_series(0, " + (Days - 1) + ") AS p(day)"));
            parents.Add(new Statement("column_stats_state",
                "INSERT INTO collect.column_stats_state (server_id, database_name, history_key, last_seen_in_scope_at, last_full_read_at) SELECT " + id + ", " + db + ", " + key + ", " + endTs + ", " + startTs +
                " FROM generate_series(0, " + (databases - 1) + ") AS d(n)"));
            children.Add(new Statement("column_stats",
                "INSERT INTO collect.column_stats (history_key, server_id, database_name, object_id, schema_name, object_name, stats_id, stats_name, origin, prefix_length, columns, includes_clustering_key, all_density, rows, rows_sampled, " +
                "last_updated, last_updated_utc, read_at) SELECT " + key + ", " + id + ", o.database_name, o.object_id, o.schema_name, o.object_name, CASE WHEN x.n = 1 THEN 1 ELSE 2 END, " +
                "CASE WHEN x.n = 1 THEN 'PK_' || o.object_name ELSE 'IX_' || o.object_name || '_k' END, 'index', CASE WHEN x.n = 3 THEN 2 ELSE 1 END, " +
                "CASE x.n WHEN 1 THEN ARRAY['id'] WHEN 2 THEN ARRAY['k'] ELSE ARRAY['k','id'] END, x.n = 3, 1.0 / (1000 + (o.object_id - 1000) * 100), 1000 + (o.object_id - 1000) * 100, 1000 + (o.object_id - 1000) * 100, " +
                endTs + " - (o.object_id % 7) * INTERVAL '1 day', " + endTs + " - (o.object_id % 7) * INTERVAL '1 day', " + endTs +
                " FROM collect.schema_objects AS o CROSS JOIN generate_series(1, 3) AS x(n) WHERE o.server_id = " + id + " AND o.object_type = 'U' AND o.valid_to IS NULL"));

            /* The object list a collection writes each day (the references build reads the views of the newest one), and the dependency list of the newest three days. */
            parents.Add(new Statement("object_inventory",
                "INSERT INTO collect.object_inventory (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_id, type_desc, create_date, modify_date, is_natively_compiled) SELECT " +
                "d.n * 100 + p.day, " + startTs + " + p.day * INTERVAL '1 day' + INTERVAL '2 hours', " + id + ", " + name + ", " + db + ", 'dbo', " + objectName + ", 1000 + o.i, CASE WHEN o.i < " + InventoryTablesPerDatabase +
                " THEN 'USER_TABLE' ELSE 'VIEW' END, " + startTs + " - INTERVAL '30 days', " + startTs + " - INTERVAL '30 days', FALSE" + grid + " CROSS JOIN generate_series(0, " + (Days - 1) + ") AS p(day)"));
            parents.Add(new Statement("object_dependencies",
                "INSERT INTO collect.object_dependencies (collection_id, collection_time, server_id, server_name, database_name, referencing_schema, referencing_name, referencing_type, referenced_server, referenced_database, " +
                "referenced_schema, referenced_name, is_bound, is_caller_dependent, is_ambiguous) SELECT d.n * 100 + p.day, " + startTs + " + p.day * INTERVAL '1 day' + INTERVAL '3 hours', " + id + ", " + name + ", " + db +
                ", 'dbo', 'VOrders' || v.n, 'VIEW', NULL, CASE WHEN r.n = 2 AND " + databases + " > 1 THEN 'SeedDb' || lpad(((d.n + 1) % " + databases + ")::text, 3, '0') END, 'dbo', CASE WHEN r.n = 0 THEN 'Orders' || v.n ELSE 'Customers' END, TRUE, FALSE, FALSE" +
                " FROM generate_series(0, " + (databases - 1) + ") AS d(n) CROSS JOIN generate_series(0, " + (InventoryViewsPerDatabase - 1) + ") AS v(n) CROSS JOIN generate_series(0, 2) AS r(n) CROSS JOIN generate_series(" +
                (Days - 3) + ", " + (Days - 1) + ") AS p(day) WHERE r.n < 2 OR (v.n = 0 AND " + databases + " > 1)"));
        }

        await RunStatementsAsync(dataSource, parents, rows, ct);
        await RunStatementsAsync(dataSource, children, rows, ct);
    }

    /* ---------------- execution ---------------- */

    private static async Task RunStatementsAsync(
        NpgsqlDataSource dataSource, IReadOnlyList<Statement> statements, ConcurrentDictionary<string, long> rows, CancellationToken ct)
    {
        using var gate = new SemaphoreSlim(Connections);
        var tasks = statements.Select(async statement =>
        {
            await gate.WaitAsync(ct);
            try
            {
                await using var command = dataSource.CreateCommand(statement.Sql);
                command.CommandTimeout = 0;
                long written;
                try
                {
                    written = await command.ExecuteNonQueryAsync(ct);
                }
                catch (PostgresException ex)
                {
                    throw new InvalidOperationException($"The seed insert into {statement.Table} failed: {ex.MessageText} ({ex.SqlState}).", ex);
                }

                rows.AddOrUpdate(statement.Table, written, (_, before) => before + written);
            }
            finally
            {
                gate.Release();
            }
        }).ToList();
        await Task.WhenAll(tasks);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
