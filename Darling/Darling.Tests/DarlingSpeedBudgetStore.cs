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
internal static class DarlingSpeedBudgetStore
{
    /// <summary>Days the store holds.</summary>
    internal const int Days = 7;

    /// <summary>Insert statements in flight at once.</summary>
    private const int Connections = 4;

    /// <summary>Distinct query hashes a server's query families draw from.</summary>
    private const int HashPool = 10_000;

    /// <summary>Distinct query ids a PostgreSQL target's statement stats draw from.</summary>
    private const int PgQueryIdPool = 5_000;

    /// <summary>Databases the per-query rows spread across, and the databases a per-database collector lists.</summary>
    private const int QueryDatabases = 20;

    private const int ListedDatabases = 300;

    /// <summary>Rows a server writes in one day at scale 1.0, for the high-volume tables (plan section 6).</summary>
    private static readonly IReadOnlyDictionary<string, long> BusyRowsPerDay = new Dictionary<string, long>(StringComparer.Ordinal)
    {
        ["query_stats"] = 1_050_000,
        ["procedure_stats"] = 1_000_000,
        ["query_store_stats"] = 1_000_000,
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
        // busy, blocking, quiet 1, quiet 2
        ["blocked_process_reports"] = [2, 100, 3, 7],
        ["deadlocks"] = [1, 100, 0, 2],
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

    /// <summary>
    /// Creates a database on the cluster <paramref name="adminConnectionString"/> names, builds the product's store in it, registers the five
    /// servers and writes the 7 days ending at <paramref name="endUtc"/>, oldest day first. <paramref name="scale"/> multiplies every server's
    /// volume except the daily event counts of the blocking tables, which are the plan's own small numbers. The phases, when given, run
    /// before the first day, after each day and at the end.
    /// </summary>
    internal static async Task<DarlingSeeded> SeedAsync(
        string adminConnectionString, DateTime endUtc, double scale, IDarlingSeedPhases? phases, CancellationToken ct)
    {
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

            var end = DateTime.SpecifyKind(endUtc, DateTimeKind.Utc);
            var start = end.AddDays(-Days);
            var servers = await RegisterServersAsync(connectionString, ct);

            await using var dataSource = NpgsqlDataSource.Create(connectionString);
            var tables = await ReadCatalogAsync(dataSource, ct);
            var cadences = await ReadCadencesAsync(dataSource, ct);

            if (phases is not null)
            {
                await TimedAsync(timings, "BeforeInsertsAsync", () => phases.BeforeInsertsAsync(connectionString, start, end, ct));
            }

            await WriteDimensionsAsync(dataSource, servers, end, rows, ct);

            var insertWatch = Stopwatch.StartNew();
            for (var day = 0; day < Days; day++)
            {
                var dayStart = start.AddDays(day);
                var dayEnd = dayStart.AddDays(1);
                var statements = BuildDayStatements(tables, servers, cadences, scale, dayStart, day, cadences.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
                await RunStatementsAsync(dataSource, statements, rows, ct);

                if (phases is not null)
                {
                    insertWatch.Stop();
                    await TimedAsync(timings, "AfterDayAsync", () => phases.AfterDayAsync(connectionString, dayStart, dayEnd, ct));
                    insertWatch.Start();
                }
            }

            insertWatch.Stop();
            timings["inserts"] = insertWatch.Elapsed;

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
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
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
        double scale, DateTime dayStart, int dayIndex, string[] collectorNames)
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

                statements.Add(new Statement(table.Name, InsertSql(table, server, plan, dayStart, dayIndex, collectorNames)));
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
        var salt = Math.Abs(StableHash(table.Name + "." + name)) % 100000;
        var h = Hash("k * 131 + " + salt);

        if (name == table.TimeColumn) return "ts";
        if (name == "server_id") return server.ServerId.ToString(CultureInfo.InvariantCulture);
        if (name == "server_name") return "'" + server.ServerName + "'";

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
