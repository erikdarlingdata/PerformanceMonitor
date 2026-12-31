/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13667: the session counts of an Azure SQL Database server added without a database name are of every database.</summary>
[Collection("live-postgres")]
public sealed class SessionStatsAzureLoopLiveTests
{
    private const int LiveServerId = -1366711;

    private string _connectionString = "Server=azure;Database=alpha";

    /// <summary>#13667: rows from before the server's sessions were counted over all its databases are no part of the normal range.</summary>
    [Fact]
    public async Task TheBaseline_StartsAtTheFirstRunOverAllDatabases()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await TimescaleSupport.EnsureBaselineFallbackViewsAsync(connection, null, ct);

        var hour = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddHours(DateTime.UtcNow.Hour), DateTimeKind.Unspecified);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            """
            INSERT INTO collect.session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count, running_count, sleeping_count, dormant_count)
            SELECT w * 100 + i, $1 - make_interval(days => 7 * w, mins => -5 * i), $2, 's', 'App', CASE WHEN w = 4 THEN 2 ELSE 200 END, 0, 0, 0
            FROM generate_series(1, 4) AS w, generate_series(0, 11) AS i
            """, hour, LiveServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.collector_state VALUES ($1, 'session_stats', 'all_databases_since', $2, $3)",
            LiveServerId, hour.AddDays(-21).ToString("yyyy-MM-ddTHH:mm:ss.ffffff", CultureInfo.InvariantCulture), hour);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var baseline = await new PgBaselineProvider(postgres).GetBaselineAsync(LiveServerId, MetricNames.SessionCount, hour, ct);

        Assert.Equal(200, baseline.Mean);
    }

    [Fact]
    public async Task OneRun_StoresTheTotalsOfEveryDatabase_AndNothingWhenNoneCouldBeRead()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var opens = new HashSet<string>(StringComparer.Ordinal) { "alpha", "beta" };
            var summaryProvider = new FakeAzureTargetProvider(opens.Contains, Summary, Counts);
            var programProvider = new FakeAzureTargetProvider(opens.Contains, Programs);
            var provider = summaryProvider;
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator())
            {
                TargetProviderOverrideForTests = _ => provider,
                AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "alpha", "beta", "closed" }),
            };
            var server = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "t", Host = "h" },
                ConnectionString = "Server=azure;Database=alpha",
                Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
                StorageName = "h",
                ServerId = LiveServerId,
            };

            var summary = await runner.RunAsync(SessionSummaryStatsCollector.Instance, server, ct);

            const string SummarySql = """
                SELECT concat_ws('|', total_sessions, running_sessions, idle_sessions_over_30min, sessions_waiting_for_memory,
                    databases_with_connections, top_application_name, top_application_connections, top_host_name, top_host_connections)
                FROM collect.session_summary_stats WHERE server_id = $1
                """;
            Assert.Equal(new[] { "19|3|7|1|2|Shared|8|HOST3|8" }, await ReadAsync(connection, SummarySql, ct));
            Assert.Equal(1, summary.Rows);
            Assert.Contains("closed", summary.Note, StringComparison.Ordinal);

            provider = programProvider;
            var programs = await runner.RunAsync(SessionStatsCollector.Instance, server, ct);

            const string ProgramSql = """
                SELECT concat_ws('|', program_name, connection_count, running_count, total_cpu_time_ms)
                FROM collect.session_stats WHERE server_id = $1 ORDER BY program_name COLLATE "C"
                """;
            Assert.Equal(new[] { "Shared|8|2|20", "alphaApp|5|1|1", "betaApp|5|1|1" }, await ReadAsync(connection, ProgramSql, ct));
            Assert.Equal(3, programs.Rows);
            Assert.Contains("closed", programs.Note, StringComparison.Ordinal);

            /* No database opens: the run fails, and no row of zeros is stored. */
            opens.Clear();
            provider = summaryProvider;
            await Assert.ThrowsAsync<InvalidOperationException>(() => runner.RunAsync(SessionSummaryStatsCollector.Instance, server, ct));
            Assert.Single(await ReadAsync(connection, SummarySql, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>The budget ends after one database in every run: the first run knows one database only, the later ones know both.</summary>
    [Fact]
    public async Task ARunItsBudgetStopped_StoresTheWholeTotal_OrNothingWhileADatabaseWasNeverRead()
    {
        var counts = new Dictionary<string, int>(StringComparer.Ordinal) { ["alpha"] = 100, ["beta"] = 5 };
        await RunAsync(counts, TimeSpan.FromMinutes(1), summary: false, async (run, stored) =>
        {
            Assert.NotNull(PassBudget.ReadStopNote(await run()));
            Assert.Empty(await stored());

            Assert.NotNull(PassBudget.ReadStopNote(await run()));
            Assert.Equal(new[] { "105" }, await stored());

            counts["alpha"] = 40;
            Assert.NotNull(PassBudget.ReadStopNote(await run()));
            Assert.Equal(new[] { "105", "45" }, await stored());
        });
    }

    [Fact]
    public async Task ADatabaseThatFails_KeepsItsLastCount_AndOneThatWasNeverReadDoesNotStopTheWrite()
    {
        var counts = new Dictionary<string, int>(StringComparer.Ordinal) { ["alpha"] = 100, ["beta"] = 5 };
        await RunAsync(counts, TimeSpan.Zero, summary: false, async (run, stored) =>
        {
            Assert.Contains("closed", await run(), StringComparison.Ordinal);
            Assert.Equal(new[] { "105" }, await stored());

            counts["alpha"] = 40;
            counts.Remove("beta");
            Assert.Contains("beta", await run(), StringComparison.Ordinal);
            Assert.Equal(new[] { "105", "45" }, await stored());
        }, "closed");
    }

    /// <summary>
    /// The budget ends after one database in every run, and "closed" never opens: only the run that tries it can say so, and the
    /// runs after it store the total of the others.
    /// </summary>
    [Fact]
    public async Task ASummaryRunItsBudgetStopped_StoresTheTotalOfTheOthers_AfterADatabaseFailed()
    {
        var counts = new Dictionary<string, int>(StringComparer.Ordinal) { ["alpha"] = 9, ["beta"] = 10 };
        await RunAsync(counts, TimeSpan.FromMinutes(1), summary: true, async (run, stored) =>
        {
            await run();
            await run();
            Assert.Contains("closed", await run(), StringComparison.Ordinal);
            Assert.Empty(await stored());

            Assert.NotNull(PassBudget.ReadStopNote(await run()));
            Assert.Equal(new[] { "19|2|Shared|8|HOST3|8" }, await stored());
        }, "closed");
    }

    /// <summary>The baseline leaves out rows from before this time, so it is the first run's own time and no later run moves it.</summary>
    [Theory]
    [InlineData("Server=azure", true)]
    [InlineData("Server=azure;Database=alpha", false)]
    public async Task TheFirstRunOverAllDatabases_IsRemembered_OnlyForAServerWithoutADatabaseName(string registration, bool remembered)
    {
        _connectionString = registration;
        var counts = new Dictionary<string, int>(StringComparer.Ordinal) { ["alpha"] = 100, ["beta"] = 5 };
        await RunAsync(counts, TimeSpan.Zero, summary: false, async (run, stored) =>
        {
            await run();
            await run();
            Assert.Equal(2, (await stored()).Count);
            using var connection = new NpgsqlConnection(Environment.GetEnvironmentVariable("DARLING_TEST_PG"));
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            var since = await ReadAsync(connection, """
                SELECT CASE WHEN state_value = (SELECT to_char(MIN(collection_time), 'YYYY-MM-DD"T"HH24:MI:SS.US') FROM collect.session_stats WHERE server_id = $1)
                    THEN 'first' ELSE state_value END
                FROM collect.collector_state WHERE server_id = $1 AND collector_name = 'session_stats' AND state_key = 'all_databases_since'
                """, TestContext.Current.CancellationToken);
            Assert.Equal(remembered ? 1 : 0, since.Count);
            Assert.All(since, line => Assert.Equal("first", line));
        });
    }

    /* Runs session_stats, or session_summary_stats, over alpha, beta and the extra databases. A database without a count does not open, and each open takes
       perDatabase of the pass budget. */
    private async Task RunAsync(
        Dictionary<string, int> counts,
        TimeSpan perDatabase,
        bool summary,
        Func<Func<Task<string?>>, Func<Task<List<string>>>, Task> body,
        params string[] extra)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var bodySucceeded = false;
        try
        {
            var clock = new HandClock();
            var provider = new FakeAzureTargetProvider(
                database =>
                {
                    clock.Advance(perDatabase);
                    return counts.ContainsKey(database);
                },
                database => summary ? Summary(database) : OneProgram(counts[database]),
                database => summary ? Counts(database) : []);
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator())
            {
                TargetProviderOverrideForTests = _ => provider,
                AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string>(["alpha", "beta", .. extra])),
                PassBudgetClockForTests = clock,
            };
            var server = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "t", Host = "h" },
                ConnectionString = _connectionString,
                Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
                StorageName = "h",
                ServerId = LiveServerId,
            };

            await body(
                async () => summary
                    ? (await runner.RunAsync(SessionSummaryStatsCollector.Instance, server, ct)).Note
                    : (await runner.RunAsync(SessionStatsCollector.Instance, server, ct)).Note,
                () => ReadAsync(
                    connection,
                    summary
                        ? """
                          SELECT concat_ws('|', total_sessions, databases_with_connections, top_application_name, top_application_connections,
                              top_host_name, top_host_connections)
                          FROM collect.session_summary_stats WHERE server_id = $1 ORDER BY collection_time
                          """
                        : "SELECT connection_count::text FROM collect.session_stats WHERE server_id = $1 ORDER BY collection_time",
                    ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    private static DataTable OneProgram(int connections)
    {
        var table = Programs("any").Clone();
        table.Rows.Add("App", (long)connections, 0, connections, 0, 1L, 1L, 1L, 1L);
        return table;
    }

    private sealed class HandClock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => _ticks;
        public void Advance(TimeSpan by) => _ticks += by.Ticks;
    }

    /* alpha and beta each have another top program, and Shared is second in both and first over the server. The last five columns are
       those of the statement of one whole server. */
    private static DataTable Summary(string database)
    {
        var table = new DataTable();
        foreach (var column in new[] { "total", "running", "sleeping", "background", "dormant", "idle", "memory", "databases" })
        {
            table.Columns.Add(column, typeof(int));
        }

        table.Columns.Add("top_app", typeof(string));
        table.Columns.Add("top_app_count", typeof(int));
        table.Columns.Add("top_host", typeof(string));
        table.Columns.Add("top_host_count", typeof(int));
        if (database == "alpha")
        {
            table.Rows.Add(9, 2, 7, 0, 0, 3, 1, 2, "AlphaApp", 5, "HOST1", 5);
        }
        else
        {
            table.Rows.Add(10, 1, 9, 0, 0, 4, 0, 2, "BetaApp", 6, "HOST2", 6);
        }

        return table;
    }

    private static DataTable[] Counts(string database) => database == "alpha"
        ? [Names(("AlphaApp", 5), ("Shared", 4)), Names(("HOST1", 5), ("HOST3", 4))]
        : [Names(("BetaApp", 6), ("Shared", 4)), Names(("HOST2", 6), ("HOST3", 4))];

    private static DataTable Names(params (string Name, int Count)[] counts)
    {
        var table = new DataTable();
        table.Columns.Add("name", typeof(string));
        table.Columns.Add("connection_count", typeof(int));
        foreach (var (name, count) in counts)
        {
            table.Rows.Add(name, count);
        }

        return table;
    }

    private static DataTable Programs(string database)
    {
        var table = new DataTable();
        table.Columns.Add("program_name", typeof(string));
        table.Columns.Add("connection_count", typeof(long));
        foreach (var column in new[] { "running", "sleeping", "dormant" })
        {
            table.Columns.Add(column, typeof(int));
        }

        foreach (var column in new[] { "cpu", "reads", "writes", "logical_reads" })
        {
            table.Columns.Add(column, typeof(long));
        }

        table.Rows.Add("Shared", 4L, 1, 3, 0, 10L, 20L, 30L, 40L);
        table.Rows.Add(database + "App", 5L, 1, 4, 0, 1L, 1L, 1L, 1L);
        return table;
    }

    private static async Task<List<string>> ReadAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        var lines = new List<string>();
        using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 30;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = LiveServerId });
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            lines.Add(reader.GetString(0));
        }

        return lines;
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var id = LiveServerId.ToString(CultureInfo.InvariantCulture);
        foreach (var table in new[] { "collect.collector_state", "collect.session_stats", "collect.session_summary_stats", "collect.collection_log" })
        {
            using var command = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {id}", connection);
            command.CommandTimeout = 30;
            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
