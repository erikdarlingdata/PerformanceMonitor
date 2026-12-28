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
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>#13667: the session counts of an Azure SQL Database server added without a database name are of every database.</summary>
public sealed class SessionStatsAzureLoopLiteTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;

    public SessionStatsAzureLoopLiteTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    private string? _databaseName;

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            Directory.Delete(_tempDir, recursive: true);
        }
        catch (IOException)
        {
            /* temp dir */
        }
    }

    [Fact]
    public async Task OneRun_StoresTheTotalsOfEveryDatabase_AndNothingWhenNoneCouldBeRead()
    {
        await _duckDb.InitializeFromTemplateAsync();

        var configDir = Path.Combine(_tempDir, "config");
        var serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = "azure-sessions-test", DisplayName = "azure-sessions-test" };
        serverManager.AddServer(server);
        serverManager.GetConnectionStatus(server.Id).SqlEngineEdition = 5;
        var serverId = RemoteCollectorService.GetServerId(server);

        Func<string, DataTable[]> answer = database => [Summary(database), .. Counts(database)];
        var opens = new HashSet<string>(StringComparer.Ordinal) { "alpha", "beta" };
        var service = new RemoteCollectorService(_duckDb, serverManager, new ScheduleManager(configDir));
        service.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "alpha", "beta", "closed" });
        service.AzureDatabaseReaderOverrideForTests = (database, _) => opens.Contains(database)
            ? new DataTableReader(answer(database))
            : throw new InvalidOperationException("the login may not open " + database);

        var written = await service.RunCollectorDefinitionAsync(SessionSummaryStatsCollector.Instance, server, CancellationToken.None);

        const string SummarySql = """
            SELECT concat_ws('|', total_sessions, running_sessions, idle_sessions_over_30min, sessions_waiting_for_memory,
                databases_with_connections, top_application_name, top_application_connections, top_host_name, top_host_connections)
            FROM session_summary_stats
            """;
        Assert.Equal(new[] { "19|3|7|1|2|Shared|8|HOST3|8" }, await ReadAsync(SummarySql));
        Assert.Equal(1, written);
        Assert.Contains("closed", service.TelemetryFor(serverId).Note, StringComparison.Ordinal);

        answer = database => [Programs(database)];
        written = await service.RunCollectorDefinitionAsync(SessionStatsCollector.Instance, server, CancellationToken.None);

        const string ProgramSql = """
            SELECT concat_ws('|', program_name, connection_count, running_count, total_cpu_time_ms)
            FROM session_stats ORDER BY program_name
            """;
        Assert.Equal(new[] { "Shared|8|2|20", "alphaApp|5|1|1", "betaApp|5|1|1" }, await ReadAsync(ProgramSql));
        Assert.Equal(3, written);
        Assert.Contains("closed", service.TelemetryFor(serverId).Note, StringComparison.Ordinal);

        /* No database opens: the run fails, and no row of zeros is stored. */
        opens.Clear();
        answer = database => [Summary(database), .. Counts(database)];
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => service.RunCollectorDefinitionAsync(SessionSummaryStatsCollector.Instance, server, CancellationToken.None));
        Assert.Single(await ReadAsync(SummarySql));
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
    [InlineData(null, true)]
    [InlineData("alpha", false)]
    public async Task TheFirstRunOverAllDatabases_IsRemembered_OnlyForAServerWithoutADatabaseName(string? registration, bool remembered)
    {
        _databaseName = registration;
        var counts = new Dictionary<string, int>(StringComparer.Ordinal) { ["alpha"] = 100, ["beta"] = 5 };
        await RunAsync(counts, TimeSpan.Zero, summary: false, async (run, stored) =>
        {
            await run();
            await run();
            Assert.Equal(2, (await stored()).Count);
            var since = await ReadAsync("""
                SELECT CASE WHEN state_value = (SELECT strftime(MIN(collection_time), '%Y-%m-%dT%H:%M:%S.%f') FROM session_stats) THEN 'first' ELSE state_value END
                FROM collector_state WHERE collector_name = 'session_stats' AND state_key = 'all_databases_since'
                """);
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
        await _duckDb.InitializeFromTemplateAsync();

        var configDir = Path.Combine(_tempDir, "config");
        var serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = "azure-sessions-test", DisplayName = "azure-sessions-test", DatabaseName = _databaseName };
        serverManager.AddServer(server);
        serverManager.GetConnectionStatus(server.Id).SqlEngineEdition = 5;
        var serverId = RemoteCollectorService.GetServerId(server);

        var clock = new HandClock();
        var service = new RemoteCollectorService(_duckDb, serverManager, new ScheduleManager(configDir))
        {
            AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string>(["alpha", "beta", .. extra])),
            AzureDatabaseReaderOverrideForTests = (database, _) =>
            {
                clock.Advance(perDatabase);
                if (!counts.TryGetValue(database, out var connections))
                {
                    throw new InvalidOperationException("the login may not open " + database);
                }

                return new DataTableReader(summary ? [Summary(database), .. Counts(database)] : [OneProgram(connections)]);
            },
            PassBudgetClockForTests = clock,
        };

        await body(
            async () =>
            {
                if (summary)
                {
                    await service.RunCollectorDefinitionAsync(SessionSummaryStatsCollector.Instance, server, CancellationToken.None);
                }
                else
                {
                    await service.RunCollectorDefinitionAsync(SessionStatsCollector.Instance, server, CancellationToken.None);
                }

                return service.TelemetryFor(serverId).Note;
            },
            () => ReadAsync(summary
                ? """
                  SELECT concat_ws('|', total_sessions, databases_with_connections, top_application_name, top_application_connections,
                      top_host_name, top_host_connections)
                  FROM session_summary_stats ORDER BY collection_time
                  """
                : "SELECT CAST(connection_count AS VARCHAR) FROM session_stats ORDER BY collection_time"));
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

    private async Task<List<string>> ReadAsync(string sql)
    {
        var lines = new List<string>();
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            lines.Add(reader.GetString(0));
        }

        return lines;
    }
}
