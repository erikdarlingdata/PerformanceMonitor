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
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10202: a logical server lists master beside its user databases, and index_object_stats reads master too. master holds no user
/// objects there, so whether the monitoring user has VIEW DEFINITION in master says nothing about the monitored data. These run the
/// definition runner's real per-database loop with each database's answer faked: a user database that holds the grant while master
/// does not is a success with no note, every user database lacking the grant is PERMISSIONS whatever master answers, and a partial
/// loss names only the user databases that lack it.
/// </summary>
public sealed class IndexObjectStatsGrantMasterLiteTests : IDisposable
{
    private readonly List<DuckDbInitializer> _initializers = [];
    private readonly string _tempDir;
    private ServerManager? _serverManager;

    public IndexObjectStatsGrantMasterLiteTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

        try
        {
            Directory.Delete(_tempDir, recursive: true);
        }
        catch (IOException)
        {
            /* temp dir */
        }
    }

    /// <summary>The batch an Azure database answers: the index rows (none, or one row), then the grant probe.</summary>
    private static DataTableReader Batch(string answer, string database)
    {
        if (answer == "timeout")
        {
            throw new TimeoutException("the read timed out");
        }

        if (answer == "reset")
        {
            throw SqlExceptionFactory.Create(10054);
        }

        var set = new DataSet();
        var rows = set.Tables.Add("rows");
        for (var i = 0; i < 60; i++)
        {
            rows.Columns.Add("c" + i, typeof(object));
        }

        if (answer == "rows")
        {
            var row = new object[60];
            Array.Fill(row, DBNull.Value);
            row[1] = database;
            row[2] = 5;
            row[3] = "dbo";
            row[4] = 100;
            row[5] = "Posts";
            row[6] = 1;
            rows.Rows.Add(row);
        }

        var probe = set.Tables.Add("probe");
        probe.Columns.Add("has_view_definition", typeof(int));
        probe.Columns.Add("database_user", typeof(string));
        probe.Columns.Add("database_name", typeof(string));
        probe.Columns.Add("login_name", typeof(string));
        probe.Rows.Add(answer == "lack" ? 0 : 1, "monitor_user", database, "monitor_login");
        return set.CreateDataReader();
    }

    private async Task<(RemoteCollectorService Service, ServerConnection Server, int ServerId)> BuildAsync(Dictionary<string, string> answers, int engineEdition = 5)
    {
        var duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _initializers.Add(duckDb);
        await duckDb.InitializeFromTemplateAsync();

        var configDir = Path.Combine(_tempDir, "config");
        var serverManager = _serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = "azure-grant-test", DisplayName = "azure-grant-test" };
        serverManager.AddServer(server);
        serverManager.GetConnectionStatus(server.Id).SqlEngineEdition = engineEdition;

        var service = new RemoteCollectorService(duckDb, serverManager, new ScheduleManager(configDir));
        service.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(answers.Keys.ToList());
        service.AzureDatabaseReaderOverrideForTests = (database, _) => Batch(answers[database], database);
        return (service, server, RemoteCollectorService.GetServerId(server));
    }

    /* Master is listed first, as a real server lists it. */

    [Fact]
    public async Task UserDatabasesHoldTheGrant_AndMasterDoesNot_IsASuccessWithNoNote()
    {
        var (service, server, serverId) = await BuildAsync(new()
        {
            ["master"] = "lack",
            ["alpha"] = "grant",
            ["zeta"] = "grant",
        });

        var written = await service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None);

        Assert.Equal(0, written);
        Assert.Null(service.TelemetryFor(serverId).Note);
    }

    [Theory]
    [InlineData("grant", "lack")]
    [InlineData("lack", "lack")]
    [InlineData("rows", "lack")]
    /* A read that times out before another database is found to lack the grant (#14214). */
    [InlineData("rows", "timeout")]
    [InlineData("lack", "timeout")]
    public async Task NoUserDatabaseIsRead_AndOneLacksTheGrant_IsRaisedWhateverMasterAnswers(string masterAnswer, string alphaAnswer)
    {
        var (service, server, serverId) = await BuildAsync(new()
        {
            ["master"] = masterAnswer,
            ["alpha"] = alphaAnswer,
            ["zeta"] = "lack",
        });

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            () => service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None));

        Assert.NotEqual("master", ex.DatabaseName);
        Assert.Empty(await new LocalDataService(_initializers[0]).GetIndexUsageAsync(serverId));
    }

    /// <summary>#14214: a lost connection ends the run ahead of a missing grant.</summary>
    [Theory]
    [InlineData("lack", "lack", "reset")]
    [InlineData("lack", "reset", "lack")]
    [InlineData("grant", "lack", "reset")]
    [InlineData("reset", "lack", "lack")]
    public async Task ALostConnection_EndsTheRunAheadOfAMissingGrant(string masterAnswer, string alphaAnswer, string zetaAnswer)
    {
        var (service, server, _) = await BuildAsync(new() { ["master"] = masterAnswer, ["alpha"] = alphaAnswer, ["zeta"] = zetaAnswer });

        var ex = await Assert.ThrowsAsync<SqlException>(
            () => service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None));

        Assert.Equal(10054, ex.Number);
    }

    /// <summary>#14214: a database that outlives its wall-clock budget is as unread as one whose statement times out.</summary>
    [Fact]
    public async Task ADatabaseOverItsBudget_AndOneWithoutTheGrant_EndTheRunAsTheMissingGrant()
    {
        var (service, server, _) = await BuildAsync(new() { ["master"] = "grant", ["alpha"] = "grant", ["zeta"] = "grant" });

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            () => service.RunCollectorDefinitionAsync(new BudgetProbe(), server, CancellationToken.None));

        Assert.Equal("zeta", ex.DatabaseName);
    }

    /// <summary>A per-database collector whose read of alpha outlives its budget, whose read of zeta finds no grant, and that finds nothing in master.</summary>
    private sealed class BudgetProbe : CollectorDefinitionBase<int>
    {
        public override string Name => "budget_probe";

        public override string TargetTable => "budget_probe";

        public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = [new CollectorColumn("value", CollectorColumnType.Integer)];

        public override TimeSpan? PerItemWallClockBudget => TimeSpan.FromMilliseconds(200);

        public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

        public override CollectorQuery BuildQuery(CollectorContext context) => new("SELECT value = 1;");

        public override async ValueTask<List<int>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
        {
            if (context.CurrentDatabaseName == "alpha")
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }

            return context.CurrentDatabaseName == "zeta" ? throw new AzureDatabaseGrantMissingException("zeta", "monitor_user") : [];
        }

        public override void WritePayload(int row, ICollectorRowWriter writer, CollectorContext context) => throw new NotSupportedException();
    }

    [Fact]
    public async Task SomeUserDatabasesLackTheGrant_KeepTheRows_AndTheNoteNamesOnlyThem()
    {
        var (service, server, serverId) = await BuildAsync(new()
        {
            ["master"] = "lack",
            ["alpha"] = "rows",
            ["zeta"] = "lack",
        });

        var written = await service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None);

        Assert.Equal(1, written);
        var note = service.TelemetryFor(serverId).Note;
        Assert.NotNull(note);
        Assert.Contains("zeta", note!, StringComparison.Ordinal);
        Assert.DoesNotContain("master", note!.Split("first error")[0], StringComparison.Ordinal);
        Assert.Contains("1 of 2", note!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #14196: while a run has read one of two databases, the index page shows the whole snapshot before it (nothing on the first run),
    /// and the new one after the end. Edition 5 runs the Azure per-database loop, edition 3 the enumerated path.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task ReadsDuringARun_ShowTheWholeSnapshotBeforeIt_AndTheNewOneAfterItsEnd(int engineEdition)
    {
        var (service, server, serverId) = await BuildAsync(new() { ["alpha"] = "rows", ["zeta"] = "rows" }, engineEdition);
        var data = new LocalDataService(_initializers[0]);
        var during = new List<string>();
        service.AzureDatabaseReaderOverrideForTests = (database, _) =>
        {
            if (database == "zeta")
            {
                during.Add(Shown(data, serverId));
            }

            return Batch("rows", database);
        };
        service.ServerReaderOverrideForTests = query =>
        {
            if (query.Text.Contains("[zeta]", StringComparison.Ordinal))
            {
                during.Add(Shown(data, serverId));
            }

            return EnumeratedAnswer(query);
        };

        await service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None);
        var first = Shown(data, serverId);
        await service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None);

        Assert.Equal(["", first], during);
        Assert.StartsWith("alpha,zeta at ", first, StringComparison.Ordinal);
        Assert.StartsWith("alpha,zeta at ", Shown(data, serverId), StringComparison.Ordinal);
        Assert.NotEqual(first, Shown(data, serverId));
    }

    /// <summary>#14215: the Automatic Tuning grid shows the whole snapshot before a run until that run ends.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task TuningReadsDuringARun_ShowTheWholeSnapshotBeforeIt_AndTheNewOneAfterItsEnd(int engineEdition)
    {
        var (service, server, serverId) = await BuildAsync(new() { ["alpha"] = "", ["zeta"] = "" }, engineEdition);
        var data = new LocalDataService(_initializers[0]);
        var state = "ON";
        var during = new List<string>();
        DataTableReader Answer(string database)
        {
            if (database == "zeta")
            {
                during.Add(ShownTuning());
            }

            var table = new DataTable();
            for (var i = 0; i < 38; i++)
            {
                table.Columns.Add("c" + i, typeof(object));
            }

            table.Rows.Add(state, state);
            return table.CreateDataReader();
        }

        /* On a worker thread, because the run's own thread waits for it. */
        string ShownTuning() => string.Join(",", Task.Run(() => data.GetLatestAutomaticTuningAsync(serverId)).GetAwaiter().GetResult()
            .Select(r => r.DatabaseName + " " + r.ActualState));

        service.AzureDatabaseReaderOverrideForTests = (database, _) => Answer(database);
        service.ServerReaderOverrideForTests = query => EnumeratedAnswer(query, Answer);

        await service.RunCollectorDefinitionAsync(PlanCorrectionCollector.Instance, server, CancellationToken.None);
        Assert.Equal("alpha ON,zeta ON", ShownTuning());
        state = "OFF";
        await service.RunCollectorDefinitionAsync(PlanCorrectionCollector.Instance, server, CancellationToken.None);

        Assert.Equal(["", "alpha ON,zeta ON"], during);
        Assert.Equal("alpha OFF,zeta OFF", ShownTuning());
    }

    /// <summary>The databases the index page lists and the time of their snapshot, or nothing. On a worker thread, because the run's own thread waits for it.</summary>
    private static string Shown(LocalDataService data, int serverId)
    {
        var rows = Task.Run(() => data.GetIndexUsageAsync(serverId)).GetAwaiter().GetResult();
        return rows.Count == 0
            ? ""
            : string.Join(",", rows.Select(r => r.DatabaseName).Order()) + " at " + string.Join(",", rows.Select(r => r.CollectionTime.Ticks).Distinct());
    }

    /// <summary>
    /// #14060: a stop in the second database leaves the snapshot before it as the server's newest, with both databases, and the
    /// collector stays due.
    /// </summary>
    [Fact]
    public async Task AStopPartWayThrough_LeavesThePreviousSnapshotAsTheNewest_AndTheCollectorDue()
    {
        const string collector = "index_object_stats";
        var (service, server, serverId) = await BuildAsync(new() { ["alpha"] = "rows", ["zeta"] = "rows" });
        await service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None);

        using var stop = new CancellationTokenSource();
        service.AzureDatabaseReaderOverrideForTests = (database, _) =>
        {
            if (database == "zeta")
            {
                stop.Cancel();
                throw new InvalidOperationException("Operation cancelled by user.");
            }

            return Batch("rows", database);
        };
        var schedules = new ScheduleManager(Path.Combine(_tempDir, "config"));
        var stopped = new RemoteCollectorService(_initializers[0], _serverManager!, schedules)
        {
            AzureDatabaseListOverrideForTests = service.AzureDatabaseListOverrideForTests,
            AzureDatabaseReaderOverrideForTests = service.AzureDatabaseReaderOverrideForTests,
        };
        await stopped.RunCollectorAsync(server, collector, stop.Token);

        var data = new LocalDataService(_initializers[0]);
        Assert.Equal(["alpha", "zeta"], (await data.GetIndexUsageAsync(serverId)).Select(r => r.DatabaseName).Order());
        Assert.Contains(collector, schedules.GetDueCollectorsForServer(server.Id, DateTime.UtcNow).Select(s => s.Name));
    }

    /// <summary>
    /// #14124: a local write that fails in the second database ends the run as ERROR and leaves the snapshot before it as the server's
    /// newest, with both databases. Edition 5 runs the Azure per-database loop, edition 3 the enumerated path.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task AFailedWritePartWayThrough_LeavesThePreviousSnapshotAsTheNewest_AndTheCollectorDue(int engineEdition)
    {
        const string collector = "index_object_stats";
        var (service, server, serverId) = await BuildAsync(new() { ["alpha"] = "rows", ["zeta"] = "rows" }, engineEdition);
        service.ServerReaderOverrideForTests = EnumeratedAnswer;
        Assert.Equal(2, await service.RunCollectorDefinitionAsync(IndexObjectStatsCollector.Instance, server, CancellationToken.None));

        var writes = new List<string>();
        var schedules = new ScheduleManager(Path.Combine(_tempDir, "config"));
        /* A failed attempt ends the period of a daily collector (#4938), so an hourly interval shows whether the run counted. */
        schedules.UpdateSchedule(collector, frequencyMinutes: 60);
        var failing = new RemoteCollectorService(_initializers[0], _serverManager!, schedules)
        {
            AzureDatabaseListOverrideForTests = service.AzureDatabaseListOverrideForTests,
            AzureDatabaseReaderOverrideForTests = service.AzureDatabaseReaderOverrideForTests,
            ServerReaderOverrideForTests = EnumeratedAnswer,
            PerDatabaseWriteFaultForTests = database =>
            {
                writes.Add(database);
                if (database == "zeta")
                {
                    throw new InvalidOperationException("injected write failure");
                }
            },
        };
        await failing.RunCollectorAsync(server, collector, CancellationToken.None);

        Assert.Equal(["alpha", "zeta"], writes);
        var data = new LocalDataService(_initializers[0]);
        Assert.Equal(["alpha", "zeta"], (await data.GetIndexUsageAsync(serverId)).Select(r => r.DatabaseName).Order());
        Assert.Equal("ERROR", await RunStatusAsync(serverId, collector));
        Assert.Contains(collector, schedules.GetDueCollectorsForServer(server.Id, DateTime.UtcNow).Select(s => s.Name));
    }

    /// <summary>The enumerated path's answers: each database's rows for its own statement, else the list of databases.</summary>
    private static DataTableReader EnumeratedAnswer(CollectorQuery query) => EnumeratedAnswer(query, database => Batch("rows", database));

    private static DataTableReader EnumeratedAnswer(CollectorQuery query, Func<string, DataTableReader> batch)
    {
        foreach (var database in new[] { "alpha", "zeta" })
        {
            if (query.Text.Contains($"[{database}]", StringComparison.Ordinal))
            {
                return batch(database);
            }
        }

        var listed = new DataTable();
        listed.Columns.Add("name", typeof(string));
        listed.Rows.Add("alpha");
        listed.Rows.Add("zeta");
        return listed.CreateDataReader();
    }

    /// <summary>The status of the one <c>collection_log</c> row the collector has.</summary>
    private async Task<string?> RunStatusAsync(int serverId, string collector)
    {
        using var connection = _initializers[0].CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT MIN(status) FROM collection_log WHERE server_id = {serverId} AND collector_name = '{collector}' HAVING COUNT(*) = 1";
        return await command.ExecuteScalarAsync(TestContext.Current.CancellationToken) as string;
    }
}
