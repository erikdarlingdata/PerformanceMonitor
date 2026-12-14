/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10279, live: a caller that resolves a server's registry ids once for several statements (<see cref="ComposeServerScope.ResolveServerIdsAsync"/>)
/// treats a faulted lookup as a lookup it did not make. It logs one warning and answers null, and each statement then resolves its own ids,
/// so the answer is the one a clean lookup gives. A cancelled run is not a fault and propagates. The fault is injected through
/// <see cref="ComposePanelRunner.BeforeServerIdsLookup"/> before the lookup's statement runs, so it is the same on every run and costs no
/// time. The backtest case counts the registry lookups Npgsql ran on the scratch database (taken with a control command first, so a renamed
/// driver tag reads as a failure and not as a silent zero): a clean backtest runs one for its one server, and a faulted one runs one per step.
/// </summary>
[Collection("live-postgres")]
public sealed class ComposeServerIdsLookupFaultLiveTests
{
    private const int ServerId = -10279301;
    private const string Storage = "lookup-fault-srv";
    private const string Marker = "injected id lookup fault";

    private const string Definition =
        "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25}," +
        "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":1}," +
        "\"scope\":{\"mode\":\"all\"}}";

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the id lookup fault live test.");
        return connectionString!;
    }

    private static NpgsqlDataSource DataSourceOf(ScratchPostgres scratch) =>
        NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);

    [Fact]
    public async Task AFaultedLookup_LogsOnceAndAnswersNull_ACleanOneAnswersTheIds_AndACancellationPropagates()
    {
        var baseConnectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        await using var dataSource = DataSourceOf(scratch);
        await using (var seed = await dataSource.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(seed, ServerId, Storage, ct);
        }

        var names = new[] { Storage };

        var clean = new CapturingTestLogger();
        var ids = await ComposeServerScope.ResolveServerIdsAsync(dataSource, names, ct, clean);
        Assert.NotNull(ids);
        Assert.Equal(new[] { ServerId }, ids!.ToArray());
        Assert.Equal(0, clean.CountAtLevel(LogLevel.Warning));

        var fault = new CapturingTestLogger();
        ComposePanelRunner.BeforeServerIdsLookup.Value = _ => throw new InvalidOperationException(Marker);
        try
        {
            Assert.Null(await ComposeServerScope.ResolveServerIdsAsync(dataSource, names, ct, fault));
        }
        finally
        {
            ComposePanelRunner.BeforeServerIdsLookup.Value = null;
        }

        Assert.True(fault.CountAtLevel(LogLevel.Warning) == 1, $"A faulted lookup logs one warning; the log: {fault.Joined}");
        Assert.Contains(Marker, fault.Joined, StringComparison.Ordinal);

        using var cancelled = new CancellationTokenSource();
        var cancelledLog = new CapturingTestLogger();
        ComposePanelRunner.BeforeServerIdsLookup.Value = token =>
        {
            cancelled.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => ComposeServerScope.ResolveServerIdsAsync(dataSource, names, cancelled.Token, cancelledLog));
        }
        finally
        {
            ComposePanelRunner.BeforeServerIdsLookup.Value = null;
        }

        Assert.Equal(0, cancelledLog.CountAtLevel(LogLevel.Warning));
    }

    [Fact]
    public async Task AFaultedBacktestLookup_IsLogged_AndEveryStepResolvesItsOwnIds_ToTheAnswerACleanLookupGives()
    {
        var baseConnectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        await using var dataSource = DataSourceOf(scratch);
        var end = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Utc);

        await using (var seedConnection = await dataSource.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.RegisterServerAsync(seedConnection, ServerId, Storage, ct);
        }

        /* Eight hours of samples every five minutes, 40 for the first 20 minutes of each hour and 10 otherwise, so the warning threshold of 25 is
           crossed and cleared more than once in the replay. */
        await using (var seed = dataSource.CreateCommand(
            "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, "
            + "sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc) "
            + "SELECT g, t, $1, $2, t, CASE WHEN extract(minute FROM t) < 20 THEN 40 ELSE 10 END, 0, t "
            + "FROM generate_series(1, 96) AS g, LATERAL (SELECT $3::timestamp - make_interval(mins => 5 * (g - 1)) AS t) AS s"))
        {
            seed.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            seed.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Storage });
            seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            await seed.ExecuteNonQueryAsync(ct);
        }

        var asOf = end.ToString("yyyy-MM-ddTHH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

        /* The control: one command through the same data source the backtest reads through. If the listener cannot see the database name or
           the command text, this fails here with a reason, and the lookup counts below are never read as silent zeros. */
        using (var controlLookups = new NpgsqlCommandCounter(scratch.DatabaseName, "backtest_ids_lookup_control"))
        {
            await using var control = dataSource.CreateCommand("SELECT 1 AS backtest_ids_lookup_control");
            await control.ExecuteScalarAsync(ct);
            Assert.True(controlLookups.Count == 1,
                $"The Npgsql activity listener counted {controlLookups.Count} control commands on '{scratch.DatabaseName}' instead of 1, so it cannot see the database name or the command text.");
        }

        var cleanLog = new CapturingTestLogger();
        string cleanJson;
        long cleanLookups;
        using (var counter = new NpgsqlCommandCounter(scratch.DatabaseName, "FROM collect.servers AS reg", "ORDER BY reg.server_id"))
        {
            cleanJson = await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(
                dataSource, definition: Definition, servers: Storage, hours: 6, as_of: asOf, cancellationToken: ct, logger: cleanLog);
            cleanLookups = counter.Count;
        }

        var clean = (JsonObject)JsonNode.Parse(cleanJson)!;
        Assert.True((string?)clean["status"] == "ok", cleanJson[..Math.Min(cleanJson.Length, 400)]);
        var cleanServer = (JsonObject)((JsonArray)clean["servers"]!)[0]!;
        Assert.True((int)cleanServer["steps_run"]! > 1, "the replay runs more than one step, so a lookup per step is more than one lookup");
        Assert.True((int)cleanServer["fire_count"]! > 0, "the seeded spikes fire, so the answer is not an empty one");
        Assert.Equal(0, cleanLog.CountAtLevel(LogLevel.Warning));
        Assert.True(cleanLookups == 1, $"A clean backtest of one server ran {cleanLookups} registry id lookups; it resolves once and every step reuses the array.");

        var faultLog = new CapturingTestLogger();
        var calls = 0;
        string faultedJson;
        long faultedLookups;
        ComposePanelRunner.BeforeServerIdsLookup.Value = _ =>
        {
            /* The backtest's own lookup is the first; the steps that resolve their own ids afterwards run clean. */
            return Interlocked.Increment(ref calls) == 1 ? throw new InvalidOperationException(Marker) : Task.CompletedTask;
        };
        try
        {
            using var counter = new NpgsqlCommandCounter(scratch.DatabaseName, "FROM collect.servers AS reg", "ORDER BY reg.server_id");
            faultedJson = await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(
                dataSource, definition: Definition, servers: Storage, hours: 6, as_of: asOf, cancellationToken: ct, logger: faultLog);
            faultedLookups = counter.Count;
        }
        finally
        {
            ComposePanelRunner.BeforeServerIdsLookup.Value = null;
        }

        Assert.True(faultLog.CountAtLevel(LogLevel.Warning) == 1, $"The faulted backtest lookup logs one warning; the log: {faultLog.Joined}");
        Assert.Contains(Marker, faultLog.Joined, StringComparison.Ordinal);
        Assert.True(faultedLookups > 1, $"After a faulted lookup each step resolves its own ids; the faulted backtest ran {faultedLookups} registry id lookups.");

        /* A replay cut by a cap (CustomAlertBacktest.MaxElapsed on a loaded host, say) answers partial with stopped_at and fewer steps;
           each run is checked for that by name first, so a cut run fails here and not as an inequality of the two answers below. */
        var faulted = (JsonObject)JsonNode.Parse(faultedJson)!;
        foreach (var (run, answer, json) in new[] { ("clean", clean, cleanJson), ("faulted", faulted, faultedJson) })
        {
            Assert.True(answer["stopped_at"] is null, $"The {run} backtest was stopped by a cap, so the two answers cannot be compared: {json[..Math.Min(json.Length, 400)]}");
            Assert.True((string?)answer["status"] == "ok", $"The {run} backtest answered status {(string?)answer["status"]}, not ok: {json[..Math.Min(json.Length, 400)]}");
        }

        clean.Remove("elapsed_ms");
        faulted.Remove("elapsed_ms");
        Assert.Equal(clean.ToJsonString(), faulted.ToJsonString());
    }
}
