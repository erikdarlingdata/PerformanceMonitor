/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary><see cref="DarlingStallProbeReader"/> over seeded probes: a probe that got no answer is as visible as one that did.</summary>
/* #1776 own-store: the database is this class's own, made through ScratchPostgres. */
public sealed class StallProbeReaderRowsLiveTests
{
    [Fact]
    public async Task EveryOutcomeIsReturned_ForOneServerAndForTheFleet_AndTheCensusCountsTheSameProbes()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var searchPath = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var store = NpgsqlDataSource.Create(searchPath.ConnectionString);
        var since = LiveClock.NowNotAfterReal().AddHours(-1);
        since = since.AddTicks(-(since.Ticks % TimeSpan.TicksPerSecond));

        /* Seconds after the window start. The first is one second too old and the second is exactly on the edge. */
        (int Server, int Second, string Outcome)[] probes =
        [
            (1, -1, StallWaitProbePolicy.OutcomeSampled),
            (1, 0, StallWaitProbePolicy.OutcomeConnectFailed),
            (1, 10, StallWaitProbePolicy.OutcomeSampled),
            (1, 20, StallWaitProbePolicy.OutcomeSampled),
            (1, 30, StallWaitProbePolicy.OutcomeSampled),
            (1, 40, StallWaitProbePolicy.OutcomeNoSample),
            (1, 50, "A_LATER_OUTCOME"),
            (2, 15, StallWaitProbePolicy.OutcomeConnectTimedOut),
            (2, 25, StallWaitProbePolicy.OutcomeQueryFailed),
            (2, 35, StallWaitProbePolicy.OutcomeQueryTimedOut),
            (2, 45, StallWaitProbePolicy.OutcomeSampled),
        ];
        foreach (var (server, second, outcome) in probes)
        {
            await using var seed = store.CreateCommand("""
                INSERT INTO collect.collector_stall_probes (probe_time, server_id, server_name, collector_name, outcome, budget_ms, trigger_elapsed_ms, connect_ms, query_ms)
                VALUES ($1, $2, 'stall-' || $2, 'query_stats', $3, 120000, 60000, $4, $4 * 2)
                """);
            seed.Parameters.AddWithValue(since.AddSeconds(second));
            seed.Parameters.AddWithValue(server);
            seed.Parameters.AddWithValue(outcome);
            seed.Parameters.AddWithValue(second + 1);
            await seed.ExecuteNonQueryAsync(ct);
        }

        foreach (var server in new int?[] { null, 1, 2 })
        {
            var expected = probes.Where(p => p.Second >= 0 && (server is null || p.Server == server)).OrderByDescending(p => p.Second).ToList();
            var detail = await DarlingStallProbeReader.GetProbesAsync(store, since, server, 100, ct);
            Assert.Equal(
                expected.Select(p => $"stall-{p.Server} {since.AddSeconds(p.Second):HH:mm:ss} {p.Outcome}"),
                detail.Select(r => $"{r.ServerName} {r.ProbeTime:HH:mm:ss} {r.Outcome}"));

            var census = await DarlingStallProbeReader.GetOutcomeCensusAsync(store, since, server, ct);
            Assert.Equal(
                expected.GroupBy(p => p.Outcome)
                    .Select(g => $"{g.Key} {g.Count()} on {g.Select(p => p.Server).Distinct().Count()}, {g.Max(p => p.Second + 1)}/{g.Max(p => p.Second + 1) * 2} ms")
                    .Order(StringComparer.Ordinal),
                census.Select(r => $"{r.Outcome} {r.Probes} on {r.Servers}, {r.MaxConnectMs}/{r.MaxQueryMs} ms").Order(StringComparer.Ordinal));
            Assert.Equal(census.Select(r => r.Probes).OrderDescending(), census.Select(r => r.Probes));
        }

        Assert.Equal(new[] { "A_LATER_OUTCOME", StallWaitProbePolicy.OutcomeSampled },
            (await DarlingStallProbeReader.GetProbesAsync(store, since, null, 2, ct)).Select(r => r.Outcome));
    }
}
