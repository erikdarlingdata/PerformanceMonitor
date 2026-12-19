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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12191, through the real fact collector and scorer over a seeded store: <c>CONFIG_PG_HUGE_PAGES</c> fires when
/// <c>huge_pages_status</c> is off and <c>shared_buffers</c> is at least 8 GB, and emits nothing when huge pages are on, when
/// <c>shared_buffers</c> is smaller, when the snapshot has no <c>huge_pages_status</c> row (a server below PostgreSQL 17), or on Aurora.
/// </summary>
[Collection("live-postgres")]
public sealed class PgHugePagesLiveTests
{
    private const string Prefix = "darling-pg-huge-pages-";

    private sealed record Scenario(string Name, string Engine, string BlocksOf8Kb, string? HugePagesStatus, string? HugePagesNeeded)
    {
        public int ServerId => ServerIdHelper.GetDeterministicHashCode(Prefix + Name);
        public string ServerName => Prefix + Name;
    }

    /* shared_buffers is stored in 8kB blocks: 2097152 = 16 GB, 1048576 = 8 GB, 1048575 = one block under 8 GB, 524288 = 4 GB. */
    private static readonly Scenario Off16Gb = new("off-16gb", MonitoredEngineKind.Postgres, "2097152", "off", "8500");
    private static readonly Scenario On16Gb = new("on-16gb", MonitoredEngineKind.Postgres, "2097152", "on", "8500");
    private static readonly Scenario Off4Gb = new("off-4gb", MonitoredEngineKind.Postgres, "524288", "off", "2200");
    private static readonly Scenario Off8GbExactly = new("off-8gb", MonitoredEngineKind.Postgres, "1048576", "off", null);
    private static readonly Scenario OffJustUnder8Gb = new("off-under-8gb", MonitoredEngineKind.Postgres, "1048575", "off", null);
    private static readonly Scenario Below17 = new("below-17", MonitoredEngineKind.Postgres, "2097152", null, null);
    private static readonly Scenario Aurora = new("aurora", MonitoredEngineKind.AuroraPostgres, "2097152", "off", "8500");

    private static readonly Scenario[] All = [Off16Gb, On16Gb, Off4Gb, Off8GbExactly, OffJustUnder8Gb, Below17, Aurora];

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task HugePagesOff_WithEightGbOrMoreOfSharedBuffers_RootsAnAdvisory_AndNothingElseDoes()
    {
        var results = await WithStoreAsync(async (connection, postgres, ct) =>
        {
            var end = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var start = end.AddHours(-4);
            var collected = new Dictionary<string, List<Fact>>();

            foreach (var scenario in All)
            {
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, scenario.ServerId, scenario.ServerName, scenario.Engine, scenario.HugePagesStatus is null ? 16 : 17, ct);
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, scenario.ServerId, scenario.ServerName, end.AddHours(-25), ct);
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, scenario.ServerId, scenario.ServerName, start, ct);
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, scenario.ServerId, scenario.ServerName, end, ct);

                var at = end.AddMinutes(-30);
                await PlantSettingAsync(connection, scenario, "shared_buffers", scenario.BlocksOf8Kb, "8kB", "postmaster", at, ct);
                if (scenario.HugePagesStatus is not null)
                    await PlantSettingAsync(connection, scenario, "huge_pages_status", scenario.HugePagesStatus, null, "internal", at, ct);
                if (scenario.HugePagesNeeded is not null)
                    await PlantSettingAsync(connection, scenario, "shared_memory_size_in_huge_pages", scenario.HugePagesNeeded, null, "internal", at, ct);

                collected[scenario.Name] = await CollectAndScoreAsync(postgres, scenario, start, end, ct);
            }

            return collected;
        });

        /* Off with 16 GB fires, at the advisory base, and carries the figure the OS reservation is sized from. */
        var fired = Assert.Single(results[Off16Gb.Name], f => f.Key == PgTargetFactKeys.ConfigHugePages);
        Assert.Equal(16384, fired.Value, precision: 6);
        Assert.Equal(PgTargetScorer.ConfigAdvisoryBase, fired.BaseSeverity, precision: 6);
        Assert.Equal(8500.0, fired.Metadata.GetValueOrDefault("huge_pages_needed"));
        Assert.Equal(16L * 1024 * 1024 * 1024, (long)fired.Metadata.GetValueOrDefault("bytes"));

        /* The advice names the setting, the vm.nr_hugepages sizing from the stored figure, the restart and the counter-objective. */
        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.ConfigHugePages, results[Off16Gb.Name].ToDictionary(f => f.Key, f => f, StringComparer.Ordinal));
        Assert.NotNull(advice);
        var text = advice!.Headline + " " + advice.Investigation + " " + advice.Remediation;
        Assert.Contains("huge_pages = on", text);
        Assert.Contains("vm.nr_hugepages", text);
        Assert.Contains("8,500", text);
        Assert.Contains("restart", text);
        Assert.Contains("refuses to start", text);

        /* #12205: no stored signal names the target's operating system, so the fact fires on macOS and BSD hosts too. The advice
           says who can act on it: huge pages need Linux or Windows, and other platforms cannot turn them on. */
        Assert.Contains("only on Linux or Windows", advice.Remediation);

        /* Exactly 8 GB is the bar and fires, with no sizing figure stored the advice says where to read it. */
        var atBar = Assert.Single(results[Off8GbExactly.Name], f => f.Key == PgTargetFactKeys.ConfigHugePages);
        Assert.Equal(8192, atBar.Value, precision: 6);
        Assert.False(atBar.Metadata.ContainsKey("huge_pages_needed"));
        var barAdvice = PgTargetAdvice.Compose(PgTargetFactKeys.ConfigHugePages, results[Off8GbExactly.Name].ToDictionary(f => f.Key, f => f, StringComparer.Ordinal));
        Assert.Contains("shared_memory_size_in_huge_pages", barAdvice!.Remediation);

        /* Everything else emits no fact: on, below the bar (4 GB and one block under 8 GB), no huge_pages_status row (below 17), Aurora. */
        foreach (var name in new[] { On16Gb.Name, Off4Gb.Name, OffJustUnder8Gb.Name, Below17.Name, Aurora.Name })
            Assert.DoesNotContain(results[name], f => f.Key == PgTargetFactKeys.ConfigHugePages);

        /* The skips do not take the shared_buffers fact with them. */
        Assert.Contains(results[Aurora.Name], f => f.Key == PgTargetFactKeys.ConfigSharedBuffers);
        Assert.Contains(results[Below17.Name], f => f.Key == PgTargetFactKeys.ConfigSharedBuffers);
    }

    private static async Task<List<Fact>> CollectAndScoreAsync(NpgsqlDataSource postgres, Scenario scenario, DateTime start, DateTime end, CancellationToken ct)
    {
        var context = new AnalysisContext
        {
            ServerId = scenario.ServerId, ServerName = scenario.ServerName, TimeRangeStart = start, TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero, CancellationToken = ct
        };
        var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
        new FactScorer().ScoreAll(facts);
        return facts;
    }

    private static async Task PlantSettingAsync(NpgsqlConnection connection, Scenario scenario, string name, string setting, string? unit, string settingContext, DateTime at, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Resource Usage / Memory', $8, 'integer', 'configuration file', NULL, $6, NULL, NULL, false, NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(scenario.ServerId);
        command.Parameters.AddWithValue(scenario.ServerName);
        command.Parameters.AddWithValue(name);
        command.Parameters.AddWithValue(setting);
        command.Parameters.AddWithValue((object?)unit ?? DBNull.Value);
        command.Parameters.AddWithValue(settingContext);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> WithStoreAsync<T>(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task<T>> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            var result = await body(connection, postgres, ct);
            bodySucceeded = true;
            return result;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = string.Join(", ", All.Select(s => s.ServerId));
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_server_config WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_database_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
