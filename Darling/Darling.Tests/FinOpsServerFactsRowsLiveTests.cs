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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored rows the FinOps reads open for one server's facts.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class FinOpsServerFactsRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Now = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task TheIndexCleanupOptions_ComeFromTheServersLastStoredProperties()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task Add(int server, DateTime at, long collectionId, int edition) =>
            StoreRowSeed.InsertAsync(connection, "server_properties", server, "pm-" + server, at, ct,
                ("collection_id", collectionId), ("engine_edition", edition), ("product_version", "12.0.1"), ("sqlserver_start_time", Now.AddDays(-edition)));

        await Add(ServerId, Now.AddHours(-1), 5, 2);
        await Add(ServerId, Now, 1, 2);
        await Add(ServerId, Now, 4, 3);
        await Add(ServerId, Now, 2, 2);
        await Add(OtherServerId, Now.AddHours(1), 6, 2);

        /* Of the two seeded editions only 3 supports ONLINE, and its server started three days ago. */
        var options = await DarlingFinOpsIndexAnalysisReader.GetIndexCleanupOptionsAsync(postgres, ServerId, 30, Now, ct);
        Assert.Equal((true, true, 3d), (options.ServerSupportsOnline, options.ServerSupportsCompression, options.ServerUptimeDays));
    }

    /// <summary>#5492: the week's coverage opens one sample per day, however many the day holds.</summary>
    [Fact]
    public async Task TheIdleCoverage_ReadsOneSamplePerDay()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await StoreRowSeed.InsertAsync(connection, "servers", ServerId, "pm14673", Now, ct, ("display_name", "pm14673"), ("is_enabled", true));
        await ExecAsync($"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name) VALUES (0, TIMESTAMP '{Now.Date.AddDays(-7):yyyy-MM-dd} 01:00', {ServerId}, 'pm14673')");
        await ExecAsync($"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name) SELECT n, TIMESTAMP '{Now.Date.AddDays(-6):yyyy-MM-dd}' + n * INTERVAL '10 minutes', {ServerId}, 'pm14673' FROM generate_series(1, 860) AS n");

        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + DarlingFinOpsInventoryReader.FleetQueries.Raw.IdleCoverage, connection);
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Now.AddHours(-24) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Now.AddDays(-7) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Now.Date.AddDays(-7) });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = 7 });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Now.Date });
        using var plan = JsonDocument.Parse((string)(await command.ExecuteScalarAsync(ct))!);

        var nodes = Nodes(plan.RootElement[0].GetProperty("Plan")).ToList();
        Assert.Equal(1d, nodes[0].GetProperty("Actual Rows").GetDouble());
        var scans = nodes.Where(n => n.TryGetProperty("Relation Name", out var name) && name.GetString() == "query_stats").ToList();
        Assert.NotEmpty(scans);
        Assert.All(scans, n => Assert.True(n.GetProperty("Actual Rows").GetDouble() <= 1, n.GetProperty("Node Type").GetString()));

        async Task ExecAsync(string sql)
        {
            await using var insert = new NpgsqlCommand(sql, connection);
            await insert.ExecuteNonQueryAsync(ct);
        }
    }

    private static IEnumerable<JsonElement> Nodes(JsonElement node) =>
        node.TryGetProperty("Plans", out var children) ? [node, .. children.EnumerateArray().SelectMany(Nodes)] : [node];

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
