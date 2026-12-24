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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12770: the fleet card's capacity date, from the stored rows.</summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class PgCapacityForecastFleetTests
{
    private const int Dated = 912781;
    private const int NoDate = 912782;
    private const int Old = 912783;

    [Fact]
    public async Task TheCards_CarryTheSoonestFreshDate_AndAFailedReadLeavesThemWhole()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the fleet capacity test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        foreach (var id in new[] { Dated, NoDate, Old })
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, id, "capacity-" + id, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET engine_kind = 'postgres' WHERE server_id = $1", id);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var computed = now.AddMinutes(-5);
        PgCapacityForecastStore.Row Row(int id, string resource, string? name, int? days, DateTime at) =>
            new(id, resource, name, "dated", "s", days is { } d ? now.Date.AddDays(d) : null, days ?? 5, 1, 2, 1, at);

        await PgCapacityForecastStore.ReplaceAsync(postgres, Dated,
            [Row(Dated, "sequences", "db.s.q", 30, computed), Row(Dated, "disk", "/data", 12, computed), Row(Dated, "transaction_ids", "app", null, computed)], ct);
        await PgCapacityForecastStore.ReplaceAsync(postgres, NoDate, [Row(NoDate, "transaction_ids", "app", null, computed)], ct);
        await PgCapacityForecastStore.ReplaceAsync(postgres, Old, [Row(Old, "disk", "/data", 12, now.AddDays(-10))], ct);

        var fleet = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);
        var card = fleet.Cards.Single(c => c.ServerId == Dated);

        Assert.Equal(new FleetPgCapacity("disk", "/data", now.Date.AddDays(12).ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture), 12), card.PgCapacity);
        Assert.Null(fleet.Cards.Single(c => c.ServerId == NoDate).PgCapacity);
        Assert.Null(fleet.Cards.Single(c => c.ServerId == Old).PgCapacity);

        await DarlingMcpTestData.ExecAsync(connection, ct, "DROP TABLE collect.capacity_forecast");
        var without = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);

        Assert.Equal(3, without.Cards.Count);
        Assert.All(without.Cards, c => Assert.Null(c.PgCapacity));
        Assert.Equal(card.Band, without.Cards.Single(c => c.ServerId == Dated).Band);
    }
}
