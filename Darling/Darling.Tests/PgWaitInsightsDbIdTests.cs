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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using PiModel = Amazon.PI.Model;

namespace Darling.Tests;

/// <summary>
/// #12055 (V388): Performance Insights' <c>db.sql_tokenized.db_id</c> is requested with each statement and kept as text exactly as returned, so a later read can join
/// it to a <c>pg_stat_statements</c> queryid. The ingestor's rows carry it (a native id and a synthetic <c>pi-</c> id both verbatim, none as null), and a store at
/// V387 gains the column from the rung. The round trip through the live store is in <c>PgWaitInsightsLiveTests</c>.
/// </summary>
public sealed class PgWaitInsightsDbIdTests
{
    private static readonly DateTime Start = new(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);

    private static PiModel.DimensionKeyDescription Statement(string id, string? dbId, params double[] load)
    {
        var dimensions = new Dictionary<string, string> { ["db.sql_tokenized.id"] = id, ["db.sql_tokenized.statement"] = "SELECT ?" };
        if (dbId is not null)
        {
            dimensions["db.sql_tokenized.db_id"] = dbId;
        }

        return new PiModel.DimensionKeyDescription { Dimensions = dimensions, Partitions = load.ToList(), Total = load.Sum() };
    }

    [Fact]
    public void TheRequest_AsksForTheDbId_BesideTheIdAndTheText()
    {
        var request = RdsWaitInsightsIngestor.BuildRequest("db-EXAMPLE", Start, Start.AddMinutes(5));

        Assert.Equal(
            new[] { "db.sql_tokenized.id", "db.sql_tokenized.statement", "db.sql_tokenized.db_id" },
            request.GroupBy.Dimensions);
    }

    [Fact]
    public void TheDbId_IsCarriedVerbatim_ASyntheticOneIncluded_AndNullWhenTheAnswerHasNone()
    {
        var response = new PiModel.DescribeDimensionKeysResponse
        {
            PartitionKeys = new List<PiModel.ResponsePartitionKey>
            {
                new() { Dimensions = new Dictionary<string, string> { ["db.wait_event.name"] = "CPU", ["db.wait_event.type"] = "CPU" } },
            },
            Keys = new List<PiModel.DimensionKeyDescription>
            {
                Statement("N-1", "-4219043572201840561", 1.0),
                Statement("S-1", "pi-2372568224", 1.0),
                Statement("X-1", null, 1.0),
                Statement("E-1", string.Empty, 1.0),
            },
        };

        var rows = RdsWaitInsightsIngestor.BuildRows(response, Start, Start.AddMinutes(5)).ToDictionary(r => r.SqlId, r => r.SqlDbId);

        Assert.Equal("-4219043572201840561", rows["N-1"]);
        Assert.Equal("pi-2372568224", rows["S-1"]);
        Assert.Null(rows["X-1"]);
        Assert.Null(rows["E-1"]);
    }

    private static async Task<bool> HasColumnAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'pg_wait_insights' AND column_name = 'sql_db_id' AND data_type = 'text' AND is_nullable = 'YES' AND column_default IS NULL",
            connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture) == 1;
    }

    [Fact]
    public async Task AStoreAtV387_GainsTheColumnFromV388_AndTheRungAppliesOnce()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the V388 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Equal(388, PgWaitInsightsDbId.Version);
        Assert.True(await HasColumnAsync(connection, ct));

        /* Back to V387: the column and V388's stamp are gone, as on a store that last ran an older build. */
        await using (var rewind = new NpgsqlCommand(
            "ALTER TABLE collect.pg_wait_insights DROP COLUMN sql_db_id; DELETE FROM darling_schema_version WHERE version >= 388", connection))
        {
            await rewind.ExecuteNonQueryAsync(ct);
        }

        Assert.False(await HasColumnAsync(connection, ct));

        Assert.Equal(LadderCounts.Above(387), await PgMigrations.MigrateAsync(connection, ct));
        Assert.True(await HasColumnAsync(connection, ct));
        Assert.Equal(0, await PgMigrations.MigrateAsync(connection, ct));
    }
}
