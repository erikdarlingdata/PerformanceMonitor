/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// The stored content of the plans the regressions read names (<c>DarlingStoredPlanReader.ReadRecentQueryStorePlansAsync</c>): the plan map
/// first, then the inline text of a plan the map does not hold, read up to the stamp of the plan map's migration plus an hour (#11333).
/// </summary>
public sealed class QueryStoreRecentPlansContentLiveTests
{
    private const int ServerId = 71;
    private const string MappedXml = "<ShowPlanXML id=\"401\"/>";

    /// <summary>With the stamp 21 hours before the end, text collected 10 hours before the end is past the bound. With no stamp there is no bound.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EachPlanAnswersWithItsOwnContent_AndTheInlineTextStopsAtTheStamp(bool stamped)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan content test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = LiveClock.AnchoredEnd();
        await using var dataSource = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);

        (long QueryId, long PlanId, int HoursBack, string? Text)[] snapshots =
        [
            (1, 401, 30, "inline-401"),                             /* mapped: the inline text is ignored */
            (2, 421, 60, "old-421"), (2, 421, 40, "new-421"), (2, 421, 2, null),
            (3, 431, 50, "inline-431"), (3, 432, 30, null),         /* the other plan's text stays out */
            (4, 441, 10, "inline-441"), (4, 441, 2, null),          /* past the bound */
            (5, 451, 200, "inline-451"),                            /* before the window */
        ];
        var id = 0L;
        foreach (var s in snapshots)
        {
            await ExecAsync(connection,
                @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_plan_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time)
                  VALUES ($1, $2, $3, 'recent-plans', 'dbA', $4, $5, '0xQ', '0xP', $6, 10, 1000, 800, $2)", ct,
                (NpgsqlDbType.Bigint, ++id), (NpgsqlDbType.Timestamp, U(end.AddHours(-s.HoursBack))), (NpgsqlDbType.Integer, ServerId),
                (NpgsqlDbType.Bigint, s.QueryId), (NpgsqlDbType.Bigint, s.PlanId), (NpgsqlDbType.Text, s.Text));
        }

        var digest = PayloadDimensions.Digest(MappedXml);
        await ExecAsync(connection, "INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3)", ct,
            (NpgsqlDbType.Bytea, digest), (NpgsqlDbType.Text, MappedXml), (NpgsqlDbType.Timestamp, U(end)));
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, 'dbA', 401, $2, '0x401', $3)", ct,
            (NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Bytea, digest), (NpgsqlDbType.Timestamp, U(end)));

        if (stamped)
        {
            await ExecAsync(connection, "UPDATE darling_schema_version SET applied_at = $1 WHERE version = $2", ct,
                (NpgsqlDbType.Timestamp, U(end.AddHours(-21))), (NpgsqlDbType.Integer, DarlingStoredPlanReader.InlineTextLastRung));
        }
        else
        {
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version = $1", ct, (NpgsqlDbType.Integer, DarlingStoredPlanReader.InlineTextLastRung));
        }

        var read = await DarlingStoredPlanReader.ReadRecentQueryStorePlansAsync(
            dataSource, ServerId, [("dbA", 1, 401), ("dbA", 2, 421), ("dbA", 3, 432), ("dbA", 4, 441), ("dbA", 5, 451), ("dbA", 6, null)], end.AddHours(-168), end, ct);

        Assert.Equal(
            new[] { $"1:401:{MappedXml}", "2:421:new-421", "3:432:-", stamped ? "4:441:-" : "4:441:inline-441", "5:451:-" },
            read.OrderBy(p => p.Key.QueryId).Select(p => $"{p.Key.QueryId}:{p.Value.PlanId}:{p.Value.PlanXml ?? "-"}").ToArray());
    }

    private static DateTime U(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params (NpgsqlDbType Type, object? Value)[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (type, value) in values)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });
        }

        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }
}
