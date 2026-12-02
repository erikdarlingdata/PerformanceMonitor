/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The legacy table's CHECK of a day-partitioned Query Store rollup (#10222) never refuses a current row. Until the table is promoted the CHECK is a
/// wall at S: every insert at or after S fails with 23514 and the writer breaks. The promotion can be late (a lock wait past its timeout) or
/// refused, so a table that is still not promoted with S closer than <see cref="QueryStoreRollupPartitions.ReArmWithin"/> is armed again with a later S,
/// whether its CHECK is valid or not, exactly as the interval tables are (#5571, <c>ConvergeUnpromotedAsync</c> and <c>RunPromotionAsync</c>).
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRollupPartitionsReArmLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rollup re-arm live facts (each test mints its own scratch database).";

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string At(DateTime value) => ComposeStampLiveSupport.At(value);

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, sql, ct);

    private static string InsertSql(QueryStoreRollupPartitions.RollupTable table, DateTime at) => table.Name switch
    {
        "query_store_compose_stamp" => $"INSERT INTO collect.query_store_compose_stamp (collection_time, wide_rows, server_id) VALUES (TIMESTAMP '{At(at)}', 1, 1)",
        "query_store_compose_fleet" => $"INSERT INTO collect.query_store_compose_fleet (collection_time, wide_rows) VALUES (TIMESTAMP '{At(at)}', 1)",
        "query_store_top_hourly" => $"INSERT INTO collect.query_store_top_hourly (hour, server_id, wide_rows) VALUES (TIMESTAMP '{At(at)}', 1, 1)",
        _ => $"INSERT INTO collect.query_store_hash_hourly (hour, wide_rows, server_id) VALUES (TIMESTAMP '{At(at)}', 1, 1)",
    };

    private static Task<string> BoundAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        TextAsync(connection, $"SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class AS c WHERE c.oid = to_regclass('{relation}')", ct);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AValidCheck_OfATableThatCannotBePromoted_IsArmedAgainBeforeS_SoTheInsertAtSSucceeds(bool backgroundLoop)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            var sixHoursBeforeS0 = s0.AddHours(-6);
            var s1 = QueryStoreRollupPartitions.ArmBound(sixHoursBeforeS0);
            Assert.True(s1 > s0, "the later bound is a later day");

            foreach (var table in QueryStoreRollupPartitions.All)
            {
                /* An index of the parent with no copy on the legacy table: the promotion is refused and rolled back, because its attach would build
                   that index over the whole legacy heap. The CHECK stays armed and valid, and the table stays unpromoted. */
                var extraIndex = $"ix_10222_extra_{table.Name}";
                await ExecAsync(connection, $"CREATE INDEX {extraIndex} ON ONLY {table.Parent} (wide_rows)", ct);
                await ExecAsync(connection, InsertSql(table, T0.AddDays(-1)), ct);

                var first = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Refused, first.Outcome);
                var armed = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(armed.LegacyUnbounded);
                Assert.True(armed.CheckValid);
                Assert.Equal(s0, armed.CheckBound);

                /* The control: at S the valid CHECK refuses the insert, which is the writer that breaks. */
                var refused = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection, InsertSql(table, s0), ct));
                Assert.Equal(PostgresErrorCodes.CheckViolation, refused.SqlState);

                /* Six hours before S the next pass arms the CHECK again with a later S, whichever loop runs it, and the insert at S lands. */
                var second = await QueryStoreRollupPartitions.ConvertAsync(connection, table, sixHoursBeforeS0, validate: backgroundLoop, log, ct);
                await ExecAsync(connection, InsertSql(table, s0), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, second.Outcome);
                var rearmed = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(rearmed.LegacyUnbounded);
                Assert.False(rearmed.CheckValid);
                Assert.Equal(s1, rearmed.CheckBound);

                /* With the parent index's copy in place, the background pass validates the later S and promotes: the legacy table holds both rows. */
                await ExecAsync(connection, $"DROP INDEX collect.{extraIndex}", ct);
                var third = await QueryStoreRollupPartitions.ConvertAsync(connection, table, sixHoursBeforeS0.AddMinutes(1), validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, third.Outcome);
                Assert.Equal($"FOR VALUES FROM (MINVALUE) TO ('{QueryStoreIntervalPartitions.Literal(s1)}')", await BoundAsync(connection, table.Legacy, ct));
                Assert.Equal("2", await TextAsync(connection, $"SELECT count(*)::text FROM {table.Legacy}", ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
