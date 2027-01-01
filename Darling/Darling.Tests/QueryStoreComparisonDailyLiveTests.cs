/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11493: <c>collect.query_store_comparison_daily</c> (V365), the whole-UTC-day sum of the comparison rollup's hourly rows, built in the compose tick
/// and read only while its ledger fingerprint matches the pairs it was built from. Behaviour on a scratch store seeded by <see cref="ComposeStampLiveSupport"/>
/// so that yesterday's day before it (<see cref="FullDay"/>) has all 24 hours built.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStoreComparisonDailyLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the V365 comparison-daily facts.";

    private static readonly TimeSpan Margin = TimeSpan.FromMinutes(255);

    private static string At(DateTime value) => ComposeStampLiveSupport.At(value);

    private static DateTime Yesterday() => LiveClock.AnchoredEnd().Date;

    private static DateTime FullDay() => Yesterday().AddDays(-1);

    private static DateTime Clock(DateTime hourNow) => ComposeStampLiveSupport.ClockWithin(hourNow);

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Source, DateTime HourNow)> ArrangeAsync(CancellationToken ct)
    {
        var arranged = await ComposeStampLiveSupport.ArrangeAsync(ct, build: false, at: Yesterday().AddHours(3));
        Assert.Equal(ComposeStampLiveSupport.BuiltHours, await ComposeStampLiveSupport.BuildAllAsync(arranged.Source, ct, Clock(arranged.HourNow)));
        return arranged;
    }

    /// <summary>The days the reader may take for the server, in a window that holds the day and its neighbours, as MMdd.</summary>
    private static async Task<string> ValidAsync(NpgsqlConnection connection, int serverId, DateTime day, CancellationToken ct) =>
        string.Join(",", (await QueryStoreComparisonDaily.ReadValidDaysAsync(
            connection, null, serverId, day.AddDays(-1), day.AddDays(2), day.AddDays(-1), day.AddDays(2), Margin, 30, ct)).Select(d => d.ToString("MMdd", CultureInfo.InvariantCulture)));

    private static string Expect(DateTime day) => day.ToString("MMdd", CultureInfo.InvariantCulture);

    /// <summary>Rows where the day table and the sum of the day's hourly rows differ, both ways, for the day.</summary>
    private static Task<long> MismatchesAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, $@"
WITH expected AS
(
    SELECT server_id, database_name, query_hash, query_id, sum(exec_count)::bigint AS exec_count, sum(duration_weight) AS duration_weight,
           sum(cpu_weight) AS cpu_weight, sum(reads_weight) AS reads_weight, max(inline_text) AS inline_text
    FROM collect.query_store_comparison_hourly
    WHERE hour >= TIMESTAMP '{At(day)}' AND hour < TIMESTAMP '{At(day.AddDays(1))}'
    GROUP BY server_id, database_name, query_hash, query_id
),
actual AS
(
    SELECT server_id, database_name, query_hash, query_id, exec_count, duration_weight, cpu_weight, reads_weight, inline_text
    FROM collect.query_store_comparison_daily WHERE day = TIMESTAMP '{At(day)}'
)
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) AS a)
     + (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) AS b)", ct);

    [Fact]
    public async Task ADaysRowsEqualTheSumOfItsHourlyRows_TheLedgerHoldsItsFingerprint_AndASecondTickLeavesThemAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var day = FullDay();

            /* Teeth: the building ticks wrote the day for all three servers, only for the one whole day, and the equality is over many rows. */
            var dayRows = await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_daily WHERE day = TIMESTAMP '{At(day)}'", ct);
            Assert.True(dayRows >= 3 * 6);
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour >= TIMESTAMP '{At(day)}' AND hour < TIMESTAMP '{At(day.AddDays(1))}'", ct) > 10 * dayRows);
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(DISTINCT day) FROM collect.query_store_comparison_daily", ct));
            Assert.Equal(3, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_daily_built WHERE pair_count = 24", ct));
            Assert.Equal(0, await MismatchesAsync(connection, day, ct));

            /* The ledger's range is the range of the pairs' first executions, and the day is valid for every server. */
            Assert.Equal(3, await ComposeStampLiveSupport.CountAsync(connection, $@"
SELECT count(*) FROM collect.query_store_comparison_daily_built AS l
WHERE l.day = TIMESTAMP '{At(day)}'
  AND l.fe_min = (SELECT min(b.cmp_fe_min) FROM collect.query_store_compose_stamp_built AS b WHERE b.server_id = l.server_id AND b.hour >= l.day AND b.hour < l.day + interval '1 day')
  AND l.fe_max = (SELECT max(b.cmp_fe_max) FROM collect.query_store_compose_stamp_built AS b WHERE b.server_id = l.server_id AND b.hour >= l.day AND b.hour < l.day + interval '1 day')", ct));
            foreach (var server in new[] { 1, 2, 3 })
            {
                Assert.Equal(Expect(day), await ValidAsync(connection, server, day, ct));
            }

            /* A window that cuts the day does not take it, and a first-execution bound the day's rows are outside of does not either. */
            Assert.Equal(string.Empty, string.Join(",", await QueryStoreComparisonDaily.ReadValidDaysAsync(connection, null, 1, day.AddHours(1), day.AddDays(1), day, day.AddDays(1), Margin, 30, ct)));
            Assert.Equal(string.Empty, string.Join(",", await QueryStoreComparisonDaily.ReadValidDaysAsync(connection, null, 1, day, day.AddDays(1), day.AddDays(1), day.AddDays(2), Margin, 30, ct)));

            /* A second tick with nothing due writes nothing: the day's rows keep their row versions. */
            var versions = await ComposeStampLiveSupport.TextAsync(connection, "SELECT string_agg(xmin::text, ',' ORDER BY ctid) FROM collect.query_store_comparison_daily", ct);
            var tick = await ComposeStampLiveSupport.TickAtAsync(source, Clock(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(versions, await ComposeStampLiveSupport.TextAsync(connection, "SELECT string_agg(xmin::text, ',' ORDER BY ctid) FROM collect.query_store_comparison_daily", ct));
            Assert.Equal(Expect(day), await ValidAsync(connection, 2, day, ct));
            bodySucceeded = true;
        }
        finally
        {
            await source.DisposeAsync();
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task ALateRowInABuiltDay_MakesThatServersDayInvalidAtOnce_AndTheNextTicksRebuildIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var day = FullDay();
            Assert.Equal(Expect(day), await ValidAsync(connection, 1, day, ct));

            /* A late row in the middle hour of server 1: at once, with no builder run, that server's day is not readable and the other servers' still are. */
            await ComposeStampLiveSupport.InsertRowAsync(connection, 1, day.AddHours(11).AddMinutes(30), 930001, ct);
            Assert.Equal(string.Empty, await ValidAsync(connection, 1, day, ct));
            Assert.Equal(Expect(day), await ValidAsync(connection, 2, day, ct));
            Assert.Equal(Expect(day), await ValidAsync(connection, 3, day, ct));

            /* An hour rebuild alone does not make it valid again: the day's fingerprint is older than the hour's new sequence. */
            Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(connection, day.AddHours(11), Clock(hourNow), ct));
            Assert.Equal(string.Empty, await ValidAsync(connection, 1, day, ct));

            /* The next tick builds the day again, and the new row is in it. */
            var tick = await ComposeStampLiveSupport.TickAtAsync(source, Clock(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(Expect(day), await ValidAsync(connection, 1, day, ct));
            Assert.Equal(0, await MismatchesAsync(connection, day, ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_daily WHERE day = TIMESTAMP '{At(day)}' AND server_id = 1 AND query_hash = 'hashX'", ct));

            /* A late row into a server's NEW pair (an hour the server had none in) moves the count: the day is invalid until the next tick. */
            await ComposeStampLiveSupport.ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (4, 'srv4', TRUE) ON CONFLICT (server_id) DO NOTHING", ct);
            await ComposeStampLiveSupport.InsertRowAsync(connection, 4, day.AddHours(5).AddMinutes(30), 930002, ct);
            Assert.Equal(string.Empty, await ValidAsync(connection, 4, day, ct));
            tick = await ComposeStampLiveSupport.TickAtAsync(source, Clock(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(Expect(day), await ValidAsync(connection, 4, day, ct));
            Assert.Equal(0, await MismatchesAsync(connection, day, ct));
            bodySucceeded = true;
        }
        finally
        {
            await source.DisposeAsync();
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task ADayWithAnHourMissingFromTheHoursTable_IsNeitherBuiltNorReadable()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var day = FullDay();
            Assert.Equal(Expect(day), await ValidAsync(connection, 1, day, ct));

            await ComposeStampLiveSupport.ExecAsync(connection, $"DELETE FROM collect.query_store_compose_stamp_hours WHERE hour = TIMESTAMP '{At(day.AddHours(5))}'", ct);
            Assert.Equal(string.Empty, await ValidAsync(connection, 1, day, ct));
            Assert.Null(await QueryStoreComparisonDaily.Builder.BuildDayAsync(connection, day, Clock(hourNow), ct));
            Assert.Empty(await QueryStoreComparisonDaily.Builder.PlanAsync(connection, ct, Clock(hourNow)));
            bodySucceeded = true;
        }
        finally
        {
            await source.DisposeAsync();
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task TheCleanup_RemovesDaysWhollyBelowTheFloor_TheirLedgerRowsAndFailureRecords_AndKeepsADayThatStraddlesIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var day = FullDay();
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_comparison_daily_failures (day, failures, last_reason, last_timeout_seconds, first_failed_at, last_failed_at, retry_at)
VALUES (TIMESTAMP '{At(day)}', 1, 'x', 60, TIMESTAMP '{At(day)}', TIMESTAMP '{At(day)}', TIMESTAMP '{At(day)}')", ct);

            /* A floor inside the day keeps it. */
            await GcAsync(connection, day.AddHours(12), ct);
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_daily", ct) > 0);
            Assert.Equal(3, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_daily_built", ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_daily_failures", ct));

            /* A floor at the end of the day removes its rows, its ledger rows and its failure record. */
            await GcAsync(connection, day.AddDays(1), ct);
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_daily", ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_daily_built", ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_daily_failures", ct));
            bodySucceeded = true;
        }
        finally
        {
            await source.DisposeAsync();
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
            await scratch.DisposeAsync();
        }
    }

    private static async Task GcAsync(NpgsqlConnection connection, DateTime floor, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await QueryStoreComparisonDaily.GcAsync(connection, transaction, floor, ct);
        await transaction.CommitAsync(ct);
    }
}

/// <summary>Darling rung V365 (#11493): the comparison day table, its ledger and its failure record, created empty.</summary>
[Collection("live-postgres")]
public sealed class QueryStoreComparisonDailyRungTests
{
    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == QueryStoreComparisonDaily.Version);
        Assert.Equal("query-store-comparison-daily", rung.Name);
    }

    [Fact]
    public async Task TheRungAppliesOnAStoreAtV364_CreatesTheThreeEmptyTablesAndTheIndex_AndAReRunKeepsTheirRows()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V365 test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);

        async Task<long> Count(string sql)
        {
            await using var command = new NpgsqlCommand(sql, c);
            return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
        }

        const string index = "SELECT count(*) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'query_store_comparison_daily' AND indexname = 'ix_query_store_comparison_daily_day_server'";
        Assert.Equal(1, await Count(index));
        Assert.Equal(0, await Count("SELECT count(*) FROM collect.query_store_comparison_daily"));

        /* A V364 store: the three tables are gone and the version row is not there. */
        await using (var seed = new NpgsqlCommand($@"
DROP TABLE collect.query_store_comparison_daily;
DROP TABLE collect.query_store_comparison_daily_built;
DROP TABLE collect.query_store_comparison_daily_failures;
DELETE FROM darling_schema_version WHERE version >= {QueryStoreComparisonDaily.Version};", c))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(PgMigrations.Scripts.Count(s => s.Version >= QueryStoreComparisonDaily.Version), await PgMigrations.MigrateAsync(c, ct));
        Assert.Equal(1, await Count(index));
        Assert.Equal(0, await Count("SELECT count(*) FROM collect.query_store_comparison_daily"));
        Assert.Equal(0, await Count("SELECT count(*) FROM collect.query_store_comparison_daily_built"));
        Assert.Equal(0, await Count("SELECT count(*) FROM collect.query_store_comparison_daily_failures"));

        /* A run on a store that has it changes nothing. */
        await using (var fill = new NpgsqlCommand($@"
INSERT INTO collect.query_store_comparison_daily (day, server_id, exec_count) VALUES (TIMESTAMP '2026-01-13', 1, 3);
INSERT INTO collect.query_store_comparison_daily_built (day, server_id, pair_count, seq_sum, built_at) VALUES (TIMESTAMP '2026-01-13', 1, 24, 0, TIMESTAMP '2026-01-14');
DELETE FROM darling_schema_version WHERE version >= {QueryStoreComparisonDaily.Version};", c))
        {
            await fill.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(PgMigrations.Scripts.Count(s => s.Version >= QueryStoreComparisonDaily.Version), await PgMigrations.MigrateAsync(c, ct));
        Assert.Equal(1, await Count("SELECT count(*) FROM collect.query_store_comparison_daily WHERE exec_count = 3"));
        Assert.Equal(1, await Count("SELECT count(*) FROM collect.query_store_comparison_daily_built WHERE pair_count = 24"));
    }
}
