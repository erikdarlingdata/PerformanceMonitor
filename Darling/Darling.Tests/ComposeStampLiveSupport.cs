/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5582 part 3, lane 4: the seed and the helpers the three <c>ComposeQueryStoreStamp*LiveTests</c> classes share. The seed is lane 1's
/// (<see cref="QueryStoreComposeStampLiveTests"/>): 30 hours of Query Store wide rows ending at the current hour, three servers
/// (ids 1 to 3, registered as srv1 to srv3), 12 stamps an hour, six query hashes with three plans each, with NULL modules, hashes,
/// durations and counts, Aborted and Exception rows, and products that pass a bigint. The builder then runs hour by hour, so the
/// store has <see cref="BuiltHours"/> built hours (every seeded hour since #7762's 90-minute lag; it was 28, up to hourNow - 3 h, at three hours).
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. This class reaches DARLING_TEST_PG only to CREATE and DROP each
   test's own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
internal static class ComposeStampLiveSupport
{
    internal const int RetentionDays = 9;

    internal const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #5582 compose rollup's live facts.";

    internal static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    internal static string At(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    /* One clock read: four separate DateTime.UtcNow reads can stitch a day from before midnight to an hour from after it (#6769). */
    internal static DateTime ThisHour()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
    }

    internal static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    internal static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    internal static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? string.Empty;
    }

    /// <summary>Enrolls a server with a coverage claim written from <paramref name="hourNow"/>, the same hour the seed and the builder's clock use, so an arrange step that crosses the top of the hour cannot start the claim an hour before the seed (#6769).</summary>
    internal static async Task EnrollAsync(NpgsqlConnection connection, int serverId, DateTime hourNow, CancellationToken ct) =>
        await ExecAsync(connection,
            $"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({serverId}, 'srv{serverId}', TRUE) ON CONFLICT (server_id) DO NOTHING;"
            + $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({serverId}, TIMESTAMP '{At(hourNow.AddHours(-30))}', TIMESTAMP '{At(ClockWithin(hourNow))}')", ct);

    /* #12358: query_store_interval_wide is a native day-partitioned table, so a test UPDATE of its collection_time re-routes the row across UTC midnight
       at any hour (a TimescaleDB hypertable chunk would refuse it with 23514). The tests that move rows of this table by UPDATE rely on that. */
    internal static Task SeedAsync(NpgsqlConnection connection, DateTime hourNow, CancellationToken ct) => ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, replica_role,
 runtime_stats_interval_id, interval_start_time_utc)
SELECT t.ct, s.server_id, 'db' || (q % 2), q, q * 10 + p,
       CASE WHEN (h + m + q + p) % 11 = 0 THEN 'Aborted' WHEN (h + m + q + p) % 13 = 0 THEN 'Exception' ELSE 'Regular' END,
       t.ct - interval '3 minutes', t.ct,
       CASE WHEN q IN (3, 6) THEN NULL ELSE 'mod' || (q % 3) END,
       CASE WHEN q = 5 THEN NULL ELSE 'hash' || q END,
       CASE WHEN (h + m + p) % 17 = 0 AND q <> 1 THEN NULL WHEN q = 1 THEN 2000000 ELSE ((h + m + q + p) * 100 + 1)::bigint END,
       CASE WHEN (h + m + q) % 7 = 0 AND q <> 1 THEN NULL WHEN q = 1 THEN 3000000000000::bigint ELSE ((h * 1000 + m * 37 + q * 13 + p) * 1000)::bigint END,
       CASE WHEN (h + q) % 5 = 0 AND q <> 1 THEN NULL ELSE ((h + m + q) * 523 + p)::bigint END,
       ((h + 1) * 997 + m + q)::bigint, CASE WHEN (m + q) % 4 = 0 THEN NULL ELSE ((h + 2) * 311 + m * q)::bigint END,
       NULL,
       ((((h * 12 + m) * 3 + s.k) * 6 + q) * 3 + p), t.ct - interval '10 minutes'
FROM generate_series(0, 29) AS h
CROSS JOIN generate_series(0, 11) AS m
CROSS JOIN (VALUES (1, 0), (2, 1), (3, 2)) AS s (server_id, k)
CROSS JOIN generate_series(1, 6) AS q
CROSS JOIN generate_series(1, 3) AS p
CROSS JOIN LATERAL (SELECT TIMESTAMP '{At(hourNow)}' - interval '30 hours' + h * interval '1 hour' + m * interval '5 minutes' AS ct) AS t", ct);

    /// <summary>Where <see cref="SeedPrecisionRowsAsync"/> puts its rows: in hours the build covers (the rollup arm), after the
    /// StampThrough of the 28-hour-to-40-minute window (the tail arm), or as late rows into a built hour (the stale arm, once the build
    /// has run).</summary>
    internal enum PrecisionSpot
    {
        Built = 0,
        Tail = 1,
        Stale = 2,
    }

    /// <summary>
    /// #5582 part 3, lane 4c: rows a weighted sum built as <c>double precision</c> cannot hold. <c>avg_duration_us</c>, <c>avg_cpu_time_us</c>
    /// and <c>execution_count</c> are all <c>bigint</c> in the wide table, so a stored average has no fraction; the loss shows in the
    /// PRODUCT instead. Two kinds of rows, on servers 1 and 2:
    /// <list type="bullet">
    /// <item><b>63-bit rows</b> (<c>modP</c>): both products odd and near 6e18, so a double (53 bits) rounds each one; six stamps, and each
    /// group (one stamp and server) holds 40 rows with different values, so its sum passes 2e20 and a running double sum rounds at every
    /// step where a numeric sum rounds nowhere.</item>
    /// <item><b>Tie rows</b> (<c>modT</c>): <c>execution_count</c> 1 and both averages 2^53 + 1, three rows to a group. A double holds 2^53
    /// but not 2^53 + 1, so each product is rounded down to 2^53 (a tie), the group's double sum is 3 x 2^53 where the exact one is
    /// 3 x 2^53 + 3, and the two final doubles differ. Rounding errors of a few hundred in the 63-bit sums can stay under half the ulp of
    /// the final value and hide; this error cannot. Their maxima are 1, so the group ranks last in every Top N of a maximum and cannot move a tie at the Top N boundary.</item>
    /// </list>
    /// The seed's own products are all exact in a double (multiples of a large power of two), which is why it alone let a double-precision
    /// weighted sum pass (lane 4b, red-plant 3). The spots matter because the three arms of the stamp relation build their partials
    /// differently: the builder (rollup), <c>ComposeCompiler.PerRowPartial</c> (stale and tail). <c>Built</c> and <c>Tail</c> go in before
    /// the build; <c>Stale</c> after it, and turns the pairs of the hour stale. <see cref="AssertPrecisionRowsHaveTeethAsync"/> checks the
    /// built rows.
    /// </summary>
    internal static Task SeedPrecisionRowsAsync(NpgsqlConnection connection, DateTime hourNow, PrecisionSpot spot, CancellationToken ct)
    {
        /* (63-bit rows start, step minutes, tie rows start, step minutes). Every stamp of the Built and Stale spots lies inside one hour. The Tail
           spot's tie rows start 95 minutes before the current hour with a step of 4 minutes, for g = 0 to 10, so g = 9 and 10 (at 59 and 55
           minutes before it) fall in the next hour; both hours are in the tail arm, so that does not matter to the test. */
        var (bigStart, bigStep, tieStart, tieStep) = spot switch
        {
            PrecisionSpot.Built => (hourNow.AddHours(-12), 7, hourNow.AddHours(-9), 5),
            PrecisionSpot.Tail => (hourNow.AddMinutes(-110), 7, hourNow.AddMinutes(-95), 4),
            _ => (hourNow.AddHours(-6).AddMinutes(8), 3, hourNow.AddHours(-6).AddMinutes(30), 2),
        };
        var salt = (int)spot;
        return ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, runtime_stats_interval_id)
SELECT TIMESTAMP '{At(bigStart)}' + g * {bigStep} * interval '1 minute', s, 'db1', {salt}0000 + 700 + g * 100 + k, {salt}0000 + 700 + g * 100 + k, 'Regular',
       TIMESTAMP '{At(bigStart)}' - interval '1 hour', TIMESTAMP '{At(bigStart)}',
       'modP', 'hashP', 2000001 + (g * 40 + k) * 2, 3000000000001 + (g * 40 + k) * 2 + k * k, 3000000000003 + (g * 40 + k) * 2 + k * 3,
       5000 + g, 6000 + g, 7000000 + {salt}000000 + ((g * 2 + s) * 100 + k)
FROM generate_series(1, 6) AS g CROSS JOIN generate_series(1, 2) AS s CROSS JOIN generate_series(1, 40) AS k;

INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, runtime_stats_interval_id)
SELECT TIMESTAMP '{At(tieStart)}' + g * {tieStep} * interval '1 minute', s, 'db0', {salt}0000 + 5000 + g * 10 + k, {salt}0000 + 5000 + g * 10 + k, 'Regular',
       TIMESTAMP '{At(tieStart)}' - interval '1 hour', TIMESTAMP '{At(tieStart)}',
       'modT', 'hashT', 1, 9007199254740993, 9007199254740993, 1, 1, 9000000 + {salt}000000 + ((g * 2 + s) * 10 + k)
FROM generate_series(0, 10) AS g CROSS JOIN generate_series(1, 2) AS s CROSS JOIN generate_series(1, 3) AS k", ct);
    }

    /// <summary>
    /// The precision rows really are beyond a double: some weighted sum of a group (over the wide table) does not survive a round trip through
    /// <c>double precision</c>, and some is past a bigint. Without this a changed seed could quietly stop testing precision.
    /// </summary>
    internal static async Task AssertPrecisionRowsHaveTeethAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        /* Over the WIDE table, never the rollup: a rollup built wrongly must not be able to satisfy its own seed check. */
        const string Groups = @"
SELECT sum(avg_duration_us * execution_count) AS d, sum(avg_cpu_time_us * execution_count) AS c, count(*) AS n
FROM collect.query_store_interval_wide WHERE module_name = 'modP' GROUP BY collection_time, server_id";
        Assert.True(await CountAsync(connection, $"SELECT count(*) FROM ({Groups}) AS g WHERE d::double precision::numeric <> d", ct) > 0, "no duration weighted sum is beyond a double");
        Assert.True(await CountAsync(connection, $"SELECT count(*) FROM ({Groups}) AS g WHERE c::double precision::numeric <> c", ct) > 0, "no cpu weighted sum is beyond a double");
        Assert.True(await CountAsync(connection, $"SELECT count(*) FROM ({Groups}) AS g WHERE d > 9223372036854775807", ct) > 0, "no duration weighted sum is past a bigint");
        Assert.True(await CountAsync(connection, $"SELECT min(n) FROM ({Groups}) AS g", ct) >= 40, "the precision groups must hold many rows each");
        const string Ties = @"
SELECT sum(avg_duration_us * execution_count) AS d, sum(avg_cpu_time_us * execution_count) AS c, count(*) AS n
FROM collect.query_store_interval_wide WHERE module_name = 'modT' GROUP BY collection_time, server_id";
        Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM ({Ties}) AS g WHERE n <> 3 OR d <> 3 * 9007199254740993::numeric OR d::double precision::numeric = d", ct));
        Assert.True(await CountAsync(connection, $"SELECT count(*) FROM ({Ties}) AS g", ct) > 0, "no rounding-tie groups");
    }

    /// <summary>
    /// One builder tick. With <paramref name="nowUtc"/> (the arrange step's <see cref="ClockWithin"/>) the tick plans, and records a
    /// failure, on that store clock instead of the real one: the plan's due hours read the STORE's clock (<c>PlanSql</c>'s $3), so a test
    /// that crosses the top of the hour between its arrange step and this call must not make one more hour due (#6769). Without it the
    /// tick runs as the service does.
    /// </summary>
    internal static Task<QueryStoreComposeStamp.TickResult> TickAtAsync(NpgsqlDataSource source, DateTime? nowUtc, CancellationToken ct) =>
        nowUtc is { } at
            ? QueryStoreComposeStamp.RunTickAsync(source, at, RetentionDays, NullLogger.Instance, () => TimeSpan.Zero, ct, new QueryStoreComposeStamp.TickOptions(StoreNow: at))
            : QueryStoreComposeStamp.RunTickAsync(source, DateTime.UtcNow, RetentionDays, NullLogger.Instance, ct);

    /// <summary>Builds every hour that is due, tick by tick, and returns how many hours were built.</summary>
    internal static async Task<int> BuildAllAsync(NpgsqlDataSource source, CancellationToken ct, DateTime? nowUtc = null)
    {
        var total = 0;
        for (var guard = 0; guard < 20; guard++)
        {
            var result = await TickAtAsync(source, nowUtc, ct);
            Assert.Equal(0, result.Failed);
            if (result.Built == 0)
            {
                return total;
            }

            total += result.Built;
        }

        throw new InvalidOperationException("the builder never ran out of hours");
    }

    /// <summary>One late row (a replay) into an hour, at the given stamp.</summary>
    internal static Task InsertRowAsync(NpgsqlConnection connection, int serverId, DateTime collectionTime, long interval, CancellationToken ct, string table = "collect.query_store_interval_wide") => ExecAsync(connection, $@"
INSERT INTO {table}
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, runtime_stats_interval_id)
VALUES (TIMESTAMP '{At(collectionTime)}', {serverId}, 'dbX', 99, 99, 'Regular', TIMESTAMP '{At(collectionTime.AddMinutes(-3))}', TIMESTAMP '{At(collectionTime)}',
        'modX', 'hashX', 7, 1000, 500, 2000, 900, {interval})", ct);

    /// <summary>
    /// #10575: one late-or-own-hour row written at an hour taken from the STORE's clock inside the same statement. The row trigger's WHEN reads
    /// <c>clock_timestamp()</c> (not the test machine's clock), so a row aimed at "the current hour" by <see cref="ThisHour"/> goes late when the
    /// store's clock passes the top of the hour before the insert. Here the hour is <c>date_trunc('hour', clock_timestamp()) - hoursBack</c> read in
    /// the INSERT itself, so only the microseconds between that read and the trigger's own read are left open. Returns the hour the row landed in,
    /// which is what the test's expectations are written from. <paramref name="hoursBack"/> 0 is the store's current hour (not late), 1 is the hour before (late).
    /// </summary>
    internal static async Task<DateTime> InsertRowAtStoreHourAsync(NpgsqlConnection connection, int serverId, int hoursBack, int minute, long interval, CancellationToken ct, string table = "collect.query_store_interval_wide")
    {
        await using var command = new NpgsqlCommand($@"
INSERT INTO {table}
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, runtime_stats_interval_id)
SELECT t.ct, {serverId}, 'dbX', 99, 99, 'Regular', t.ct - interval '3 minutes', t.ct,
       'modX', 'hashX', 7, 1000, 500, 2000, 900, {interval}
FROM (SELECT date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC') - {hoursBack} * interval '1 hour' + {minute} * interval '1 minute' AS ct) AS t
RETURNING date_trunc('hour', collection_time)", connection) { CommandTimeout = 120 };
        return (DateTime)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The hour (UTC, whole) of the transaction start of <paramref name="connection"/>'s open transaction: <c>now()</c> is fixed for the transaction, and it is the very value <c>pg_stat_activity.xact_start</c> shows the writer guard (#10575). Run it as the transaction's first statement.</summary>
    internal static async Task<DateTime> WriterHourAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT date_trunc('hour', now() AT TIME ZONE 'UTC')", connection);
        return (DateTime)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The 'now' a builder tick is given: half past <paramref name="hourNow"/>, taken from the same clock read as the seed's hour so a run that crosses an hour boundary mid-test cannot move the builder's cut-off past the seeded data.</summary>
    internal static DateTime ClockWithin(DateTime hourNow) => hourNow + ClockOffset;

    /// <summary>
    /// A time in an hour that is still open. The store's late triggers compare with the real clock, which can pass the end of
    /// <paramref name="hourNow"/> during a test, so the time is in the hour after it.
    /// </summary>
    internal static DateTime InOpenHour(DateTime hourNow) => hourNow.AddMinutes(65);

    /// <summary>
    /// Puts the newest two seeded hours back to never built (their rows leave the hours table), the shape every seed had when the lag was three
    /// hours: the lookup then answers <c>hourNow - 2 h</c> and the tail holds the two newest hours. For the tests that read the tail arm.
    /// </summary>
    internal static Task UnbuildNewestTwoAsync(NpgsqlConnection connection, DateTime hourNow, CancellationToken ct) =>
        ExecAsync(connection, $"DELETE FROM collect.query_store_compose_stamp_hours WHERE hour >= TIMESTAMP '{At(hourNow.AddHours(-2))}'", ct);

    /// <summary>The store's own clock (UTC), as the plan reads it.</summary>
    internal static async Task<DateTime> StoreClockAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT clock_timestamp() AT TIME ZONE 'UTC'", connection);
        return (DateTime)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The newest hour the builder reads at the store clock <paramref name="storeNow"/>: the hour of <c>storeNow - BuildLag</c> (#7762).</summary>
    internal static DateTime NewestDueHour(DateTime storeNow)
    {
        var cut = storeNow - QueryStoreComposeStamp.BuildLag;
        return new DateTime(cut.Ticks - (cut.Ticks % TimeSpan.TicksPerHour), DateTimeKind.Unspecified);
    }

    /// <summary>How far past <c>hourNow</c> <see cref="ClockWithin"/> is.</summary>
    internal static readonly TimeSpan ClockOffset = TimeSpan.FromMinutes(30);

    /// <summary>The hours of the seed, hourNow - 30 h up to hourNow - 1 h.</summary>
    internal const int SeedHours = 30;

    /// <summary>
    /// The seeded hours the builder reads at <see cref="ClockWithin"/> (#7762): an hour <c>hourNow - i h</c> is due when its start plus
    /// <see cref="QueryStoreComposeStamp.BuildLag"/> is not past the clock, so a change of the lag moves this count and no test carries it as a number.
    /// </summary>
    internal static int BuiltHours
    {
        get
        {
            var due = 0;
            for (var i = 1; i <= SeedHours; i++)
            {
                if (TimeSpan.FromHours(-i) + QueryStoreComposeStamp.BuildLag <= ClockOffset)
                {
                    due++;
                }
            }

            return due;
        }
    }

    /// <summary>The extra backlog hours the plan offers when every built hour is backlog: all of them past the <see cref="QueryStoreComposeStamp.MaxBuildsPerTick"/> normal builds, up to <see cref="QueryStoreComposeStamp.MaxExtraBacklogBuilds"/>.</summary>
    internal static int ExtraBacklogHours => Math.Min(QueryStoreComposeStamp.MaxExtraBacklogBuilds, BuiltHours - QueryStoreComposeStamp.MaxBuildsPerTick);

    /// <summary>A migrated scratch store with the three servers enrolled, the 30-hour seed, and every due hour built (<see cref="BuiltHours"/>). <paramref name="at"/>: the seed's hour (a whole hour), default this hour. <paramref name="store"/>: the prepared store to clone, default the migrated template.</summary>
    internal static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Source, DateTime HourNow)> ArrangeAsync(
        CancellationToken ct, int servers = 3, bool build = true, DateTime? at = null, PreparedStore? store = null)
    {
        var scratch = store is null ? await ScratchPostgres.CreateAsync(BaseConnectionString!, ct) : await store.CloneAsync(BaseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var hourNow = at ?? ThisHour();
        for (var s = 1; s <= servers; s++)
        {
            await EnrollAsync(connection, s, hourNow, ct);
        }

        await SeedAsync(connection, hourNow, ct);
        var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        if (build)
        {
            Assert.Equal(BuiltHours, await BuildAllAsync(source, ct, ClockWithin(hourNow)));
        }

        return (scratch, connection, source, hourNow);
    }

    /// <summary>The runner's StampThrough lookup on a connection (it reads no server list since #7762).</summary>
    internal static Task<DateTime?> StampThroughAsync(NpgsqlConnection connection, DateTime wideStart, DateTime end, CancellationToken ct) =>
        PerformanceMonitor.Darling.Storage.ComposePanelRunner.ResolveQueryStoreStampThroughAsync(
            connection, wideStart, end, QueryStoreComposeStamp.RungVersion, ct);

    internal static async Task CleanupAsync(ScratchPostgres scratch, NpgsqlConnection connection, NpgsqlDataSource source, bool bodySucceeded)
    {
        await source.DisposeAsync();
        await connection.DisposeAsync();
        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        await scratch.DisposeAsync();
    }
}
