/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V330 (#10262) marks the built days of the window whose source is whole for a rebuild with the statement hash (<see cref="PlanRegressionDailyQueryHash.MarkRehashSql"/>),
/// so the builder's next ticks build them again with it, while each stays valid until then. Each fact builds the days with the builder's own tick, takes the store back to
/// V329 (the column dropped, the rung's version row deleted), migrates again and runs the tick again. The seeds sit relative to the real clock, because
/// the rung bounds its days by the store's clock. Two more facts pin the statement hash pick for a key that holds two statements: the day build's on a day, the block's across its days.
/// Live facts run when <c>DARLING_TEST_PG</c> is set, each on its own scratch store.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: the test creates and drops its own database through ScratchPostgres. */
public sealed class PlanRegressionDailyQueryHashRebuildLiveTests
{
    private const int ServerId = -10262301;

    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the V330 rebuild's live pins (each mints its own scratch database).";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static long s_interval = 30000;

    /// <summary>
    /// Query 200 holds statement 0xQA (plan 2001) ten and nine days back and statement 0xQB (plan 2001 again, renumbered, and plan 2002) three and two
    /// days back. Query 300 is one statement, 0xQC. The days are built, then the store goes back to V329 and its rows lose their hash, and the upgrade
    /// and one tick give back the rows a fresh build wrote, the statement hash of each included.
    /// </summary>
    [Fact]
    public async Task ADayBuiltBeforeV330_WhoseSourceIsWhole_IsBuiltAgain_ToTheRowsOfAFreshBuild_WithTheStatementHash()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = await StoreNowAsync(connection, ct);
        var today = now.Date;

        await CoverAsync(connection, today.AddDays(-20), ct);
        foreach (var (day, query, statement, plan, hash) in new (int, long, string, long, string)[]
        {
            (-10, 200, "0xQA", 2001, "0xA1"), (-9, 200, "0xQA", 2001, "0xA1"),
            (-3, 200, "0xQB", 2001, "0xB1"), (-2, 200, "0xQB", 2002, "0xB1"),
            (-10, 300, "0xQC", 3001, "0xC1"), (-2, 300, "0xQC", 3002, "0xC2"),
        })
        {
            await SeedAsync(connection, today.AddDays(day).AddHours(12), query, statement, plan, hash, ct);
        }

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        var from = today.AddDays(-13);
        var fresh = await DailyRowsAsync(connection, from, ct);
        Assert.Contains(fresh, r => r.Contains("|200|2001|0xA1|0xQA|", StringComparison.Ordinal));
        Assert.Contains(fresh, r => r.Contains("|200|2001|0xB1|0xQB|", StringComparison.Ordinal));

        await BackToV329AndUpgradeAsync(connection, ct);
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM collect.plan_regression_daily WHERE server_id = @s AND query_hash IS NOT NULL", ct));

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);

        Assert.Equal(fresh, await DailyRowsAsync(connection, from, ct));
    }

    /// <summary>
    /// Query 400 ran fourteen days back, at the window's old edge, where the interval table's retention horizon falls inside the rows the day's build
    /// reads (from the day's start less a day). The source no longer holds the day's rows. The upgrade leaves the day's build as it is: its rows, with the
    /// statement unknown, and its stamp. Built again it would have no rows.
    /// </summary>
    [Fact]
    public async Task ADayWhoseSourceIsPartlyGone_KeepsItsBuild_RowsAndStamp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = await StoreNowAsync(connection, ct);
        var edge = now.Date.AddDays(-PlanRegressionDaily.WindowDays);

        await CoverAsync(connection, now.Date.AddDays(-20), ct);
        await SeedAsync(connection, edge.AddHours(12), 400, "0xQD", 4001, "0xD1", ct);
        await SeedAsync(connection, edge.AddHours(14), 400, "0xQD", 4002, "0xD2", ct);

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        var built = await DailyRowsAsync(connection, edge, ct, through: edge.AddDays(1));
        Assert.Equal(2, built.Count);
        var stamp = await StampAsync(connection, edge, ct);
        Assert.StartsWith("whole|", stamp, StringComparison.Ordinal);

        /* The source loses the day, as the interval table's purge takes the rows below its horizon. */
        await ExecAsync(connection, "DELETE FROM collect.query_store_interval_latest WHERE server_id = @s AND first_execution_time < @t", ct, ("t", edge.AddDays(1)));

        await BackToV329AndUpgradeAsync(connection, ct);
        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);

        Assert.Equal(built.Select(r => r.Replace("|0xQD|", "|<null>|", StringComparison.Ordinal)), await DailyRowsAsync(connection, edge, ct, through: edge.AddDays(1)));
        Assert.Equal(stamp, await StampAsync(connection, edge, ct));
    }

    /// <summary>
    /// The rebuild after V330 runs under the builder's own budget and resumes where a tick stopped. A tick whose budget ends after two builds rebuilds
    /// the two newest marked days and leaves the rest marked, each still valid; the next tick rebuilds the rest, to the rows of a fresh build. The rung
    /// run again on the store that has the column marks nothing.
    /// </summary>
    [Fact]
    public async Task ARebuildCutOffByTheTickBudget_ResumesOnTheNextTick_AndTheRungRunAgainMarksNothing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = await StoreNowAsync(connection, ct);
        var today = now.Date;

        await CoverAsync(connection, today.AddDays(-20), ct);
        foreach (var (day, statement, plan) in new (int, string, long)[] { (-10, "0xQA", 2001), (-9, "0xQA", 2001), (-3, "0xQB", 2001), (-2, "0xQB", 2002) })
        {
            await SeedAsync(connection, today.AddDays(day).AddHours(12), 200, statement, plan, "0xA1", ct);
        }

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        var from = today.AddDays(-13);
        var fresh = await DailyRowsAsync(connection, from, ct);

        await BackToV329AndUpgradeAsync(connection, ct);
        const string MarkedSql = "SELECT count(*) FROM collect.plan_regression_daily_built WHERE server_id = @s AND rehash_due";
        const string ValidSql = "SELECT count(*) FROM collect.plan_regression_daily_built WHERE server_id = @s AND day >= @d::date AND (built_seq = late_seq OR (partial_seq = late_seq AND built_through IS NOT NULL))";
        var marked = await CountAsync(connection, MarkedSql, ct);
        Assert.True(marked > 2, $"the rung marked {marked} days");
        var valid = await CountAsync(connection, ValidSql.Replace("@d", "'" + from.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'", StringComparison.Ordinal), ct);

        var starts = 0;
        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, () => ++starts <= 2 ? TimeSpan.Zero : PlanRegressionDaily.MaxTickDuration, ct);
        Assert.Equal(marked - 2, await CountAsync(connection, MarkedSql, ct));
        Assert.Equal(valid, await CountAsync(connection, ValidSql.Replace("@d", "'" + from.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'", StringComparison.Ordinal), ct));

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        Assert.Equal(0L, await CountAsync(connection, MarkedSql, ct));
        Assert.Equal(fresh, await DailyRowsAsync(connection, from, ct));

        await DdlAsync(connection, PlanRegressionDailyQueryHash.MigrationSql, ct);
        Assert.Equal(0L, await CountAsync(connection, MarkedSql, ct));
    }

    /// <summary>
    /// A rebuild of a day V330 marked locks the day's built row only at its stamp, as the build of an unmarked day does, so a late apply that lands
    /// while the rebuild aggregates commits under a one-second lock timeout. The apply moved the day's <c>late_seq</c> past the one the rebuild read,
    /// so the rebuild leaves the day invalid and unmarked, and the next tick builds it again (queue 1), with the late row and the statement hash.
    /// </summary>
    [Fact]
    public async Task ALateApplyDuringTheRebuildOfAMarkedDay_CommitsUnderALockTimeout_AndTheDayIsBuiltAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = await StoreNowAsync(connection, ct);
        var today = now.Date;
        var day = today.AddDays(-3);
        var markedSql = "SELECT count(*) FROM collect.plan_regression_daily_built WHERE server_id = @s AND rehash_due AND day = DATE '"
            + day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'";

        await CoverAsync(connection, today.AddDays(-20), ct);
        await SeedAsync(connection, day.AddHours(12), 200, "0xQA", 2001, "0xA1", ct);
        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        await BackToV329AndUpgradeAsync(connection, ct);
        Assert.Equal(1L, await CountAsync(connection, markedSql, ct));
        await DdlAsync(connection, "ALTER TABLE collect.query_store_interval_latest ENABLE TRIGGER trg_plan_regression_daily_late", ct);

        await using (var builder = new NpgsqlConnection(scratch.ConnectionString))
        {
            await builder.OpenAsync(ct);
            await PlanRegressionDaily.BuildDayAsync(builder, ServerId, DateOnly.FromDateTime(day), now, ct, afterSeqRead: async token =>
            {
                await DdlAsync(connection, "SET lock_timeout = '1s'", token);
                await SeedAsync(connection, day.AddHours(13), 200, "0xQA", 2002, "0xA2", token);
                await DdlAsync(connection, "RESET lock_timeout", token);
            });
        }

        Assert.StartsWith("not whole|", await StampAsync(connection, day, ct), StringComparison.Ordinal);
        Assert.Equal(0L, await CountAsync(connection, markedSql, ct));

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        Assert.StartsWith("whole|", await StampAsync(connection, day, ct), StringComparison.Ordinal);
        var rows = await DailyRowsAsync(connection, day, ct, through: day.AddDays(1));
        Assert.Equal(2, rows.Count);
        Assert.All(rows, r => Assert.Contains("|0xQA|", r, StringComparison.Ordinal));
    }

    /// <summary>
    /// The open-day arm of the same race: today holds a valid partial build that V330 marked, and a late apply moves the day's <c>late_seq</c>
    /// between the rebuild's sequence read and its stamp (the late-row trigger's effect, written straight to the built row so the case holds at any
    /// hour of the UTC day). The apply commits under a one-second lock timeout, the rebuild stamps the partial build with the sequence it read, so the
    /// day is not valid and unmarked, and the builder's next plan takes it in its first queue.
    /// </summary>
    [Fact]
    public async Task ALateApplyDuringTheRebuildOfAMarkedPartialDay_LeavesItNotValid_AndItGoesBackToTheFirstQueue()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var now = await StoreNowAsync(connection, ct);
        var today = now.Date;
        var partialSql = "SELECT CASE WHEN partial_seq = late_seq AND built_through IS NOT NULL THEN 'valid' ELSE 'not valid' END || '|' || "
            + "CASE WHEN built_seq IS NULL THEN 'partial' ELSE 'whole' END || '|' || CASE WHEN rehash_due THEN 'marked' ELSE 'unmarked' END "
            + "FROM collect.plan_regression_daily_built WHERE server_id = @s AND day = DATE '" + today.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'";

        await CoverAsync(connection, today.AddDays(-1), ct);
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, partial_seq, built_through, built_at, source_rows, rehash_due) "
            + "VALUES (@s, @d::date, 1, 1, @b, @t, 0, true)",
            ct, ("d", today), ("b", today), ("t", now));
        Assert.Equal("valid|partial|marked", await TextAsync(connection, partialSql, ct));

        await using (var builder = new NpgsqlConnection(scratch.ConnectionString))
        {
            await builder.OpenAsync(ct);
            await PlanRegressionDaily.BuildDayAsync(builder, ServerId, DateOnly.FromDateTime(today), now, ct, afterSeqRead: async token =>
            {
                await DdlAsync(connection, "SET lock_timeout = '1s'", token);
                await ExecAsync(connection,
                    "UPDATE collect.plan_regression_daily_built SET late_seq = late_seq + 1 WHERE server_id = @s AND day = @d::date", token, ("d", today));
                await DdlAsync(connection, "RESET lock_timeout", token);
            });
        }

        Assert.Equal("not valid|partial|unmarked", await TextAsync(connection, partialSql, ct));
        Assert.Equal(["1|0"], await PlannedAsync(connection, now, 10, ct));
    }

    /// <summary>
    /// A block summed before V330 over days V330 marked holds no statement hash. Rebuilding its days moves their <c>built_seq</c>, so the block is
    /// no longer valid for the read, and the next block step sums it again from the rebuilt days, with the statement hash.
    /// </summary>
    [Fact]
    public async Task ABlockSummedBeforeV330_OverMarkedDays_IsNotValidAfterTheirRebuild_AndIsSummedAgainWithTheStatementHash()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = await StoreNowAsync(connection, ct);
        var today = now.Date;
        var block = PlanRegressionBlock.BlockStart(DateOnly.FromDateTime(today.AddDays(-10)));
        var blockDays = Enumerable.Range(0, PlanRegressionBlock.BlockDays).Select(block.AddDays).ToList();
        var floor = today.AddDays(-PlanRegressionDaily.WindowDays);

        await CoverAsync(connection, today.AddDays(-20), ct);
        foreach (var day in blockDays)
        {
            await SeedAsync(connection, day.ToDateTime(TimeOnly.MinValue).AddHours(12), 200, "0xQA", 2001, "0xA1", ct);
        }

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        Assert.Contains(block, await ValidBlocksAsync(connection, floor, ct));

        await BackToV329AndUpgradeAsync(connection, ct);
        Assert.Contains(block, await ValidBlocksAsync(connection, floor, ct));
        Assert.Equal(["200|2001|0xA1|<null>"], await BlockRowsAsync(connection, ct));

        foreach (var day in blockDays)
        {
            Assert.NotNull(await PlanRegressionDaily.BuildDayAsync(connection, ServerId, day, now, ct));
        }

        Assert.DoesNotContain(block, await ValidBlocksAsync(connection, floor, ct));

        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        Assert.Contains(block, await ValidBlocksAsync(connection, floor, ct));
        Assert.Equal(["200|2001|0xA1|0xQA"], await BlockRowsAsync(connection, ct));
    }

    /// <summary>
    /// Two servers, each with every day of its coverage built whole and its three oldest days marked by V330. The builder's plan with room for three
    /// builds takes the marked days in turns across the servers: each server's newest marked day, then the first server's second newest.
    /// </summary>
    [Fact]
    public async Task TheMarkedDays_AreRebuiltInTurnsAcrossTheServers_EachServersNewestFirst()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var now = await StoreNowAsync(connection, ct);

        await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (@s, 'srv10262r7a', TRUE), (@s + 1, 'srv10262r7b', TRUE)", ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES (@s, @f, @f), (@s + 1, @f, @f)", ct, ("f", now.Date.AddDays(-6)));
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, built_seq, built_at, source_rows, rehash_due) "
            + "SELECT v.server_id, d::date, 1, 1, @n, 0, d::date <= @t::date - 3 "
            + "FROM (VALUES (@s), (@s + 1)) AS v (server_id) CROSS JOIN generate_series((@t::date - 5)::timestamp, @t::date::timestamp, interval '1 day') AS d",
            ct, ("n", now), ("t", now));

        var planned = new List<string>();
        await using (var plan = new NpgsqlCommand(PlanRegressionDaily.PlanSql, connection))
        {
            plan.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
            plan.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 3 });
            await using var reader = await plan.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                planned.Add((reader.GetInt32(0) - ServerId).ToString(CultureInfo.InvariantCulture) + "|"
                    + (DateOnly.FromDateTime(now).DayNumber - reader.GetFieldValue<DateOnly>(1).DayNumber).ToString(CultureInfo.InvariantCulture));
            }
        }

        Assert.Equal(["0|3", "1|3", "0|4"], planned);
    }

    /// <summary>
    /// The first server has two days never built and three marked days, the second server one marked day. With a cap of the two never-built
    /// days plus three, the marked days take the three slots queue 1 leaves in turns, so the second server's marked day gets one: a server
    /// whose rebuilds keep failing cannot fill the slots queue 1 leaves.
    /// </summary>
    [Fact]
    public async Task ALowIdServersMarkedDays_DoNotFillTheSlotsQueueOneLeaves_TheNextServerGetsOne()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var now = await StoreNowAsync(connection, ct);

        await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (@s, 'srv10262r9a', TRUE), (@s + 1, 'srv10262r9b', TRUE)", ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES (@s, @f, @f), (@s + 1, @f, @f)", ct, ("f", now.Date.AddDays(-6)));
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, built_seq, built_at, source_rows, rehash_due) "
            + "SELECT v.server_id, d::date, 1, 1, @n, 0, CASE WHEN v.server_id = @s THEN d::date <= @t::date - 3 ELSE d::date = @t::date - 3 END "
            + "FROM (VALUES (@s), (@s + 1)) AS v (server_id) CROSS JOIN generate_series((@t::date - 5)::timestamp, @t::date::timestamp, interval '1 day') AS d "
            + "WHERE v.server_id <> @s OR d::date NOT IN (@t::date - 2, @t::date - 1)",
            ct, ("n", now), ("t", now));

        var planned = new List<string>();
        await using (var plan = new NpgsqlCommand(PlanRegressionDaily.PlanSql, connection))
        {
            plan.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
            plan.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 2 + 3 });
            await using var reader = await plan.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                planned.Add((reader.GetInt32(0) - ServerId).ToString(CultureInfo.InvariantCulture) + "|"
                    + (DateOnly.FromDateTime(now).DayNumber - reader.GetFieldValue<DateOnly>(1).DayNumber).ToString(CultureInfo.InvariantCulture));
            }
        }

        Assert.Equal(["0|1", "0|2", "0|3", "1|3", "0|4"], planned);
    }

    /// <summary>
    /// Two servers, each with its three oldest days marked, and every rebuild of the first server's marked days fails (a trigger on the built row
    /// refuses the stamp that clears its mark). The tick's budget allows three builds. The first server's first failure passes it over for the rest
    /// of the tick, so the second server's two newest marked days are rebuilt in that budget, and the first server's days stay marked for the next tick.
    /// </summary>
    [Fact]
    public async Task AServerWhoseMarkedRebuildFails_IsPassedOverForTheTick_SoTheNextServersMarkedDaysAreBuilt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = await StoreNowAsync(connection, ct);

        await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (@s, 'srv10262r8a', TRUE), (@s + 1, 'srv10262r8b', TRUE)", ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES (@s, @f, @f), (@s + 1, @f, @f)", ct, ("f", now.Date.AddDays(-6)));
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, built_seq, built_at, source_rows, rehash_due) "
            + "SELECT v.server_id, d::date, 1, 1, @n, 0, d::date <= @t::date - 3 "
            + "FROM (VALUES (@s), (@s + 1)) AS v (server_id) CROSS JOIN generate_series((@t::date - 5)::timestamp, @t::date::timestamp, interval '1 day') AS d",
            ct, ("n", now), ("t", now));
        await DdlAsync(connection,
            "CREATE FUNCTION public.t10262_refuse_rehash() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
            + "IF OLD.rehash_due AND NOT NEW.rehash_due AND NEW.server_id = " + ServerId.ToString(CultureInfo.InvariantCulture) + " THEN "
            + "RAISE EXCEPTION 'the rebuild of server % day % fails', NEW.server_id, NEW.day; END IF; RETURN NEW; END $$", ct);
        await DdlAsync(connection,
            "CREATE TRIGGER t10262_refuse_rehash BEFORE UPDATE ON collect.plan_regression_daily_built FOR EACH ROW EXECUTE FUNCTION public.t10262_refuse_rehash()", ct);

        var starts = 0;
        var result = await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, () => ++starts <= 3 ? TimeSpan.Zero : PlanRegressionDaily.MaxTickDuration, ct);

        var markedSql = "SELECT string_agg((DATE '" + now.Date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)
            + "' - day)::text, ',' ORDER BY day DESC) FROM collect.plan_regression_daily_built WHERE server_id = @s{0} AND rehash_due";
        Assert.Equal("5", await TextAsync(connection, string.Format(CultureInfo.InvariantCulture, markedSql, " + 1"), ct));
        Assert.Equal("3,4,5", await TextAsync(connection, string.Format(CultureInfo.InvariantCulture, markedSql, ""), ct));
        Assert.Equal(1, result.Failed);
        Assert.Equal(2, result.Built);
    }

    /// <summary>
    /// One server with yesterday never built and its day three back marked by V330, and the build of yesterday fails (a trigger on the built row
    /// refuses it). A failure outside queue 3 does not pass the server over: its marked day is still rebuilt in the same tick.
    /// </summary>
    [Fact]
    public async Task AFailedBuildOfADayWithNoBuild_DoesNotPassTheServerOver_ItsMarkedDayIsStillRebuilt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        /* One clock value throughout: the seed, the plan, the trigger's refused day and the final read all count days from this instant. */
        var now = await StoreNowAsync(connection, ct);
        var today = now.Date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

        await CoverAsync(connection, now.Date.AddDays(-6), ct);
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, built_seq, built_at, source_rows, rehash_due) "
            + "SELECT @s, d::date, 1, 1, @t, 0, d::date = @t::date - 3 "
            + "FROM generate_series((@t::date - 5)::timestamp, @t::date::timestamp, interval '1 day') AS d WHERE d::date <> @t::date - 1",
            ct, ("t", now));
        await DdlAsync(connection,
            "CREATE FUNCTION public.t10262_refuse_yesterday() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
            + $"IF NEW.day = DATE '{today}' - 1 THEN "
            + "RAISE EXCEPTION 'the build of server % day % fails', NEW.server_id, NEW.day; END IF; RETURN NEW; END $$", ct);
        await DdlAsync(connection,
            "CREATE TRIGGER t10262_refuse_yesterday BEFORE INSERT OR UPDATE ON collect.plan_regression_daily_built FOR EACH ROW EXECUTE FUNCTION public.t10262_refuse_yesterday()", ct);

        var result = await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, () => TimeSpan.Zero, ct);

        Assert.Equal("", await TextAsync(connection,
            $"SELECT COALESCE(string_agg((DATE '{today}' - day)::text, ','), '') FROM collect.plan_regression_daily_built WHERE server_id = @s AND rehash_due", ct));
        Assert.Equal(1, result.Failed);
        Assert.Equal(1, result.Built);
    }

    /// <summary>
    /// The marked days take what the never-built days leave of the cap: two days never built and three marked whole days, with a cap of two
    /// the plan is the two never-built days, and with a cap of three the newest marked day joins them.
    /// </summary>
    [Fact]
    public async Task TheMarkedDays_TakeOnlyWhatTheDaysWithNoBuildLeaveOfTheCap()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var now = await StoreNowAsync(connection, ct);

        await CoverAsync(connection, now.Date.AddDays(-6), ct);
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, built_seq, built_at, source_rows, rehash_due) "
            + "SELECT @s, d::date, 1, 1, @t, 0, d::date <= @t::date - 3 "
            + "FROM generate_series((@t::date - 5)::timestamp, @t::date::timestamp, interval '1 day') AS d WHERE d::date NOT IN (@t::date - 2, @t::date - 1)",
            ct, ("t", now));

        Assert.Equal(["1|1", "1|2"], await PlannedAsync(connection, now, 2, ct));
        Assert.Equal(["1|1", "1|2", "3|3"], await PlannedAsync(connection, now, 3, ct));
    }

    /// <summary>
    /// Yesterday holds a valid partial build that V330 marked, and a row its watermark can take. The day is planned once, as a marked day (queue 3),
    /// not also as a partial day to top up (queue 2), and its build does not take the slice path: its stored totals carry no statement hash.
    /// </summary>
    [Fact]
    public async Task AMarkedPartialDay_IsPlannedOnceAsAMarkedDay_AndIsNotSliced()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var now = await StoreNowAsync(connection, ct);
        var yesterday = now.Date.AddDays(-1);

        await CoverAsync(connection, now.Date.AddDays(-6), ct);
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, built_seq, built_at, source_rows, rehash_due) "
            + "SELECT @s, d::date, 1, 1, @t, 0, false "
            + "FROM generate_series((@t::date - 5)::timestamp, @t::date::timestamp, interval '1 day') AS d WHERE d::date <> @t::date - 1",
            ct, ("t", now));
        await ExecAsync(connection,
            "INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, partial_seq, built_through, built_at, source_rows, rehash_due) "
            + "VALUES (@s, @d::date, 1, 1, @b, @t, 0, true)",
            ct, ("d", yesterday), ("b", yesterday.AddHours(12)), ("t", now));
        await SeedAsync(connection, yesterday.AddHours(13), 200, "0xQA", 2001, "0xA1", ct);

        Assert.Equal(["3|1"], await PlannedAsync(connection, now, 10, ct));

        await using var seq = new NpgsqlCommand(PlanRegressionDaily.SeqSql, connection);
        seq.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
        seq.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Date, Value = DateOnly.FromDateTime(yesterday) });
        await using var reader = await seq.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.False(reader.GetBoolean(2), "a marked partial day was handed the slice path");
    }

    /// <summary>The builder's plan for the server at <paramref name="now"/> with the cap <paramref name="cap"/>, as queue | days back, in the plan's order.
    /// The queue is read from the day's built row: 1 when it has no valid build, 3 when it is marked, 2 otherwise.</summary>
    private static async Task<List<string>> PlannedAsync(NpgsqlConnection connection, DateTime now, int cap, CancellationToken ct)
    {
        var days = new List<DateOnly>();
        await using (var plan = new NpgsqlCommand(PlanRegressionDaily.PlanSql, connection))
        {
            plan.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
            plan.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = cap });
            await using var reader = await plan.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                Assert.Equal(ServerId, reader.GetInt32(0));
                days.Add(reader.GetFieldValue<DateOnly>(1));
            }
        }

        var planned = new List<string>();
        foreach (var day in days)
        {
            var queue = await CountAsync(connection,
                "SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM collect.plan_regression_daily_built AS b WHERE b.server_id = @s AND b.day = '"
                + day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'::date AND (b.built_seq = b.late_seq OR (b.partial_seq = b.late_seq AND b.built_through IS NOT NULL))) THEN 1 "
                + "WHEN EXISTS (SELECT 1 FROM collect.plan_regression_daily_built AS b WHERE b.server_id = @s AND b.day = '"
                + day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'::date AND b.rehash_due) THEN 3 ELSE 2 END", ct);
            planned.Add(queue.ToString(CultureInfo.InvariantCulture) + "|"
                + (DateOnly.FromDateTime(now).DayNumber - day.DayNumber).ToString(CultureInfo.InvariantCulture));
        }

        return planned;
    }

    /// <summary>
    /// The interval table's coverage starts at 06:00 five days back, so the day four days back is built from a source that does not hold the day
    /// before it, which its build reads. The rung leaves that day unmarked, its rows and stamp as they are, and marks the days after it.
    /// </summary>
    [Fact]
    public async Task ADayWhoseSourceStartsAfterItsBuildsFloor_IsNotMarked()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = await StoreNowAsync(connection, ct);
        var today = now.Date;

        await CoverAsync(connection, today.AddDays(-5).AddHours(6), ct);
        await SeedAsync(connection, today.AddDays(-4).AddHours(12), 400, "0xQD", 4001, "0xD1", ct);
        await SeedAsync(connection, today.AddDays(-3).AddHours(12), 400, "0xQD", 4002, "0xD2", ct);
        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        var stamp = await StampAsync(connection, today.AddDays(-4), ct);
        Assert.StartsWith("whole|", stamp, StringComparison.Ordinal);

        await BackToV329AndUpgradeAsync(connection, ct);

        var todayText = today.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        Assert.Equal(0L, await CountAsync(connection, $"SELECT count(*) FROM collect.plan_regression_daily_built WHERE server_id = @s AND rehash_due AND day = DATE '{todayText}' - 4", ct));
        Assert.Equal(1L, await CountAsync(connection, $"SELECT count(*) FROM collect.plan_regression_daily_built WHERE server_id = @s AND rehash_due AND day = DATE '{todayText}' - 3", ct));
        await PlanRegressionDaily.RunTickAsync(source, now, NullLogger.Instance, ct);
        Assert.Equal(stamp, await StampAsync(connection, today.AddDays(-4), ct));
    }

    /// <summary>
    /// The unique key of a day's row holds no statement hash. Query 500's plan 5001 (plan hash 0xE1) runs under statement 0xQE and then under 0xQF on one
    /// day, so the day holds one row of that key: its sums are both statements', and its statement is unknown (NULL), never one of the two. Query 600 runs
    /// twice under one statement and keeps it. "whole" builds the day at once, "slice" builds the first run of each and tops the day up with the second.
    /// </summary>
    [Theory]
    [InlineData("whole")]
    [InlineData("slice")]
    public async Task OneKeyUnderTwoStatementHashesOnADay_IsOneRow_WithTheStatementUnknown(string build)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var day = new DateTime(2026, 9, 5, 0, 0, 0, DateTimeKind.Unspecified);

        await SeedAsync(connection, day.AddHours(10), 500, "0xQE", 5001, "0xE1", ct);
        await SeedAsync(connection, day.AddHours(11), 500, "0xQF", 5001, "0xE1", ct);
        await SeedAsync(connection, day.AddHours(10), 600, "0xQG", 6001, "0xF1", ct);
        await SeedAsync(connection, day.AddHours(11), 600, "0xQG", 6001, "0xF1", ct);

        if (build == "whole")
        {
            await BuildAsync(connection, PlanRegressionDaily.BuildDaySql, day, day.AddDays(1), null, ct);
        }
        else
        {
            var first = day.AddHours(10).AddMinutes(30);
            await BuildAsync(connection, PlanRegressionDaily.BuildDaySql, day, first, null, ct);
            Assert.Equal(["500|5001|0xE1|0xQE|600", "600|6001|0xF1|0xQG|600"], await KeyRowsAsync(connection, ct));
            await BuildAsync(connection, PlanRegressionDaily.BuildSliceSql, day, day.AddHours(23), first, ct);
        }

        Assert.Equal(["500|5001|0xE1|<null>|1200", "600|6001|0xF1|0xQG|1200"], await KeyRowsAsync(connection, ct));
    }

    /// <summary>
    /// A block sums its days by the daily key, which holds no statement hash. Query 700's plan 7001 holds statement 0xQH on the block's first day and
    /// 0xQI on its second, so its block row holds both days' sums with the statement unknown (NULL), never one of the two. Query 800 holds 0xQJ on both
    /// days and keeps it. Query 900 holds an unknown statement on one day and 0xQK on the other, and its statement is unknown too.
    /// </summary>
    [Fact]
    public async Task ABlockKeyWhoseDaysHoldTwoStatementHashes_IsOneRow_WithTheStatementUnknown()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await MigratedAsync(scratch, ct);
        var start = new DateTime(2026, 9, 7, 0, 0, 0, DateTimeKind.Unspecified);
        await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (@s, 'srv10262r4', TRUE) ON CONFLICT (server_id) DO NOTHING", ct);

        foreach (var (offset, query, plan, hash, statement) in new (int, long, long, string, string?)[]
        {
            (0, 700, 7001, "0xG1", "0xQH"), (1, 700, 7001, "0xG1", "0xQI"),
            (0, 800, 8001, "0xG2", "0xQJ"), (1, 800, 8001, "0xG2", "0xQJ"),
            (0, 900, 9001, "0xG3", null), (1, 900, 9001, "0xG3", "0xQK"),
        })
        {
            await ExecAsync(connection,
                "INSERT INTO collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs, cpu_us_sum, dur_us_sum, last_exec, is_forced_plan, force_failure_count, rowcount_sum, query_hash) "
                + "VALUES (@s, @d, 'qsA', @q, @p, NULL, @h, 600, 240000, 720000, @l, false, 0, NULL, @qh::text)",
                ct, ("d", DateOnly.FromDateTime(start.AddDays(offset))), ("q", query), ("p", plan), ("h", hash), ("l", start.AddDays(offset).AddHours(12)), ("qh", (object?)statement ?? DBNull.Value));
        }

        await using (var command = new NpgsqlCommand(PlanRegressionBlock.BuildBlockSql, connection))
        {
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Date, DateOnly.FromDateTime(start));
            Assert.Equal(3L, Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));
        }

        var rows = new List<string>();
        await using (var read = new NpgsqlCommand(
            "SELECT query_id || '|' || plan_id || '|' || query_plan_hash || '|' || COALESCE(query_hash, '<null>') || '|' || execs "
            + "FROM collect.plan_regression_block WHERE server_id = @s ORDER BY query_id, plan_id", connection))
        {
            read.Parameters.AddWithValue("s", ServerId);
            await using var reader = await read.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(reader.GetString(0));
            }
        }

        Assert.Equal(["700|7001|0xG1|<null>|1200", "800|8001|0xG2|0xQJ|1200", "900|9001|0xG3|<null>|1200"], rows);
    }

    /// <summary>Runs <paramref name="sql"/> (<see cref="PlanRegressionDaily.BuildDaySql"/> or <see cref="PlanRegressionDaily.BuildSliceSql"/>) for the day,
    /// with its watermark and, for the slice, the stored watermark it tops up from.</summary>
    private static async Task BuildAsync(NpgsqlConnection connection, string sql, DateTime day, DateTime watermark, DateTime? storedThrough, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Date, DateOnly.FromDateTime(day));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, day.AddDays(1));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, day.AddDays(-1));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, watermark);
        if (storedThrough is { } through)
        {
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, through);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The server's daily rows as query, plan, plan hash, statement hash and executions.</summary>
    private static async Task<List<string>> KeyRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT query_id || '|' || plan_id || '|' || query_plan_hash || '|' || COALESCE(query_hash, '<null>') || '|' || execs "
            + "FROM collect.plan_regression_daily WHERE server_id = @s ORDER BY query_id, plan_id", connection);
        command.Parameters.AddWithValue("s", ServerId);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    private static async Task<NpgsqlConnection> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        /* The late-row trigger is not under test, and the builder's tick builds every seeded day anyway. */
        await DdlAsync(connection, "ALTER TABLE collect.query_store_interval_latest DISABLE TRIGGER trg_plan_regression_daily_late", ct);
        return connection;
    }

    /// <summary>The store as V329 left it: no <c>query_hash</c> on either table and the rung not run. Then the ladder runs again, which runs V330.</summary>
    private static async Task BackToV329AndUpgradeAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DdlAsync(connection, "ALTER TABLE collect.plan_regression_daily DROP COLUMN query_hash", ct);
        await DdlAsync(connection, "ALTER TABLE collect.plan_regression_block DROP COLUMN query_hash", ct);
        await DdlAsync(connection, "ALTER TABLE collect.plan_regression_daily_built DROP COLUMN rehash_due", ct);
        await DdlAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + PlanRegressionDailyQueryHash.Version.ToString(CultureInfo.InvariantCulture), ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var version = new NpgsqlCommand("SELECT MAX(version) FROM darling_schema_version", connection);
        Assert.Equal(PlanRegressionDailyQueryHash.Version, Convert.ToInt32(await version.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));
    }

    private static async Task CoverAsync(NpgsqlConnection connection, DateTime filledSince, CancellationToken ct)
    {
        await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (@s, 'srv10262r3', TRUE) ON CONFLICT (server_id) DO NOTHING", ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES (@s, @f, @f)", ct, ("f", filledSince));
    }

    /// <summary>One closed interval row of database qsA: first at <paramref name="first"/>, last half an hour later, collected an hour later, 600
    /// executions at 400 us a call.</summary>
    private static async Task SeedAsync(
        NpgsqlConnection connection, DateTime first, long query, string statement, long plan, string hash, CancellationToken ct)
    {
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_latest (server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time, collection_time, query_plan_hash, query_hash, execution_count, avg_cpu_time_us, avg_duration_us, last_execution_time, is_forced_plan, force_failure_count) "
            + "VALUES (@s, 'qsA', @q, @p, NULL, @i, @f, @f + interval '1 hour', @h, @qh, 600, 400, 1200, @f + interval '30 minutes', false, 0)",
            ct, ("q", query), ("p", plan), ("i", Interlocked.Increment(ref s_interval)), ("f", first), ("h", hash), ("qh", statement));
    }

    /// <summary>The server's daily rows from <paramref name="from"/> (to <paramref name="through"/> when given), a line per row.</summary>
    private static async Task<List<string>> DailyRowsAsync(NpgsqlConnection connection, DateTime from, CancellationToken ct, DateTime? through = null)
    {
        await using var command = new NpgsqlCommand(
            "SELECT day, query_id, plan_id, query_plan_hash, query_hash, execs, cpu_us_sum, dur_us_sum, last_exec, is_forced_plan, force_failure_count, rowcount_sum "
            + "FROM collect.plan_regression_daily WHERE server_id = @s AND day >= @a AND day < @b ORDER BY day, query_id, plan_id, query_plan_hash", connection);
        command.Parameters.AddWithValue("s", ServerId);
        command.Parameters.AddWithValue("a", NpgsqlDbType.Date, DateOnly.FromDateTime(from));
        command.Parameters.AddWithValue("b", NpgsqlDbType.Date, DateOnly.FromDateTime(through ?? from.AddDays(30)));
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new string[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
            {
                values[i] = reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture) ?? "";
            }

            rows.Add("|" + string.Join("|", values) + "|");
        }

        return rows;
    }

    /// <summary>The day's stamp: "whole" when built_seq = late_seq, then late_seq, built_seq and built_at.</summary>
    private static async Task<string> StampAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT CASE WHEN built_seq = late_seq THEN 'whole' ELSE 'not whole' END || '|' || late_seq || '|' || COALESCE(built_seq::text, '<null>') || '|' || COALESCE(built_at::text, '<null>') "
            + "FROM collect.plan_regression_daily_built WHERE server_id = @s AND day = @d", connection);
        command.Parameters.AddWithValue("s", ServerId);
        command.Parameters.AddWithValue("d", NpgsqlDbType.Date, DateOnly.FromDateTime(day));
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The blocks the PLAN_REGRESSION read may take for the server, by the product's own read.</summary>
    private static async Task<List<DateOnly>> ValidBlocksAsync(NpgsqlConnection connection, DateTime floor, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var blocks = await PlanRegressionBlock.ReadValidBlocksAsync(connection, transaction, ServerId, floor, 30, null, _ => false, ct);
        await transaction.RollbackAsync(ct);
        return blocks;
    }

    /// <summary>The server's block rows as query, plan, plan hash and statement hash.</summary>
    private static async Task<List<string>> BlockRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT query_id || '|' || plan_id || '|' || query_plan_hash || '|' || COALESCE(query_hash, '<null>') "
            + "FROM collect.plan_regression_block WHERE server_id = @s ORDER BY query_id, plan_id, query_plan_hash", connection);
        command.Parameters.AddWithValue("s", ServerId);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    /// <summary>The store's clock in UTC, which the rung, the trigger and the build's watermark read, so the seeds sit on the store's days.</summary>
    private static async Task<DateTime> StoreNowAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT (now() AT TIME ZONE 'UTC')::timestamp", connection);
        return DateTime.SpecifyKind((DateTime)(await command.ExecuteScalarAsync(ct))!, DateTimeKind.Unspecified);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("s", ServerId);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("s", ServerId);
        return await command.ExecuteScalarAsync(ct) is string text ? text : "<null>";
    }

    private static async Task DdlAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("s", ServerId);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
