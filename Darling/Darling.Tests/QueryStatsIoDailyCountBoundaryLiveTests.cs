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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>
/// #11387: the read takes the writer's effective boundary. An operator who widens the io daily's refresh policy (<c>alter_job</c> on its <c>start_offset</c>) makes
/// the policy able to refresh days the fixed boundary still trusts, and the writer's boundary delete removes the stored counts in that range at its next pass.
/// Until that pass the read takes the same boundary from the job, so a stored count the wider policy can refresh is not read: the read returns the day's live count.
/// </summary>
public sealed class QueryStatsIoDailyCountBoundaryLiveTests
{
    private const int Server = QueryStatsIoDailyCountLiveTests.ServerOne;
    private const string Sales = "Sales";
    private const int WidenedOffsetDays = 10;
    private const int UnboundedWrongDayBack = 30;
    private const long WrongCount = 77;

    /// <summary>
    /// A policy widened to 10 days puts the boundary 12 days back, so a day 8 back with a deliberately wrong stored count (older than the fixed boundary of 6 days,
    /// inside the widened range) reads its live count in both tiers, with no writer pass between the widening and the read. The days SQL and the days the writer
    /// computes in C# are the same number.
    /// </summary>
    [Fact]
    public Task AWidenedPolicy_MakesBothTiersReadTheDaysItNowRefreshesLive_BeforeTheWriterRuns() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var wrongDay = await SeedWidenedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var effective = QueryStatsIoDailyCount.EffectiveBoundaryDays(WidenedOffsetDays * 86400L);
            Assert.True(effective > QueryStatsIoDailyCount.BoundaryDays, $"the widened boundary {effective} must exceed the fixed {QueryStatsIoDailyCount.BoundaryDays}");
            await using (var days = new NpgsqlCommand("SELECT " + QueryStatsIoDailyCount.EffectiveBoundaryDaysSql(), connection))
            {
                Assert.Equal(effective, Convert.ToInt32(await days.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture));
            }

            foreach (var tier in new[] { RetentionTier.Hourly, RetentionTier.Daily })
            {
                await AssertWrongDayReadsLiveAsync(connection, source, connection, tier, today, wrongDay, ct);
            }
        });

    /// <summary>
    /// A policy set to refresh from the beginning (<c>start_offset</c> NULL) can rewrite any day, so a day 30 back with a deliberately wrong stored count (older
    /// than any fixed boundary) reads its live count in both tiers, with no writer pass between the change and the read. The days SQL is the unbounded constant.
    /// </summary>
    [Fact]
    public Task APolicyThatRefreshesFromTheBeginning_MakesBothTiersReadEveryDayLive_BeforeTheWriterRuns() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var wrongDay = await SeedUnboundedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            foreach (var tier in new[] { RetentionTier.Hourly, RetentionTier.Daily })
            {
                await AssertWrongDayReadsLiveAsync(
                    connection, source, connection, tier, today, wrongDay, ct, UnboundedWrongDayBack + 1, "a policy set to refresh from the beginning rewrites");
            }

            await using var days = new NpgsqlCommand("SELECT " + QueryStatsIoDailyCount.EffectiveBoundaryDaysSql(), connection);
            Assert.Equal(QueryStatsIoDailyCount.UnboundedBoundaryDays, Convert.ToInt32(await days.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture));
        });

    /// <summary>
    /// The boundary's job lookup is a scalar subquery with no outer reference, which the planner runs once for the statement as an InitPlan. A read that filtered a
    /// thousand rows on the boundary plans the lookup as InitPlans and never as a per-row SubPlan.
    /// </summary>
    [Fact]
    public Task TheReadBoundarysJobLookup_IsPlannedAsAnInitPlan_NeverAPerRowSubPlan() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var plan = new System.Text.StringBuilder();
            await using (var explain = new NpgsqlCommand(
                "EXPLAIN SELECT d FROM generate_series(now() - INTERVAL '1000 days', now(), INTERVAL '1 day') AS d WHERE d::timestamp < " + QueryStatsIoDailyCount.ReadBoundarySql(), connection))
            await using (var reader = await explain.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    plan.AppendLine(reader.GetString(0));
                }
            }

            var text = plan.ToString();
            Assert.True(text.Contains("InitPlan", StringComparison.Ordinal), "the boundary's job lookup is not an InitPlan. The plan:\n" + text);
            Assert.True(!text.Contains("SubPlan", StringComparison.Ordinal), "the boundary's job lookup is a per-row SubPlan. The plan:\n" + text);
        });

    /// <summary>
    /// Seeds one server over 12 days back to today (the interval rollups cover every day so the io daily is the relation the read names), with one hash on each io
    /// daily day and three on the day 8 back, whose stored count of 77 is wrong. Then widens the policy. Returns the wrong day.
    /// </summary>
    internal static async Task<DateTime> SeedWidenedAsync(NpgsqlConnection connection, DateTime today, CancellationToken ct)
    {
        for (var back = 12; back >= 0; back--)
        {
            var day = today.AddDays(-back);
            await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, Server, day.AddHours(1), "0xH1", Sales, ct);
            if (back > 0)
            {
                await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, Server, day, "0xH1", Sales, ct);
            }

            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, Server, day.AddHours(1), "0xH1", ct);
            await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, Server, day, "0xH1", Sales, ct);
        }

        var wrongDay = today.AddDays(-8);
        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, Server, wrongDay, "0xH2", Sales, ct);
        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, Server, wrongDay, "0xH3", Sales, ct);
        await QueryStatsIoDailyCountPerDayReadLiveTests.InsertStoredAsync(connection, Server, wrongDay, WrongCount, ct);

        /* The widening an operator makes by hand. The writer has not run. */
        await using var widen = new NpgsqlCommand(
            "SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{start_offset}', to_jsonb($1::text))) "
            + QueryStatsIoDailyCount.PolicyJobFromSql, connection);
        widen.Parameters.AddWithValue($"{WidenedOffsetDays} days");
        Assert.NotNull(await widen.ExecuteScalarAsync(ct));
        return wrongDay;
    }

    /// <summary>
    /// Seeds one server over 31 days back to today with one hash on each io daily day and three on the day 30 back (older than any fixed boundary), whose stored
    /// count of 77 is wrong. Then sets the policy's <c>start_offset</c> to NULL with <c>alter_job</c>, the refresh from the beginning. The writer has not run.
    /// Returns the wrong day.
    /// </summary>
    internal static async Task<DateTime> SeedUnboundedAsync(NpgsqlConnection connection, DateTime today, CancellationToken ct)
    {
        for (var back = UnboundedWrongDayBack + 1; back >= 0; back--)
        {
            var day = today.AddDays(-back);
            await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, Server, day.AddHours(1), "0xH1", Sales, ct);
            if (back > 0)
            {
                await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, Server, day, "0xH1", Sales, ct);
            }

            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, Server, day.AddHours(1), "0xH1", ct);
            await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, Server, day, "0xH1", Sales, ct);
        }

        var wrongDay = today.AddDays(-UnboundedWrongDayBack);
        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, Server, wrongDay, "0xH2", Sales, ct);
        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, Server, wrongDay, "0xH3", Sales, ct);
        await QueryStatsIoDailyCountPerDayReadLiveTests.InsertStoredAsync(connection, Server, wrongDay, WrongCount, ct);
        await SetPolicyStartOffsetNullAsync(connection, ct);
        return wrongDay;
    }

    /// <summary>The policy an operator sets to refresh from the beginning: <c>alter_job</c> with the config's <c>start_offset</c> JSON null. Checks the job reads it back as NULL.</summary>
    internal static async Task SetPolicyStartOffsetNullAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using (var refresh = new NpgsqlCommand(
            "SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{start_offset}', 'null'::jsonb)) " + QueryStatsIoDailyCount.PolicyJobFromSql, connection))
        {
            Assert.NotNull(await refresh.ExecuteScalarAsync(ct));
        }

        await using var check = new NpgsqlCommand(
            "SELECT count(*)::integer, count(*) FILTER (WHERE j.config->>'start_offset' IS NULL)::integer " + QueryStatsIoDailyCount.PolicyJobFromSql, connection);
        await using var reader = await check.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.True(reader.GetInt32(0) > 0, "the io daily's policy job is missing");
        Assert.Equal(reader.GetInt32(0), reader.GetInt32(1));
    }

    /// <summary>
    /// The tier's statement for a window from 12 days back, executed on <paramref name="reader"/>, returns the live count of <paramref name="wrongDay"/> and not its
    /// stored one. <paramref name="owner"/> reads the oracle.
    /// </summary>
    internal static async Task AssertWrongDayReadsLiveAsync(
        NpgsqlConnection owner, NpgsqlDataSource statementSource, NpgsqlConnection reader, RetentionTier tier, DateTime today, DateTime wrongDay, CancellationToken ct,
        int windowDays = 12, string because = "the widened policy refreshes")
    {
        var back = (int)(today - wrongDay).TotalDays;
        var start = today.AddDays(-windowDays);
        var sql = await QueryStatsIoDailyCountPerDayReadLiveTests.StatementAsync(statementSource, tier, start, ct);
        var read = await QueryStatsIoDailyCountPerDayReadLiveTests.ReadCountsAsync(reader, sql, Server, start, today.AddDays(1), ct);
        var direct = await QueryStatsIoDailyCountPerDayReadLiveTests.DirectCountsAsync(owner, Server, ct);

        Assert.Equal(3L, direct[wrongDay]);
        Assert.True(read.TryGetValue(wrongDay, out var actual), $"{tier} tier: day {wrongDay:yyyy-MM-dd} (today-{back}) is missing from the read");
        Assert.True(direct[wrongDay] == actual,
            $"{tier} tier: day {wrongDay:yyyy-MM-dd} (today-{back}) reads {actual}, the live count is {direct[wrongDay]}: the read trusted a stored count {because}");
    }
}
