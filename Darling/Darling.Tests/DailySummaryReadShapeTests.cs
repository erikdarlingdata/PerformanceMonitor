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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3905: the daily summary's read shape. On the largest production store the web server page's two daily
/// reads were 26 of the Overview tab's 28 seconds, and the issue blamed two things: raw CTEs over the whole
/// window, and a per-call rollup-coverage probe. Measured, the probe half held and the CTE half did not. The
/// month read's cost was the routed <c>queries</c> CTE: its not-carried probes (#3653 A6) planned as joins over
/// the server's entire history, rescanned once per day, and its <c>COUNT(DISTINCT)</c> sorted every rollup row
/// of the month. These pins hold the fixed shapes. Results are identical by construction, and the live half proves
/// that against the old text as an oracle, row for row, on every tier.
/// </summary>
public sealed class DailySummaryReadShapeSqlTests
{
    private static readonly (RetentionTier Tier, string Relation)[] EveryForm =
    {
        (RetentionTier.Raw, TimescaleSupport.QueryStatsHourlyView),
        (RetentionTier.Hourly, TimescaleSupport.QueryStatsHourlyView),
        (RetentionTier.Hourly, TimescaleSupport.QueryStatsIntervalHourlyView),
        (RetentionTier.Daily, TimescaleSupport.QueryStatsHourlyView),
    };

    /// <summary>
    /// No tier counts with a DISTINCT aggregate: PostgreSQL evaluates one by sorting every input row of its
    /// group, where the distinct pairs below can be hashed (1.10 s against 0.24 s for a busy server's month of
    /// hourly rows on the rig). Every member of the CTE counts the same way, so every tier counts the same thing:
    /// one member on raw, the rollup half and the raw tail on a routed tier.
    /// </summary>
    [Fact]
    public void EveryTier_CountsDistinctPairs_NeverADistinctAggregate()
    {
        foreach (var (tier, relation) in EveryForm)
        {
            var sql = DailySummarySql.RangeSqlFor(tier, relation);
            Assert.DoesNotContain("COUNT(DISTINCT", sql, StringComparison.OrdinalIgnoreCase);

            var counted = tier == RetentionTier.Raw ? 1 : 2;
            Assert.Equal(counted, sql.Split("SELECT x.d, COUNT(x.query_hash) AS c").Length - 1);
            Assert.Equal(counted, sql.Split("GROUP BY x.d").Length - 1);
            if (tier == RetentionTier.Raw)
            {
                Assert.Contains("SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash", sql, StringComparison.Ordinal);
            }
            else
            {
                // The raw tail reads the credited pairs in one grouped pass (#11482), the rollup half still hashes distinct pairs.
                Assert.Contains("SELECT DISTINCT date_trunc('day', bucket) AS d, query_hash", sql, StringComparison.Ordinal);
                Assert.Contains("GROUP BY date_trunc('day', collection_time), query_hash", sql, StringComparison.Ordinal);
                Assert.Contains("HAVING NOT (query_hash IS NOT NULL AND bool_and(sample_interval_seconds IS NOT DISTINCT FROM 0))", sql, StringComparison.Ordinal);
            }
        }
    }

    /// <summary>
    /// The seam, as source: the MCP reader routes on the cached gate the compose panels read, through the
    /// accessor that refuses a failed probe's raw fallback, and no longer runs either probe itself. A per-call
    /// probe is what put a >= 1.7 s coverage read in front of every daily read, twice per server-page load. The
    /// live half counts the probes.
    /// </summary>
    [Fact]
    public void TheDailyReader_RoutesOnTheCachedGate_NotAPerCallProbe()
    {
        var reader = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingHealthReader.cs");
        Assert.Contains("await ComposeStoreAvailability.GetMeasuredRollupsForStoreAsync(DailySummaryRangeCache.StoreKeyFor(postgres), postgres, cancellationToken);", reader, StringComparison.Ordinal);
        Assert.DoesNotContain("ComposeStoreAvailability.GetRollupsAsync(", reader, StringComparison.Ordinal);
        Assert.DoesNotContain("TimescaleSupport.DetectRollupsAsync(", reader, StringComparison.Ordinal);
        Assert.DoesNotContain("TimescaleSupport.DetectRollupCoverageAsync(", reader, StringComparison.Ordinal);
    }
}

/// <summary>
/// #3905: <see cref="ComposeStoreAvailability"/> runs one coverage probe per data source at a time. Agents race
/// their daily reads, the compose panels and trend tools read the same gate, and on the largest production store
/// the probe is >= 1.7 s, so a stale cache refreshed by every concurrent caller was that cost times the callers.
/// Driven through the probe seam with a gated fake, the pattern <see cref="FleetCollectionHealthMemoTests"/> set
/// for the fleet memo, so callers can be parked on the probe before it answers, which is the only way to prove
/// they shared it.
/// </summary>
public sealed class ComposeStoreAvailabilitySingleFlightTests
{
    private static readonly (RollupAvailability, RollupCoverage) Answer = (RollupAvailability.All, RollupCoverage.Unknown);

    private sealed class GatedProbe
    {
        private int _calls;
        public TaskCompletionSource<(RollupAvailability, RollupCoverage)> Gate { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public List<CancellationToken> TokensSeen { get; } = new();
        public int Calls => Volatile.Read(ref _calls);

        public Task<(RollupAvailability Rollups, RollupCoverage Coverage)> Run(NpgsqlDataSource dataSource, CancellationToken token)
        {
            Interlocked.Increment(ref _calls);
            lock (TokensSeen)
            {
                TokensSeen.Add(token);
            }

            return Gate.Task;
        }
    }

    /// <summary>A data source that is never opened: the cache keys on the instance, and nothing here reaches a
    /// store.</summary>
    private static NpgsqlDataSource UnopenedDataSource() => NpgsqlDataSource.Create("Host=unused.invalid;Database=none");

    [Fact]
    public async Task ConcurrentCallers_ShareOneProbe_AndTheAnswerIsThenCached()
    {
        await using var dataSource = UnopenedDataSource();
        var probe = new GatedProbe();

        var callers = Enumerable.Range(0, 5)
            .Select(_ => ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None).AsTask())
            .ToArray();

        Assert.All(callers, c => Assert.False(c.IsCompleted));
        Assert.Equal(1, probe.Calls);
        Assert.Equal(1, ComposeStoreAvailability.ProbesStartedFor(dataSource));

        probe.Gate.SetResult(Answer);
        var results = await Task.WhenAll(callers);
        Assert.All(results, r => Assert.Equal(RollupAvailability.All, r.Rollups));

        /* Inside ReprobeInterval the answer is served from memory: no second probe. */
        var cached = await ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None);
        Assert.Equal(RollupAvailability.All, cached.Rollups);
        Assert.Equal(1, probe.Calls);
        Assert.Equal(1, ComposeStoreAvailability.ProbesStartedFor(dataSource));

        /* The shared probe ran on no caller's token. */
        Assert.Equal(new[] { CancellationToken.None }, probe.TokensSeen);
    }

    /// <summary>
    /// #12477: a caller that read the clock before a probe finished and takes the gate's lock after it must find the answer fresh.
    /// The probe stamps its answer under that lock, so the stamp is later than the caller's <c>now</c>, and the cadence rule counts a
    /// stamp ahead of the clock as elapsed (a backwards clock step, #4732). The old gate then started a second probe on an answer
    /// measured a moment before, which a loaded runner showed as two probes where the daily-summary race test expected one. The
    /// caller's clock is held at its first read, after it returns a value, until the first probe has finished.
    /// </summary>
    [Fact]
    public async Task ACallerWhoReadTheClockBeforeTheProbeFinished_FindsTheAnswerFresh_AndDoesNotProbeAgain()
    {
        await using var dataSource = UnopenedDataSource();
        var probe = new GatedProbe();
        var t0 = new DateTime(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);
        var nowTicks = t0.Ticks;
        var ct = TestContext.Current.CancellationToken;

        var lead = ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, null, () => new DateTime(Volatile.Read(ref nowTicks), DateTimeKind.Utc), ct).AsTask();
        Assert.Equal(1, probe.Calls);

        using var laggardRead = new ManualResetEventSlim();
        using var laggardGo = new ManualResetEventSlim();
        var reads = 0;
        DateTime LaggardClock()
        {
            var read = new DateTime(Volatile.Read(ref nowTicks), DateTimeKind.Utc);
            if (Interlocked.Increment(ref reads) == 1)
            {
                laggardRead.Set();
                laggardGo.Wait(ct);
            }

            return read;
        }

        var laggard = Task.Run(() => ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, null, LaggardClock, ct).AsTask(), ct);
        laggardRead.Wait(ct);

        /* The probe takes a second, and finishes while the laggard holds the time it read before. */
        Volatile.Write(ref nowTicks, t0.AddSeconds(1).Ticks);
        probe.Gate.SetResult(Answer);
        Assert.Equal(RollupAvailability.All, (await lead).Rollups);

        laggardGo.Set();
        Assert.Equal(RollupAvailability.All, (await laggard).Rollups);
        Assert.Equal(1, probe.Calls);
        Assert.Equal(1, ComposeStoreAvailability.ProbesStartedFor(dataSource));
    }

    /// <summary>A caller that gives up releases itself and nobody else: the probe keeps running for the
    /// others, and its answer is cached for the next caller.</summary>
    [Fact]
    public async Task ACallersCancellation_ReleasesOnlyThatCaller()
    {
        await using var dataSource = UnopenedDataSource();
        var probe = new GatedProbe();
        using var leaving = new CancellationTokenSource();

        var leaver = ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, leaving.Token).AsTask();
        var stayer = ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None).AsTask();
        Assert.Equal(1, probe.Calls);

        await leaving.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => leaver);
        Assert.False(stayer.IsCompleted);

        probe.Gate.SetResult(Answer);
        Assert.Equal(RollupAvailability.All, (await stayer).Rollups);
        Assert.Equal(RollupAvailability.All, (await ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None)).Rollups);
        Assert.Equal(1, probe.Calls);
    }

    /// <summary>
    /// #5808: an answer with a floor still pending (the store's background drain is measuring a view with no last
    /// floor) is served to its waiters and NOT cached for the interval: the next call probes again, and once the
    /// probe answers with every floor known, that answer is cached as before.
    /// </summary>
    [Fact]
    public async Task AnAnswerWithAFloorPending_IsNotCached_AndTheNextCallProbesAgain()
    {
        await using var dataSource = UnopenedDataSource();
        var empty = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var pending = new RollupCoverage(empty, empty, RollupAvailability.All) { FloorsPending = true };
        var measured = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsHourlyView] = new DateTime(2026, 9, 1) },
            empty,
            RollupAvailability.All);
        var answers = new Queue<RollupCoverage>(new[] { pending, measured });
        var calls = 0;
        Task<(RollupAvailability Rollups, RollupCoverage Coverage)> Probe(NpgsqlDataSource source, CancellationToken token)
        {
            calls++;
            return Task.FromResult((RollupAvailability.All, answers.Dequeue()));
        }

        var first = await ComposeStoreAvailability.GetRollupsAsync(dataSource, Probe, CancellationToken.None);
        Assert.True(first.Coverage.FloorsPending);
        Assert.Null(first.Coverage.FloorOf(TimescaleSupport.QueryStatsHourlyView));

        var second = await ComposeStoreAvailability.GetRollupsAsync(dataSource, Probe, CancellationToken.None);
        Assert.Equal(2, calls);
        Assert.False(second.Coverage.FloorsPending);
        Assert.Equal(new DateTime(2026, 9, 1), second.Coverage.FloorOf(TimescaleSupport.QueryStatsHourlyView));

        var third = await ComposeStoreAvailability.GetRollupsAsync(dataSource, Probe, CancellationToken.None);
        Assert.Same(second.Coverage, third.Coverage);
        Assert.Equal(2, calls);
        Assert.Equal(2, ComposeStoreAvailability.ProbesStartedFor(dataSource));
    }

    /// <summary>A failed probe answers every waiter with the never-wrong fallback (route to raw, no coverage
    /// evidence) and is cached like any answer, as it was before the probe was shared: the re-probe interval
    /// retries it, and a burst of callers does not become a burst of failing probes.</summary>
    [Fact]
    public async Task AFailedProbe_AnswersRawForEveryWaiter_AndIsCached()
    {
        await using var dataSource = UnopenedDataSource();
        var probe = new GatedProbe();

        var a = ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None).AsTask();
        var b = ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None).AsTask();
        probe.Gate.SetException(new NpgsqlException("57014: canceling statement due to statement timeout"));

        foreach (var answer in await Task.WhenAll(a, b))
        {
            Assert.Equal(RollupAvailability.None, answer.Rollups);
            Assert.Same(RollupCoverage.Unknown, answer.Coverage);
        }

        Assert.Equal(RollupAvailability.None, (await ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None)).Rollups);
        Assert.Equal(1, probe.Calls);
    }

    /// <summary>
    /// The daily summary never routes on that fallback. On a TimescaleDB store whose raw purges are armed,
    /// raw-for-everything prints unique_queries = 0 for every day raw has purged, a zero that is not NULL and
    /// not in days_missing. So while the cache holds a failure, the measured accessor probes again itself on
    /// its caller's token. A success is used (and not written back: the compose panels keep their cached
    /// fallback), and a second failure surfaces to the caller, the way the per-call probe failed the read
    /// before #3905. A measured answer is the cached one, with no extra probe.
    /// </summary>
    [Fact]
    public async Task TheMeasuredAccessor_NeverRoutesOnAFailedProbesFallback()
    {
        await using var dataSource = UnopenedDataSource();
        var calls = 0;
        var outcomes = new Queue<Func<(RollupAvailability, RollupCoverage)>>(new Func<(RollupAvailability, RollupCoverage)>[]
        {
            () => throw new NpgsqlException("57014: canceling statement due to statement timeout"),
            () => Answer,
            () => throw new NpgsqlException("57014: again"),
        });
        var tokens = new List<CancellationToken>();
        Task<(RollupAvailability Rollups, RollupCoverage Coverage)> Probe(NpgsqlDataSource _, CancellationToken token)
        {
            calls++;
            tokens.Add(token);
            return Task.FromResult<(RollupAvailability, RollupCoverage)>(outcomes.Dequeue()());
        }

        using var caller = new CancellationTokenSource();

        /* The shared probe fails and is cached as the fallback; the measured accessor probes again, on its own
           token, and routes on that answer. */
        var measured = await ComposeStoreAvailability.GetMeasuredRollupsAsync(dataSource, Probe, caller.Token);
        Assert.Equal(RollupAvailability.All, measured.Rollups);
        Assert.Equal(2, calls);
        Assert.Equal(new[] { CancellationToken.None, caller.Token }, tokens);
        Assert.Equal(1, ComposeStoreAvailability.ProbesStartedFor(dataSource));

        /* Not written back: the compose accessor still reads the cached fallback. */
        Assert.Equal(RollupAvailability.None, (await ComposeStoreAvailability.GetRollupsAsync(dataSource, Probe, CancellationToken.None)).Rollups);
        Assert.Equal(2, calls);

        /* A second failure is the caller's error, not a quiet raw route. */
        var ex = await Assert.ThrowsAsync<NpgsqlException>(() => ComposeStoreAvailability.GetMeasuredRollupsAsync(dataSource, Probe, caller.Token).AsTask());
        Assert.Contains("again", ex.Message, StringComparison.Ordinal);
        Assert.Equal(3, calls);
    }

    /// <summary>And on a healthy store the measured accessor is the cache: one shared probe, then memory.</summary>
    [Fact]
    public async Task TheMeasuredAccessor_ReadsAMeasuredAnswerFromTheCache()
    {
        await using var dataSource = UnopenedDataSource();
        var probe = new GatedProbe();

        var first = ComposeStoreAvailability.GetMeasuredRollupsAsync(dataSource, probe.Run, CancellationToken.None).AsTask();
        var alongside = ComposeStoreAvailability.GetRollupsAsync(dataSource, probe.Run, CancellationToken.None).AsTask();
        probe.Gate.SetResult(Answer);

        Assert.Equal(RollupAvailability.All, (await first).Rollups);
        Assert.Equal(RollupAvailability.All, (await alongside).Rollups);
        Assert.Equal(RollupAvailability.All, (await ComposeStoreAvailability.GetMeasuredRollupsAsync(dataSource, probe.Run, CancellationToken.None)).Rollups);
        Assert.Equal(1, probe.Calls);
    }
}

/// <summary>
/// #3905, against a store: the rewritten statement answers exactly what the old one did on every tier, the
/// not-carried probes run once per day instead of as joins over the server's history, and the daily reads probe
/// coverage once however many race.
///
/// <para><b>The oracle is the old text.</b> <see cref="OldQueriesCte"/> is the <c>queries</c> CTE as it stood
/// before #3905, for each tier, spliced into the current statement in place of the new one, so the two
/// statements differ in exactly the lines this issue changed. The seed plants the cases those lines decide: a
/// day the rollup skipped below its ceiling (NULL, named), a day with no rows at all (absent), a NULL
/// <c>query_hash</c> (skipped by both counts), a restart-only day (a hole for the legacy hourly, nothing for the
/// interval-honest successor), and the days past each tier's ceiling (the raw tail).</para>
/// </summary>
[Collection("live-postgres")]
public sealed class DailySummaryReadShapeLiveTests
{
    private const int ServerId = -390501;
    private const string ServerName = "read-shape-3905";

    /// <summary>The pre-#3905 <c>queries</c> CTE, raw and routed, verbatim but for its comments and the one rule #8651 added to its raw
    /// reads: a restart row (<c>sample_interval_seconds = 0</c>) does not count its hash, so the two texts still differ in exactly the lines #3905 changed. Placeholders:
    /// the routed relation (the daily tier ignores <paramref name="hourlyRelation"/>, as
    /// <see cref="DailySummarySql.RangeSqlFor(RetentionTier, string)"/> does), its registered source, the
    /// source's time column and the source filter.</summary>
    private static string OldQueriesCte(RetentionTier tier, string hourlyRelation)
    {
        var relation = tier == RetentionTier.Daily ? TimescaleSupport.QueryStatsDailyView : hourlyRelation;
        if (tier == RetentionTier.Raw)
        {
            return """
                queries AS (
                    SELECT date_trunc('day', collection_time) AS d, COUNT(DISTINCT query_hash) AS c
                    FROM v_query_stats
                    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                      AND sample_interval_seconds IS DISTINCT FROM 0
                    GROUP BY 1
                ),
                """;
        }

        /* #3653 LC froze query_stats_hourly/_daily out of MaterializationHoleTargets; this oracle mirrors
           DailySummarySql's own lookup (RollupCoverageProbeTargets), which still knows every relation the
           product can route to. */
        var target = TimescaleSupport.RollupCoverageProbeTargets.Single(t => t.View == relation);
        var filter = TimescaleSupport.MaterializationHoleSourceFilterFor(target.CreateSql);
        var sourceFilter = filter.Length == 0 ? string.Empty : " AND " + filter;

        /* #8651: the raw tail leaves restart rows out. The legacy daily's closed days are the exception: DailySummarySql reads them from the
           legacy hourly (#8549), which has no column that tells a restart row apart, so on this seed, where that hourly holds D4's restart
           row, the Daily tier still counts it and its oracle keeps the row. */
        var tailFilter = tier == RetentionTier.Daily ? string.Empty : " AND sample_interval_seconds IS DISTINCT FROM 0";
        return $"""
            queries_ceiling AS (
                SELECT date_trunc('day', max(bucket)) AS last_day
                FROM collect.{relation}
                WHERE server_id = $1
            ),
            queries AS (
                SELECT date_trunc('day', bucket) AS d, COUNT(DISTINCT query_hash) AS c
                FROM collect.{relation}
                WHERE server_id = $1 AND bucket >= $2 AND bucket < $3
                GROUP BY 1
                UNION ALL
                SELECT date_trunc('day', collection_time) AS d, COUNT(DISTINCT query_hash) AS c
                FROM v_query_stats
                WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3
                  AND collection_time >= COALESCE((SELECT last_day + INTERVAL '1 day' FROM queries_ceiling), $2){tailFilter}
                GROUP BY 1
                UNION ALL
                SELECT b.d, NULL::bigint AS c
                FROM generate_series(date_trunc('day', $2::timestamp), date_trunc('day', $3::timestamp), INTERVAL '1 day') AS b(d)
                WHERE b.d < $3
                  AND b.d < COALESCE((SELECT last_day + INTERVAL '1 day' FROM queries_ceiling), $2)
                  AND NOT EXISTS (
                    SELECT 1 FROM collect.{relation} AS r
                    WHERE r.server_id = $1 AND r.bucket >= b.d AND r.bucket < b.d + INTERVAL '1 day')
                  AND EXISTS (
                    SELECT 1 FROM collect.{target.Source} AS s
                    WHERE s.server_id = $1 AND s.{target.SourceTimeColumn} >= b.d AND s.{target.SourceTimeColumn} < b.d + INTERVAL '1 day'{sourceFilter})
            ),
            """;
    }

    /// <summary>The oracle statement: the current one with its <c>queries</c> region (from the first CTE this
    /// issue touched to the <c>deadlocks</c> CTE that follows it) replaced by <see cref="OldQueriesCte"/>.</summary>
    private static string OracleSql(RetentionTier tier, string relation)
    {
        var current = DailySummarySql.RangeSqlFor(tier, relation);
        var start = current.IndexOf(tier == RetentionTier.Raw ? "queries AS (" : "queries_ceiling AS (", StringComparison.Ordinal);
        var end = current.IndexOf("deadlocks AS (", StringComparison.Ordinal);
        Assert.True(start > 0 && end > start, "the queries region must be found before it can be swapped");
        return current[..start] + OldQueriesCte(tier, relation) + "\n" + current[end..];
    }

    [Fact]
    public async Task TheRewrittenStatement_AnswersExactlyWhatTheOldOneDid_OnEveryTier_AgainstDevPostgres()
    {
        await using var seed = await SeedAsync("the read-shape oracle test");
        var (connection, days) = (seed.Connection, seed.Days);
        var ct = TestContext.Current.CancellationToken;

        var from = days[0].AddDays(-3);
        var to = days[^1].AddDays(1);
        var forms = new (RetentionTier Tier, string Relation)[]
        {
            (RetentionTier.Raw, TimescaleSupport.QueryStatsHourlyView),
            (RetentionTier.Hourly, TimescaleSupport.QueryStatsHourlyView),
            (RetentionTier.Hourly, TimescaleSupport.QueryStatsIntervalHourlyView),
            (RetentionTier.Daily, TimescaleSupport.QueryStatsHourlyView),
        };

        var answers = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var (tier, relation) in forms)
        {
            var current = await ReadAllAsync(connection, DailySummarySql.RangeSqlFor(tier, relation), from, to, ct);
            var oracle = await ReadAllAsync(connection, OracleSql(tier, relation), from, to, ct);
            Assert.NotEmpty(current);
            Assert.Equal(oracle, current);
            answers[tier + "/" + relation] = current;
        }

        /* Not vacuous: the forms reach the cases the changed lines decide. The legacy hourly names its skipped
           day (D2); the NULL hash is skipped (D3 counts the 4 hashes, not the NULL); the successor's ceiling is
           D3, so D4 onward is its raw tail, which leaves D4's restart row out (#8651: no credited execution, so no day), where the legacy hourly
           holds that row and counts it. On the daily tier D2 is absent rather than
           NULL: its source, the legacy hourly, skipped the day too, so nothing witnesses it (the hole scan's
           rule), and D8 comes from the raw tail past the daily's ceiling. */
        string Day(int n) => days[n].ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var legacy = answers[RetentionTier.Hourly + "/" + TimescaleSupport.QueryStatsHourlyView];
        Assert.Contains(legacy, row => row.StartsWith(Day(2) + "|", StringComparison.Ordinal) && row.Split('|')[3] == "NULL");
        Assert.Contains(legacy, row => row.StartsWith(Day(3) + "|", StringComparison.Ordinal) && row.Split('|')[3] == "4");
        Assert.DoesNotContain(legacy, row => row.StartsWith(Day(1) + "|", StringComparison.Ordinal));
        var successor = answers[RetentionTier.Hourly + "/" + TimescaleSupport.QueryStatsIntervalHourlyView];
        Assert.DoesNotContain(successor, row => row.StartsWith(Day(4) + "|", StringComparison.Ordinal));
        Assert.Contains(legacy, row => row.StartsWith(Day(4) + "|", StringComparison.Ordinal) && row.Split('|')[3] == "1");
        var daily = answers[RetentionTier.Daily + "/" + TimescaleSupport.QueryStatsHourlyView];
        Assert.DoesNotContain(daily, row => row.StartsWith(Day(2) + "|", StringComparison.Ordinal));
        Assert.Contains(daily, row => row.StartsWith(Day(8) + "|", StringComparison.Ordinal) && row.Split('|')[3] == "1");

        /* A day whose only hash is NULL is still a day, counted 0, on every tier: the distinct pairs keep the
           (day, NULL) pair and COUNT skips its NULL, where dropping the pair would have lost the day. */
        foreach (var answer in answers.Values)
        {
            Assert.Contains(answer, row => row.StartsWith(Day(9) + "|", StringComparison.Ordinal) && row.Split('|')[3] == "0");
        }
    }

    /// <summary>
    /// The plan, not the text: in the routed <c>queries</c> CTE nothing is materialized and nothing is a
    /// semi-join or anti-join, which is how the old probes ran (the server's whole history materialized and
    /// rescanned per day). Each probe is a SubPlan executed per day: the rollup probe once per candidate day at
    /// or below the ceiling, the source probe only on the days the rollup probe found empty. The window is a
    /// calendar month ending on the seed's last day, so most of it predates the seed and exercises both
    /// probes.
    /// </summary>
    [Fact]
    public async Task TheNotCarriedProbes_RunOncePerDay_AndTheSourceOnlyWhereTheRollupIsEmpty_AgainstDevPostgres()
    {
        await using var seed = await SeedAsync("the read-shape plan test");
        var (connection, days) = (seed.Connection, seed.Days);
        var ct = TestContext.Current.CancellationToken;

        var to = days[^1].AddDays(1);
        var from = to.AddDays(-30);
        var sql = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, TimescaleSupport.QueryStatsHourlyView);

        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, connection);
        await AddWindowAsync(connection, explain, from, to, ct);
        var json = (string)(await explain.ExecuteScalarAsync(ct))!;
        using var plan = JsonDocument.Parse(json);

        var queries = Walk(plan.RootElement[0].GetProperty("Plan"))
            .Single(n => n.TryGetProperty("Subplan Name", out var name) && name.GetString() == "CTE queries");
        var inQueries = Walk(queries).ToArray();
        Assert.DoesNotContain(inQueries, n => NodeType(n) == "Materialize");
        /* #8651: the credited-pairs shape probes idx_query_stats_server_hash_time once per restart-only pair, a per-pair probe the rule
           (the not-carried probes run once per day, not once per row) does not cover, so a join with that probe beneath it is left out. */
        Assert.DoesNotContain(inQueries, n => NodeType(n) == "Nested Loop"
            && n.TryGetProperty("Join Type", out var join) && join.GetString() is "Semi" or "Anti"
            && !Walk(n).Any(c => c.TryGetProperty("Index Name", out var index) && (index.GetString() ?? string.Empty).EndsWith("idx_query_stats_server_hash_time", StringComparison.Ordinal)));

        /* The legacy hourly's ceiling is D5 (the seed materializes D0, D3, D4 and D5); every window day at or
           below it is a candidate, and the ones the rollup holds no row for are probed at the source. */
        var candidates = (days[5] - from).Days + 1;
        var rollupEmpty = candidates - 4;

        /* The open day's hour grid is a second generate_series under the same CTE, so the day spine is the one inside the not-carried subquery. */
        var notCarried = inQueries.Single(n => NodeType(n) == "Subquery Scan" && n.GetProperty("Alias").GetString()!.StartsWith('b'));
        var candidateDays = Walk(notCarried).Single(n => NodeType(n) == "Function Scan"
            && n.TryGetProperty("Function Name", out var fn) && fn.GetString() == "generate_series");
        Assert.Equal(candidates, LoopsOfTheOnlySubPlanUnder(candidateDays));
        Assert.Equal(rollupEmpty, LoopsOfTheOnlySubPlanUnder(notCarried));
    }

    /// <summary>
    /// The seam, counted: the single-day and range tools raced together (the web server page's old pattern, and
    /// any agent's) and then called again cost ONE coverage probe on this data source. Before #3905 the reader
    /// probed on every call and never touched the gate, so the count below was zero.
    /// </summary>
    [Fact]
    public async Task EveryDailyRead_ProbesCoverageOnce_HoweverManyRace_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live coverage-probe seam test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await RegisterServerAsync(connection, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.Equal(0, ComposeStoreAvailability.ProbesStartedFor(postgres));

        var raced = Enumerable.Range(0, 3)
            .SelectMany(_ => new[]
            {
                DarlingMcpHealthTools.GetDailySummary(postgres, ServerName),
                DarlingMcpHealthTools.GetDailySummaryRange(postgres, ServerName, 30),
            })
            .ToArray();
        var payloads = (await Task.WhenAll(raced)).ToList();
        payloads.Add(await DarlingMcpHealthTools.GetDailySummaryRange(postgres, ServerName, 7));
        payloads.Add(await DarlingMcpHealthTools.GetDailySummary(postgres, ServerName));

        foreach (var payload in payloads)
        {
            using var doc = JsonDocument.Parse(payload);
            Assert.False(doc.RootElement.TryGetProperty("status", out var status) && status.GetString() is "error" or "invalid", payload);
        }

        Assert.Equal(1, ComposeStoreAvailability.ProbesStartedFor(postgres));
    }

    /* ───────────────────────────── seed ───────────────────────────── */

    /// <summary>A seeded scratch store: its open connection and the seed's days, disposed together.</summary>
    private sealed class Seeded(ScratchPostgres scratch, NpgsqlConnection connection, DateTime[] days) : IAsyncDisposable
    {
        public NpgsqlConnection Connection { get; } = connection;

        public DateTime[] Days { get; } = days;

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }

    /// <summary>
    /// Ten whole UTC days, D0 fourteen days back, all past RawMaxAge and below every refresh policy's window,
    /// so a background policy run cannot materialize what the seed leaves unmaterialized. D0: 3 hashes. D1:
    /// nothing. D2: 5 hashes, skipped by the hourly and the daily (the hole). D3: 4 hashes and a NULL-hash row.
    /// D4: one restart row (interval 0). D5: 6. D6: 2. D7: 3. D8: 1. D9: a NULL-hash row and nothing else, past
    /// every ceiling, so every tier counts it from raw: the day still appears, with 0. Refreshed: the legacy
    /// hourly over D0-D1 and D3-D5 (ceiling D5); the successor over D0 and D3 (ceiling D3; it rejects D4's
    /// restart row); the daily over D0 and D3 (ceiling D3).
    /// </summary>
    private static async Task<Seeded> SeedAsync(string what)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            $"Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run {what}.");
        var ct = TestContext.Current.CancellationToken;

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct),
                $"{what} needs TimescaleDB: a rollup tier exists only as a continuous aggregate.");

            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await RegisterServerAsync(connection, ct);

            var d0 = LiveClock.Now().Date.AddDays(-14);
            var days = Enumerable.Range(0, 10).Select(n => d0.AddDays(n)).ToArray();
            Assert.True(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc) - days[^1].AddDays(1) > TimescaleSupport.DailyRefreshStartSpan, "the seed must sit below every refresh policy's window");

            foreach (var (day, hashes) in new[] { (0, 3), (2, 5), (3, 4), (5, 6), (6, 2), (7, 3), (8, 1) })
            {
                await PlantDayAsync(connection, days[day], hashes, ct);
            }

            await PlantRowAsync(connection, days[3].AddHours(12), queryHash: null, intervalSeconds: 1200, ct);
            await PlantRowAsync(connection, days[4].AddHours(6), queryHash: "0xRESTART", intervalSeconds: 0, ct);
            await PlantRowAsync(connection, days[9].AddHours(3), queryHash: null, intervalSeconds: 1200, ct);

            await RefreshAsync(connection, TimescaleSupport.QueryStatsHourlyView, days[0], days[2], ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsHourlyView, days[3], days[6], ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, days[0], days[1], ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, days[3], days[5], ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsDailyView, days[0], days[1], ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsDailyView, days[3], days[4], ct);

            return new Seeded(scratch, connection, days);
        }
        catch
        {
            /* A skip is an exception too: the scratch database goes with it either way. */
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task PlantDayAsync(NpgsqlConnection connection, DateTime day, int hashes, CancellationToken ct)
    {
        foreach (var hour in new[] { 1, 9, 17 })
        {
            for (var hash = 0; hash < hashes; hash++)
            {
                await PlantRowAsync(connection, day.AddHours(hour), $"0xHASH{hash:D4}", 1200, ct);
            }
        }
    }

    private static int s_collectionId;

    private static async Task PlantRowAsync(NpgsqlConnection connection, DateTime at, string? queryHash, int intervalSeconds, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'ShapeDb', $5, $6, 1000, 1000, 10, $7)", connection);
        insert.Parameters.AddWithValue((long)Interlocked.Increment(ref s_collectionId));
        insert.Parameters.AddWithValue(at);
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.Add(new NpgsqlParameter<string?> { TypedValue = queryHash, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        insert.Parameters.AddWithValue("0xHANDLE" + (queryHash ?? "NULL"));
        insert.Parameters.AddWithValue(intervalSeconds);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task RegisterServerAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $3, TRUE, 15, $4, $4)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 15;", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(LiveClock.Now());
        await command.ExecuteNonQueryAsync(ct);
    }

    /* ───────────────────────────── reads ───────────────────────────── */

    private static async Task AddWindowAsync(NpgsqlConnection connection, NpgsqlCommand command, DateTime from, DateTime to, CancellationToken ct)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = from });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = to });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(from) });
        await DailySummaryRunBinder.BindAsync(connection, command, ServerId, from, to, cancellationToken: ct);
    }

    /// <summary>Every column of every row, as text, NULL spelled out: the comparison is the whole answer, not
    /// the columns this issue touched.</summary>
    private static async Task<List<string>> ReadAllAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var read = new NpgsqlCommand(sql, connection);
        await AddWindowAsync(connection, read, from, to, ct);
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var cells = new string[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
            {
                cells[i] = reader.IsDBNull(i)
                    ? "NULL"
                    : reader.GetValue(i) is DateTime at
                        ? at.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)
                        : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)!;
            }

            rows.Add(string.Join("|", cells));
        }

        return rows;
    }

    private static IEnumerable<JsonElement> Walk(JsonElement node)
    {
        yield return node;
        if (node.TryGetProperty("Plans", out var plans))
        {
            foreach (var child in plans.EnumerateArray())
            {
                foreach (var descendant in Walk(child))
                {
                    yield return descendant;
                }
            }
        }
    }

    private static string? NodeType(JsonElement node) => node.GetProperty("Node Type").GetString();

    /// <summary>How many times the one SubPlan hanging off <paramref name="node"/> ran: the probe's
    /// per-row execution count, which is what tells a per-day probe from a join.</summary>
    private static int LoopsOfTheOnlySubPlanUnder(JsonElement node)
    {
        var subPlans = node.GetProperty("Plans").EnumerateArray()
            .Where(child => child.GetProperty("Parent Relationship").GetString() == "SubPlan")
            .ToArray();
        Assert.Single(subPlans);
        return subPlans[0].GetProperty("Actual Loops").GetInt32();
    }
}
