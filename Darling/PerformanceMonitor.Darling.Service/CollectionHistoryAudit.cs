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
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The daily retained-history audit (#5450), pure half: each audited UTC hour's counts against the median of the same hour
/// over the prior days. Under half of usual is flagged.
/// <para>Hourly aggregates are workload rollups, so they get only the server-count (presence) test. The perfmon baseline
/// (<see cref="TimescaleSupport.PerfmonIntervalBaselineView"/>) has one row per server per pass, so it also gets the pass
/// test. The big Query Store rollups are probed per server and hour, not scanned (#5461, <see cref="BuildProbeSql"/>).</para>
/// <para>Only currently enabled servers count, on every day. "Usual" uses prior days with ANY rows, so an unbuilt day is
/// not zero, while a missing hour within a day is. Under <see cref="MinimumPriorDays"/> such days a source is skipped, and
/// an hour flags only when usual is at least 1.</para>
/// <para>Runs at 03:00Z or later. A source is ready once it has a bucket at or after the day's 23:00
/// (<see cref="IsSettled"/>), so a hole is told apart from lag. An unready source is retried and at give-up its flagged
/// hours alert as incomplete.</para>
/// <para>Plain PostgreSQL has no continuous aggregates, so it does nothing. The frozen legacy hourlies (#3653) are not
/// audited.</para>
/// </summary>
internal static class CollectionHistoryAudit
{
    /// <summary>The days before the audited day that make up "usual".</summary>
    internal const int PriorDays = 7;

    /// <summary>The fewest prior days with data a source needs before it is audited.</summary>
    internal const int MinimumPriorDays = 3;

    /// <summary>An hour is flagged when a count is under this fraction of its usual.</summary>
    internal const double ShortfallFraction = 0.5;

    /// <summary>The audit runs on the first pass at or after this time of day (UTC), for the previous UTC day.
    /// By 03:00Z the heaviest rollup (refreshed at :15 past 01:00Z) and the hierarchical corrected rollup (refreshed
    /// at 02:0X) have both materialized the audited day's last hour.</summary>
    internal static readonly TimeSpan DueTimeOfDay = TimeSpan.FromHours(3);

    /// <summary>The audit read's own deadline, longer than the 10 s alert-pass reads because it covers eight days. It stays 60 s: the redesigned read (#5461) is what fits it, not a longer deadline.</summary>
    internal const int CommandTimeoutSeconds = 60;

    /// <summary>How a source is read (#5461, big-store timing).</summary>
    internal enum ReadShape
    {
        /// <summary>One <c>GROUP BY bucket</c> pass over the window: right for a source that reads in seconds.</summary>
        Scan,

        /// <summary>Per-server, per-hour existence probes against the <c>(server_id, bucket)</c> index the
        /// materialization keeps: right for the two big Query Store rollups, where the scan timed out.</summary>
        Probe,
    }

    /// <summary>One source to audit: its relation, whether it is judged on collection passes (a row per
    /// server per pass) as well as on servers, and how it is read. A <see cref="ReadShape.Probe"/> source never
    /// judges passes, because a probe only learns whether a server has a row in an hour. <c>CollectorName</c> is the collector
    /// that feeds a workload source, for <see cref="ReadQuietServersAsync"/>. Null when an hour without rows is never quiet.</summary>
    internal sealed record Rollup(
        string Relation, bool JudgesPasses, ReadShape Shape = ReadShape.Scan, string? CollectorName = null);

    /// <summary>One hour bucket read from a source: distinct servers, and rows (collection passes) in it. Passes
    /// is 0 for a source that does not judge them.</summary>
    internal readonly record struct HourBucket(DateTime HourUtc, int Servers, long Passes);

    /// <summary>
    /// Consecutive flagged hours. <see cref="EndHour"/> is exclusive, so hours 18, 19 and 20 are 18:00-21:00Z.
    /// The counts are the lowest the range's hours reached for each test, each with the usual for that same hour.
    /// </summary>
    internal sealed record FlaggedRange(
        int StartHour, int EndHour, int LowestServers, double UsualServers, long LowestPasses, double UsualPasses);

    /// <summary>The hourly aggregate not read directly (#5461): it has only the bucket index (#3597), so it cannot be probed
    /// and scanning it times out. <see cref="TimescaleSupport.QueryStoreStatsCorrectedHourlyView"/> is built over it unfiltered,
    /// and <see cref="TimescaleSupport.QueryStoreStatsHourlyView"/> reads the same raw table unfiltered.
    /// <c>CollectionHistoryAuditTests</c> pins these shapes.</summary>
    internal static readonly IReadOnlySet<string> UnauditedHourlyViews = new HashSet<string>(StringComparer.Ordinal)
    {
        TimescaleSupport.QueryStoreStatsIntervalHourlyView,
    };

    /// <summary>The two hourly views read by <see cref="ReadShape.Probe"/>: each keeps a <c>(server_id, bucket)</c>
    /// index on its materialization (<c>TimescaleSupport.Create...KeptIndexesSql</c>). Both are
    /// <c>materialized_only = true</c> (confirmed in <c>timescaledb_information.continuous_aggregates</c>), so a
    /// probe reads the materialization alone and never the real-time union with the raw table.</summary>
    internal static readonly IReadOnlySet<string> ProbedHourlyViews = new HashSet<string>(StringComparer.Ordinal)
    {
        TimescaleSupport.QueryStoreStatsHourlyView,
        TimescaleSupport.QueryStoreStatsCorrectedHourlyView,
    };

    /// <summary>The collector that feeds each audited hourly view, as <c>collection_log</c> names it.</summary>
    private static readonly Dictionary<string, string> s_collectorByView = new(StringComparer.Ordinal)
    {
        [TimescaleSupport.QueryStatsDbIntervalHourlyView] = "query_stats",
        [TimescaleSupport.QueryStatsIoHourlyView] = "query_stats",
        [TimescaleSupport.ProcedureStatsIoHourlyView] = "procedure_stats",
        [TimescaleSupport.QueryStoreStatsHourlyView] = "query_store",
        [TimescaleSupport.QueryStoreStatsCorrectedHourlyView] = "query_store",
    };

    /// <summary>The audited sources: the live hourly aggregates (servers only) except
    /// <see cref="UnauditedHourlyViews"/>, then the perfmon baseline (servers and collection passes). Derived from
    /// the store's own lists.</summary>
    internal static IReadOnlyList<Rollup> Rollups { get; } = TimescaleSupport.HourlyAggregates
        .Where(a => !UnauditedHourlyViews.Contains(a.View))
        .Select(a => new Rollup(
            "collect." + a.View, false, ProbedHourlyViews.Contains(a.View) ? ReadShape.Probe : ReadShape.Scan,
            s_collectorByView.GetValueOrDefault(a.View)))
        .Append(new Rollup("collect." + TimescaleSupport.PerfmonIntervalBaselineView, true))
        .ToArray();

    /// <summary>The audited sources for a store (#10227): <see cref="Rollups"/>, less the legacy Query Store hourly unless the
    /// store is <see cref="LegacyQueryStoreFreeze.NotReached"/> (<see cref="TimescaleSupport.AuditLeavesOutLegacyQueryStoreHourly"/>).
    /// A frozen rollup takes no bucket after the freeze, so every hour since would read as a server missing from it, and a store
    /// that could not be measured does not alarm on a rollup that may be frozen.</summary>
    internal static IReadOnlyList<Rollup> RollupsFor(LegacyQueryStoreFreeze freeze)
        => TimescaleSupport.AuditLeavesOutLegacyQueryStoreHourly(freeze)
            ? Rollups.Where(r => !TimescaleSupport.IsLegacyQueryStoreHourly(r.Relation)).ToArray()
            : Rollups;

    /// <summary>The legacy Query Store hourly's freeze verdict for the store (<see cref="TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync"/>).
    /// <see cref="LegacyQueryStoreFreeze.Unknown"/> when the store cannot be read, which leaves the legacy hourly out of the audit for the pass.</summary>
    internal static async Task<LegacyQueryStoreFreeze> ReadLegacyQueryStoreHourlyFreezeAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectionAudit, cancellationToken);
            return await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, DateTime.UtcNow, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return LegacyQueryStoreFreeze.Unknown;
        }
    }

    private static readonly Regex s_relation = new(
        "^[a-z_][a-z0-9_]*(\\.[a-z_][a-z0-9_]*)?$", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// The one statement per source, over servers enabled now only. $1 is the first bucket read and $2 the end, exclusive, both
    /// bound as <c>timestamp</c> (see <see cref="ReadAsync"/>). A <see cref="ReadShape.Scan"/> source is one <c>GROUP BY bucket</c>
    /// pass with a time-range predicate so chunk exclusion applies. A <see cref="ReadShape.Probe"/> source is read by existence
    /// probes (<see cref="BuildProbeSql"/>).
    /// </summary>
    internal static string BuildSql(Rollup rollup)
    {
        if (!s_relation.IsMatch(rollup.Relation))
        {
            throw new ArgumentException("Not a plain relation name: " + rollup.Relation, nameof(rollup));
        }

        if (rollup.Shape == ReadShape.Probe)
        {
            return BuildProbeSql(rollup);
        }

        var passes = rollup.JudgesPasses ? "COUNT(*)::bigint" : "0::bigint";
        return $@"
SELECT r.bucket, COUNT(DISTINCT r.server_id)::int, {passes}
FROM {rollup.Relation} AS r
JOIN config.config_monitored_servers AS c
  ON c.server_id = r.server_id
 AND c.is_enabled
WHERE r.bucket >= $1
AND   r.bucket <  $2
GROUP BY r.bucket";
    }

    /// <summary>
    /// The probe read (#5461): each hour times each enabled server, one index lookup on <c>(server_id, bucket)</c>.
    /// <para>The <c>LIMIT 1</c> in the lateral is load-bearing: without it the planner may flatten it and read the whole range.</para>
    /// <para>Both series parameters are cast to <c>timestamp</c> to match <c>bucket</c>, or the index may not be used.</para>
    /// <para><c>HAVING COUNT(p.one) &gt; 0</c> drops empty hours, or a zero row would make <see cref="IsSettled"/> call a hole
    /// materialized.</para>
    /// </summary>
    internal static string BuildProbeSql(Rollup rollup) => $@"
SELECT h.bucket, COUNT(p.one)::int, 0::bigint
FROM generate_series($1::timestamp, $2::timestamp, INTERVAL '1 hour') AS h(bucket)
CROSS JOIN config.config_monitored_servers AS c
LEFT JOIN LATERAL (
    SELECT 1 AS one
    FROM {rollup.Relation} AS r
    WHERE r.server_id = c.server_id
    AND   r.bucket = h.bucket
    LIMIT 1
) AS p ON true
WHERE c.is_enabled
AND   h.bucket < $2::timestamp
GROUP BY h.bucket
HAVING COUNT(p.one) > 0";

    /// <summary>The first bucket the audit reads for <paramref name="auditDayUtc"/>: seven days before it.</summary>
    internal static DateTime ReadFrom(DateTime auditDayUtc) => auditDayUtc.Date.AddDays(-PriorDays);

    /// <summary>
    /// The earliest end (exclusive) of what the audit reads: one hour past the audited day, so the next day's 00:00
    /// bucket is in the read. The read itself ends later, at the current hour (<see cref="ReadTo(DateTime, DateTime)"/>).
    /// </summary>
    internal static DateTime ReadTo(DateTime auditDayUtc) => auditDayUtc.Date.AddDays(1).AddHours(1);

    /// <summary>
    /// The end (exclusive) of what the audit reads: the current hour (<paramref name="nowUtc"/> truncated to the hour), never
    /// earlier than <see cref="ReadTo(DateTime)"/>. Readiness (<see cref="IsSettled"/>) looks for ANY bucket at or after the
    /// audited day's 23:00 bucket, so a hole that runs past 01:00Z is told apart from a bucket not materialized yet as soon as
    /// collection resumes. Analyze ignores every bucket after the audited day, so reading further changes no count.
    /// </summary>
    internal static DateTime ReadTo(DateTime auditDayUtc, DateTime nowUtc)
    {
        var floor = ReadTo(auditDayUtc);
        var currentHour = DateTime.SpecifyKind(nowUtc.Date.AddHours(nowUtc.Hour), DateTimeKind.Utc);
        return currentHour > floor ? currentHour : floor;
    }

    /// <summary>
    /// True when the source has ANY bucket at or after the audited day's 23:00 bucket (up to the current hour, see
    /// <see cref="ReadTo(DateTime, DateTime)"/>): the day's last hour had its chance to materialize. A source that is not settled is "not ready" and is handled like a failed read.
    /// </summary>
    internal static bool IsSettled(DateTime auditDayUtc, IReadOnlyList<HourBucket> buckets)
    {
        var lastHour = auditDayUtc.Date.AddHours(23);
        return buckets.Any(b => b.HourUtc >= lastHour);
    }

    /// <summary>
    /// Reads one source's hour buckets, or null when the relation does not exist (a plain-PostgreSQL store, or an
    /// aggregate not built yet). The existence check is a catalog lookup; the aggregate is the one heavy read.
    /// </summary>
    internal static async Task<IReadOnlyList<HourBucket>?> ReadAsync(
        NpgsqlDataSource postgres, Rollup rollup, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        var sql = BuildSql(rollup);
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectionAudit, cancellationToken);

        await using (var exists = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", connection)
        { CommandTimeout = CommandTimeoutSeconds })
        {
            exists.Parameters.AddWithValue(rollup.Relation);
            if (await exists.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return null;
            }
        }

        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        /* The column is a timestamp written as UTC; Npgsql refuses a Kind=Utc value for it, so bind it Unspecified. */
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(toUtc, DateTimeKind.Unspecified) });

        var buckets = new List<HourBucket>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            buckets.Add(new HourBucket(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.GetInt32(1),
                reader.GetInt64(2)));
        }

        return buckets;
    }

    /// <summary>One hour of the audited day, from the collection log. <c>Contributors</c> are the enabled servers whose collector
    /// stored rows in that hour of the day on any prior day. <c>Quiet</c> are those of them whose collector ran with success in
    /// the audited hour and stored nothing.</summary>
    internal readonly record struct QuietHour(int Contributors, int Quiet);

    /// <summary>
    /// The contributors and the quiet ones among them by hour, for the collector $1 and the audited day $2. A server that never
    /// stores rows in an hour is no contributor, so it cannot stand in for a missing one.
    /// </summary>
    internal static readonly string QuietServersSql = $@"
WITH contributors AS (
    SELECT h.server_id, EXTRACT(HOUR FROM h.hour_start)::int AS hour_of_day
    FROM collect.collection_log_hourly AS h
    JOIN config.config_monitored_servers AS c
      ON c.server_id = h.server_id
     AND c.is_enabled
    WHERE h.collector_name = $1
    AND   h.hour_start >= $2::timestamp - INTERVAL '{PriorDays} days'
    AND   h.hour_start <  $2::timestamp
    AND   h.runs_with_rows > 0
    GROUP BY h.server_id, EXTRACT(HOUR FROM h.hour_start)
)
SELECT $2::timestamp + n.hour_of_day * INTERVAL '1 hour', COUNT(*)::int, COUNT(q.server_id)::int
FROM contributors AS n
LEFT JOIN collect.collection_log_hourly AS q
  ON  q.server_id = n.server_id
  AND q.collector_name = $1
  AND q.hour_start = $2::timestamp + n.hour_of_day * INTERVAL '1 hour'
  AND q.success_count > 0
  AND q.runs_with_rows = 0
GROUP BY n.hour_of_day";

    /// <summary>Reads <see cref="QuietServersSql"/> by hour (UTC). An hour without contributors is absent.</summary>
    internal static async Task<IReadOnlyDictionary<DateTime, QuietHour>> ReadQuietServersAsync(
        NpgsqlDataSource postgres, string collectorName, DateTime auditDayUtc, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectionAudit, cancellationToken);
        await using var command = new NpgsqlCommand(QuietServersSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.AddWithValue(collectorName);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(auditDayUtc.Date, DateTimeKind.Unspecified) });

        var quiet = new Dictionary<DateTime, QuietHour>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            quiet[DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc)] = new QuietHour(reader.GetInt32(1), reader.GetInt32(2));
        }

        return quiet;
    }

    /// <summary>
    /// The median of <paramref name="values"/>: the middle one, or the mean of the middle two. Zero for none.
    /// </summary>
    internal static double Median(IReadOnlyList<long> values)
    {
        if (values.Count == 0)
        {
            return 0;
        }

        var sorted = values.OrderBy(v => v).ToArray();
        var mid = sorted.Length / 2;
        return sorted.Length % 2 == 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2.0;
    }

    /// <summary>
    /// The flagged ranges for the audited day, or null when the rollup has fewer than <see cref="MinimumPriorDays"/> prior days
    /// with rows. Empty means audited and clean. All 24 hours are judged, hour 23 included. <see cref="IsSettled"/>, which the
    /// caller checks, says whether the source had its chance to materialize hour 23. With
    /// <paramref name="quietServers"/>, an hour low on servers is flagged only when more than half of usual is still missing
    /// after the quiet contributors are taken off. Usual and the counts shown do not change.
    /// </summary>
    internal static IReadOnlyList<FlaggedRange>? Analyze(
        DateTime auditDayUtc, IReadOnlyList<HourBucket> buckets, IReadOnlyDictionary<DateTime, QuietHour>? quietServers = null)
    {
        var auditDay = auditDayUtc.Date;
        var byHour = new Dictionary<DateTime, HourBucket>();
        foreach (var bucket in buckets)
        {
            byHour[bucket.HourUtc] = bucket;
        }

        var priorDaysWithData = new List<DateTime>();
        for (var d = 1; d <= PriorDays; d++)
        {
            var day = auditDay.AddDays(-d);
            var hasRows = buckets.Any(b => b.HourUtc.Date == day && (b.Servers > 0 || b.Passes > 0));
            if (hasRows)
            {
                priorDaysWithData.Add(day);
            }
        }

        if (priorDaysWithData.Count < MinimumPriorDays)
        {
            return null;
        }

        var flagged = new List<(int Hour, int Servers, double UsualServers, long Passes, double UsualPasses)>();
        for (var hour = 0; hour <= 23; hour++)
        {
            var servers = new List<long>();
            var passes = new List<long>();
            foreach (var day in priorDaysWithData)
            {
                if (byHour.TryGetValue(day.AddHours(hour), out var prior))
                {
                    servers.Add(prior.Servers);
                    passes.Add(prior.Passes);
                }
                else
                {
                    servers.Add(0);
                    passes.Add(0);
                }
            }

            var usualServers = Median(servers);
            var usualPasses = Median(passes);
            byHour.TryGetValue(auditDay.AddHours(hour), out var actual);
            var quiet = quietServers?.GetValueOrDefault(auditDay.AddHours(hour)) ?? default;

            /* L3 (review of #5461): usual must be at least 1, so an even-count median of 0.5 cannot flag a quiet hour. */
            /* Max with usual keeps the hour flagged when the log lacks the prior days. */
            var missing = Math.Max(quiet.Contributors, usualServers) - actual.Servers - quiet.Quiet;
            var serversLow = usualServers >= 1 && actual.Servers < ShortfallFraction * usualServers
                && missing > ShortfallFraction * usualServers;
            var passesLow = usualPasses >= 1 && actual.Passes < ShortfallFraction * usualPasses;
            if (serversLow || passesLow)
            {
                flagged.Add((hour, actual.Servers, usualServers, actual.Passes, usualPasses));
            }
        }

        return MergeRanges(flagged);
    }

    private static List<FlaggedRange> MergeRanges(
        List<(int Hour, int Servers, double UsualServers, long Passes, double UsualPasses)> flagged)
    {
        var ranges = new List<FlaggedRange>();
        var i = 0;
        while (i < flagged.Count)
        {
            var j = i;
            while (j + 1 < flagged.Count && flagged[j + 1].Hour == flagged[j].Hour + 1)
            {
                j++;
            }

            var group = flagged.GetRange(i, j - i + 1);
            var lowServers = group.OrderBy(h => h.Servers).First();
            var lowPasses = group.OrderBy(h => h.Passes).First();
            ranges.Add(new FlaggedRange(
                group[0].Hour, group[^1].Hour + 1,
                lowServers.Servers, lowServers.UsualServers, lowPasses.Passes, lowPasses.UsualPasses));
            i = j + 1;
        }

        return ranges;
    }

    /// <summary>The rollup's name without its schema, for text.</summary>
    internal static string DisplayName(Rollup rollup)
    {
        var dot = rollup.Relation.IndexOf('.', StringComparison.Ordinal);
        return dot < 0 ? rollup.Relation : rollup.Relation[(dot + 1)..];
    }

    /// <summary>One range as <c>18:00-21:00Z</c>; the end hour 24 reads <c>24:00Z</c>.</summary>
    internal static string RangeLabel(FlaggedRange range) =>
        string.Create(CultureInfo.InvariantCulture, $"{range.StartHour:00}:00-{range.EndHour:00}:00Z");

    /// <summary>The distinct hours of the day flagged by any source in <paramref name="findings"/> (L2 of the #5461
    /// round 2 review: one outage that thins seven sources is that many hours, not seven times as many).</summary>
    internal static int FlaggedHours(IEnumerable<(Rollup Rollup, IReadOnlyList<FlaggedRange> Ranges)> findings) =>
        findings.SelectMany(f => f.Ranges)
            .SelectMany(r => Enumerable.Range(r.StartHour, r.EndHour - r.StartHour))
            .Distinct()
            .Count();

    /// <summary>
    /// The alert's text: the day, then the flagged ranges with the counts against usual (one line for sources with identical
    /// ranges, such as the two Query Store rollups), then any source that could not be read. A source in
    /// <paramref name="incomplete"/> had not caught up to the end of the day when the audit gave up, so its ranges are marked as
    /// not complete.
    /// </summary>
    internal static string Render(
        DateTime auditDayUtc, IReadOnlyList<(Rollup Rollup, IReadOnlyList<FlaggedRange> Ranges)> findings,
        IReadOnlyList<Rollup>? unread = null, IReadOnlySet<string>? incomplete = null)
    {
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture,
            $"Retained history for {auditDayUtc:yyyy-MM-dd} (UTC) fell below half of the usual pace for that hour in {findings.Count} {(findings.Count == 1 ? "source" : "sources")}, ")
            .Append("where usual is the median of the 7 days before and only servers enabled now are counted. ");

        var groups = new List<(bool JudgesPasses, bool Incomplete, List<Rollup> Sources, IReadOnlyList<FlaggedRange> Ranges)>();
        foreach (var (rollup, ranges) in findings)
        {
            var isIncomplete = incomplete is not null && incomplete.Contains(rollup.Relation);
            var at = groups.FindIndex(g =>
                g.JudgesPasses == rollup.JudgesPasses && g.Incomplete == isIncomplete && g.Ranges.SequenceEqual(ranges));
            if (at >= 0)
            {
                groups[at].Sources.Add(rollup);
            }
            else
            {
                groups.Add((rollup.JudgesPasses, isIncomplete, new List<Rollup> { rollup }, ranges));
            }
        }

        foreach (var (judgesPasses, isIncomplete, sources, ranges) in groups)
        {
            text.Append(string.Join(", ", sources.Select(DisplayName))).Append(": ");
            text.Append(string.Join("; ", ranges.Select(r => judgesPasses
                ? string.Create(CultureInfo.InvariantCulture,
                    $"{RangeLabel(r)} (servers as low as {r.LowestServers:N0} vs usual {Math.Round(r.UsualServers):N0}, collection passes as low as {r.LowestPasses:N0} vs usual {Math.Round(r.UsualPasses):N0})")
                : string.Create(CultureInfo.InvariantCulture,
                    $"{RangeLabel(r)} (servers as low as {r.LowestServers:N0} vs usual {Math.Round(r.UsualServers):N0})"))));
            text.Append(isIncomplete ? " [not complete: the source had not caught up to the end of the day, judged on what it held]. " : ". ");
        }

        if (unread is { Count: > 0 })
        {
            text.Append("Not read for this day: ").Append(string.Join(", ", unread.Select(DisplayName)))
                .Append(" (a read failed, or the source had not caught up to the end of the day). ");
        }

        text.Append("A service outage, a restart, or collection that fell behind leaves this shape; compare with the Collection Stopped and Collection Gap At Start alerts for the same day.");
        if (findings.Any(f => f.Rollup.JudgesPasses))
        {
            text.Append(" A change to the perfmon collection schedule reads as fewer passes and can trigger this for a few days, until the 7-day median catches up.");
        }

        return text.ToString();
    }
}
