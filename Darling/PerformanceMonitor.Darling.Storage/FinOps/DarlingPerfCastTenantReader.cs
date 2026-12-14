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
using System.Threading;
using System.Threading.Tasks;
using System.Text.RegularExpressions;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using VendorControlledDatabase = PerformanceMonitor.Common.VendorControlledDatabase;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One database's statement CPU per UTC hour of the read's window (#10528), oldest hour first, one entry per hour of
/// <see cref="PerfCastTenantRead.HoursUtc"/>. <paramref name="QueryStatsCpuMs"/> is the query stats' <c>delta_worker_time</c> (raw) or
/// the io hourly's <c>worker_time_sum</c> (rollup) in milliseconds, as <c>get_cpu_by_database</c> sums it. Null where the hour holds no
/// counted row for the database, never 0.</summary>
public sealed record PerfCastTenantDatabaseCpu(string DatabaseName, IReadOnlyList<double?> QueryStatsCpuMs);

/// <summary>One database's data size now and its growth per day (#10528), from the storage section's own read and engine
/// (<see cref="DarlingPerfCastStorageReader"/> and <see cref="StorageHeadroomProjection"/>): <paramref name="DataUsedBytes"/> is the
/// sum of its projected data files' <c>CurrentUsedMb</c>, and <paramref name="DataGrowthBytesPerDay"/> the sum of their 14-day slopes
/// (<c>Slope14dMbPerDay</c>), both in bytes. Each is null where it was not measured: a database with no projected data file, or with
/// one whose 14-day line has too few samples. <paramref name="DataFiles"/> is the projected data files counted.
/// <paramref name="SizeBytes"/> is what a new database like it takes on disk: its data files' allocated size plus its log files' when the
/// size read holds them (<paramref name="LogFiles"/> counts those), null where the read gives none.</summary>
public sealed record PerfCastTenantDatabaseSize(
    string DatabaseName, double? DataUsedBytes, double? DataGrowthBytesPerDay, int DataFiles, double? SizeBytes = null, int LogFiles = 0);

/// <summary>
/// What the query stats collection left out of this window (#10528), as facts the attributed share can be stated beside. The collector
/// never writes a row stamped before its own run, so no hour is backfilled: a gap of up to an hour lands its CPU in the next
/// collection's hour, and a longer gap's CPU is lost to a baseline row. Its fixed filters are <see cref="DarlingPerfCastTenantReader.CollectorFixedFilters"/>.
/// <list type="bullet">
/// <item><see cref="BaselineRows"/>: <c>collect.query_stats</c> rows with <c>sample_interval_seconds = 0</c> (a first sighting, a
/// counter reset or a gap over an hour), whose delta is not an interval's work, left out of the raw hours. <c>get_cpu_by_database</c>
/// and the interval and io hourlies leave them out too. The legacy hourly (<c>collect.query_stats_hourly</c>) has no sample interval
/// filter, so an hour read from it may include them: <see cref="LegacyHourlyHoursUtc"/> names those hours.</item>
/// <item><see cref="NegativeDeltaRows"/>: rows whose <c>delta_worker_time</c> is below 0, left out of their hour (the collector clamps a
/// drop to 0, so a store it wrote holds none).</item>
/// <item><see cref="GapHoursUtc"/>: hours holding a row whose sample interval is longer than <see cref="DarlingPerfCastTenantReader.GapIntervalSeconds"/>,
/// where CPU done in the hour before can be counted.</item>
/// <item><see cref="UnnamedDatabaseCpuMs"/>: statement CPU with no database name, read under the name '' as <c>get_cpu_by_database</c> names it.</item>
/// <item><see cref="RawHours"/> and <see cref="RollupHours"/>: how many of <see cref="PerfCastTenantRead.HoursUtc"/> each tier served,
/// from the read's plan, whether or not an hour holds a row. On the raw and stitched routes the two add up to the window's hours. The
/// rollup alone (coverage not measured) reads buckets [start, as_of's hour), so a start inside an hour and as_of's own hour each leave
/// their hour unread by either tier. The baseline, negative delta and gap
/// facts count the raw hours only, since the rollup holds no per-row detail. The unnamed database CPU counts both tiers.</item>
/// <item><see cref="LegacyHourlyHoursUtc"/>: the rollup hours read from the legacy hourly, whose sums may include baseline rows. Empty
/// where the read took no hour from it.</item>
/// <item><see cref="ExcludedDatabases"/>: the server's <c>config.config_monitored_servers.excluded_databases</c>, names and patterns the
/// collector never reads. Null where the server has no registry row.</item>
/// <item><see cref="RunsCut"/> and <see cref="RowsCut"/>: <c>collect.collection_log</c> query_stats runs in the window whose
/// <c>drain_rows_read</c> exceeds <c>rows_collected</c>, and the rows between them: statements read from the server and not stored (idle
/// rows and the per-ranking cut). <see cref="RunsAtCandidateCap"/>: runs that read the collector's own candidate cap, its TOP, which
/// each read passes (<see cref="DarlingPerfCastTenantReader.CandidateCap"/> for query stats, the procedure stats collector's for the
/// schema read), so rows past it were not read at all. <see cref="RunsWithoutDrainCount"/>: runs with no drain count,
/// whose cut is not known.</item>
/// </list>
/// </summary>
public sealed record PerfCastTenantCollectorFacts(
    long BaselineRows,
    long NegativeDeltaRows,
    IReadOnlyList<DateTime> GapHoursUtc,
    double UnnamedDatabaseCpuMs,
    int RawHours,
    int RollupHours,
    IReadOnlyList<string>? ExcludedDatabases,
    long RunsCut,
    long RowsCut,
    long RunsAtCandidateCap,
    long RunsWithoutDrainCount,
    IReadOnlyList<DateTime> LegacyHourlyHoursUtc);

/// <summary>
/// The tenant read for one server (#10528): every UTC hour the window (as_of minus lookback, as_of] touches, oldest first, each database's
/// statement CPU per hour, each database's data size and growth, and what the collector left out. <see cref="CpuSource"/> names the
/// relations read, joined by "+": "query_stats" for the raw rows, then each rollup relation the read's FROM item names (the io hourly,
/// or the legacy, interval or io hourlies a stitch joins). A database seen in either source is in both lists, with nulls
/// where the other source has nothing.
/// </summary>
public sealed record PerfCastTenantRead(
    IReadOnlyList<DateTime> HoursUtc,
    IReadOnlyList<PerfCastTenantDatabaseCpu> DatabaseCpu,
    IReadOnlyList<PerfCastTenantDatabaseSize> DatabaseSizes,
    PerfCastTenantCollectorFacts Collector,
    string CpuSource)
{
    /// <summary>What the size read found: every file it read and the databases whose every file was left out, or null when not read.</summary>
    public TenantSizeInventory? SizeInventory { get; init; }
}

/// <summary>
/// The store read behind PerfCast's tenants-as-databases growth unit (#10528). CPU per database is the statement CPU
/// <c>get_cpu_by_database</c> ranks (<c>collect.query_stats</c> and its io hourly rollup), never the procedure stats, which count the
/// same work again. The window is split the way <see cref="PerfCastConsumerReader.PlanHourly"/> splits it: the rollup's whole hours
/// between its floor and ceiling, and the raw rows at the edges, so each hour is read from one tier. Sizes come from the storage
/// section's read. The clock reading is the caller's.
/// </summary>
public static class DarlingPerfCastTenantReader
{
    /// <summary>A sample interval longer than this (half an hour) follows a collection gap, and its CPU can include the hour before.</summary>
    public const int GapIntervalSeconds = 1800;

    /// <summary>The query stats collector's candidate TOP: a run reads at most this many statements, by last execution time.</summary>
    public const int CandidateCap = QueryStatsCollector.MaxCandidateRows;

    /// <summary>The query stats collector's fixed filters, which no store row records: what the attributed share can never include.</summary>
    public static readonly IReadOnlyList<string> CollectorFixedFilters =
    [
        "System databases (master, tempdb, model, msdb), the resource database, database id 32761 and the PerformanceMonitor database are not read.",
        "A plan whose database id matches no database is not read.",
        $"Only statements that ran in the last 10 minutes, or since the last collection, are read, at most {QueryStatsCollector.MaxCandidateRows} a run by last execution time.",
        $"Of those, a run stores the top {QueryStatsCollector.RowsPerRankingPerRun} by each of CPU, elapsed time, executions and logical reads, and drops statements with no work in the interval.",
        "A plan evicted between two collections loses the CPU it did since the earlier one.",
    ];

    /// <summary>$1 server_id, $2/$3 the window: the server's excluded databases and its query_stats runs' cut counts in ($2, $3].</summary>
    public const string CollectorFactsSql = @"
SELECT (SELECT m.excluded_databases FROM config.config_monitored_servers AS m WHERE m.server_id = $1) AS excluded_databases,
       count(*) FILTER (WHERE l.drain_rows_read > l.rows_collected) AS runs_cut,
       coalesce(sum(l.drain_rows_read - l.rows_collected) FILTER (WHERE l.drain_rows_read > l.rows_collected), 0)::bigint AS rows_cut,
       count(*) FILTER (WHERE l.drain_rows_read >= $4) AS runs_at_cap,
       count(*) FILTER (WHERE l.drain_rows_read IS NULL) AS runs_without_drain
FROM collect.collection_log AS l
WHERE l.server_id = $1
AND   l.collector_name = 'query_stats'
AND   l.collection_time > $2
AND   l.collection_time <= $3";

    /// <summary>The bytes in one MB.</summary>
    private const double BytesPerMb = 1048576.0;

    private const string RawBelowRollup = "collection_time > $2 AND collection_time < $4";
    private const string RawAboveRollup = "collection_time >= $5 AND collection_time <= $3";
    private const string RawWindow = "collection_time > $2 AND collection_time <= $3";
    private const string RollupPlaceholder = "$ROLLUP$";

    /// <summary>The raw arm over <paramref name="time"/>: per database and hour of collection_time, the counted CPU in ms (rows with a
    /// sample interval, as get_cpu_by_database's raw route filters, and a delta at or above 0), null where no row counts, plus the rows
    /// left out and the longest sample interval. In an edge hour a row counts only the part of its interval inside the window and inside
    /// that hour (<see cref="PerfCastRawCpu.Part"/>, the ceilings' rule), so an edge hour holds no CPU from outside the part of it the
    /// window covers. A whole hour counts each row whole, as a rollup bucket does.</summary>
    private static string RawArm(string time) => $@"
SELECT coalesce(database_name, '') AS database_name, date_trunc('hour', collection_time) AS hour_utc,
       sum(delta_worker_time * {PerfCastRawCpu.Part("")}) FILTER (WHERE sample_interval_seconds IS DISTINCT FROM 0 AND delta_worker_time >= 0 AND {PerfCastRawCpu.Counts("")})::double precision / 1000.0 AS cpu_ms,
       count(*) FILTER (WHERE sample_interval_seconds = 0) AS baseline_rows,
       count(*) FILTER (WHERE sample_interval_seconds IS DISTINCT FROM 0 AND delta_worker_time < 0) AS negative_rows,
       max(sample_interval_seconds) FILTER (WHERE sample_interval_seconds IS DISTINCT FROM 0 AND delta_worker_time >= 0) AS max_interval_seconds,
       false AS from_rollup
FROM collect.query_stats
WHERE server_id = $1 AND {time}
GROUP BY 1, 2";

    /// <summary>The rollup arm: the rollup's buckets in <paramref name="buckets"/>. The io and interval hourlies carry the raw route's
    /// interval filter in their own definitions, and the legacy hourly carries none, so its hours are named in
    /// <see cref="PerfCastTenantCollectorFacts.LegacyHourlyHoursUtc"/>. Every rollup sums negative deltas where the raw arm leaves them
    /// out, and the class relies on the collector clamping a drop to 0, so a store it wrote holds none. A bucket holds no per-row interval,
    /// so it cannot be trimmed: a rollup hour counts each row whole, the raw arm's rule for a whole hour. The stitched read
    /// (<see cref="StitchedCpuSql"/>) reads an edge hour from raw. The rollup alone (<see cref="RollupCpuSql"/>, buckets [start, as_of's
    /// hour)) reads neither edge hour: not a start's hour when the start is past its hour floor, and not as_of's hour.</summary>
    private static string RollupArm(string buckets) => $@"
SELECT coalesce(f.database_name, '') AS database_name, f.bucket AS hour_utc,
       sum(f.worker_time_sum)::double precision / 1000.0 AS cpu_ms,
       0::bigint AS baseline_rows, 0::bigint AS negative_rows, NULL::integer AS max_interval_seconds,
       true AS from_rollup
FROM {RollupPlaceholder}
WHERE f.server_id = $1 AND {buckets}
GROUP BY 1, 2";

    private static string Summed(string arms) => $@"
SELECT database_name, hour_utc, sum(cpu_ms) AS cpu_ms, sum(baseline_rows)::bigint AS baseline_rows, sum(negative_rows)::bigint AS negative_rows,
       max(max_interval_seconds) AS max_interval_seconds, bool_or(from_rollup) AS from_rollup
FROM ({arms}
) AS arms
GROUP BY 1, 2
ORDER BY 1, 2";

    /// <summary>The raw rows alone, collection_time in ($2, $3].</summary>
    public static readonly string RawCpuSql = Summed(RawArm(RawWindow));

    /// <summary>The rollup alone (a store that holds it with its coverage not measured), buckets in [$2, $3), $3 the hour floor of as_of.</summary>
    public static readonly string RollupCpuSql = Summed(RollupArm("f.bucket >= $2 AND f.bucket < $3"));

    /// <summary>The raw rows in ($2, $4), the rollup's whole hours in [$4, $5) and the raw rows in [$5, $3].</summary>
    public static readonly string StitchedCpuSql = Summed(
        RawArm(RawBelowRollup) + "\nUNION ALL" + RollupArm("f.bucket >= $4 AND f.bucket < $5") + "\nUNION ALL" + RawArm(RawAboveRollup));

    /// <summary>Reads one server's tenant inputs over (<paramref name="asOfUtc"/> minus <paramref name="lookback"/>,
    /// <paramref name="asOfUtc"/>], routed on the store's cached rollup coverage. The whole read stops at <paramref name="deadline"/>
    /// and throws <see cref="TimeoutException"/> naming it.</summary>
    public static Task<PerfCastTenantRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, TimeSpan lookback, DateTime asOfUtc, TimeSpan deadline, CancellationToken cancellationToken) =>
        ReadAsync(postgres, serverId, lookback, asOfUtc, deadline,
            async (p, ct) => (await ComposeStoreAvailability.GetRollupsAsync(p, ct)).Coverage, cancellationToken);

    /// <summary><see cref="ReadAsync(NpgsqlDataSource, int, TimeSpan, DateTime, TimeSpan, CancellationToken)"/> routed on the coverage
    /// <paramref name="coverageOf"/> answers.</summary>
    internal static async Task<PerfCastTenantRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, TimeSpan lookback, DateTime asOfUtc, TimeSpan deadline,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(coverageOf);
        if (lookback <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(lookback), "The lookback must be longer than zero.");
        }

        var end = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var start = end - lookback;
        var timeoutSeconds = Math.Max(1, (int)Math.Ceiling(deadline.TotalSeconds));
        using var deadlineSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadlineSource.CancelAfter(deadline);
        var ct = deadlineSource.Token;
        try
        {
            /* The CPU, storage and collector run reads each take their own pooled connection, so the call waits on the slowest of the three.
               Task.WhenAll completes only when all three have, so a failed read never leaves another running past the call. */
            var cpuRead = ReadCpuAsync(postgres, serverId, start, end, timeoutSeconds, coverageOf, ct);
            var sizeRead = ReadSizesAsync(postgres, serverId, DateTime.SpecifyKind(end, DateTimeKind.Utc), timeoutSeconds, ct);
            var runsRead = ReadRunsAsync(postgres, serverId, start, end, timeoutSeconds, ct);
            await Task.WhenAll(cpuRead, sizeRead, runsRead);

            var (sizes, inventory) = await sizeRead;
            return Assemble(start, end, await cpuRead, sizes, await runsRead) with { SizeInventory = inventory };
        }
        catch (OperationCanceledException) when (deadlineSource.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The PerfCast tenant read ran past its {deadline.TotalSeconds:0.#} s deadline.");
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The PerfCast tenant read ran past its {deadline.TotalSeconds:0.#} s deadline.", ex);
        }
    }

    /// <summary>One (database, hour) row of the CPU read.</summary>
    internal sealed record CpuRow(string DatabaseName, DateTime HourUtc, double? CpuMs, long BaselineRows, long NegativeRows, int? MaxIntervalSeconds, bool FromRollup);

    /// <summary>The CPU read's rows, the relations it read, how many of the window's hours each tier served, and the rollup hours read
    /// from the legacy hourly.</summary>
    internal sealed record CpuRead(IReadOnlyList<CpuRow> Rows, string Source, int RawHours, int RollupHours, IReadOnlyList<DateTime> LegacyHourlyHoursUtc);

    private static readonly Regex RelationName = new(@"\bcollect\.([A-Za-z0-9_]+)", RegexOptions.CultureInvariant);

    /// <summary>The relations a FROM item <see cref="RollupCoverage.StitchedRelationSql"/> built names, each once, in the order it names them.</summary>
    internal static IReadOnlyList<string> RelationsOf(string relationSql) =>
        RelationName.Matches(relationSql).Select(m => m.Groups[1].Value).Distinct(StringComparer.Ordinal).ToList();

    internal static async Task<CpuRead> ReadCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int timeoutSeconds,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationToken ct)
    {
        var rollup = TimescaleSupport.QueryStatsIoHourlyView;
        var legacy = TimescaleSupport.QueryStatsHourlyView;
        var coverage = await coverageOf(postgres, ct);
        var (measured, plan) = PerfCastConsumerReader.PlanHourly(coverage, legacy, start, end);
        if (plan is not null)
        {
            var rows = await ReadRowsAsync(
                postgres, StitchedCpuSql.Replace(RollupPlaceholder, plan.Relation, StringComparison.Ordinal), serverId, start, end, timeoutSeconds, ct, plan.From, plan.To);
            var relations = RelationsOf(plan.Relation);
            var rollupHours = new List<DateTime>();
            for (var hour = plan.From; hour < plan.To; hour = hour.AddHours(1))
            {
                rollupHours.Add(DateTime.SpecifyKind(hour, DateTimeKind.Utc));
            }

            /* The legacy hourly serves every rollup hour when the FROM item reads it alone, and the hours below the stitch's boundary when
               it is the lower side of a split. */
            var legacyHours = new List<DateTime>();
            if (relations.Contains(legacy, StringComparer.Ordinal))
            {
                var boundary = relations.Count > 1 ? coverage.StitchFloor(legacy, RollupCoverage.StitchTier.Hourly, start) : null;
                legacyHours.AddRange(rollupHours.Where(h => boundary is not DateTime b || h < DateTime.SpecifyKind(b, DateTimeKind.Utc)));
            }

            /* Raw reads every hour outside the rollup's: ($2, from) below it and [to, $3] above it. */
            return new CpuRead(rows, "query_stats+" + string.Join("+", relations), HoursOf(start, end).Count - rollupHours.Count, rollupHours.Count, legacyHours);
        }

        if (!measured)
        {
            await using var probe = postgres.CreateCommand("SELECT to_regclass($1) IS NOT NULL");
            probe.CommandTimeout = timeoutSeconds;
            probe.Parameters.AddWithValue("collect." + rollup);
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                /* Buckets [start, the hour of end): a bucket holds its whole hour, so the bucket end is end's hour floor, and an as_of of
                   10:30 never reads the 10:00 bucket, which holds CPU stamped up to 10:59. A start inside an hour leaves that hour unread,
                   and end's own hour is unread too, so neither tier serves those. */
                var bucketEnd = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Unspecified);
                /* #11026: the SQL's $2 and the served count both take the start cut to the microsecond, so they read one instant, and a
                   start under 1 us past an hour reads and counts that hour's bucket. */
                var cutStart = PerfCastRawCpu.ToMicrosecond(start);
                var rows = await ReadRowsAsync(
                    postgres, RollupCpuSql.Replace(RollupPlaceholder, $"collect.{rollup} AS f", StringComparison.Ordinal), serverId, cutStart, bucketEnd, timeoutSeconds, ct);
                var served = HoursOf(start, end).Count(h => h >= cutStart && h < bucketEnd);
                return new CpuRead(rows, rollup, 0, served, []);
            }
        }

        var raw = await ReadRowsAsync(postgres, RawCpuSql, serverId, start, end, timeoutSeconds, ct);
        return new CpuRead(raw, "query_stats", HoursOf(start, end).Count, 0, []);
    }

    private static async Task<List<CpuRow>> ReadRowsAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, int timeoutSeconds, CancellationToken ct,
        DateTime? rollupFrom = null, DateTime? rollupTo = null)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        if (rollupFrom is DateTime from && rollupTo is DateTime to)
        {
            command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        }

        var rows = new List<CpuRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new CpuRow(
                reader.GetString(0),
                DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.GetInt64(3),
                reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetInt32(5),
                !reader.IsDBNull(6) && reader.GetBoolean(6)));
        }

        return rows;
    }

    /// <summary>Each database's data size and 14-day growth from the storage section's file series and engine, at a one-day lookahead
    /// and no data multiplier (neither changes the size now or the slope).</summary>
    private static async Task<(List<PerfCastTenantDatabaseSize> Sizes, TenantSizeInventory Inventory)> ReadSizesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, int timeoutSeconds, CancellationToken ct)
    {
        var series = await DarlingPerfCastStorageReader.GetFileSeriesAsync(postgres, serverId, null, asOfUtc, timeoutSeconds, ct);
        return SizesOf(series, asOfUtc);
    }

    /// <summary>
    /// Each database's sizes from its file series (#10528). A new database like it takes its allocated size on disk, so
    /// <see cref="PerfCastTenantDatabaseSize.SizeBytes"/> is the allocated size of every data file with a newest row at or before as_of in the
    /// <see cref="StorageHeadroomProjection.RecentSampleDays"/> days before it, projected or not (a projected file with no allocated size
    /// counts its used size), plus its log files' allocated size, a log counted when it has a row in the
    /// <see cref="StorageHeadroomProjection.RecentSampleDays"/> days before as_of. The used size and 14-day slope are the projection's. A
    /// database other than the system databases with no projected data file and an allocated size has a row with that size, a null used
    /// size and growth and 0 data files. The inventory counts every file read, names the databases other than the system and
    /// vendor-controlled databases with no row, names the vendor-controlled databases with a file read, and counts the files with a blank
    /// database name.
    /// </summary>
    internal static (List<PerfCastTenantDatabaseSize> Sizes, TenantSizeInventory Inventory) SizesOf(IReadOnlyList<StorageFileSeries> series, DateTime asOfUtc)
    {
        var projection = StorageHeadroomProjection.Project(series, asOfUtc, 1, 1m);
        var recentFrom = asOfUtc.AddDays(-StorageHeadroomProjection.RecentSampleDays);
        StorageFileSample? Newest(StorageFileSeries f) =>
            f.NewestRow is { } row && row.CollectionTimeUtc <= asOfUtc
                ? row
                : f.Samples.Where(s => s.CollectionTimeUtc <= asOfUtc).MaxBy(s => s.CollectionTimeUtc);
        var logs = series
            .Where(f => string.Equals(f.FileTypeDesc, "LOG", StringComparison.OrdinalIgnoreCase) && !SystemDatabase.IsTempdb(f.DatabaseName))
            .Select(f => (f.DatabaseName, Row: Newest(f)))
            .Where(l => l.Row is { } r && r.CollectionTimeUtc >= recentFrom && (r.TotalSizeMb ?? r.UsedSizeMb).HasValue)
            .GroupBy(l => l.DatabaseName, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => (Mb: g.Sum(l => (double)(l.Row!.TotalSizeMb ?? l.Row.UsedSizeMb!.Value)), Count: g.Count()), StringComparer.Ordinal);
        /* Each data file's allocated size from a recent newest row, projected or not: a file the projection left out (a failed used-space
           read, say) still takes its room on disk, so a database is sized from every such file. A file missing from its database's latest
           size collection may be dropped, so it is left out, as the projection leaves it out. tempdb's data files are read as other files
           and are never a tenant's. */
        var dataAllocated = series
            .Where(f => StorageHeadroomProjection.IsProjected(f.FileTypeDesc) && !SystemDatabase.IsTempdb(f.DatabaseName))
            .GroupBy(f => (f.DatabaseName, f.FileId))
            .Select(g => (Key: g.Key, File: g.First(), Row: Newest(g.First())))
            .Where(d => d.Row is { } r && r.CollectionTimeUtc >= recentFrom && r.TotalSizeMb.HasValue
                && !(d.File.DatabaseLatestUtc is DateTime latest && (d.File.LastSeenUtc ?? r.CollectionTimeUtc) < latest))
            .ToDictionary(d => d.Key, d => (double)d.Row!.TotalSizeMb!.Value);
        var allocatedByDatabase = dataAllocated
            .GroupBy(kv => kv.Key.DatabaseName, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.Sum(kv => kv.Value), StringComparer.Ordinal);
        var projectedByDatabase = projection.Files
            .GroupBy(f => f.DatabaseName, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.ToList(), StringComparer.Ordinal);
        /* A database whose every data file the projection left out (each used-space probe failed, say) still has its allocated size, so it
           is sized from that alone: no used size and no growth were measured, so both are null, and no projected file is counted. A system
           database, a vendor-controlled database (#11071) or a blank name with no projected file stays out, as the left-out list leaves it out. */
        var allocatedOnly = allocatedByDatabase.Keys
            .Where(n => !projectedByDatabase.ContainsKey(n) && n.Length > 0 && !SystemDatabase.IsName(n) && !VendorControlledDatabase.IsName(n));
        var sizes = projectedByDatabase.Keys
            .Concat(allocatedOnly)
            .OrderBy(n => n, StringComparer.Ordinal)
            .Select(name =>
            {
                var files = projectedByDatabase.GetValueOrDefault(name) ?? [];
                // A projected file with no allocated size in a recent row counts its used size, as the projection measures it.
                double dataAllocatedMb = allocatedByDatabase.GetValueOrDefault(name)
                    + files.Where(f => !dataAllocated.ContainsKey((f.DatabaseName, f.FileId))).Sum(f => (double)f.CurrentUsedMb);
                var log = logs.TryGetValue(name, out var l) ? l : (Mb: 0.0, Count: 0);
                return new PerfCastTenantDatabaseSize(
                    name,
                    files.Count > 0 ? files.Sum(f => (double)f.CurrentUsedMb) * BytesPerMb : null,
                    files.Count > 0 && files.All(f => f.Slope14dMbPerDay.HasValue) ? files.Sum(f => f.Slope14dMbPerDay!.Value) * BytesPerMb : null,
                    files.Count,
                    (dataAllocatedMb + log.Mb) * BytesPerMb,
                    log.Count);
            })
            .ToList();
        var projected = new HashSet<string>(sizes.Select(s => s.DatabaseName), StringComparer.Ordinal);
        var leftOut = series.Select(f => f.DatabaseName)
            .Where(n => n.Length > 0 && !SystemDatabase.IsName(n) && !VendorControlledDatabase.IsName(n) && !projected.Contains(n))
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();
        // #11071: the platform's own databases with a file read, so a no-tenant reason names them rather than an unrun size collector.
        var vendorRead = series.Select(f => f.DatabaseName)
            .Where(VendorControlledDatabase.IsName)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();
        int unnamed = series.Count(f => string.IsNullOrEmpty(f.DatabaseName));
        return (sizes, new TenantSizeInventory(series.Count, leftOut, vendorRead, unnamed));
    }

    /// <summary>The collector run facts <see cref="CollectorFactsSql"/> reads.</summary>
    internal sealed record RunFacts(IReadOnlyList<string>? ExcludedDatabases, long RunsCut, long RowsCut, long RunsAtCap, long RunsWithoutDrain);

    private static Task<RunFacts> ReadRunsAsync(NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int timeoutSeconds, CancellationToken ct) =>
        ReadRunsAsync(postgres, CollectorFactsSql, CandidateCap, serverId, start, end, timeoutSeconds, ct);

    /// <summary>The collector run facts <paramref name="sql"/> reads, <see cref="CollectorFactsSql"/> or its procedure stats twin (#10539),
    /// with <paramref name="candidateCap"/> the most candidate rows that collector reads a run: a run that read that many is at its cap.</summary>
    internal static async Task<RunFacts> ReadRunsAsync(
        NpgsqlDataSource postgres, string sql, int candidateCap, int serverId, DateTime start, DateTime end, int timeoutSeconds, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        command.Parameters.AddWithValue((long)candidateCap);
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return new RunFacts(
            reader.IsDBNull(0) ? null : reader.GetFieldValue<string[]>(0),
            reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4));
    }

    /// <summary>The hours (start, end] touches, from start's hour to end's hour, each once. A row's hour is the hour its collection_time
    /// falls in, so an as_of on the hour has a last hour holding only the rows stamped exactly at as_of.</summary>
    internal static List<DateTime> HoursOf(DateTime start, DateTime end)
    {
        var hours = new List<DateTime>();
        var first = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0, DateTimeKind.Utc);
        var last = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Utc);
        for (var hour = first; hour <= last; hour = hour.AddHours(1))
        {
            hours.Add(hour);
        }

        return hours;
    }

    internal static PerfCastTenantRead Assemble(
        DateTime start, DateTime end, CpuRead read, IReadOnlyList<PerfCastTenantDatabaseSize> sizes, RunFacts runs)
    {
        var rows = read.Rows;
        var hours = HoursOf(start, end);
        var index = new Dictionary<DateTime, int>(hours.Count);
        for (var i = 0; i < hours.Count; i++)
        {
            index[hours[i]] = i;
        }

        var names = rows.Select(r => r.DatabaseName).Concat(sizes.Select(s => s.DatabaseName))
            .Distinct(StringComparer.Ordinal).OrderBy(n => n, StringComparer.Ordinal).ToList();
        var cpu = names.ToDictionary(n => n, _ => new double?[hours.Count], StringComparer.Ordinal);
        foreach (var row in rows)
        {
            if (row.CpuMs is double ms && index.TryGetValue(row.HourUtc, out var i))
            {
                cpu[row.DatabaseName][i] = ms;
            }
        }

        var bySize = sizes.ToDictionary(s => s.DatabaseName, StringComparer.Ordinal);
        var facts = new PerfCastTenantCollectorFacts(
            rows.Sum(r => r.BaselineRows),
            rows.Sum(r => r.NegativeRows),
            rows.Where(r => r.MaxIntervalSeconds > GapIntervalSeconds).Select(r => r.HourUtc).Distinct().OrderBy(h => h).ToList(),
            rows.Where(r => r.DatabaseName.Length == 0 && r.CpuMs.HasValue).Sum(r => r.CpuMs!.Value),
            read.RawHours,
            read.RollupHours,
            runs.ExcludedDatabases,
            runs.RunsCut,
            runs.RowsCut,
            runs.RunsAtCap,
            runs.RunsWithoutDrain,
            read.LegacyHourlyHoursUtc);

        return new PerfCastTenantRead(
            hours,
            names.Select(n => new PerfCastTenantDatabaseCpu(n, cpu[n])).ToList(),
            names.Select(n => bySize.TryGetValue(n, out var s) ? s : new PerfCastTenantDatabaseSize(n, null, null, 0)).ToList(),
            facts,
            read.Source);
    }
}
