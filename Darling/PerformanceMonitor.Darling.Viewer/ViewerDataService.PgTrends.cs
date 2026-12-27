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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The four PostgreSQL trend reads the web serves (#6385): <c>get_pg_database_trend</c>, <c>get_pg_query_duration_trend</c>,
/// <c>get_pg_wait_trend</c> and <c>get_pg_io_trend</c>. Every point comes from <c>DarlingPgTrendReader</c> in the Storage project, the
/// reader the MCP tools and the web's <c>/api/read</c> call. This file adds the two steps the MCP tool wraps around it: picking the
/// subject when none is named (the busiest database, statement, wait event or I/O pair of the window), and sizing the bucket as the
/// web's chart does (<see cref="TrendBudget.Chart"/>, one series, auto width).
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>One trend read: the subject that was followed (null when the window held nothing to follow), the
    /// bucket width the read used (minutes; 0 for the wait trend, which the Viewer reads per collection), and its points.</summary>
    public sealed record PgTrend<TPoint>(string? Subject, int BucketMinutes, IReadOnlyList<TPoint> Points);

    /// <summary>A trend with nothing to follow in the window.</summary>
    public static PgTrend<TPoint> NoPgTrend<TPoint>(int bucketMinutes = 0) => new(null, bucketMinutes, Array.Empty<TPoint>());

    /// <summary>
    /// The bucket width the web's chart asks for over this window: the MCP tools' own resolver with no width
    /// requested and the chart budget, over the window's whole hours (the web sends whole <c>hours_back</c>).
    /// </summary>
    internal static int PgTrendBucketMinutes(DateTime startUtc, DateTime endUtc)
    {
        var hours = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalHours));
        TrendBuckets.Resolve(hours, null, 1, TrendBudget.Chart, out var bucketMinutes);
        return bucketMinutes;
    }

    /// <summary>The wait trend of the window's dominant wait event (the web's default subject), from the arm this server's
    /// wait history is on (#8074): the engine's cumulative counters on an Aurora target, the sampler elsewhere.</summary>
    public async Task<PgTrend<DarlingPgTrendReader.PgWaitTrendPoint>> GetPgWaitTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var arm = await DarlingPgTrendReader.GetWaitTrendArmAsync(_dataSource, serverId, cancellationToken);
        var chosen = await DarlingPgTrendReader.GetDominantWaitEventAsync(_dataSource, serverId, startUtc, endUtc, arm, cancellationToken);
        if (string.IsNullOrWhiteSpace(chosen))
        {
            return NoPgTrend<DarlingPgTrendReader.PgWaitTrendPoint>(0);
        }

        var points = await DarlingPgTrendReader.GetWaitTrendAsync(_dataSource, serverId, chosen, startUtc, endUtc, arm, cancellationToken);
        return new(chosen, 0, points);
    }

    /// <summary>The duration trend of the window's costliest statement, bucketed as the web's chart is.</summary>
    public async Task<PgTrend<DarlingPgTrendReader.PgQueryDurationTrendPoint>> GetPgQueryDurationTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var bucketMinutes = PgTrendBucketMinutes(startUtc, endUtc);
        var top = await DarlingPgTrendReader.GetTopQueryIdAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        if (top is null)
        {
            return NoPgTrend<DarlingPgTrendReader.PgQueryDurationTrendPoint>(bucketMinutes);
        }

        var points = await DarlingPgTrendReader.GetQueryDurationBucketsAsync(
            _dataSource, serverId, top.Value, startUtc, endUtc, bucketMinutes, cancellationToken);
        return new(top.Value.ToString(System.Globalization.CultureInfo.InvariantCulture), bucketMinutes, points);
    }

    /// <summary>The I/O trend plus the two facts the web's payload applies before it shows latency and bytes:
    /// what the settings history says of <c>track_io_timing</c> over the points (#13450) and whether the byte rates are measured or
    /// estimated. The read leaves a latency null wherever the server was not timing I/O, so the chart draws no line there.</summary>
    public sealed record PgIoTrend(
        string? Subject, int BucketMinutes, IReadOnlyList<DarlingPgTrendReader.PgIoTrendPoint> Points,
        DarlingPgIoTiming.Summary Timing, bool BytesShown, bool WriteCountersTracked = true)
    {
        /// <summary>The note's sentence on read latency: the setting when it held for the whole range, else when it changed or is not known.</summary>
        public string LatencyNote(Func<DateTime, string> formatTime)
        {
            var unknown = Timing.UnknownSentence(formatTime);
            var drawn = Points.Any(p => p.AvgReadMs is not null);
            var blank = drawn || (Timing.Known && !Timing.EverOn) ? null
                : Points.Any(p => p.Reads > 0)
                    ? "No read here has a recorded time that counts. WAL I/O follows track_wal_io_timing, not track_io_timing."
                    : "There were no reads, so avg read ms is blank.";
            var note = Timing.ChangeSentence(formatTime) is { } change
                ? change + " Data file read latency is drawn only where it was on."
                : !Timing.Known || (Timing.On && !drawn) ? null
                : Timing.On ? "Avg read ms is measured, because track_io_timing is on."
                : !drawn ? "Avg read ms is blank because track_io_timing is off."
                : unknown is null ? "Avg read ms is of WAL only, which track_wal_io_timing times, because track_io_timing is off."
                : "Data file read latency is blank where track_io_timing is off.";
            return string.Join(" ", new[] { note, blank, unknown is null ? null : unknown + " Avg read ms is drawn there only where a time was recorded." }
                .Where(t => t is not null));
        }

        /// <summary>The write rate to plot for <paramref name="point"/>. Null when the server has no write counters
        /// (Amazon Aurora: backends do not write data files, the reader coalesces the NULL side to 0), exactly as
        /// the web's <c>get_pg_io_trend</c> nulls <c>writes_per_second</c> on <c>write_counters_tracked</c> false,
        /// so the chart draws no line instead of a flat zero that reads as "idle".</summary>
        public double? WritesPerSecondOf(DarlingPgTrendReader.PgIoTrendPoint point) =>
            WriteCountersTracked ? point.WritesPerSecond : null;
    }

    /// <summary>The I/O trend of the window's busiest (backend type, context) pair, bucketed as the web's chart is.
    /// The subject reads as "backend / context".</summary>
    public async Task<PgIoTrend> GetPgIoTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var bucketMinutes = PgTrendBucketMinutes(startUtc, endUtc);
        var fromEndpoints = await DarlingPgTrendReader.IsTimescaleDbStoreAsync(_dataSource, cancellationToken);
        var dominant = await DarlingPgTrendReader.GetDominantIoSubjectAsync(
            _dataSource, serverId, startUtc, endUtc, null, null, fromEndpoints, cancellationToken);
        if (dominant is null)
        {
            return new(null, bucketMinutes, Array.Empty<DarlingPgTrendReader.PgIoTrendPoint>(), DarlingPgIoTiming.Summary.Unknown, false);
        }

        var timing = await DarlingPgIoTiming.ReadAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        var points = await DarlingPgTrendReader.GetIoTrendAsync(
            _dataSource, serverId, dominant.Value.BackendType, dominant.Value.Context, startUtc, endUtc, bucketMinutes, timing, cancellationToken);
        if (points.Count == 0)
        {
            return new(null, bucketMinutes, points, DarlingPgIoTiming.Summary.Unknown, false);
        }

        var bytesMeasured = points.Any(p => p.BytesMeasured);
        var bytesShown = bytesMeasured || points.Any(p => p.BytesEstimable);
        return new($"{dominant.Value.BackendType} / {dominant.Value.Context}", bucketMinutes, points,
            timing.Over(points[0].CoveredFromUtc ?? startUtc, points[^1].CoveredToUtc ?? endUtc), bytesShown, points.Any(p => p.WriteCountersTracked));
    }

    /// <summary>The server-wide wait load by class of the Timeline tab (#12805), the read behind <c>get_pg_wait_load_trend</c>.</summary>
    public async Task<(DarlingPgTrendReader.PgWaitTrendArm Arm, List<DarlingPgTrendReader.PgWaitLoadBucket> Buckets)> GetPgTimelineWaitLoadAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var arm = await DarlingPgTrendReader.GetWaitTrendArmAsync(_dataSource, serverId, cancellationToken);
        return (arm, await DarlingPgTrendReader.GetWaitLoadBucketsAsync(
            _dataSource, serverId, startUtc, endUtc, PgTrendBucketMinutes(startUtc, endUtc), arm, cancellationToken));
    }

    /// <summary>The read behind <c>get_pg_server_trend</c>.</summary>
    public Task<List<DarlingPgTrendReader.PgServerTrendPoint>> GetPgTimelineServerTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgTrendReader.GetServerTrendAsync(_dataSource, serverId, startUtc, endUtc, PgTrendBucketMinutes(startUtc, endUtc), cancellationToken);

    /// <summary>The read behind <c>get_pg_checkpoint_trend</c>.</summary>
    public Task<List<DarlingPgWriteStatsReader.PgCheckpointTrendPoint>> GetPgTimelineCheckpointTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgWriteStatsReader.GetPgCheckpointTrendAsync(_dataSource, serverId, startUtc, endUtc, PgTrendBucketMinutes(startUtc, endUtc), cancellationToken);

    /// <summary>The log events behind <c>get_pg_log_events</c>, filtered by family and severity.</summary>
    public Task<DarlingPgLogEventReader.PgLogEventsPage> GetPgTimelineLogEventsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, string? family, int minSeverityRank, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgLogEventReader.GetEventsAsync(_dataSource, serverId, startUtc, endUtc, family, minSeverityRank, limit, cancellationToken);

    /// <summary>The database trend of the window's busiest database, bucketed as the web's chart is.</summary>
    public async Task<PgTrend<DarlingPgTrendReader.PgDatabaseTrendPoint>> GetPgDatabaseTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var bucketMinutes = PgTrendBucketMinutes(startUtc, endUtc);
        var chosen = await DarlingPgTrendReader.GetTopDatabaseAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        if (chosen is null)
        {
            return NoPgTrend<DarlingPgTrendReader.PgDatabaseTrendPoint>(bucketMinutes);
        }

        var points = await DarlingPgTrendReader.GetDatabaseTrendAsync(
            _dataSource, serverId, chosen, startUtc, endUtc, bucketMinutes, cancellationToken);
        return new(chosen, bucketMinutes, points);
    }
}
