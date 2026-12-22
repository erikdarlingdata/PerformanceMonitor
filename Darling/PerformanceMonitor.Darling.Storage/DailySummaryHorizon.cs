/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The retention facts the daily-summary readers and the purge share: the two log horizons, the baseline-serving floor set, and the
/// fleet-retention rule (#3653). In Storage because the Viewer cannot see the service. The service's names alias these constants.
/// </summary>
public static class DarlingRetentionHorizons
{
    /// <summary>
    /// The base metric-data retention window, in days: the horizon every collector's <see cref="CollectorScheduleDefaults"/> retention
    /// defaults to on an untouched store, and the unit the collection log's horizon is a multiple of.
    /// </summary>
    public const int DataRetentionBaseDays = 30;

    /// <summary>
    /// <c>collection_log</c> is not a collector, so it has no <see cref="CollectorScheduleDefaults"/> entry. It is kept at 2x the base
    /// window (mirrors the Dashboard's <c>retention_date x2</c> rule) so a run record survives long enough to diagnose why a collector
    /// failed after its metric rows aged out. With the alert log, this is what lets a daily-summary spine row outlive its signals (#3541 A9).
    /// </summary>
    public const int CollectionLogRetentionDays = DataRetentionBaseDays * 2;

    /// <summary>
    /// The earliest instant an unwindowed <c>collection_log</c> read at <paramref name="nowUtc"/> can still see, naive UTC (#3967).
    /// The purge keeps every newer row, but some older ones survive. Every surface passes it to
    /// <c>ServerHealthClassifier.ClassifyFreshness</c>, so a server whose history retention dropped reads Offline, not
    /// "Awaiting first collection".
    /// </summary>
    public static DateTime CollectionLogHorizon(DateTime nowUtc) =>
        DateTime.SpecifyKind(nowUtc.AddDays(-CollectionLogRetentionDays), DateTimeKind.Unspecified);

    /// <summary>
    /// <c>config_alert_log</c> (the fired-alert history) is a plain registry table, not a collector, so it has no schedule horizon and is
    /// purged by batched DELETE. Kept 90 days. No operator setting governs this, so this constant is the single source of truth.
    /// </summary>
    public const int AlertHistoryRetentionDays = 90;

    /// <summary>
    /// Raw collectors whose hypertables serve baselines with no rollup. The purge floors their horizon at the baseline window
    /// whatever the schedule says (#1743, #3691). <c>BaselineSupplyTests</c> derives membership from the provider's query text.
    /// <para><c>pg_blocking</c> is the collector name the purge resolves by for table <c>pg_blocking_edges</c>.
    /// The set is engine-agnostic because a store purges shared tables once for the whole fleet.</para>
    /// </summary>
    public static readonly IReadOnlySet<string> BaselineServingRawCollectors =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "cpu_utilization", "file_io_stats",
            "pg_database_stats", "pg_wait_stats", "pg_cpu_utilization",
            "pg_replication_stats", "pg_io_stats", "pg_write_stats",
            "pg_connection_stats",
            "pg_blocking",
            "pg_wait_sampling",
            "pg_statement_stats",
            "pg_kernel_stats",
            "pg_database_size_stats",
            "pg_autovacuum_workers",
        };

    /// <summary>
    /// The effective FLEET-WIDE retention for a collector: the fleet override's <c>retention_days</c> when set and at least one day (0
    /// would invert the purge cutoff and wipe the table, so it counts as no override, as the V17 CHECK constraint and the schedule editor
    /// do), else the <see cref="CollectorScheduleDefaults"/> default. A per-server override cannot apply to a shared-table purge. Pure.
    /// <c>StoreConfigProvider.ResolveFleetRetentionDays</c> delegates here, so the purge and the daily-summary horizon apply one rule.
    /// </summary>
    public static int ResolveFleetRetentionDays(string collectorName, int? fleetOverrideDays)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(collectorName);
        return fleetOverrideDays is int days && days >= 1
            ? Math.Min(days, CollectorScheduleDefaults.MaxRetentionDays)
            : CollectorScheduleDefaults.All[collectorName].RetentionDays;
    }

    /// <summary>
    /// A SQL expression (in days) for the fleet-wide retention of one collector's rows: the fleet override's <c>retention_days</c> in
    /// <c>config.config_collector_schedules</c> when set and at least one day, else the <see cref="CollectorScheduleDefaults"/> default.
    /// The same rule as <see cref="ResolveFleetRetentionDays"/>, as SQL so a read bounded by the purge horizon (#5633 item 19) needs one
    /// statement. The name is checked against the catalog and a plain identifier, so splicing it in is safe.
    /// </summary>
    public static string FleetRetentionDaysSql(string collectorName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(collectorName);
        var defaultDays = CollectorScheduleDefaults.All[collectorName].RetentionDays;
        var name = collectorName.ToLowerInvariant();
        if (!System.Text.RegularExpressions.Regex.IsMatch(name, "^[a-z0-9_]+$"))
        {
            throw new ArgumentException("A collector name is letters, digits and underscores.", nameof(collectorName));
        }

        return $"COALESCE((SELECT LEAST(o.retention_days, {CollectorScheduleDefaults.MaxRetentionDays}) FROM config.config_collector_schedules AS o WHERE o.server_id IS NULL AND lower(o.collector_name) = '{name}' AND o.retention_days >= 1 LIMIT 1), {defaultDays.ToString(System.Globalization.CultureInfo.InvariantCulture)})";
    }

    /// <summary>
    /// The lower bound of the trace-flag change diff's baseline arm, as SQL: the window start (<paramref name="windowStartParameter"/>, a
    /// naive-UTC timestamp parameter such as <c>$2</c>) minus the trace_flags retention. An empty run older than this predates the oldest
    /// trace_flags rows the store holds, so a later capture would pair with a purged snapshot and read as a flag turned on (#5633 item 19).
    /// It also bounds the scan of the collection log.
    /// </summary>
    public static string TraceFlagsBaselineFloorSql(string windowStartParameter) =>
        $"(CAST({windowStartParameter} AS timestamp) - make_interval(days => {FleetRetentionDaysSql("trace_flags")}))";

    /// <summary>
    /// Successful trace_flags runs that stored ZERO rows (#5633): without them the last flag being turned off never shows.
    /// Covers $2..$3 (naive UTC) plus the newest run at or before $2, no older than <see cref="TraceFlagsBaselineFloorSql"/>.
    /// SUCCESS and <c>rows_collected = 0</c> only (NULL is "not recorded"). $1 server_id.
    /// Lite's DuckDB twin is <c>LocalDataService.EmptyTraceFlagRunsSql</c>.
    /// </summary>
    public static readonly string EmptyTraceFlagRunsSql = $"""
        (SELECT collection_time
         FROM v_collection_log
         WHERE server_id = $1
         AND   collector_name = 'trace_flags'
         AND   status = 'SUCCESS'
         AND   rows_collected = 0
         AND   collection_time > $2
         AND   collection_time <= $3)
        UNION ALL
        (SELECT collection_time
         FROM v_collection_log
         WHERE server_id = $1
         AND   collector_name = 'trace_flags'
         AND   status = 'SUCCESS'
         AND   rows_collected = 0
         AND   collection_time <= $2
         AND   collection_time >= {TraceFlagsBaselineFloorSql("$2")}
         ORDER BY collection_time DESC
         LIMIT 1)
        """;

    /// <summary>
    /// Successful server_config runs that stored ZERO rows (#11030): the collector stores only on a change or daily,
    /// so such a run proves the old value was still in place. Bounded like <see cref="EmptyTraceFlagRunsSql"/> with no retention floor.
    /// Rows are the run's START (log time minus <c>duration_ms</c>), so a change landing mid-run never loses its sp_configure line.
    /// The bounds use the stored log time. $1 server_id.
    /// </summary>
    public const string EmptyServerConfigRunsSql = """
        (SELECT collection_time - make_interval(secs => COALESCE(duration_ms, 0) / 1000.0) AS collection_time
         FROM v_collection_log
         WHERE server_id = $1
         AND   collector_name = 'server_config'
         AND   status = 'SUCCESS'
         AND   rows_collected = 0
         AND   collection_time > $2
         AND   collection_time <= $3)
        UNION ALL
        (SELECT collection_time - make_interval(secs => COALESCE(duration_ms, 0) / 1000.0) AS collection_time
         FROM v_collection_log
         WHERE server_id = $1
         AND   collector_name = 'server_config'
         AND   status = 'SUCCESS'
         AND   rows_collected = 0
         AND   collection_time <= $2
         ORDER BY collection_time DESC
         LIMIT 1)
        """;
}

/// <summary>
/// The retention horizon the daily-summary aggregate's rows are judged against (#3541, #3653).
/// <para>Its day spine unions sources with different horizons, so a day can outlive its signals, which COALESCE to zero
/// (<c>DailySummaryRetention.StateFor</c>, #3641). The computation lives here because the Viewer cannot reference the service.</para>
/// </summary>
public static class DailySummaryHorizon
{
    /// <summary>
    /// The collectors whose tables the daily aggregate reads as SIGNALS, by schedule name. The collection log and the alert log are
    /// folded in by <see cref="ShortestSignalRetentionDays(Func{string, int}, int)"/>. <c>query_stats</c> is included although old
    /// windows route its CTE to a rollup: the rollup keeps only the query count, not the band's inputs.
    /// </summary>
    public static readonly string[] SignalCollectors =
    {
        "wait_stats", "query_stats", "deadlocks", "blocked_process_report", "dmv_blocking_snapshot",
        "cpu_utilization", "memory_pressure_events",
    };

    /// <summary>
    /// The fleet-wide retention overrides (<c>server_id</c> NULL) for the signal collectors, the rows the purge's resolver layers over
    /// <see cref="CollectorScheduleDefaults"/>, so the published horizon is the one the purge enforces. A per-server override cannot apply
    /// to a shared-table purge. $1 the collector names.
    /// </summary>
    public const string FleetRetentionOverridesSql = """
        SELECT collector_name, retention_days
        FROM config_collector_schedules
        WHERE server_id IS NULL
        AND   retention_days IS NOT NULL
        AND   collector_name = ANY($1)
        """;

    /// <summary>
    /// Runs <see cref="FleetRetentionOverridesSql"/> for <see cref="SignalCollectors"/>: collector name to the fleet row's
    /// <c>retention_days</c>, for those that have one. Values come back raw, and
    /// <see cref="DarlingRetentionHorizons.ResolveFleetRetentionDays"/> validates on resolve.
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, int>> ReadFleetRetentionOverrideDaysAsync(
        NpgsqlDataSource dataSource, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);

        var overrides = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        await using var command = dataSource.CreateCommand(FleetRetentionOverridesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = SignalCollectors });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            overrides[reader.GetString(0)] = reader.GetInt32(1);
        }

        return overrides;
    }

    /// <summary>
    /// The shortest effective retention among the daily aggregate's sources, in days. Pure: <paramref name="fleetRetentionDaysFor"/>
    /// resolves a collector's fleet retention. <paramref name="baselineFloorDays"/> floors the
    /// <see cref="DarlingRetentionHorizons.BaselineServingRawCollectors"/> and is passed in because <c>BaselineMath</c> is unreferenced
    /// here.
    /// <para>Never below one day: <c>HorizonFor</c> rejects less.</para>
    /// </summary>
    public static int ShortestSignalRetentionDays(Func<string, int> fleetRetentionDaysFor, int baselineFloorDays)
    {
        ArgumentNullException.ThrowIfNull(fleetRetentionDaysFor);

        var shortest = Math.Min(DarlingRetentionHorizons.CollectionLogRetentionDays, DarlingRetentionHorizons.AlertHistoryRetentionDays);
        foreach (var collector in SignalCollectors)
        {
            var days = fleetRetentionDaysFor(collector);
            if (DarlingRetentionHorizons.BaselineServingRawCollectors.Contains(collector))
            {
                days = Math.Max(days, baselineFloorDays);
            }

            shortest = Math.Min(shortest, days);
        }

        return Math.Max(1, shortest);
    }

    /// <summary>
    /// <see cref="ShortestSignalRetentionDays(Func{string, int}, int)"/> over the dictionary
    /// <see cref="ReadFleetRetentionOverrideDaysAsync"/> returns, resolving each collector through
    /// <see cref="DarlingRetentionHorizons.ResolveFleetRetentionDays"/>.
    /// </summary>
    public static int ShortestSignalRetentionDays(IReadOnlyDictionary<string, int> fleetOverrideDays, int baselineFloorDays)
    {
        ArgumentNullException.ThrowIfNull(fleetOverrideDays);
        return ShortestSignalRetentionDays(
            collector => DarlingRetentionHorizons.ResolveFleetRetentionDays(
                collector, fleetOverrideDays.TryGetValue(collector, out var days) ? days : null),
            baselineFloorDays);
    }
}
