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
/// fleet-retention rule (#3653). In Storage because the service's purge (<c>DarlingRetention</c>), the MCP health reader
/// (<c>DarlingHealthReader</c>) and the Viewer's Performance Calendar (<c>ViewerDataService.DailySummary</c>) all need them, and the
/// Viewer cannot see the service. The service's names are aliases of these, so the purge horizon and a calendar cell's horizon are one
/// constant.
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
    /// The earliest instant a read of <c>collection_log</c> with no window can still see at <paramref name="nowUtc"/>:
    /// <see cref="CollectionLogRetentionDays"/> back, as naive UTC (#3967). The purge never removes a row newer than this, but some older
    /// rows can survive (it drops whole chunks, or deletes older than its own run's cutoff). It is the <c>searchedFromUtc</c> every surface
    /// hands <c>ServerHealthClassifier.ClassifyFreshness</c>, so a server whose history retention dropped reads Offline rather than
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
    /// #1743: the raw collectors whose hypertables serve baselines directly (their retired sum/sumsq rollups could not produce a median).
    /// Their purge horizon is floored at the baseline window regardless of the user-editable schedule.
    /// <c>BaselineSupplyTests</c> derives the expected membership from the provider's own query text, so a new arm without a floor fails
    /// there.
    /// <para>#3691: the <c>pg_*</c> raw hypertables <c>PgTargetBaselineProvider</c> reads directly have no rollup, so their 30-day schedule
    /// default is the only thing covering the 30-day baseline window, and an operator shortening PostgreSQL retention would silently starve
    /// the PostgreSQL anomaly detectors (<c>PgTargetAnomalyDetector.HasBaselineDataSql</c>). The purge floors them at
    /// <c>BaselineMath.BaselineWindowDays</c>. The set is engine-agnostic because a store purges shared tables once for the whole fleet.</para>
    /// <para><c>pg_blocking</c> is the collector name the purge resolves by, for the table <c>pg_blocking_edges</c> its
    /// <c>pg_blocked_sessions</c> arm reads: the one member whose schedule name and table name differ. <c>pg_database_size_stats</c>
    /// (<c>ANOMALY_PG_DATABASE_GROWTH</c>) has a one year schedule default, so its floor is a no-op until retention is shortened.</para>
    /// </summary>
    public static readonly IReadOnlySet<string> BaselineServingRawCollectors =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "cpu_utilization", "file_io_stats",
            "pg_database_stats", "pg_session_states", "pg_wait_stats", "pg_cpu_utilization",
            "pg_replication_stats", "pg_io_stats", "pg_write_stats",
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
    /// The successful trace_flags runs that stored ZERO rows (#5633 item 19): a run that finds no flag enabled stores nothing, so without
    /// these the last flag being turned off never shows. Bounded like the change read: the runs inside the window $2..$3 (naive UTC), plus
    /// the newest run at or before $2, no older than <see cref="TraceFlagsBaselineFloorSql"/>. SUCCESS only (a failed run did not look) and
    /// <c>rows_collected = 0</c> only (NULL is "not recorded"). $1 server_id. The MCP config-history tool and the viewer's config-changes
    /// read both run this text. A <c>static readonly</c> because the floor is built by a method. Lite's DuckDB copy
    /// (<c>LocalDataService.EmptyTraceFlagRunsSql</c>) is in another project and dialect.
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
    /// The successful server_config runs that stored ZERO rows (#11030). The collector checks hourly and stores a capture only on a change
    /// or once a day, so such a run proves the old value was still in place. The change diff starts a change's observation gap at the
    /// newest of them before the change's capture. Bounded like <see cref="EmptyTraceFlagRunsSql"/> (window $2..$3 plus the newest run at or
    /// before $2), with no retention floor. SUCCESS only and <c>rows_collected = 0</c> only. Each row is the run's START (the log time minus
    /// <c>duration_ms</c>): the log row is stamped when the run ends, and a change that landed during the run sits before that stamp, so
    /// the gap errs wide and never drops a change's sp_configure line. The bounds stay on the stored log time. $1 server_id.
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
/// The retention horizon the daily-summary aggregate's rows are judged against (#3541 A9), computed once here for the MCP health reader
/// and the Viewer's Performance Calendar (#3653).
/// <para>The aggregate's day spine is a UNION over nine sources that age out at different horizons. Between the shortest and the longest
/// the spine still has the day while every signal the band reads is purged, and the aggregate's COALESCEs render each as a measured zero.
/// #3641 taught the MCP reader to judge such a day (<c>DailySummaryRetention.StateFor</c>) against the store's horizon. The Viewer lives
/// in an assembly that cannot reference the service's computation, so it is here.</para>
/// <para>The horizon's date arithmetic (<c>DailySummaryRetention.HorizonFor</c>) stays in Common with the state machine. This file
/// supplies the days it counts back, which needs the store (fleet overrides) and the retention constants.</para>
/// </summary>
public static class DailySummaryHorizon
{
    /// <summary>
    /// The collectors whose tables the daily aggregate reads as SIGNALS, by schedule name, whose retention decides the horizon. The
    /// collection log and the alert log are folded in by <see cref="ShortestSignalRetentionDays(Func{string, int}, int)"/>.
    /// <c>query_stats</c> is included although old windows route its CTE to a rollup with longer retention: the horizon is a floor over every
    /// signal, and the rollup keeps only the query count, not the band's inputs.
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
    /// The shortest effective retention among the daily aggregate's sources, in days, the number the horizon is measured back from. Pure:
    /// <paramref name="fleetRetentionDaysFor"/> resolves one collector's fleet retention (the service passes its purge resolver, the viewer
    /// the dictionary overload), and <paramref name="baselineFloorDays"/> is the baseline window the purge floors the
    /// <see cref="DarlingRetentionHorizons.BaselineServingRawCollectors"/> at (<c>BaselineMath.BaselineWindowDays</c>, passed in because it
    /// lives in an assembly this one does not reference).
    /// <para>The collection log and the alert log are folded in at their constants, the longer horizons on a default store, which is why a
    /// spine row can outlive its signals. Never below one day: <c>HorizonFor</c> rejects less.</para>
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
    /// <see cref="ReadFleetRetentionOverrideDaysAsync"/> returns — the viewer's form, resolving each collector
    /// through <see cref="DarlingRetentionHorizons.ResolveFleetRetentionDays"/>, the rule the purge applies.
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
