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
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One schema's module CPU per UTC hour of the read's window (#10539), one entry per hour of
/// <see cref="PerfCastSchemaRead.HoursUtc"/>: the procedure stats' <c>delta_worker_time</c> (raw) or the procedure io hourly's
/// <c>worker_time_sum</c> (rollup) in milliseconds, for the procedures, triggers and functions in the schema. Null where the hour holds
/// no counted row for the schema, never 0.</summary>
public sealed record PerfCastSchemaCpu(string DatabaseName, string SchemaName, IReadOnlyList<double?> ProcedureCpuMs);

/// <summary>One schema's size (#10539), from <c>collect.index_object_stats</c>: <paramref name="ReservedBytes"/> is the latest day's
/// reserved size, what the schema holds on disk, and <paramref name="UsedBytes"/> its used size. <paramref name="GrowthBytesPerDay"/> is
/// the least-squares slope of the daily used size over the last <see cref="StorageHeadroomProjection.ShortLineDays"/> days, null under
/// <see cref="DarlingPerfCastSchemaReader.MinGrowthSamples"/> samples. <paramref name="Samples"/> is the days in that line.</summary>
public sealed record PerfCastSchemaSize(
    string DatabaseName, string SchemaName, double ReservedBytes, double UsedBytes, double? GrowthBytesPerDay, int Samples, DateTime LatestDayUtc);

/// <summary>
/// The schema read for one server (#10539): every UTC hour the window (as_of minus lookback, as_of] touches, oldest first, each schema's
/// module CPU per hour, each schema's size and growth, the server's statement CPU per hour (the floor's denominator, the #10528 CPU tied
/// to databases), and what the procedure stats collection left out. <see cref="CpuSource"/> names the procedure relations read and
/// <see cref="StatementCpuSource"/> the query stats relations.
/// </summary>
public sealed record PerfCastSchemaRead(
    IReadOnlyList<DateTime> HoursUtc,
    IReadOnlyList<PerfCastSchemaCpu> SchemaCpu,
    IReadOnlyList<PerfCastSchemaSize> SchemaSizes,
    IReadOnlyList<double?> StatementCpuMs,
    PerfCastTenantCollectorFacts Collector,
    string CpuSource,
    string StatementCpuSource)
{
    /// <summary>The newest index_object_stats run at or before as_of: the size window's newest, else (#10942) the newest row before the
    /// window, or null when the server has none. The collector runs daily, so it can be a day old.</summary>
    public DateTime? NewestIndexRunUtc { get; init; }

    /// <summary>Schemas (database.schema) whose newest index row is in the size window (<see cref="DarlingPerfCastSchemaReader.SizeWindowDays"/>
    /// days) but not in the <see cref="StorageHeadroomProjection.RecentSampleDays"/> days before as_of, so 3 to 15 days old, left out of
    /// the sizes. A schema whose index rows all predate the window is not read: with CPU it is listed under the engine's schemas without
    /// size and without growth, and with no CPU it is named nowhere.</summary>
    public IReadOnlyList<string> SchemasWithoutRecentSample { get; init; } = [];

    /// <summary>#10967: every database the reads saw, by ordinal name: each database with an index row in the size window, including
    /// those whose rows are too old for a size, and each named database with a procedure_stats row in the window, including those whose
    /// rows are only baseline rows or negative deltas. database_name naming one is a collected database (the engine's
    /// <see cref="TenantGrowthRequest.ObservedHostDatabaseNames"/>), with or without a unit.</summary>
    public IReadOnlyList<string> ObservedDatabases { get; init; } = [];

    /// <summary>The engine's inputs: one unit per schema with a counted CPU hour or a size, named database.schema, with its CPU hours,
    /// size and growth, and the statement CPU hours.</summary>
    public (List<TenantDatabaseInput> Units, List<TenantDatabaseCpuHour> StatementCpuHours) ToEngineInputs()
    {
        var sizes = SchemaSizes.ToDictionary(s => (s.DatabaseName, s.SchemaName));
        var cpu = SchemaCpu.ToDictionary(s => (s.DatabaseName, s.SchemaName));
        var keys = cpu.Keys.Concat(sizes.Keys).Distinct().OrderBy(k => k.DatabaseName, StringComparer.Ordinal).ThenBy(k => k.SchemaName, StringComparer.Ordinal);
        var units = keys.Select(k =>
        {
            var hours = cpu.TryGetValue(k, out var c)
                ? HoursUtc.Select((h, i) => new TenantDatabaseCpuHour(h, c.ProcedureCpuMs[i])).ToList()
                : [];
            sizes.TryGetValue(k, out var s);
            return new TenantDatabaseInput(
                k.DatabaseName + "." + k.SchemaName,
                k.DatabaseName.Length == 0,
                hours,
                s is null ? null : (long)Math.Round(s.ReservedBytes),
                s?.GrowthBytesPerDay,
                false)
            {
                HostDatabaseName = k.DatabaseName,
                SchemaName = k.SchemaName,
            };
        }).ToList();
        var statement = HoursUtc.Select((h, i) => new TenantDatabaseCpuHour(h, StatementCpuMs[i])).ToList();
        return (units, statement);
    }
}

/// <summary>
/// The store read behind PerfCast's tenants-as-schemas growth unit (#10539). A schema's CPU is the module CPU procedure stats place in
/// the module's schema (<c>collect.procedure_stats</c> and its io hourly rollup), read on the hours <see cref="PerfCastConsumerReader.PlanHourly"/>
/// plans, the rules <see cref="DarlingPerfCastTenantReader"/> follows for statement CPU with the raw and rollup relations swapped.
/// Procedure CPU is the load alone: the statement CPU the tenant reader reads is only the placement floor's denominator, and the two
/// are never added. A module whose schema did not resolve is read in dbo, the collector's own default. Sizes come from
/// <c>collect.index_object_stats</c>, one sample per UTC day per schema. The clock reading is the caller's.
/// </summary>
public static class DarlingPerfCastSchemaReader
{
    /// <summary>Days of index_object_stats read for the size and growth (#10942): the 14-day line the growth uses plus one day, so an
    /// as_of inside a day still reaches 14 daily samples. A schema whose samples are all older is not read, so it has no size and no
    /// growth, and the engine lists it under both.</summary>
    public const int SizeWindowDays = StorageHeadroomProjection.ShortLineDays + 1;

    /// <summary>The most candidate rows the procedure stats collector reads a run. A run whose drain read this many is at its cap.</summary>
    public const int CandidateCap = ProcedureStatsCollector.MaxCandidateRows;

    /// <summary>A growth needs this many daily samples in the 14-day line, #10525's minimum for a date.</summary>
    public const int MinGrowthSamples = StorageHeadroomProjection.MinShortSamplesForDate;

    private const double BytesPerMb = 1048576.0;
    private const string RawBelowRollup = "collection_time > $2 AND collection_time < $4";
    private const string RawAboveRollup = "collection_time >= $5 AND collection_time <= $3";
    private const string RawWindow = "collection_time > $2 AND collection_time <= $3";
    private const string RollupPlaceholder = "$ROLLUP$";
    private const string MeasuredPlaceholder = "$MEASURED$";

    /// <summary>The raw arm over <paramref name="time"/>: per (database, schema, hour), the counted module CPU in ms, rows with a sample
    /// interval and a delta at or above 0, an edge hour trimmed to the part inside the window (<see cref="PerfCastRawCpu.Part"/>).</summary>
    private static string RawArm(string time) => $@"
SELECT coalesce(database_name, '') AS database_name, coalesce(schema_name, 'dbo') AS schema_name, date_trunc('hour', collection_time) AS hour_utc,
       sum(delta_worker_time * {PerfCastRawCpu.Part("")}) FILTER (WHERE sample_interval_seconds IS DISTINCT FROM 0 AND delta_worker_time >= 0 AND {PerfCastRawCpu.Counts("")})::double precision / 1000.0 AS cpu_ms,
       count(*) FILTER (WHERE sample_interval_seconds = 0) AS baseline_rows,
       count(*) FILTER (WHERE sample_interval_seconds IS DISTINCT FROM 0 AND delta_worker_time < 0) AS negative_rows,
       max(sample_interval_seconds) FILTER (WHERE sample_interval_seconds IS DISTINCT FROM 0 AND delta_worker_time >= 0) AS max_interval_seconds,
       false AS from_rollup
FROM collect.procedure_stats
WHERE server_id = $1 AND {time}
GROUP BY 1, 2, 3";

    /// <summary>The rollup arm: the procedure rollup's whole-hour buckets in <paramref name="buckets"/>, each row counted whole. #10998: a
    /// rollup row counts CPU the way the raw arm counts its rows. A row with a positive delta counts its sum. A row whose largest delta is
    /// 0 is a measured 0 where <see cref="MeasuredPlaceholder"/> holds (the interval and io hourlies leave baseline rows out, so each of
    /// their rows is measured), and counts 0. The legacy hourly keeps baseline rows (a delta of 0) and carries no sample interval, so its
    /// row of largest delta 0 cannot be told from a baseline row and counts no CPU. A row of only negative deltas counts no CPU. A bucket
    /// with no counted row reads null, not 0 or below, and makes no unit.</summary>
    private static string RollupArm(string buckets) => $@"
SELECT coalesce(f.database_name, '') AS database_name, coalesce(f.schema_name, 'dbo') AS schema_name, f.bucket AS hour_utc,
       sum(CASE WHEN f.worker_time_max > 0 THEN f.worker_time_sum WHEN f.worker_time_max = 0 AND {MeasuredPlaceholder} THEN 0 END)::double precision / 1000.0 AS cpu_ms,
       0::bigint AS baseline_rows, 0::bigint AS negative_rows, NULL::integer AS max_interval_seconds,
       true AS from_rollup
FROM {RollupPlaceholder}
WHERE f.server_id = $1 AND {buckets}
GROUP BY 1, 2, 3";

    private static string Summed(string arms) => $@"
SELECT database_name, schema_name, hour_utc, sum(cpu_ms) AS cpu_ms, sum(baseline_rows)::bigint AS baseline_rows, sum(negative_rows)::bigint AS negative_rows,
       max(max_interval_seconds) AS max_interval_seconds
FROM ({arms}
) AS arms
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3";

    /// <summary>The raw rows alone, collection_time in ($2, $3].</summary>
    public static readonly string RawCpuSql = Summed(RawArm(RawWindow));

    /// <summary>The rollup alone, buckets in [$2, $3), $3 the hour floor of as_of.</summary>
    public static readonly string RollupCpuSql = Summed(RollupArm("f.bucket >= $2 AND f.bucket < $3"));

    /// <summary>The raw rows in ($2, $4), the rollup's whole hours in [$4, $5) and the raw rows in [$5, $3].</summary>
    public static readonly string StitchedCpuSql = Summed(
        RawArm(RawBelowRollup) + "\nUNION ALL" + RollupArm("f.bucket >= $4 AND f.bucket < $5") + "\nUNION ALL" + RawArm(RawAboveRollup));

    /// <summary>
    /// $1 server_id, $2/$3 the size window: one row per (database, schema, UTC day), the sums over each index's newest row of the day.
    /// An index missing from its database's newest run in the window is left out of every day, the rule the size read applies to a
    /// dropped file.
    /// </summary>
    public const string SizeSql = @"
WITH src AS (
    SELECT s.database_name, coalesce(s.schema_name, '') AS schema_name, s.object_id, s.index_id, s.collection_time, s.reserved_mb, s.used_mb
    FROM collect.index_object_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time > $2
    AND   s.collection_time <= $3
),
newest_run AS (
    SELECT database_name, max(collection_time) AS latest
    FROM src
    GROUP BY database_name
),
kept AS (
    SELECT r.database_name, r.schema_name, r.object_id, r.index_id
    FROM src AS r
    JOIN newest_run AS n ON n.database_name = r.database_name
    GROUP BY r.database_name, r.schema_name, r.object_id, r.index_id, n.latest
    HAVING max(r.collection_time) >= n.latest
),
daily AS (
    SELECT DISTINCT ON (r.database_name, r.schema_name, r.object_id, r.index_id, date_trunc('day', r.collection_time))
           r.database_name, r.schema_name, date_trunc('day', r.collection_time) AS day_utc, r.reserved_mb, r.used_mb
    FROM src AS r
    JOIN kept AS k ON k.database_name = r.database_name AND k.schema_name = r.schema_name AND k.object_id = r.object_id AND k.index_id = r.index_id
    ORDER BY r.database_name, r.schema_name, r.object_id, r.index_id, date_trunc('day', r.collection_time), r.collection_time DESC
)
SELECT database_name, schema_name, day_utc,
       coalesce(sum(reserved_mb), 0)::double precision AS reserved_mb,
       coalesce(sum(used_mb), 0)::double precision AS used_mb,
       (SELECT max(latest) FROM newest_run) AS newest_run
FROM daily
GROUP BY database_name, schema_name, day_utc
ORDER BY database_name, schema_name, day_utc";

    /// <summary>The procedure stats collector's runs, from <see cref="DarlingPerfCastTenantReader.CollectorFactsSql"/>.</summary>
    public static readonly string CollectorFactsSql = DarlingPerfCastTenantReader.CollectorFactsSql.Replace(
        "l.collector_name = 'query_stats'", "l.collector_name = 'procedure_stats'", StringComparison.Ordinal);

    /// <summary>Reads one server's schema inputs over (<paramref name="asOfUtc"/> minus <paramref name="lookback"/>,
    /// <paramref name="asOfUtc"/>], routed on the store's cached rollup coverage. The whole read stops at <paramref name="deadline"/> and
    /// throws <see cref="TimeoutException"/> naming it.</summary>
    public static Task<PerfCastSchemaRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, TimeSpan lookback, DateTime asOfUtc, TimeSpan deadline, CancellationToken cancellationToken) =>
        ReadAsync(postgres, serverId, lookback, asOfUtc, deadline,
            async (p, ct) => (await ComposeStoreAvailability.GetRollupsAsync(p, ct)).Coverage, cancellationToken);

    /// <summary><see cref="ReadAsync(NpgsqlDataSource, int, TimeSpan, DateTime, TimeSpan, CancellationToken)"/> routed on the coverage
    /// <paramref name="coverageOf"/> answers.</summary>
    internal static async Task<PerfCastSchemaRead> ReadAsync(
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
            // Four reads, each on its own pooled connection: module CPU, statement CPU, schema sizes and the collector's runs.
            var procedureRead = ReadProcedureCpuAsync(postgres, serverId, start, end, timeoutSeconds, coverageOf, ct);
            var statementRead = DarlingPerfCastTenantReader.ReadCpuAsync(postgres, serverId, start, end, timeoutSeconds, coverageOf, ct);
            var sizeRead = ReadSizesAsync(postgres, serverId, end, timeoutSeconds, ct);
            // The procedure stats collector reads at most its own MaxCandidateRows a run, not the query stats collector's.
            var runsRead = DarlingPerfCastTenantReader.ReadRunsAsync(postgres, CollectorFactsSql, CandidateCap, serverId, start, end, timeoutSeconds, ct);
            await Task.WhenAll(procedureRead, statementRead, sizeRead, runsRead);
            var (sizeRows, newestRun) = await sizeRead;
            return Assemble(start, end, await procedureRead, await statementRead, sizeRows, await runsRead) with { NewestIndexRunUtc = newestRun };
        }
        catch (OperationCanceledException) when (deadlineSource.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The PerfCast schema read ran past its {deadline.TotalSeconds:0.#} s deadline.");
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The PerfCast schema read ran past its {deadline.TotalSeconds:0.#} s deadline.", ex);
        }
    }

    /// <summary>One (database, schema, hour) row of the module CPU read.</summary>
    internal sealed record SchemaCpuRow(string DatabaseName, string SchemaName, DateTime HourUtc, double? CpuMs, long BaselineRows, long NegativeRows, int? MaxIntervalSeconds);

    internal sealed record ProcedureCpuRead(IReadOnlyList<SchemaCpuRow> Rows, string Source, int RawHours, int RollupHours, IReadOnlyList<DateTime> LegacyHourlyHoursUtc);

    /// <summary>One (database, schema, day) row of the size read.</summary>
    internal sealed record SizeRow(string DatabaseName, string SchemaName, DateTime DayUtc, double ReservedMb, double UsedMb, DateTime? NewestRunUtc);

    private static async Task<ProcedureCpuRead> ReadProcedureCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int timeoutSeconds,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationToken ct)
    {
        var rollup = TimescaleSupport.ProcedureStatsIoHourlyView;
        var legacy = TimescaleSupport.ProcedureStatsHourlyView;
        var coverage = await coverageOf(postgres, ct);
        var (measured, plan) = PerfCastConsumerReader.PlanHourly(coverage, legacy, start, end);
        var windowHours = DarlingPerfCastTenantReader.HoursOf(start, end).Count;
        if (plan is not null)
        {
            var relations = DarlingPerfCastTenantReader.RelationsOf(plan.Relation);
            var readsLegacy = relations.Contains(legacy, StringComparer.Ordinal);
            var stitchFloor = readsLegacy && relations.Count > 1 ? coverage.StitchFloor(legacy, RollupCoverage.StitchTier.Hourly, start) : null;
            var rows = await ReadRowsAsync(
                postgres, StitchedCpuSql.Replace(RollupPlaceholder, plan.Relation, StringComparison.Ordinal)
                    .Replace(MeasuredPlaceholder, MeasuredRowsOf(readsLegacy, stitchFloor), StringComparison.Ordinal),
                serverId, start, end, timeoutSeconds, ct, plan.From, plan.To, stitchFloor);
            var rollupHours = new List<DateTime>();
            for (var hour = plan.From; hour < plan.To; hour = hour.AddHours(1))
            {
                rollupHours.Add(DateTime.SpecifyKind(hour, DateTimeKind.Utc));
            }

            var legacyHours = new List<DateTime>();
            if (readsLegacy)
            {
                legacyHours.AddRange(rollupHours.Where(h => stitchFloor is not DateTime b || h < DateTime.SpecifyKind(b, DateTimeKind.Utc)));
            }

            return new ProcedureCpuRead(rows, "procedure_stats+" + string.Join("+", relations), windowHours - rollupHours.Count, rollupHours.Count, legacyHours);
        }

        if (!measured)
        {
            await using var probe = postgres.CreateCommand("SELECT to_regclass($1) IS NOT NULL");
            probe.CommandTimeout = timeoutSeconds;
            probe.Parameters.AddWithValue("collect." + rollup);
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                // Buckets [start, the hour of end): as_of's own hour is never read from a bucket that holds CPU stamped after as_of.
                var bucketEnd = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Unspecified);
                var rows = await ReadRowsAsync(
                    postgres, RollupCpuSql.Replace(RollupPlaceholder, $"collect.{rollup} AS f", StringComparison.Ordinal)
                        .Replace(MeasuredPlaceholder, MeasuredRowsOf(false, null), StringComparison.Ordinal), serverId, start, bucketEnd, timeoutSeconds, ct);
                var served = DarlingPerfCastTenantReader.HoursOf(start, end).Count(h => h >= start && h < bucketEnd);
                return new ProcedureCpuRead(rows, rollup, 0, served, []);
            }
        }

        var raw = await ReadRowsAsync(postgres, RawCpuSql, serverId, start, end, timeoutSeconds, ct);
        return new ProcedureCpuRead(raw, "procedure_stats", windowHours, 0, []);
    }

    /// <summary>The rollup arm's predicate for a rollup row built from measured rows only (#10998): every row of the interval and io hourlies,
    /// none of the legacy hourly's, which serves the buckets below <paramref name="stitchFloor"/> when it is stitched and every bucket when
    /// it is read alone. #11019: the floor is bound as $6, a timestamptz, and read back as the UTC wall time the buckets are keyed by, so
    /// the predicate does not depend on the session's time zone.</summary>
    private static string MeasuredRowsOf(bool readsLegacy, DateTime? stitchFloor) =>
        !readsLegacy ? "true"
        : stitchFloor is DateTime ? $"f.bucket >= ({StitchFloorParameter}::timestamptz AT TIME ZONE 'UTC')"
        : "false";

    /// <summary>The stitch floor's parameter in <see cref="MeasuredRowsOf"/>, after the window ($2, $3) and the rollup buckets ($4, $5).</summary>
    private const string StitchFloorParameter = "$6";

    private static async Task<List<SchemaCpuRow>> ReadRowsAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, int timeoutSeconds, CancellationToken ct,
        DateTime? rollupFrom = null, DateTime? rollupTo = null, DateTime? stitchFloor = null)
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
            if (stitchFloor is DateTime floor)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = DateTime.SpecifyKind(floor, DateTimeKind.Utc), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz });
            }
        }

        var rows = new List<SchemaCpuRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new SchemaCpuRow(
                reader.GetString(0),
                reader.GetString(1),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.GetInt64(4),
                reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6)));
        }

        return rows;
    }

    /// <summary>$1 server_id, $2 the size window's start: the newest index_object_stats row at or before it, on V142's (server_id,
    /// collection_time DESC) index. Read only when the size window holds no row (#10942). It reads only before the window (#10967), so
    /// a collector run committed in the window after the window's read is not reported beside that read's empty sizes.</summary>
    public const string NewestIndexRunSql = @"
SELECT s.collection_time
FROM collect.index_object_stats AS s
WHERE s.server_id = $1
AND   s.collection_time <= $2
ORDER BY s.collection_time DESC
LIMIT 1";

    /// <summary>The size rows (<see cref="ReadSizeRowsAsync"/>) and the newest index run at or before <paramref name="end"/>: the window's
    /// newest, else (#10942) the newest row before the window, so a collector that stopped more than <see cref="SizeWindowDays"/> days
    /// before as_of still shows when it last ran. Null when the server has no index row at or before as_of. <paramref name="afterWindowRead"/>,
    /// when set, runs between the two reads.</summary>
    internal static async Task<(List<SizeRow> Rows, DateTime? NewestRunUtc)> ReadSizesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime end, int timeoutSeconds, CancellationToken ct, Func<CancellationToken, Task>? afterWindowRead = null)
    {
        var rows = await ReadSizeRowsAsync(postgres, serverId, end, timeoutSeconds, ct);
        if (rows.Select(r => r.NewestRunUtc).FirstOrDefault(r => r.HasValue) is { } inWindow)
        {
            return (rows, inWindow);
        }

        if (afterWindowRead is not null)
        {
            await afterWindowRead(ct);
        }

        await using var command = postgres.CreateCommand(NewestIndexRunSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(end.AddDays(-SizeWindowDays));
        return (rows, await command.ExecuteScalarAsync(ct) is DateTime newest ? (DateTime?)DateTime.SpecifyKind(newest, DateTimeKind.Utc) : null);
    }

    /// <summary>The size rows over (<paramref name="end"/> minus <see cref="SizeWindowDays"/> days, <paramref name="end"/>].</summary>
    internal static async Task<List<SizeRow>> ReadSizeRowsAsync(NpgsqlDataSource postgres, int serverId, DateTime end, int timeoutSeconds, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(SizeSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(end.AddDays(-SizeWindowDays));
        command.Parameters.AddWithValue(end);
        var rows = new List<SizeRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new SizeRow(
                reader.GetString(0),
                reader.GetString(1),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
                reader.GetDouble(3),
                reader.GetDouble(4),
                reader.IsDBNull(5) ? null : DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc)));
        }

        return rows;
    }

    /// <summary>
    /// Each schema's size now (its latest day's sums) and its growth (the slope of the daily used size over the
    /// <see cref="StorageHeadroomProjection.ShortLineDays"/> days before as_of, null under <see cref="MinGrowthSamples"/> days). A schema
    /// with no day in the <see cref="StorageHeadroomProjection.RecentSampleDays"/> days before as_of is left out and named.
    /// </summary>
    internal static (List<PerfCastSchemaSize> Sizes, List<string> LeftOut) SizesOf(IReadOnlyList<SizeRow> rows, DateTime asOfUtc)
    {
        var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Utc);
        var recentFrom = asOf.AddDays(-StorageHeadroomProjection.RecentSampleDays);
        var lineFrom = asOf.AddDays(-StorageHeadroomProjection.ShortLineDays);
        var sizes = new List<PerfCastSchemaSize>();
        var leftOut = new List<string>();
        foreach (var g in rows.GroupBy(r => (r.DatabaseName, r.SchemaName)).OrderBy(g => g.Key.DatabaseName, StringComparer.Ordinal).ThenBy(g => g.Key.SchemaName, StringComparer.Ordinal))
        {
            var days = g.OrderBy(r => r.DayUtc).ToList();
            var latest = days[^1];
            // A day is stamped at its start, so the latest day counts as recent when any of it is inside the recent days.
            if (latest.DayUtc.AddDays(1) <= recentFrom)
            {
                leftOut.Add(g.Key.DatabaseName + "." + g.Key.SchemaName);
                continue;
            }

            // The days the 14 days before as_of touch, the newest 14 of them: a mid-day as_of touches 15 UTC days.
            var line = days.Where(d => d.DayUtc >= lineFrom.Date).TakeLast(StorageHeadroomProjection.ShortLineDays).ToList();
            double? slope = line.Count >= MinGrowthSamples ? Slope(line.Select(d => ((d.DayUtc - asOf).TotalDays, d.UsedMb)).ToList()) : null;
            sizes.Add(new PerfCastSchemaSize(
                g.Key.DatabaseName, g.Key.SchemaName, latest.ReservedMb * BytesPerMb, latest.UsedMb * BytesPerMb,
                slope * BytesPerMb, line.Count, latest.DayUtc));
        }

        return (sizes, leftOut);
    }

    /// <summary>The least-squares slope of y on x, null with no spread in x.</summary>
    private static double? Slope(List<(double X, double Y)> points)
    {
        double mx = points.Average(p => p.X);
        double my = points.Average(p => p.Y);
        double sxx = points.Sum(p => (p.X - mx) * (p.X - mx));
        return sxx > 0 ? points.Sum(p => (p.X - mx) * (p.Y - my)) / sxx : null;
    }

    internal static PerfCastSchemaRead Assemble(
        DateTime start, DateTime end, ProcedureCpuRead procedure, DarlingPerfCastTenantReader.CpuRead statement,
        IReadOnlyList<SizeRow> sizeRows, DarlingPerfCastTenantReader.RunFacts runs)
    {
        var hours = DarlingPerfCastTenantReader.HoursOf(start, end);
        var index = new Dictionary<DateTime, int>(hours.Count);
        for (var i = 0; i < hours.Count; i++)
        {
            index[hours[i]] = i;
        }

        var (sizes, leftOut) = SizesOf(sizeRows, DateTime.SpecifyKind(end, DateTimeKind.Utc));
        /* #10967: a schema is keyed by a counted CPU hour or a size. Its baseline rows (a sample interval of 0) and negative deltas count
           no CPU, so a schema with only those and no size is no unit: it would be a tenant with neither measured CPU nor size. They
           still count in the collector facts below. */
        var keys = procedure.Rows.Where(r => r.CpuMs.HasValue && index.ContainsKey(r.HourUtc)).Select(r => (r.DatabaseName, r.SchemaName))
            .Concat(sizes.Select(s => (s.DatabaseName, s.SchemaName)))
            .Distinct()
            .OrderBy(k => k.DatabaseName, StringComparer.Ordinal).ThenBy(k => k.SchemaName, StringComparer.Ordinal)
            .ToList();
        var cpu = keys.ToDictionary(k => k, _ => new double?[hours.Count]);
        foreach (var row in procedure.Rows)
        {
            if (row.CpuMs is double ms && index.TryGetValue(row.HourUtc, out var i))
            {
                cpu[(row.DatabaseName, row.SchemaName)][i] = ms;
            }
        }

        // The statement CPU per hour over every database, the unnamed CPU too: the #10528 CPU tied to databases.
        var statementCpu = new double?[hours.Count];
        foreach (var row in statement.Rows)
        {
            if (row.CpuMs is double ms && index.TryGetValue(row.HourUtc, out var i))
            {
                statementCpu[i] = (statementCpu[i] ?? 0) + ms;
            }
        }

        var rows = procedure.Rows;
        var facts = new PerfCastTenantCollectorFacts(
            rows.Sum(r => r.BaselineRows),
            rows.Sum(r => r.NegativeRows),
            rows.Where(r => r.MaxIntervalSeconds > DarlingPerfCastTenantReader.GapIntervalSeconds).Select(r => r.HourUtc).Distinct().OrderBy(h => h).ToList(),
            rows.Where(r => r.DatabaseName.Length == 0 && r.CpuMs.HasValue).Sum(r => r.CpuMs!.Value),
            procedure.RawHours,
            procedure.RollupHours,
            runs.ExcludedDatabases,
            runs.RunsCut,
            runs.RowsCut,
            runs.RunsAtCap,
            runs.RunsWithoutDrain,
            procedure.LegacyHourlyHoursUtc);

        return new PerfCastSchemaRead(
            hours,
            keys.Select(k => new PerfCastSchemaCpu(k.DatabaseName, k.SchemaName, cpu[k])).ToList(),
            sizes,
            statementCpu,
            facts,
            procedure.Source,
            statement.Source)
        {
            NewestIndexRunUtc = sizeRows.Select(r => r.NewestRunUtc).FirstOrDefault(r => r.HasValue),
            SchemasWithoutRecentSample = leftOut,
            // A procedure row that counts no CPU makes no unit, and still shows its database is collected.
            ObservedDatabases = sizeRows.Select(r => r.DatabaseName)
                .Concat(procedure.Rows.Select(r => r.DatabaseName).Where(n => n.Length > 0))
                .Distinct(StringComparer.Ordinal)
                .OrderBy(n => n, StringComparer.Ordinal)
                .ToList(),
        };
    }
}
