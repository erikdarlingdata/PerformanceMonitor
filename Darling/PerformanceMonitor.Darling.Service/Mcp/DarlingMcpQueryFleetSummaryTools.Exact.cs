/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/* #13108: each server's exact Query Store totals below the raw tail. The rollup says which databases a server has and how to split the total. */
public sealed partial class DarlingMcpQueryFleetSummaryTools
{
    /// <summary>The seconds of the read's one deadline the exact totals may use. Past them the answer is the rollup's, with its note.
    /// The clock is read between statements, so a server's validity gate, which can run several under one limit, may go past it.</summary>
    internal const int ExactReadSeconds = McpCommandDeadlines.ReadSeconds / 3;

    internal const string RollupCountingNote =
        "Some hours of the Query Store source come from the hourly rollup, where an interval collected across an hour boundary counts in both hours, so totals can be too high.";

    internal const string SplitEstimateNote =
        "Where the statement runs in several databases of one server, the hours read from the exact tables are split between them by the rollup's shares, so each database's figure is an estimate.";

    internal const string ExactHoursNote =
        "In the hours read from the exact tables an interval counts in the hour of its last collection, so one still being collected when this window ended is not in those hours.";

    private const string QueryStoreExactSavepoint = "query_store_exact";

    private const int ExactArrayFirst = QueryStoreMidRestTailArrayFirst + 7;

    /// <summary>What the exact tables answer: the (hour, server) and (day, server) pairs they replace in the rollup's hourly and daily arms, each server's
    /// total over those pairs, and the servers whose last rollup hour or day is one of them.</summary>
    internal sealed record ExactTotals(
        List<(DateTime Hour, int ServerId)> Hours, List<(DateTime Day, int ServerId)> Days,
        List<(int ServerId, long Executions, long CpuUs, long ElapsedUs)> Totals, int[] StraddleServers)
    {
        /// <summary>Binds the eight arrays of <see cref="BuildQueryStoreExactRestSql"/> that follow the tail's seven.</summary>
        internal void Bind(NpgsqlCommand command)
        {
            AddArray(command, NpgsqlDbType.Timestamp, Hours.Select(h => h.Hour).ToArray());
            AddArray(command, NpgsqlDbType.Integer, Hours.Select(h => h.ServerId).ToArray());
            AddArray(command, NpgsqlDbType.Timestamp, Days.Select(d => d.Day).ToArray());
            AddArray(command, NpgsqlDbType.Integer, Days.Select(d => d.ServerId).ToArray());
            AddArray(command, NpgsqlDbType.Integer, Totals.Select(t => t.ServerId).ToArray());
            AddArray(command, NpgsqlDbType.Bigint, Totals.Select(t => t.Executions).ToArray());
            AddArray(command, NpgsqlDbType.Bigint, Totals.Select(t => t.CpuUs).ToArray());
            AddArray(command, NpgsqlDbType.Bigint, Totals.Select(t => t.ElapsedUs).ToArray());
        }
    }

    private static void AddArray(NpgsqlCommand command, NpgsqlDbType type, Array value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | type, Value = value });

    /// <summary>The note on how the Query Store figures were counted, or null when every one is exact.</summary>
    internal static string? QueryStoreCountingNote(IReadOnlyCollection<FleetRow> rows, DateTime windowEnd, DateTime rawFrom)
    {
        var notes = new List<string>();
        /* A statement that does not say read every hour below the raw tail from the rollup. */
        if (rows.Any(r => r.FromRollup ?? r.First < rawFrom))
        {
            notes.Add(RollupCountingNote);
        }

        if (rows.Any(r => r.SplitEstimated))
        {
            notes.Add(SplitEstimateNote);
        }

        if (windowEnd <= rawFrom && rows.Any(r => r.FromRollup is not null))
        {
            notes.Add(ExactHoursNote);
        }

        return notes.Count == 0 ? null : string.Join(" ", notes);
    }

    /// <summary>
    /// The servers the rollup has the statement on and the first and last bucket of each, over the hours the rest statement reads from it. Only those servers
    /// and hours are worth an exact read. $1 query_hash, $2 start, $3 end, $4 server allowlist, $5 and $6 the days the daily rollup serves.
    /// </summary>
    internal static string BuildQueryStorePresenceSql(bool mid)
    {
        static string Hourly(string from, string to) => $"""
            SELECT f.server_id, MIN(f.bucket) AS first_at, MAX(f.bucket) AS last_at
            FROM {TimescaleSupport.QueryStoreStatsCorrectedHourlyView} AS f
            WHERE f.query_hash = $1 AND f.bucket >= {from} AND f.bucket < {to}
            GROUP BY f.server_id
            """;
        var daily = $"""
            SELECT d.server_id, MIN(d.bucket) AS first_at, MAX(d.bucket) AS last_at
            FROM {TimescaleSupport.QueryStoreStatsCorrectedDailyView} AS d
            WHERE d.query_hash = $1 AND d.bucket >= $5 AND d.bucket < $6
            GROUP BY d.server_id
            """;
        var arms = mid ? string.Join("\nUNION ALL\n", Hourly("$2", "$5"), daily, Hourly("$6", "$3")) : Hourly("$2", "$3");
        return $"""
            SELECT u.server_id, MIN(u.first_at), MAX(u.last_at)
            FROM
            (
            {arms}
            ) AS u
            WHERE ($4::integer[] IS NULL OR u.server_id = ANY($4))
            GROUP BY u.server_id
            """;
    }

    /// <summary>
    /// Each server's total over the exact pairs. $1 query_hash, $2/$3 the (hour, server) pairs, $4/$5 the (day, server) pairs, $6 the hours, $7 the days.
    /// <para>Each hour or day is one probe of the (hour or day, query_hash) index, on every PostgreSQL version. The rows meet their pairs after they are
    /// grouped: a join to the pairs first would let the planner probe once per server.</para>
    /// </summary>
    internal static string BuildQueryStoreExactTotalsSql(bool hours, bool days)
    {
        static string Arm(string table, string column, string values, string pairs) => $"""
            SELECT g.server_id, g.executions, g.cpu_us, g.elapsed_us
            FROM
            (
                SELECT t.{column} AS at, t.server_id, SUM(t.ec_sum) AS executions, SUM(t.cpu_wsum) AS cpu_us, SUM(t.dur_wsum) AS elapsed_us
                FROM {table} AS t
                WHERE t.{column} = ANY({values}::timestamp[])
                AND   t.query_hash = $1
                GROUP BY t.{column}, t.server_id
            ) AS g
            JOIN unnest({pairs}) AS p(at, server_id) ON p.at = g.at AND p.server_id = g.server_id
            """;

        var arms = new List<string>();
        if (hours)
        {
            arms.Add(Arm("collect.query_store_hash_hourly", "hour", "$6", "$2::timestamp[], $3::integer[]"));
        }

        if (days)
        {
            arms.Add(Arm(QueryStoreHashDaily.Table, "day", "$7", "$4::timestamp[], $5::integer[]"));
        }

        return new StringBuilder()
            .Append("SELECT u.server_id, COALESCE(SUM(u.executions), 0)::bigint, COALESCE(SUM(u.cpu_us), 0)::bigint, COALESCE(SUM(u.elapsed_us), 0)::bigint\nFROM\n(\n")
            .Append(string.Join("\nUNION ALL\n", arms))
            .Append("\n) AS u\nGROUP BY u.server_id")
            .ToString();
    }

    /// <summary>
    /// The exact totals of the hours below <paramref name="rawFrom"/>, on the read's own snapshot, or null when the exact tables can answer none of them.
    /// Validity is the tag roll-up's: the interval table's gate (<see cref="QueryStoreIntervalWide.ResolveReadAsync"/>), then
    /// <see cref="QueryTagRollupHashRoute.ExactPairsAsync"/>.
    /// <para>A table without its (hour or day, query_hash) index is not read, because one statement would read all of its rows. The background step builds both.</para>
    /// <para>It runs in a savepoint under <paramref name="readSeconds"/>. A read that runs out of time leaves the rollup's answer, never an error.</para>
    /// </summary>
    internal static async Task<ExactTotals?> ReadExactTotalsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string hash, DateTime start, DateTime windowEnd, DateTime rawFrom, DailyMidPlan? mid,
        Stopwatch readClock, double readSeconds, CancellationToken cancellationToken)
    {
        /* The rollup's arms take every bucket that begins before the window end, so the last hour is whole here too. */
        var end = QueryTagRollupHashRoute.CeilHour(windowEnd < rawFrom ? windowEnd : rawFrom);
        await transaction.SaveAsync(QueryStoreExactSavepoint, cancellationToken);
        ExactTotals? exact;
        try
        {
            exact = await ReadExactTotalsCoreAsync(connection, transaction, hash, start, end, windowEnd, rawFrom, mid, readClock, readSeconds, cancellationToken);
        }
        catch (PostgresException ex) when (!cancellationToken.IsCancellationRequested
            && ex.SqlState is PostgresErrorCodes.QueryCanceled or PostgresErrorCodes.InFailedSqlTransaction or PostgresErrorCodes.UndefinedTable)
        {
            exact = null;
        }

        /* Also undoes the statement timeout. */
        await transaction.RollbackAsync(QueryStoreExactSavepoint, cancellationToken);
        return exact;
    }

    private static async Task<ExactTotals?> ReadExactTotalsCoreAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string hash, DateTime start, DateTime end, DateTime windowEnd, DateTime rawFrom, DailyMidPlan? mid,
        Stopwatch readClock, double readSeconds, CancellationToken cancellationToken)
    {
        async Task<bool> TimeLeftAsync()
        {
            var left = readSeconds - readClock.Elapsed.TotalSeconds;
            if (left <= 0)
            {
                return false;
            }

            await using var limit = SnapshotCommand(
                "SET LOCAL statement_timeout = " + ((int)Math.Ceiling(left * 1000)).ToString(CultureInfo.InvariantCulture), connection, transaction);
            await limit.ExecuteNonQueryAsync(cancellationToken);
            return true;
        }

        if (!await TimeLeftAsync())
        {
            return null;
        }

        var hoursIndexed = await QueryStoreBackgroundIndexes.IsBuiltAsync(
            connection, transaction, QueryStoreBackgroundIndexes.HashHourlyHourHash, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var daysIndexed = await QueryStoreBackgroundIndexes.IsBuiltAsync(
            connection, transaction, QueryStoreBackgroundIndexes.HashDailyDayHash, McpCommandDeadlines.ReadSeconds, cancellationToken);
        if (!hoursIndexed && !daysIndexed)
        {
            return null;
        }

        var firsts = new Dictionary<int, DateTime>();
        var lasts = new Dictionary<int, DateTime>();
        await using (var presence = SnapshotCommand(BuildQueryStorePresenceSql(mid is not null), connection, transaction))
        {
            DarlingMcpReadParameters.AddText(presence, hash);
            DarlingMcpReadParameters.AddTimestamp(presence, start);
            DarlingMcpReadParameters.AddTimestamp(presence, end);
            presence.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Integer, (object?)DarlingServerResolver.WebAllowedServerIds?.ToArray() ?? DBNull.Value);
            if (mid is not null)
            {
                DarlingMcpReadParameters.AddTimestamp(presence, mid.DStart);
                DarlingMcpReadParameters.AddTimestamp(presence, mid.DEnd);
            }

            await using var reader = await presence.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                firsts[reader.GetInt32(0)] = reader.GetDateTime(1);
                lasts[reader.GetInt32(0)] = reader.GetDateTime(2);
            }
        }

        var allowed = new Dictionary<int, DateTime>();
        var storeWide = new QueryStoreIntervalWide.StoreWideInputsCache();
        storeWide.ReadTableFloorsTogether(firsts.Keys.ToArray(), inTransaction: true);
        foreach (var (serverId, first) in firsts)
        {
            if (!await TimeLeftAsync())
            {
                return null;
            }

            var gate = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, start, end, literalWindowEnd: null, minWindow: TimeSpan.Zero, ExactReadSeconds, logger: null,
                QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, storeWide);
            if (gate.UseTable && gate.ReadStart < end)
            {
                /* From the midnight before the first sighting, so that day can still be read as a day. */
                allowed[serverId] = gate.ReadStart > first.Date ? gate.ReadStart : first.Date;
            }
        }

        if (allowed.Count == 0 || !await TimeLeftAsync())
        {
            return null;
        }

        var plan = await QueryTagRollupHashRoute.ExactPairsAsync(connection, allowed, end, McpCommandDeadlines.ReadSeconds, cancellationToken, TimeLeftAsync, readDays: daysIndexed);
        if (plan is null)
        {
            return null;
        }

        /* A day the daily rollup serves is one row per database, so it is exact as a whole day or not at all. */
        bool InMid(DateTime at) => mid is not null && at >= mid.DStart && at < mid.DEnd;
        plan = plan with
        {
            TablePairs = hoursIndexed ? plan.TablePairs.Where(p => !InMid(p.Hour)).ToList() : [],
        };
        if (!plan.ReadsHashTables || !await TimeLeftAsync())
        {
            return null;
        }

        var totals = await ReadExactSumsAsync(connection, transaction, hash, plan, cancellationToken);

        /* The hourly arms join whole hours, so a day outside the daily arm is its 24 hours there. */
        var hours = plan.TablePairs
            .Concat(plan.DayPairs.Where(d => !InMid(d.Day)).SelectMany(d => Enumerable.Range(0, QueryStoreDayBuilder.HoursPerDay).Select(h => (Hour: d.Day.AddHours(h), d.ServerId))))
            .ToList();
        var days = plan.DayPairs.Where(d => InMid(d.Day)).ToList();
        /* After its last rollup bucket nothing below the tail can count the server's intervals, so an exact one leaves the open ones to the tail. */
        var straddle = windowEnd > rawFrom
            ? hours.Concat(days).Where(p => lasts[p.ServerId] == p.Item1).Select(p => p.ServerId).Distinct().ToArray()
            : [];
        return new ExactTotals(hours, days, totals, straddle);
    }

    private static async Task<List<(int ServerId, long Executions, long CpuUs, long ElapsedUs)>> ReadExactSumsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string hash, QueryTagRollupHashRoute.Plan plan, CancellationToken cancellationToken)
    {
        await using var command = SnapshotCommand(BuildQueryStoreExactTotalsSql(plan.TablePairs.Count > 0, plan.UsesDays), connection, transaction);
        DarlingMcpReadParameters.AddText(command, hash);
        AddArray(command, NpgsqlDbType.Timestamp, plan.TablePairs.Select(p => p.Hour).ToArray());
        AddArray(command, NpgsqlDbType.Integer, plan.TablePairs.Select(p => p.ServerId).ToArray());
        AddArray(command, NpgsqlDbType.Timestamp, plan.DayPairs.Select(p => p.Day).ToArray());
        AddArray(command, NpgsqlDbType.Integer, plan.DayPairs.Select(p => p.ServerId).ToArray());
        AddArray(command, NpgsqlDbType.Timestamp, plan.TablePairs.Select(p => p.Hour).Distinct().ToArray());
        AddArray(command, NpgsqlDbType.Timestamp, plan.DayPairs.Select(p => p.Day).Distinct().ToArray());

        var totals = new List<(int, long, long, long)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            totals.Add((reader.GetInt32(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3)));
        }

        return totals;
    }

    /// <summary>
    /// The rest statement when exact totals serve part of the window (#13108): <see cref="BuildQueryStoreMidSql"/>'s arms and probes, with $9 to $15 the
    /// raw tail's rows and $16 to $23 <see cref="ExactTotals.Bind"/>'s arrays. <c>roll_</c> is the rollup outside the exact pairs, <c>cov_</c> inside
    /// them, <c>add_</c> what counts as it is (roll and tail), <c>w_</c> the weight a database has in its server's exact total.
    /// <para>Each share is the difference of two rounded running totals and the last running total is the exact one, so the shares add up to it.
    /// A server whose exact pairs hold no rollup figure is split by the rollup's other hours, then evenly.</para>
    /// <para>Two more columns than the other fleet statements: whether the row holds rollup figures, and whether its share is an estimate.</para>
    /// </summary>
    internal static string BuildQueryStoreExactRestSql(bool mid)
    {
        string P(int offset) => "$" + (ExactArrayFirst + offset).ToString(CultureInfo.InvariantCulture);
        var hourlyRelation = $"{TimescaleSupport.QueryStoreStatsCorrectedHourlyView} AS f";
        string HourlyArm(string part, string bounds) => $"""
            SELECT '{part}' AS part, f.server_id, f.database_name, c.at IS NOT NULL AS covered,
                   SUM(f.execution_count_sum)::double precision AS ec, SUM(f.cpu_us_weighted_sum) AS cpu, SUM(f.duration_us_weighted_sum) AS dur,
                   MIN(f.bucket) AS first_hour, MAX(f.bucket) AS last_hour, NULL::timestamp AS first_day, NULL::timestamp AS last_day
            FROM {hourlyRelation}
            LEFT JOIN unnest({P(0)}::timestamp[], {P(1)}::integer[]) AS c(at, server_id) ON c.at = f.bucket AND c.server_id = f.server_id
            WHERE f.query_hash = $1 AND {bounds}
            GROUP BY f.server_id, f.database_name, c.at IS NOT NULL
            """;
        var arms = new List<string>();
        if (mid)
        {
            arms.Add(HourlyArm("s", "f.bucket >= $2 AND f.bucket < $7"));
            arms.Add($"""
                SELECT 'm', d.server_id, d.database_name, c.at IS NOT NULL,
                       SUM(d.execution_count_sum)::double precision, SUM(d.cpu_us_weighted_sum), SUM(d.duration_us_weighted_sum),
                       NULL::timestamp, NULL::timestamp, MIN(d.bucket), MAX(d.bucket)
                FROM {TimescaleSupport.QueryStoreStatsCorrectedDailyView} AS d
                LEFT JOIN unnest({P(2)}::timestamp[], {P(3)}::integer[]) AS c(at, server_id) ON c.at = d.bucket AND c.server_id = d.server_id
                WHERE d.query_hash = $1 AND d.bucket >= $7 AND d.bucket < $8
                GROUP BY d.server_id, d.database_name, c.at IS NOT NULL
                """);
        }

        arms.Add(HourlyArm("e", "f.bucket >= $8 AND f.bucket < $3 AND f.bucket < $4"));
        arms.Add("SELECT 't', server_id, database_name, false, executions, cpu_us, elapsed_us, first_hour, last_hour, NULL::timestamp, NULL::timestamp FROM tail");

        string[] measures = ["ec", "cpu", "dur"];
        string Each(Func<string, string> column) => string.Join(",\n               ", measures.Select(column));

        string Probe(string alias, string day, string edge, string order) => $"""
            LEFT JOIN LATERAL
            (
                SELECT f.bucket FROM {hourlyRelation}
                WHERE l.{day} IS NOT NULL AND NOT l.{edge}
                AND   f.query_hash = $1 AND f.server_id = l.server_id AND f.database_name IS NOT DISTINCT FROM l.database_name
                AND   f.bucket >= l.{day} AND f.bucket < l.{day} + interval '1 day'
                AND   f.bucket >= $7 AND f.bucket < $8
                ORDER BY f.bucket{order} LIMIT 1
            ) AS {alias} ON true
            """;
        var probes = mid ? Probe("fh", "first_day", "in_start", "") + "\n" + Probe("lh", "last_day", "in_end", " DESC") : "";
        var firstHour = mid ? "LEAST(l.first_hour, fh.bucket)" : "l.first_hour";
        var lastHour = mid ? "GREATEST(l.last_hour, lh.bucket)" : "l.last_hour";

        return $"""
        WITH {QueryStoreTailFromArrays(QueryStoreMidRestTailArrayFirst)}
        exact AS
        (
            SELECT x.server_id, x.ec, x.cpu, x.dur
            FROM unnest({P(4)}::integer[], {P(5)}::bigint[], {P(6)}::bigint[], {P(7)}::bigint[]) AS x(server_id, ec, cpu, dur)
        ),
        pairs AS
        (
            SELECT server_id, database_name,
               {Each(m => $"COALESCE(SUM({m}) FILTER (WHERE covered), 0) AS cov_{m}, COALESCE(SUM({m}) FILTER (WHERE NOT covered AND part <> 't'), 0) AS roll_{m}, COALESCE(SUM({m}) FILTER (WHERE NOT covered), 0)::bigint AS add_{m}")},
               MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour, MIN(first_day) AS first_day, MAX(last_day) AS last_day,
               bool_or(part = 's') AS in_start, bool_or(part = 'e') AS in_end, bool_or(part <> 't') AS in_rollup,
               bool_or(NOT covered AND part <> 't') AS from_rollup
            FROM
            (
            {string.Join("\nUNION ALL\n", arms)}
            ) AS u
            GROUP BY server_id, database_name
        ),
        weighed AS
        (
            SELECT p.*,
               {Each(m => $"x.{m} AS total_{m}, CASE WHEN SUM(p.cov_{m}) OVER s > 0 THEN p.cov_{m} WHEN SUM(p.roll_{m}) OVER s > 0 THEN p.roll_{m} ELSE p.in_rollup::integer END AS w_{m}")}
            FROM pairs AS p
            LEFT JOIN exact AS x ON x.server_id = p.server_id
            WINDOW s AS (PARTITION BY p.server_id)
        ),
        ran AS
        (
            SELECT w.*,
               {Each(m => $"CASE WHEN ROW_NUMBER() OVER o_{m} = COUNT(*) OVER s THEN total_{m} ELSE LEAST(total_{m}, round(total_{m} * (SUM(w_{m}) OVER o_{m} / NULLIF(SUM(w_{m}) OVER s, 0)))::bigint) END AS run_{m}")},
               (total_ec > 0 OR total_cpu > 0 OR total_dur > 0) AND GREATEST(w_ec, w_cpu, w_dur) > 0
                   AND COUNT(*) FILTER (WHERE GREATEST(w_ec, w_cpu, w_dur) > 0) OVER s > 1 AS split_estimated
            FROM weighed AS w
            WINDOW s AS (PARTITION BY server_id),
               {Each(m => $"o_{m} AS (PARTITION BY server_id ORDER BY w_{m}, database_name ROWS UNBOUNDED PRECEDING)")}
        ),
        summed AS
        (
            SELECT server_id, database_name, first_hour, last_hour, first_day, last_day, in_start, in_end, from_rollup, COALESCE(split_estimated, false) AS split_estimated,
               {Each(m => $"add_{m} + COALESCE(run_{m} - LAG(run_{m}, 1, 0::bigint) OVER (PARTITION BY server_id ORDER BY w_{m}, database_name), 0) AS {m}")}
            FROM ran
        ),
        listed AS
        (
            SELECT s.server_name, s.display_name, p.*, COUNT(*) OVER () AS pairs
            FROM summed AS p
            JOIN servers AS s ON s.server_id = p.server_id
            WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
            ORDER BY p.cpu DESC, s.server_name, p.database_name
            LIMIT $5
        )
        SELECT l.server_name, l.display_name, l.database_name, l.ec, l.cpu, l.dur,
               {firstHour} AS first_hour, {lastHour} AS last_hour, l.pairs, l.from_rollup, l.split_estimated
        FROM listed AS l
        {probes}
        ORDER BY l.cpu DESC, l.server_name, l.database_name
        """;
    }
}
