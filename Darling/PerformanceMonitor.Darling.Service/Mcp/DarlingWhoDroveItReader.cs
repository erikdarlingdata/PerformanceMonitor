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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The store reads behind the "who drove it" tools (#6072): <c>get_cpu_by_database</c>, <c>get_load_by_caller</c> and <c>get_query_pileups</c>.
/// All three are STORE-ONLY and read-only: they read what the collectors already wrote and never connect to the monitored server. Every command
/// carries <see cref="McpCommandDeadlines.ReadSeconds"/>. Windows are naive UTC, bound through <see cref="DarlingMcpReadParameters"/>.
/// </summary>
internal static class DarlingWhoDroveItReader
{
    /// <summary>One database's CPU from the statement stats, with its heaviest statement. Microseconds, as the collectors store them.</summary>
    internal sealed record DatabaseCpuRow(
        string DatabaseName, double CpuUs, double ElapsedUs, long Executions, long Statements, double ServerCpuUs,
        string? TopQueryHash, double? TopCpuUs, long? TopExecutions);

    /// <summary>One database's CPU from the procedure stats. It is the SAME work the statement stats count (a procedure's statements are in both), so it is shown beside the statement figure and never added to it.</summary>
    internal sealed record DatabaseProcedureRow(string DatabaseName, double CpuUs, long Executions, string? TopProcedure, double? TopProcedureCpuUs);

    /// <summary>
    /// CPU per database over the statement stats, grouped (database, query_hash) first and summed second, so a statement that ran
    /// under several plans is one statement. $1 server_id, $2/$3 window (naive UTC), $4 cap on databases, $5 the hourly rollup's
    /// materialisation ceiling (only when <paramref name="ceiling"/>). The server total is a window function over every database
    /// BEFORE the cap, so a share is a share of the server and not of the page.
    /// </summary>
    internal static string StatementCpuSql(bool hourly, bool ceiling, bool mid = false)
    {
        var table = hourly ? "collect.query_stats_io_hourly" : "collect.query_stats";
        var time = hourly ? "bucket" : "collection_time";
        var cpu = hourly ? "worker_time_sum" : "delta_worker_time";
        var elapsed = hourly ? "elapsed_time_sum" : "delta_elapsed_time";
        var executions = hourly ? "execution_count_sum" : "delta_execution_count";
        var lower = hourly ? ">=" : ">";
        var upper = hourly ? "<" : "<=";
        var tail = hourly
            ? (ceiling ? " AND q.bucket < $5" : string.Empty)
            : $" AND q.{TimescaleSupport.IntervalHonestSourceFilter}";
        var perHash = $"""
                SELECT COALESCE(q.database_name, '') AS database_name,
                       q.query_hash AS query_hash,
                       SUM(q.{cpu}) AS cpu_us,
                       SUM(q.{elapsed}) AS elapsed_us,
                       SUM(q.{executions}) AS executions
                FROM {table} AS q
                WHERE q.server_id = $1
                AND   q.{time} {lower} $2
                AND   q.{time} {upper} $3{tail}
                GROUP BY COALESCE(q.database_name, ''), q.query_hash
            """;
        if (mid)
        {
            /* #11775: a raw window reads the io hourly rollup for its whole hours <c>[$5, $6)</c> and the raw rows around them: the head
               (the window's start, $5) and the tail ($6, the window's end). The three ranges do not overlap and together are the raw route's
               (start, end], and the rollup sums the same deltas under the same interval-honest filter the raw arms apply. */
            perHash = $"""
                SELECT database_name, query_hash, SUM(cpu_us) AS cpu_us, SUM(elapsed_us) AS elapsed_us, SUM(executions) AS executions
                FROM (
                    SELECT COALESCE(h.database_name, '') AS database_name, h.query_hash AS query_hash,
                           SUM(h.worker_time_sum) AS cpu_us, SUM(h.elapsed_time_sum) AS elapsed_us, SUM(h.execution_count_sum) AS executions
                    FROM collect.query_stats_io_hourly AS h
                    WHERE h.server_id = $1
                    AND   h.bucket >= $5
                    AND   h.bucket < $6
                    GROUP BY COALESCE(h.database_name, ''), h.query_hash
                    UNION ALL
                    SELECT COALESCE(q.database_name, ''), q.query_hash, SUM(q.delta_worker_time), SUM(q.delta_elapsed_time), SUM(q.delta_execution_count)
                    FROM collect.query_stats AS q
                    WHERE q.server_id = $1
                    AND   q.collection_time > $2
                    AND   q.collection_time < $5
                    AND   q.{TimescaleSupport.IntervalHonestSourceFilter}
                    GROUP BY COALESCE(q.database_name, ''), q.query_hash
                    UNION ALL
                    SELECT COALESCE(q.database_name, ''), q.query_hash, SUM(q.delta_worker_time), SUM(q.delta_elapsed_time), SUM(q.delta_execution_count)
                    FROM collect.query_stats AS q
                    WHERE q.server_id = $1
                    AND   q.collection_time >= $6
                    AND   q.collection_time <= $3
                    AND   q.{TimescaleSupport.IntervalHonestSourceFilter}
                    GROUP BY COALESCE(q.database_name, ''), q.query_hash
                ) AS u
                GROUP BY database_name, query_hash
            """;
        }

        return $"""
            WITH per_hash AS (
            {perHash}
            ),
            per_db AS (
                SELECT database_name,
                       SUM(cpu_us) AS cpu_us,
                       SUM(elapsed_us) AS elapsed_us,
                       SUM(executions) AS executions,
                       COUNT(*) AS statements
                FROM per_hash
                GROUP BY database_name
            ),
            top_hash AS (
                SELECT DISTINCT ON (database_name) database_name, query_hash, cpu_us, executions
                FROM per_hash
                ORDER BY database_name, cpu_us DESC NULLS LAST, query_hash
            )
            SELECT d.database_name,
                   CAST(COALESCE(d.cpu_us, 0) AS double precision) AS cpu_us,
                   CAST(COALESCE(d.elapsed_us, 0) AS double precision) AS elapsed_us,
                   CAST(COALESCE(d.executions, 0) AS bigint) AS executions,
                   CAST(d.statements AS bigint) AS statements,
                   CAST(COALESCE(SUM(d.cpu_us) OVER (), 0) AS double precision) AS server_cpu_us,
                   t.query_hash AS top_query_hash,
                   CAST(t.cpu_us AS double precision) AS top_cpu_us,
                   CAST(t.executions AS bigint) AS top_executions
            FROM per_db AS d
            LEFT JOIN top_hash AS t ON t.database_name = d.database_name
            ORDER BY d.cpu_us DESC NULLS LAST, d.database_name
            LIMIT $4
            """;
    }

    /// <summary>
    /// CPU per database over the procedure stats, for the databases on the page ($5, <c>text[]</c>; '' is a NULL database), with each
    /// database's heaviest procedure. $1..$4 as <see cref="StatementCpuSql"/> ($4 is unused here and kept so one binder serves both), $6 ceiling.
    /// </summary>
    internal static string ProcedureCpuSql(bool hourly, bool ceiling, bool mid = false)
    {
        var table = hourly ? "collect.procedure_stats_io_hourly" : "collect.procedure_stats";
        var time = hourly ? "bucket" : "collection_time";
        var cpu = hourly ? "worker_time_sum" : "delta_worker_time";
        var executions = hourly ? "execution_count_sum" : "delta_execution_count";
        var lower = hourly ? ">=" : ">";
        var upper = hourly ? "<" : "<=";
        var tail = hourly
            ? (ceiling ? " AND q.bucket < $6" : string.Empty)
            : $" AND q.{TimescaleSupport.IntervalHonestSourceFilter}";
        var perProc = $"""
                SELECT COALESCE(q.database_name, '') AS database_name,
                       COALESCE(q.schema_name, '') || '.' || COALESCE(q.object_name, '') AS procedure_name,
                       SUM(q.{cpu}) AS cpu_us,
                       SUM(q.{executions}) AS executions
                FROM {table} AS q
                WHERE q.server_id = $1
                AND   q.{time} {lower} $2
                AND   q.{time} {upper} $3{tail}
                AND   COALESCE(q.database_name, '') = ANY($5)
                GROUP BY COALESCE(q.database_name, ''), COALESCE(q.schema_name, '') || '.' || COALESCE(q.object_name, '')
            """;
        if (mid)
        {
            /* #11775: the procedure rollup's whole hours <c>[$6, $7)</c> and the raw rows around them, as <see cref="StatementCpuSql"/> reads them. */
            perProc = $"""
                SELECT database_name, procedure_name, SUM(cpu_us) AS cpu_us, SUM(executions) AS executions
                FROM (
                    SELECT COALESCE(h.database_name, '') AS database_name,
                           COALESCE(h.schema_name, '') || '.' || COALESCE(h.object_name, '') AS procedure_name,
                           SUM(h.worker_time_sum) AS cpu_us, SUM(h.execution_count_sum) AS executions
                    FROM collect.procedure_stats_io_hourly AS h
                    WHERE h.server_id = $1
                    AND   h.bucket >= $6
                    AND   h.bucket < $7
                    AND   COALESCE(h.database_name, '') = ANY($5)
                    GROUP BY COALESCE(h.database_name, ''), COALESCE(h.schema_name, '') || '.' || COALESCE(h.object_name, '')
                    UNION ALL
                    SELECT COALESCE(q.database_name, ''), COALESCE(q.schema_name, '') || '.' || COALESCE(q.object_name, ''),
                           SUM(q.delta_worker_time), SUM(q.delta_execution_count)
                    FROM collect.procedure_stats AS q
                    WHERE q.server_id = $1
                    AND   q.collection_time > $2
                    AND   q.collection_time < $6
                    AND   q.{TimescaleSupport.IntervalHonestSourceFilter}
                    AND   COALESCE(q.database_name, '') = ANY($5)
                    GROUP BY COALESCE(q.database_name, ''), COALESCE(q.schema_name, '') || '.' || COALESCE(q.object_name, '')
                    UNION ALL
                    SELECT COALESCE(q.database_name, ''), COALESCE(q.schema_name, '') || '.' || COALESCE(q.object_name, ''),
                           SUM(q.delta_worker_time), SUM(q.delta_execution_count)
                    FROM collect.procedure_stats AS q
                    WHERE q.server_id = $1
                    AND   q.collection_time >= $7
                    AND   q.collection_time <= $3
                    AND   q.{TimescaleSupport.IntervalHonestSourceFilter}
                    AND   COALESCE(q.database_name, '') = ANY($5)
                    GROUP BY COALESCE(q.database_name, ''), COALESCE(q.schema_name, '') || '.' || COALESCE(q.object_name, '')
                ) AS u
                GROUP BY database_name, procedure_name
            """;
        }

        return $"""
            WITH per_proc AS (
            {perProc}
            ),
            per_db AS (
                SELECT database_name, SUM(cpu_us) AS cpu_us, SUM(executions) AS executions
                FROM per_proc
                GROUP BY database_name
            ),
            top_proc AS (
                SELECT DISTINCT ON (database_name) database_name, procedure_name, cpu_us
                FROM per_proc
                ORDER BY database_name, cpu_us DESC NULLS LAST, procedure_name
            )
            SELECT d.database_name,
                   CAST(COALESCE(d.cpu_us, 0) AS double precision) AS cpu_us,
                   CAST(COALESCE(d.executions, 0) AS bigint) AS executions,
                   t.procedure_name AS top_procedure,
                   CAST(t.cpu_us AS double precision) AS top_procedure_cpu_us
            FROM per_db AS d
            LEFT JOIN top_proc AS t ON t.database_name = d.database_name
            """;
    }

    /// <summary>
    /// The newest raw text of each (database, hash) pair on the page (#11470, #11915). $1 server_id, $2/$3 window, $4 hashes, $5 databases (the pair's
    /// database, '' for a NULL one). <c>probe</c> is the pairs, plus a NULL-database twin of an empty-name pair, because the page keys a NULL and an
    /// empty database name together and the reader's dictionary keeps the later row (NULL sorts last). <c>winners</c> takes each probe's newest
    /// text-bearing row, a row with inline text or whose digest has text in <c>query_text_dim</c> (a correlated primary key probe: the digest is the key, so the scalar subquery returns one row or none, and an EXISTS would be hashed over the whole dimension), by a backward scan of
    /// idx_query_stats_server_hash_time (server_id, query_hash, collection_time DESC) with <c>LIMIT 1</c>, ordered <c>collection_time DESC,
    /// collection_id DESC</c>: the cost follows the number of pairs, not the executions the hash has in the window. The final select then fetches the
    /// inline text of each winner with one probe by (server, hash, time, id, database) and falls back to the dimension text of its digest. The final
    /// <c>ORDER BY</c> is kept for the same dictionary reason.
    /// </summary>
    internal const string StatementTextSql = """
        WITH probe AS (
            SELECT p.database_name, p.query_hash
            FROM unnest($5::text[], $4::text[]) AS p(database_name, query_hash)
            UNION ALL
            SELECT NULL::text, p.query_hash
            FROM unnest($5::text[], $4::text[]) AS p(database_name, query_hash)
            WHERE p.database_name = ''
        ),
        winners AS (
            SELECT p.database_name, p.query_hash, n.collection_time, n.collection_id, n.query_text_digest
            FROM probe AS p
            CROSS JOIN LATERAL (
                SELECT q.collection_time, q.collection_id, q.query_text_digest
                FROM collect.query_stats AS q
                WHERE q.server_id = $1
                AND   q.query_hash = p.query_hash
                AND   q.database_name IS NOT DISTINCT FROM p.database_name
                AND   q.collection_time > $2
                AND   q.collection_time <= $3
                AND   (q.query_text IS NOT NULL
                       OR (SELECT dn.query_text IS NOT NULL FROM query_text_dim AS dn WHERE dn.digest = q.query_text_digest))
                ORDER BY q.collection_time DESC, q.collection_id DESC
                LIMIT 1
            ) AS n
        )
        SELECT COALESCE(w.database_name, '') AS database_name,
               w.query_hash AS query_hash,
               COALESCE(t.query_text, d.query_text) AS query_text
        FROM winners AS w
        LEFT JOIN LATERAL (
            SELECT q.query_text
            FROM collect.query_stats AS q
            WHERE q.server_id = $1
            AND   q.query_hash = w.query_hash
            AND   q.collection_time = w.collection_time
            AND   q.collection_id = w.collection_id
            AND   q.database_name IS NOT DISTINCT FROM w.database_name
            LIMIT 1
        ) AS t ON TRUE
        LEFT JOIN query_text_dim AS d ON d.digest = w.query_text_digest
        ORDER BY w.database_name, w.query_hash
        """;

    private static NpgsqlCommand WindowCommand(NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        return command;
    }

    private static double Dbl(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? 0 : Convert.ToDouble(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    /// <summary>#11775: the whole hours <c>[From, To)</c> of a raw window that an io hourly rollup serves. Both are on the hour and <c>From &lt; To</c>.</summary>
    internal sealed record HourlyMid(DateTime From, DateTime To);

    /// <summary>
    /// #11775: where the io hourly rollup <paramref name="view"/> can stand in for the raw rows of the whole hours of a raw window. Null (read raw
    /// only) unless the rollup has a measured floor and a measured ceiling of its own and at least one whole hour lies between them. The rollup is
    /// read for the hour boundaries <c>[From, To)</c>: <c>From</c> is the first hour boundary strictly after the window's start (a raw read counts
    /// <c>(start, end]</c>, so a row exactly at an hour-aligned start is not in the window, and the bucket that begins there would hold it) or the
    /// first hour boundary at or after the rollup's floor, whichever is later. <c>To</c> is the last hour boundary at or before the window's end and
    /// the rollup's own ceiling, so a bucket the rollup has not built is left to the raw rows, and a raw row exactly at an hour-aligned end is in
    /// the raw tail. The query rollup and the procedure rollup are built on their own schedules, one an hour apart, so each has its own ceiling.
    /// </summary>
    internal static HourlyMid? PlanHourlyMid(RollupCoverage coverage, string view, DateTime startUtc, DateTime endUtc)
    {
        if (coverage.FloorOf(view) is not DateTime floor || coverage.CeilingOf(view) is not DateTime ceiling)
        {
            return null;
        }

        var afterStart = HourAtOrBefore(startUtc).AddHours(1);
        var atFloor = HourAtOrBefore(floor) == floor ? floor : HourAtOrBefore(floor).AddHours(1);
        var fromHour = afterStart > atFloor ? afterStart : atFloor;
        var toHour = HourAtOrBefore(endUtc < ceiling ? endUtc : ceiling);
        return toHour > fromHour ? new HourlyMid(fromHour, toHour) : null;
    }

    private static DateTime HourAtOrBefore(DateTime instant) =>
        new(instant.Ticks - (instant.Ticks % TimeSpan.TicksPerHour), DateTimeKind.Unspecified);

    /// <summary>
    /// #11775: the mid <see cref="PlanHourlyMid"/> plans, kept only when no hour in <c>[From, To)</c> is a hole for this server (the rollup lacks
    /// a bucket where the raw rows hold this server's rows: a refresh that never ran over an hour). Null means the raw rows answer alone, as they
    /// do without a rollup. <paramref name="view"/> is the one relation read, so no stitched read is involved.
    /// </summary>
    private static async Task<HourlyMid?> ChooseMidAsync(
        NpgsqlDataSource postgres, RollupCoverage? coverage, string view, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        if (coverage is null || RawOnlyForTests.Value || PlanHourlyMid(coverage, view, startUtc, endUtc) is not { } mid)
        {
            return null;
        }

        return await TimescaleSupport.RollupServerHoleFreeAsync(postgres, view, serverId, mid.From, mid.To, fromRawFloor: false, cancellationToken)
            ? mid
            : null;
    }

    /// <summary>
    /// #11775: test seam. The reads of the current async flow that took a mid, "statements" or "procedures", appended when the read starts. Null
    /// (nothing recorded) outside a test that sets it.
    /// </summary>
    internal static readonly AsyncLocal<List<string>?> MidReadsForTests = new();

    /// <summary>#11775: test seam. True in the current async flow makes every read take the raw rows alone, the reference a mid read is compared with.</summary>
    internal static readonly AsyncLocal<bool> RawOnlyForTests = new();

    private static void NoteMid(string read)
    {
        if (MidReadsForTests.Value is { } served)
        {
            lock (served)
            {
                served.Add(read);
            }
        }
    }

    /// <summary>
    /// The databases ranked by statement CPU, the first <paramref name="limit"/> of them (pass the cap plus one to observe a cut). A raw read
    /// (<paramref name="hourly"/> false) takes the whole hours of the window from the io hourly rollup when <paramref name="midCoverage"/> is given
    /// and the rollup serves them (#11775), and its rows are the raw read's. <c>Mid</c> is the mid the read took, null when it read raw alone: the
    /// tool's window-floor notice needs its first hour, because the rollup counts hours whose raw rows are gone (#11808). It is not in the reply.
    /// </summary>
    internal static async Task<(List<DatabaseCpuRow> Rows, HourlyMid? Mid)> ReadStatementCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit, bool hourly, DateTime? ceiling,
        RollupCoverage? midCoverage, CancellationToken cancellationToken)
    {
        var useCeiling = hourly && ceiling is not null;
        var mid = hourly ? null : await ChooseMidAsync(postgres, midCoverage, TimescaleSupport.QueryStatsIoHourlyView, serverId, startUtc, endUtc, cancellationToken);
        if (mid is not null)
        {
            NoteMid("statements");
        }

        await using var command = WindowCommand(postgres, StatementCpuSql(hourly, useCeiling, mid is not null), serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, limit);
        if (useCeiling)
        {
            DarlingMcpReadParameters.AddTimestamp(command, ceiling!.Value);
        }

        if (mid is not null)
        {
            DarlingMcpReadParameters.AddTimestamp(command, mid.From);
            DarlingMcpReadParameters.AddTimestamp(command, mid.To);
        }

        var rows = new List<DatabaseCpuRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new DatabaseCpuRow(
                reader.GetString(0), Dbl(reader, 1), Dbl(reader, 2), reader.GetInt64(3), reader.GetInt64(4), Dbl(reader, 5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? null : Dbl(reader, 7),
                reader.IsDBNull(8) ? null : reader.GetInt64(8)));
        }

        return (rows, mid);
    }

    /// <summary>Procedure CPU for the named databases ('' = the NULL database). A raw read takes its whole hours from the procedure io hourly rollup as <see cref="ReadStatementCpuAsync"/> does (#11775).</summary>
    internal static async Task<Dictionary<string, DatabaseProcedureRow>> ReadProcedureCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string[] databases, bool hourly, DateTime? ceiling,
        RollupCoverage? midCoverage, CancellationToken cancellationToken)
    {
        var useCeiling = hourly && ceiling is not null;
        var mid = hourly ? null : await ChooseMidAsync(postgres, midCoverage, TimescaleSupport.ProcedureStatsIoHourlyView, serverId, startUtc, endUtc, cancellationToken);
        if (mid is not null)
        {
            NoteMid("procedures");
        }

        await using var command = WindowCommand(postgres, ProcedureCpuSql(hourly, useCeiling, mid is not null), serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, databases.Length);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = databases });
        if (useCeiling)
        {
            DarlingMcpReadParameters.AddTimestamp(command, ceiling!.Value);
        }

        if (mid is not null)
        {
            DarlingMcpReadParameters.AddTimestamp(command, mid.From);
            DarlingMcpReadParameters.AddTimestamp(command, mid.To);
        }

        var rows = new Dictionary<string, DatabaseProcedureRow>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var name = reader.GetString(0);
            rows[name] = new DatabaseProcedureRow(
                name, Dbl(reader, 1), reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : Dbl(reader, 4));
        }

        return rows;
    }

    /// <summary>The newest raw statement text per (database, hash), for the pairs asked (database '' for a NULL one); a pair the raw tier no longer holds has none.</summary>
    internal static async Task<Dictionary<(string Database, string Hash), string>> ReadStatementTextAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, (string Database, string Hash)[] pairs, CancellationToken cancellationToken)
    {
        var texts = new Dictionary<(string, string), string>();
        if (pairs.Length == 0)
        {
            return texts;
        }

        await using var command = WindowCommand(postgres, StatementTextSql, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.Hash).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.Database).ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(2))
            {
                texts[(reader.GetString(0), reader.GetString(1))] = reader.GetString(2);
            }
        }

        return texts;
    }

    /* ───────────────────────── get_load_by_caller ───────────────────────── */

    /// <summary>One caller group (host, program, login) over the active-query snapshots, with its heaviest statements.</summary>
    internal sealed record CallerGroup(
        string HostName, string ProgramName, string LoginName, long Samples, long Captures, long Requests, double CpuMs, double ElapsedMs,
        double TotalCpuMs, double TotalElapsedMs, long TotalSamples, long TotalRequests, DateTime FirstSeen, DateTime LastSeen,
        List<CallerStatement> Statements);

    internal sealed record CallerStatement(string QueryHash, long Samples, long Requests, double CpuMs, string? QueryText);

    /// <summary>
    /// The active-query snapshots of the window grouped by (host_name, program_name, login_name), ranked by cpu_ms. $1 server_id,
    /// $2/$3 window (naive UTC), $4 groups on the page, $5 statements per group. A sampled request carries its CUMULATIVE cpu_time_ms and
    /// total_elapsed_time_ms at each capture, so each request is counted ONCE: its largest figure over its captures, and the groups sum those.
    /// A request is a session_id plus its start, collection_time minus total_elapsed_time_ms (the table has no request start column), cut to
    /// the second with date_trunc. The start is re-derived at every capture from two clocks, so it jitters by a few milliseconds: cutting to the
    /// second keeps nearly every capture of one request together. A start that lands within that jitter of a second boundary can fall into two
    /// buckets, and the request is then counted twice (an overcount of one request, never a loss), the price of a key with no request id.
    /// A session that runs two requests one after the other has two starts, so they count as two. The figure is what the captures saw: a request
    /// that began before the window or ran on after it counts only the captures inside, and one shorter than the capture interval may not be seen at all.
    /// <c>elapsed_ms</c> is cut to the window at each capture (#8090): the lesser of the cumulative figure and the time from the window start to the
    /// capture, so a request that began before the window counts only the elapsed inside it, never its whole lifetime (the start key is still
    /// derived from the uncut figure). A request that runs several statements adds its figure to each statement's per-hash total, so the per-statement
    /// figures can add up to more than the caller's. The WAITFOR shells get_active_queries drops are dropped here too, and so is the
    /// sp_server_diagnostics session (#8090), the health-check request that runs for the life of the instance, matched as the long-running-query
    /// alert matches it, on the wait type (it usually sits in SP_SERVER_DIAGNOSTICS_SLEEP) and on the statement text (it also does Extended Events
    /// work, where the wait alone misses it): left in, its elapsed is days wide at every capture and takes the whole of <c>total_elapsed_ms</c>. The totals are window functions over every
    /// group BEFORE the cap, so a share is a share of the window. Statement text is fetched in the same pass, for the top statements only.
    /// Reads query_snapshots by (server_id, collection_time) range; no index is added.
    /// </summary>
    internal const string LoadByCallerSql = $"""
        WITH snap AS MATERIALIZED (
            SELECT COALESCE(host_name, '') AS host_name,
                   COALESCE(program_name, '') AS program_name,
                   COALESCE(login_name, '') AS login_name,
                   COALESCE(session_id, -1) AS session_id,
                   date_trunc('second', collection_time - COALESCE(total_elapsed_time_ms, 0) * INTERVAL '1 millisecond') AS request_start,
                   query_hash,
                   collection_time,
                   COALESCE(cpu_time_ms, 0) AS cpu_ms,
                   LEAST(COALESCE(total_elapsed_time_ms, 0), EXTRACT(EPOCH FROM (collection_time - $2)) * 1000.0) AS elapsed_ms,
                   query_text
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   (query_text IS NULL OR query_text NOT LIKE 'WAITFOR%')
            AND   (query_text IS NULL OR query_text NOT ILIKE '%sp_server_diagnostics%')
            AND   (wait_type IS NULL OR wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%')
            AND   {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}
        ),
        req AS (
            SELECT host_name, program_name, login_name, session_id, request_start,
                   MAX(cpu_ms) AS cpu_ms, MAX(elapsed_ms) AS elapsed_ms
            FROM snap
            GROUP BY host_name, program_name, login_name, session_id, request_start
        ),
        grp_req AS (
            SELECT host_name, program_name, login_name,
                   COUNT(*) AS requests, SUM(cpu_ms) AS cpu_ms, SUM(elapsed_ms) AS elapsed_ms
            FROM req
            GROUP BY host_name, program_name, login_name
        ),
        grp_snap AS (
            SELECT host_name, program_name, login_name,
                   COUNT(*) AS samples,
                   COUNT(DISTINCT collection_time) AS captures,
                   MIN(collection_time) AS first_seen,
                   MAX(collection_time) AS last_seen
            FROM snap
            GROUP BY host_name, program_name, login_name
        ),
        grp AS (
            SELECT host_name, program_name, login_name, s.samples, s.captures, s.first_seen, s.last_seen,
                   r.requests, r.cpu_ms, r.elapsed_ms
            FROM grp_snap AS s
            JOIN grp_req AS r USING (host_name, program_name, login_name)
        ),
        ranked AS (
            SELECT g.*,
                   SUM(cpu_ms) OVER () AS total_cpu_ms,
                   SUM(elapsed_ms) OVER () AS total_elapsed_ms,
                   SUM(samples) OVER () AS total_samples,
                   SUM(requests) OVER () AS total_requests,
                   ROW_NUMBER() OVER (ORDER BY cpu_ms DESC, samples DESC, host_name, program_name, login_name) AS rk
            FROM grp AS g
        ),
        page AS (SELECT * FROM ranked WHERE rk <= $4),
        hash_req AS (
            SELECT s.host_name, s.program_name, s.login_name, s.session_id, s.request_start, s.query_hash,
                   COUNT(*) AS samples, MAX(s.cpu_ms) AS cpu_ms
            FROM snap AS s
            JOIN page AS p USING (host_name, program_name, login_name)
            WHERE s.query_hash IS NOT NULL
            GROUP BY s.host_name, s.program_name, s.login_name, s.session_id, s.request_start, s.query_hash
        ),
        per_hash AS (
            SELECT host_name, program_name, login_name, query_hash,
                   SUM(samples) AS samples, COUNT(*) AS requests, SUM(cpu_ms) AS cpu_ms
            FROM hash_req
            GROUP BY host_name, program_name, login_name, query_hash
        ),
        top_hash AS (
            SELECT * FROM (
                SELECT h.*, ROW_NUMBER() OVER (PARTITION BY host_name, program_name, login_name ORDER BY cpu_ms DESC, samples DESC, query_hash) AS hr
                FROM per_hash AS h
            ) AS x
            WHERE hr <= $5
        ),
        txt AS (
            SELECT DISTINCT ON (s.query_hash) s.query_hash, s.query_text
            FROM snap AS s
            WHERE s.query_text IS NOT NULL
            AND   s.query_hash IN (SELECT query_hash FROM top_hash)
            ORDER BY s.query_hash, s.collection_time DESC
        )
        SELECT p.host_name, p.program_name, p.login_name,
               CAST(p.samples AS bigint) AS samples, CAST(p.captures AS bigint) AS captures, CAST(p.requests AS bigint) AS requests,
               CAST(p.cpu_ms AS double precision) AS cpu_ms, CAST(p.elapsed_ms AS double precision) AS elapsed_ms,
               CAST(p.total_cpu_ms AS double precision) AS total_cpu_ms, CAST(p.total_elapsed_ms AS double precision) AS total_elapsed_ms,
               CAST(p.total_samples AS bigint) AS total_samples, CAST(p.total_requests AS bigint) AS total_requests,
               p.first_seen, p.last_seen, p.rk,
               t.query_hash, CAST(t.samples AS bigint) AS statement_samples, CAST(t.requests AS bigint) AS statement_requests,
               CAST(t.cpu_ms AS double precision) AS statement_cpu_ms,
               x.query_text
        FROM page AS p
        LEFT JOIN top_hash AS t
               ON t.host_name = p.host_name AND t.program_name = p.program_name AND t.login_name = p.login_name
        LEFT JOIN txt AS x ON x.query_hash = t.query_hash
        ORDER BY p.rk, t.hr
        """;

    internal static async Task<List<CallerGroup>> ReadLoadByCallerAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int groups, int statements, CancellationToken cancellationToken)
    {
        await using var command = WindowCommand(postgres, LoadByCallerSql, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, groups);
        DarlingMcpReadParameters.AddInt(command, statements);
        var result = new List<CallerGroup>();
        long lastRank = -1;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var rank = reader.GetInt64(14);
            if (rank != lastRank)
            {
                lastRank = rank;
                result.Add(new CallerGroup(
                    reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5),
                    Dbl(reader, 6), Dbl(reader, 7), Dbl(reader, 8), Dbl(reader, 9), reader.GetInt64(10), reader.GetInt64(11),
                    reader.GetDateTime(12), reader.GetDateTime(13), []));
            }

            if (!reader.IsDBNull(15))
            {
                result[^1].Statements.Add(new CallerStatement(
                    reader.GetString(15), reader.GetInt64(16), reader.GetInt64(17), Dbl(reader, 18), reader.IsDBNull(19) ? null : reader.GetString(19)));
            }
        }

        return result;
    }

    /* ───────────────────────── get_query_pileups ───────────────────────── */

    /// <summary>One capture time where several sessions ran one query_hash.</summary>
    internal sealed record Pileup(
        DateTime CollectionTime, string QueryHash, long Sessions, long BlockedSessions, long MaxWaitMs, string? QueryText,
        List<(string WaitType, long Sessions)> Waits);

    /// <summary>
    /// The capture times where at least $4 distinct sessions ran the same non-NULL query_hash at once, most sessions first, newest first among
    /// equals, $5 of them. $1 server_id, $2/$3 window. The waits of each pile-up come from the same rows, so the counts add up to its sessions
    /// (a session with no wait has a NULL wait_type row). Reads query_snapshots by (server_id, collection_time) range; no index is added.
    /// </summary>
    internal const string PileupsSql = $"""
        WITH snap AS MATERIALIZED (
            SELECT collection_time, query_hash, session_id, NULLIF(btrim(wait_type), '') AS wait_type,
                   COALESCE(wait_time_ms, 0) AS wait_time_ms, COALESCE(blocking_session_id, 0) AS blocking_session_id, query_text
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   query_hash IS NOT NULL
            AND   (query_text IS NULL OR query_text NOT LIKE 'WAITFOR%')
            AND   {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}
        ),
        piles AS (
            SELECT collection_time, query_hash,
                   COUNT(DISTINCT session_id) AS sessions,
                   COUNT(DISTINCT session_id) FILTER (WHERE blocking_session_id > 0) AS blocked_sessions,
                   MAX(wait_time_ms) AS max_wait_ms,
                   MAX(query_text) AS query_text
            FROM snap
            GROUP BY collection_time, query_hash
            HAVING COUNT(DISTINCT session_id) >= $4
            ORDER BY sessions DESC, collection_time DESC, query_hash
            LIMIT $5
        ),
        waits AS (
            SELECT s.collection_time, s.query_hash, s.wait_type, COUNT(DISTINCT s.session_id) AS n
            FROM snap AS s
            JOIN piles AS p ON p.collection_time = s.collection_time AND p.query_hash = s.query_hash
            GROUP BY s.collection_time, s.query_hash, s.wait_type
        )
        SELECT p.collection_time, p.query_hash, CAST(p.sessions AS bigint) AS sessions, CAST(p.blocked_sessions AS bigint) AS blocked_sessions,
               CAST(p.max_wait_ms AS bigint) AS max_wait_ms, p.query_text, w.wait_type, CAST(w.n AS bigint) AS wait_sessions
        FROM piles AS p
        LEFT JOIN waits AS w ON w.collection_time = p.collection_time AND w.query_hash = p.query_hash
        ORDER BY p.sessions DESC, p.collection_time DESC, p.query_hash, w.n DESC, w.wait_type
        """;

    internal static async Task<List<Pileup>> ReadPileupsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int minSessions, int limit, CancellationToken cancellationToken)
    {
        await using var command = WindowCommand(postgres, PileupsSql, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, minSessions);
        DarlingMcpReadParameters.AddInt(command, limit);
        var piles = new List<Pileup>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var time = reader.GetDateTime(0);
            var hash = reader.GetString(1);
            if (piles.Count == 0 || piles[^1].CollectionTime != time || piles[^1].QueryHash != hash)
            {
                piles.Add(new Pileup(time, hash, reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.IsDBNull(5) ? null : reader.GetString(5), []));
            }

            if (!reader.IsDBNull(7))
            {
                piles[^1].Waits.Add((reader.IsDBNull(6) ? "(none)" : reader.GetString(6), reader.GetInt64(7)));
            }
        }

        return piles;
    }

    /// <summary>One blocked/blocking pair of a DMV blocking snapshot.</summary>
    internal sealed record BlockingPair(
        DateTime CollectionTime, int BlockedSpid, int BlockingSpid, long WaitTimeMs, string? BlockingLogin, string? BlockingHost, string? BlockingApp,
        string? BlockingSql, string? Database);

    /// <summary>
    /// For each time in $4 (<c>timestamp[]</c>), the DMV blocking snapshot nearest to it within $5 seconds, either side; ties go to the earlier
    /// snapshot. $1 server_id. Returns (asked time, snapshot time). The probe is a range scan on (server_id, collection_time) over 2 x $3 seconds
    /// per time, and the snapshot collector writes rows only while something is blocked.
    /// </summary>
    internal const string NearestBlockingSnapshotSql = """
        SELECT t.at AS asked, n.collection_time AS found
        FROM unnest($2::timestamp[]) AS t(at)
        CROSS JOIN LATERAL (
            SELECT b.collection_time
            FROM collect.dmv_blocking_snapshots AS b
            WHERE b.server_id = $1
            AND   b.collection_time >= t.at - make_interval(secs => $3)
            AND   b.collection_time <= t.at + make_interval(secs => $3)
            GROUP BY b.collection_time
            ORDER BY ABS(EXTRACT(EPOCH FROM (b.collection_time - t.at))), b.collection_time
            LIMIT 1
        ) AS n
        """;

    /// <summary>Every blocked/blocking pair of the snapshots in $2 (<c>timestamp[]</c>). $1 server_id.</summary>
    internal const string BlockingPairsSql = """
        SELECT collection_time, blocked_spid, blocking_spid, COALESCE(wait_time_ms, 0), blocking_login_name, blocking_host_name,
               blocking_client_app, blocking_sql_text, database_name
        FROM collect.dmv_blocking_snapshots
        WHERE server_id = $1
        AND   collection_time = ANY($2)
        """;

    internal static async Task<Dictionary<DateTime, DateTime>> ReadNearestBlockingSnapshotsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime[] times, int toleranceSeconds, CancellationToken cancellationToken)
    {
        var found = new Dictionary<DateTime, DateTime>();
        if (times.Length == 0)
        {
            return found;
        }

        await using var command = postgres.CreateCommand(NearestBlockingSnapshotSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = times.Select(t => DateTime.SpecifyKind(t, DateTimeKind.Unspecified)).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (double)toleranceSeconds });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            found[reader.GetDateTime(0)] = reader.GetDateTime(1);
        }

        return found;
    }

    internal static async Task<List<BlockingPair>> ReadBlockingPairsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime[] snapshotTimes, CancellationToken cancellationToken)
    {
        var pairs = new List<BlockingPair>();
        if (snapshotTimes.Length == 0)
        {
            return pairs;
        }

        await using var command = postgres.CreateCommand(BlockingPairsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = snapshotTimes.Select(t => DateTime.SpecifyKind(t, DateTimeKind.Unspecified)).ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            pairs.Add(new BlockingPair(
                reader.GetDateTime(0), reader.IsDBNull(1) ? 0 : reader.GetInt32(1), reader.IsDBNull(2) ? 0 : reader.GetInt32(2), reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetString(4), reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6), reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.IsDBNull(8) ? null : reader.GetString(8)));
        }

        return pairs;
    }
}
