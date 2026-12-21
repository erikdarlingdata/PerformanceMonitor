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
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12409: the fleet read's raw arm reads each built server from its own watermark, not the whole tail of every server. With every closed hour built the
/// raw arm needs only the open hour, so the statement's scans of <c>collect.pg_statement_stats</c> must produce about that many rows, not 4 hours of them.
/// And the raw arm's text join is driven from the summed stats rows by the text table's key, so the text rows it reads follow the stats keys and not
/// every queryid of the candidate fingerprints, with the rows the statements return unchanged.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgFingerprintFleetReadBlocksLiveTests
{
    private static readonly DateTime Now = new(2026, 11, 18, 12, 20, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Ceiling = new(2026, 11, 18, 12, 0, 0, DateTimeKind.Unspecified);

    private static async Task SeedAsync(NpgsqlConnection store, NpgsqlDataSource postgres, int days, CancellationToken ct)
    {
        await ExecAsync(store, @"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (1, 'pg-a', 'A', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'),
       (2, 'pg-b', 'B', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'),
       (3, 'pg-c', 'C', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);
        for (var s = 1; s <= 3; s++)
        {
            var ids = Enumerable.Range(1, 300).Select(i => (long)(s * 1000 + i)).ToArray();
            var texts = Enumerable.Range(1, 300).Select(i => $"SELECT a{i} FROM t{i} WHERE id = $1").ToArray();
            await PgStatementText.WriteFetchAsync(postgres, s, ids, texts, new string?[ids.Length], new string?[ids.Length], Ceiling.AddDays(-days), 120, ct);
        }

        await PgStatementTextStamp.RunTickAsync(postgres, NullLogger.Instance, ct);
        await ExecAsync(store, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
SELECT row_number() OVER (), t, s, 'pg-' || s, s * 1000 + q, d, 10, TRUE, 100, 20, 5, 3 + (q % 7), 10 + (q % 13) + d * s, 3, 'db' || d
FROM generate_series(1, 3) AS s, generate_series(1, 300) AS q, generate_series(1, 2) AS d,
     generate_series('{Ceiling.AddDays(-days):yyyy-MM-dd HH:mm:ss}'::timestamp, '{Ceiling.AddMinutes(10):yyyy-MM-dd HH:mm:ss}'::timestamp, interval '15 minutes') AS t"), ct);
        await ExecAsync(store, "ANALYZE collect.pg_statement_stats; ANALYZE collect.pg_statement_text;", ct);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, Now, NullLogger.Instance, ct);
        await ExecAsync(store, "ANALYZE collect.pg_statement_fingerprint_hourly; ANALYZE collect.pg_statement_fingerprint_hourly_state;", ct);
    }

    private static NpgsqlParameter Ts(DateTime v) => new() { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = v };

    /// <summary>The rows the plan's scans of the stats table produced, per loop times loops (the rows the statement read before any later filter).</summary>
    private static double StatsRowsRead(JsonElement node)
    {
        double rows = 0;
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == "pg_statement_stats"
            && node.GetProperty("Node Type").GetString() is "Index Scan" or "Index Only Scan" or "Bitmap Heap Scan" or "Seq Scan")
        {
            rows += node.GetProperty("Actual Rows").GetDouble() * node.GetProperty("Actual Loops").GetDouble();
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray()) rows += StatsRowsRead(child);
        }

        return rows;
    }

    [Fact]
    public async Task TheRawArm_ReadsABuiltServerFromItsWatermark_NotTheWholeTail()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAsync(store, postgres, 3, ct);

        var openHourRows = await CountAsync(store, FormattableString.Invariant($"SELECT count(*) FROM collect.pg_statement_stats WHERE collection_time >= '{Ceiling:yyyy-MM-dd HH:mm:ss}'"), ct);
        var tailRows = await CountAsync(store, FormattableString.Invariant($"SELECT count(*) FROM collect.pg_statement_stats WHERE collection_time >= '{Ceiling.AddHours(-4):yyyy-MM-dd HH:mm:ss}'"), ct);

        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + PgStatementFingerprintHourly.SlowerDatabaseFleetRowsSql, store);
        command.Parameters.Add(Ts(Ceiling.AddHours(-4)));
        command.Parameters.Add(Ts(Now));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = 5L });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 100 });
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        var read = StatsRowsRead(JsonDocument.Parse(json).RootElement[0].GetProperty("Plan"));
        await File.WriteAllTextAsync("probe12409.txt", $"stats rows read {read}, open hour rows {openHourRows}, 4 hour tail rows {tailRows}", ct);

        /* The target server's rollup is built to the open hour, so the raw arm reads that hour for it (own) and for the fleet (seg), about 1.3 open hours of rows
           in all. Reading the whole 4 hour tail for either arm is at least 4 times the open hour. */
        Assert.True(read <= openHourRows * 2, $"the statement read {read} stats rows, the open hour holds {openHourRows} and the 4 hour tail {tailRows}");
    }

    private static long TextQueryId(int server, int fingerprint, int q) => server * 1_000_000L + fingerprint * 10_000L + q;

    private const int QueriesPerFingerprint = 1000;
    private static readonly DateTime WindowStart = Ceiling.AddHours(-4);

    /// <summary>
    /// Two servers, three fingerprints with <see cref="QueriesPerFingerprint"/> queryids each on each server (a trailing comment tells the queryids apart and the fingerprint drops it), no rollup state
    /// (so the raw arm reads the whole window), and stats rows for two queryids per fingerprint per server: two users and two databases each, every 30 seconds. Server 1 has too few calls on fingerprint 3 to make it a candidate.
    /// The extra rows are the edges: a queryid with no text row, a withheld text (NULL fingerprint), a row with no calls, a NULL time sum, rows outside the window and at its edges,
    /// and two statements the service itself runs (<c>own_entries</c>).
    /// </summary>
    private static async Task SeedTextArmAsync(NpgsqlConnection store, NpgsqlDataSource postgres, CancellationToken ct)
    {
        await ExecAsync(store, @"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (1, 'pg-a', 'A', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'),
       (2, 'pg-b', 'B', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);
        for (var server = 1; server <= 2; server++)
        {
            var ids = new List<long>();
            var texts = new List<string>();
            for (var f = 1; f <= 3; f++)
            {
                for (var q = 1; q <= QueriesPerFingerprint; q++)
                {
                    ids.Add(TextQueryId(server, f, q));
                    texts.Add($"SELECT a FROM t{f} WHERE id = $1 /* {q} */");
                }
            }

            await PgStatementText.WriteFetchAsync(postgres, server, ids, texts, new string?[ids.Count], new string?[ids.Count], Ceiling.AddHours(-6), 120, ct);
        }

        await PgStatementTextStamp.RunTickAsync(postgres, NullLogger.Instance, ct);
        await ExecAsync(store, FormattableString.Invariant($@"UPDATE collect.pg_statement_text SET statement_fingerprint = NULL WHERE server_id = 2 AND queryid = {TextQueryId(2, 1, 3)};
UPDATE collect.pg_statement_text SET own_entries = '[{{""u"":10,""d"":1}}]'::jsonb WHERE server_id = 2 AND queryid = {TextQueryId(2, 2, 1)};
UPDATE collect.pg_statement_text SET own_entries = '[{{""u"":11,""d"":2}}]'::jsonb WHERE server_id = 1 AND queryid = {TextQueryId(1, 2, 1)};"), ct);

        const string columns = @"(collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)";
        await ExecAsync(store, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats {columns}
SELECT row_number() OVER (), t, s, 'pg-' || s, s * 1000000 + f * 10000 + q, d, u, TRUE, 100, 20, 5, 3, 10 + d + u % 10, 3, 'db' || d
FROM generate_series(1, 2) AS s, generate_series(1, 3) AS f, generate_series(1, 2) AS q, generate_series(1, 2) AS d, (VALUES (10), (11)) AS v(u),
     generate_series('{WindowStart:yyyy-MM-dd HH:mm:ss}'::timestamp, '{Ceiling.AddMinutes(10):yyyy-MM-dd HH:mm:ss}'::timestamp, interval '30 seconds') AS t
WHERE NOT (s = 1 AND f = 3)"), ct);
        await ExecAsync(store, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats {columns}
SELECT 2000000 + row_number() OVER (), x.t, x.s, 'pg-' || x.s, x.q, x.d, x.u, TRUE, 100, 20, 5, x.c, x.ms, 3, 'db' || x.d
FROM (VALUES
    ('{Ceiling.AddHours(-1):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 1, {TextQueryId(1, 3, 1)}::bigint, 1, 10, 2::bigint, 5::bigint),
    ('{Ceiling.AddHours(-1):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 2, 99999::bigint, 1, 10, 5::bigint, 50::bigint),
    ('{Ceiling.AddHours(-1):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 2, {TextQueryId(2, 1, 3)}::bigint, 1, 10, 7::bigint, 70::bigint),
    ('{Ceiling.AddMinutes(-30):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 2, {TextQueryId(2, 1, 1)}::bigint, 1, 10, 0::bigint, 999999::bigint),
    ('{Ceiling.AddMinutes(-30):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 1, {TextQueryId(1, 1, 1)}::bigint, 1, 10, 4::bigint, NULL::bigint),
    ('{Ceiling.AddHours(-5):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 2, {TextQueryId(2, 1, 1)}::bigint, 1, 11, 1000::bigint, 1000000::bigint),
    ('{Ceiling.AddMinutes(15):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 2, {TextQueryId(2, 1, 2)}::bigint, 2, 11, 9::bigint, 90::bigint),
    ('{Ceiling.AddMinutes(30):yyyy-MM-dd HH:mm:ss}'::timestamp + interval '7 seconds', 2, {TextQueryId(2, 1, 2)}::bigint, 2, 11, 1000::bigint, 1000000::bigint)
) AS x(t, s, q, d, u, c, ms)"), ct);
        await ExecAsync(store, "ANALYZE collect.pg_statement_stats; ANALYZE collect.pg_statement_text; ANALYZE collect.servers;", ct);
    }

    private static NpgsqlParameter[] SlowerParameters() =>
    [
        Ts(WindowStart), Ts(Now),
        new() { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 },
        new() { NpgsqlDbType = NpgsqlDbType.Bigint, Value = 100L },
        new() { NpgsqlDbType = NpgsqlDbType.Integer, Value = 100 },
    ];

    private static NpgsqlParameter[] FingerprintParameters(Guid fingerprint) => [Ts(WindowStart), Ts(Now), new() { NpgsqlDbType = NpgsqlDbType.Uuid, Value = fingerprint }];

    private static NpgsqlParameter[] WithheldParameters() => [Ts(WindowStart), Ts(Now)];

    private static async Task<List<string>> RowsAsync(NpgsqlConnection store, string sql, NpgsqlParameter[] parameters, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, store);
        command.Parameters.AddRange(parameters);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join('|', Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "NULL" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    /// <summary>The text rows the plan read and the blocks it touched there: per scan of <c>pg_statement_text</c>, the rows it returned and filtered out per loop, times its loops (a probe that finds nothing still read its index, so a loop counts as one).</summary>
    private static (double Rows, double Blocks) TextRead(JsonElement node)
    {
        double rows = 0, blocks = 0;
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == "pg_statement_text"
            && node.GetProperty("Node Type").GetString() is "Index Scan" or "Index Only Scan" or "Bitmap Heap Scan" or "Seq Scan")
        {
            var loops = node.GetProperty("Actual Loops").GetDouble();
            var perLoop = node.GetProperty("Actual Rows").GetDouble();
            foreach (var removed in new[] { "Rows Removed by Filter", "Rows Removed by Index Recheck" })
            {
                if (node.TryGetProperty(removed, out var value)) perLoop += value.GetDouble();
            }

            rows += Math.Max(loops, loops * perLoop);
            blocks += node.GetProperty("Shared Hit Blocks").GetDouble() + node.GetProperty("Shared Read Blocks").GetDouble();
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                var (childRows, childBlocks) = TextRead(child);
                rows += childRows;
                blocks += childBlocks;
            }
        }

        return (rows, blocks);
    }

    private static async Task<(double Rows, double Blocks)> TextReadByAsync(NpgsqlConnection store, string sql, NpgsqlParameter[] parameters, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, store);
        command.Parameters.AddRange(parameters);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        return TextRead(JsonDocument.Parse(json).RootElement[0].GetProperty("Plan"));
    }

    /// <summary>The raw arm as the statements had it before the text join was driven from summed stats rows (#12409): per row, joined to the text rows by a plain join.</summary>
    private const string OldRawTailJoinSql = """
CROSS JOIN LATERAL (
                SELECT x.server_id, x.collection_time, x.queryid, x.database_id, x.user_id, x.database_name, x.delta_calls, x.delta_total_exec_time_ms
                FROM collect.pg_statement_stats AS x
                WHERE x.server_id = cut.server_id AND x.collection_time >= cut.raw_from AND x.collection_time <= $2::timestamp
                  AND x.collection_time >= greatest($1::timestamp, date_trunc('hour', $2::timestamp) - interval '4 hours')
                OFFSET 0) AS s
""";

    private static readonly string OldSlowerDatabaseFleetRowsSql = $"""
        WITH {PgStatementFingerprintHourly.CutCteSql},
        own AS (
            SELECT r.statement_fingerprint, r.database_id, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE cut.server_id = $3::integer AND r.statement_fingerprint IS NOT NULL AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at AND {PgStatementFingerprintHourly.RollupWindowBoundSql}
            UNION ALL
            SELECT t.statement_fingerprint, s.database_id, s.delta_calls, coalesce(s.delta_total_exec_time_ms, 0)
            FROM cut
            {OldRawTailJoinSql}
            JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid AND t.statement_fingerprint IS NOT NULL
            WHERE cut.server_id = $3::integer AND s.delta_calls > 0 AND {PgStatementFingerprintHourly.NotServiceStatementSql}
        ),
        per_database AS (
            SELECT statement_fingerprint, database_id, sum(calls) AS calls, sum(total_exec_time_ms) AS total_exec_time_ms
            FROM own
            GROUP BY statement_fingerprint, database_id
            HAVING sum(calls) >= $4::bigint
        ),
        ranked AS (
            SELECT p.statement_fingerprint, sum(p.total_exec_time_ms) AS total_exec_time_ms
            FROM per_database AS p
            GROUP BY p.statement_fingerprint
        ),
        candidates AS (
            SELECT k.statement_fingerprint
            FROM ranked AS k
            LEFT JOIN LATERAL (SELECT u.query_text FROM collect.pg_statement_text AS u WHERE u.statement_fingerprint = k.statement_fingerprint LIMIT 1) AS x ON TRUE
            WHERE x.query_text IS NULL OR NOT ({PgStatementFingerprint.UtilityStatementTest(PgStatementFingerprint.NormalizedTextExpression("x.query_text"))})
            ORDER BY k.total_exec_time_ms DESC, k.statement_fingerprint
            LIMIT $5::integer
        ),
        seg AS (
            SELECT r.statement_fingerprint, r.server_id, r.database_id, r.database_name, r.hour_start AS hr, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint IN (SELECT statement_fingerprint FROM candidates) AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at
                 AND {PgStatementFingerprintHourly.RollupWindowBoundSql}
            UNION ALL
            SELECT t.statement_fingerprint, s.server_id, s.database_id, s.database_name, date_trunc('hour', s.collection_time), s.delta_calls, coalesce(s.delta_total_exec_time_ms, 0)
            FROM cut
            {OldRawTailJoinSql}
            JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid
                 AND t.statement_fingerprint IN (SELECT statement_fingerprint FROM candidates)
            WHERE s.delta_calls > 0 AND {PgStatementFingerprintHourly.NotServiceStatementSql}
        )
        SELECT seg.statement_fingerprint::text, (seg.server_id = $3::integer) AS is_target_server, sv.server_name, sv.display_name, seg.database_id,
               max(seg.database_name) AS database_name, sum(seg.calls)::bigint AS calls, sum(seg.total_exec_time_ms)::bigint AS total_exec_time_ms,
               min(seg.hr) AS first_hour, max(seg.hr) AS last_hour
        FROM seg
        JOIN collect.servers AS sv ON sv.server_id = seg.server_id
        GROUP BY seg.statement_fingerprint, seg.server_id, sv.server_name, sv.display_name, seg.database_id
        ORDER BY seg.statement_fingerprint, sum(seg.total_exec_time_ms) DESC, sv.server_name, max(seg.database_name)
""";

    private static readonly string OldFingerprintRowsSql = $"""
        WITH {PgStatementFingerprintHourly.CutCteSql},
        seg AS (
            SELECT r.server_id, r.database_id, r.database_name, r.hour_start AS hr, r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint = $3::uuid AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at AND {PgStatementFingerprintHourly.RollupWindowBoundSql}
            UNION ALL
            SELECT s.server_id, s.database_id, s.database_name, date_trunc('hour', s.collection_time), s.delta_calls, coalesce(s.delta_total_exec_time_ms, 0)
            FROM cut
            {OldRawTailJoinSql}
            JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid AND t.statement_fingerprint = $3::uuid
            WHERE s.delta_calls > 0 AND {PgStatementFingerprintHourly.NotServiceStatementSql}
        )
        SELECT sv.server_name, sv.display_name, seg.database_id, max(seg.database_name) AS database_name,
               sum(seg.calls)::bigint AS calls, sum(seg.total_exec_time_ms)::bigint AS total_exec_time_ms,
               min(seg.hr) AS first_hour, max(seg.hr) AS last_hour
        FROM seg
        JOIN collect.servers AS sv ON sv.server_id = seg.server_id
        GROUP BY sv.server_name, sv.display_name, seg.database_id
        ORDER BY sum(seg.total_exec_time_ms) DESC, sv.server_name, max(seg.database_name)
""";

    private static readonly string OldWithheldSql = $"""
        WITH {PgStatementFingerprintHourly.CutCteSql},
        seg AS (
            SELECT r.calls, r.total_exec_time_ms
            FROM cut
            JOIN collect.pg_statement_fingerprint_hourly AS r ON r.server_id = cut.server_id
            WHERE r.statement_fingerprint IS NULL AND r.hour_start >= cut.roll_from AND r.hour_start < cut.cut_at AND {PgStatementFingerprintHourly.RollupWindowBoundSql}
            UNION ALL
            SELECT s.delta_calls, coalesce(s.delta_total_exec_time_ms, 0)
            FROM cut
            {OldRawTailJoinSql}
            LEFT JOIN collect.pg_statement_text AS t ON t.server_id = s.server_id AND t.queryid = s.queryid
            WHERE s.delta_calls > 0 AND t.statement_fingerprint IS NULL AND {PgStatementFingerprintHourly.NotServiceStatementSql}
        )
        SELECT coalesce(sum(calls), 0)::bigint, coalesce(sum(total_exec_time_ms), 0)::bigint FROM seg
""";

    [Fact]
    public async Task TheRawArmsTextJoin_FollowsTheSummedStatsKeys_AndTheStatementsReturnTheSameRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedTextArmAsync(store, postgres, ct);
        /* The seeded text table holds a few thousand rows, where a sequential scan with LIMIT 1 can look cheaper than the index the real table's size picks. */
        await ExecAsync(store, "SET enable_seqscan = off", ct);

        Guid fingerprint;
        await using (var lookup = new NpgsqlCommand($"SELECT statement_fingerprint FROM collect.pg_statement_text WHERE server_id = 1 AND queryid = {TextQueryId(1, 1, 1)}", store))
        {
            fingerprint = (Guid)(await lookup.ExecuteScalarAsync(ct))!;
        }

        var slowerOld = await RowsAsync(store, OldSlowerDatabaseFleetRowsSql, SlowerParameters(), ct);
        var slowerNew = await RowsAsync(store, PgStatementFingerprintHourly.SlowerDatabaseFleetRowsSql, SlowerParameters(), ct);
        Assert.NotEmpty(slowerOld);
        Assert.Contains(slowerOld, r => r.Contains("|True|", StringComparison.Ordinal));
        Assert.Contains(slowerOld, r => r.Contains("|False|", StringComparison.Ordinal));
        Assert.Equal(slowerOld, slowerNew);

        var fingerprintOld = await RowsAsync(store, OldFingerprintRowsSql, FingerprintParameters(fingerprint), ct);
        Assert.NotEmpty(fingerprintOld);
        Assert.Equal(fingerprintOld, await RowsAsync(store, PgStatementFingerprintHourly.FingerprintRowsSql, FingerprintParameters(fingerprint), ct));

        var withheldOld = await RowsAsync(store, OldWithheldSql, WithheldParameters(), ct);
        Assert.NotEqual("0|0", withheldOld.Single());
        Assert.Equal(withheldOld, await RowsAsync(store, PgStatementFingerprintHourly.WithheldSql, WithheldParameters(), ct));

        /* The text rows a statement may read: one probe per summed stats key (the target's own arm and the fleet arm), plus a lookup of one text row per ranked fingerprint. */
        var from = WindowStart.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var to = Now.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var keys = $"SELECT count(*) FROM (SELECT server_id, queryid, database_id, user_id, date_trunc('hour', collection_time) FROM collect.pg_statement_stats WHERE collection_time >= '{from}' AND collection_time <= '{to}' AND delta_calls > 0";
        var ownKeys = await CountAsync(store, keys + " AND server_id = 1 GROUP BY 1, 2, 3, 4, 5) AS k", ct);
        var fleetKeys = await CountAsync(store, keys + " GROUP BY 1, 2, 3, 4, 5) AS k", ct);
        var allowed = ownKeys + fleetKeys + 2;
        var textRows = 2L * 3 * QueriesPerFingerprint;

        var (oldRows, oldBlocks) = await TextReadByAsync(store, OldSlowerDatabaseFleetRowsSql, SlowerParameters(), ct);
        var (newRows, newBlocks) = await TextReadByAsync(store, PgStatementFingerprintHourly.SlowerDatabaseFleetRowsSql, SlowerParameters(), ct);
        await File.WriteAllTextAsync("probe12409-text.txt", $"text rows read old {oldRows} new {newRows}, blocks old {oldBlocks} new {newBlocks}, own keys {ownKeys}, fleet keys {fleetKeys}, text rows {textRows}", ct);

        Assert.True(newRows <= allowed, $"the statement read {newRows} text rows for {ownKeys} own and {fleetKeys} fleet stats keys (old statement: {oldRows} rows, {oldBlocks} blocks; new: {newBlocks} blocks)");
        Assert.True(oldRows > allowed, $"the old statement read {oldRows} text rows, no more than the {allowed} the keys need, so this data does not tell the two apart");
    }
}
