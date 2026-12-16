using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* TEMPORARY lab for #11774, removed before the push. */
public sealed class ZzHintTextLab
{
    private const int ServerId = 11775;
    private static string? Base => Environment.GetEnvironmentVariable("DARLING_TEST_PG");
    private static void Keep(string line) => Console.WriteLine("KEEP: " + line);

    private const string DevSql = @"
SELECT k.database_name, k.query_id, LEFT(COALESCE(
    (SELECT x.query_sql_text FROM query_store_text AS x WHERE x.server_id = $1 AND x.database_name = k.database_name AND x.query_id = k.query_id),
    (SELECT s.query_text FROM query_store_stats AS s
      WHERE s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
      AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
      ORDER BY s.collection_time DESC, s.collection_id DESC LIMIT 1)), 1001)
FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)";

    private const string PrSql = @"
WITH k AS (
    SELECT database_name, query_id FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)),
dim AS (
    SELECT k.database_name, k.query_id, x.query_sql_text
    FROM k
    JOIN query_store_text AS x ON x.server_id = $1 AND x.database_name = k.database_name AND x.query_id = k.query_id
    WHERE x.query_sql_text IS NOT NULL),
miss AS (
    SELECT k.database_name, k.query_id FROM k
    WHERE NOT EXISTS (SELECT 1 FROM dim AS d WHERE d.database_name = k.database_name AND d.query_id = k.query_id)),
inl AS (
    SELECT DISTINCT ON (s.database_name, s.query_id) s.database_name, s.query_id, s.query_text
    FROM query_store_stats AS s
    JOIN miss AS m ON m.database_name = s.database_name AND m.query_id = s.query_id
    WHERE s.server_id = $1 AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
    ORDER BY s.database_name, s.query_id, s.collection_time DESC, s.collection_id DESC)
SELECT k.database_name, k.query_id, LEFT(COALESCE(d.query_sql_text, i.query_text), 1001)
FROM k
LEFT JOIN dim AS d ON d.database_name = k.database_name AND d.query_id = k.query_id
LEFT JOIN inl AS i ON i.database_name = k.database_name AND i.query_id = k.query_id";

    /* Step 2 variants. $1 server, $2 start, $3 bound, $4 dbs, $5 queries. */
    private const string S2a = @"
SELECT DISTINCT ON (s.database_name, s.query_id) s.database_name, s.query_id, LEFT(s.query_text, 1001)
FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)
JOIN query_store_stats AS s ON s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
 AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
ORDER BY s.database_name, s.query_id, s.collection_time DESC, s.collection_id DESC";

    private const string S2b = @"
WITH pick AS (
    SELECT DISTINCT ON (s.database_name, s.query_id) s.database_name, s.query_id, s.collection_time, s.collection_id
    FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)
    JOIN query_store_stats AS s ON s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
     AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
    ORDER BY s.database_name, s.query_id, s.collection_time DESC, s.collection_id DESC)
SELECT p.database_name, p.query_id, LEFT(t.query_text, 1001)
FROM pick AS p
JOIN query_store_stats AS t ON t.server_id = $1 AND t.database_name = p.database_name AND t.query_id = p.query_id
 AND t.collection_time = p.collection_time AND t.collection_id = p.collection_id";

    /* Step 2 variant c: a sort-free newest-per-query by two hash aggregates is not possible, so narrow the sort keys and let the
       text ride as an aggregate of the max key (collection_time, collection_id) packed in one bigint-free composite. */
    private const string S2c = @"
SELECT g.database_name, g.query_id, LEFT(g.pk[3], 1001)
FROM (
  SELECT s.database_name, s.query_id,
         (array_agg(ARRAY[s.collection_time::text, s.collection_id::text, s.query_text] ORDER BY s.collection_time DESC, s.collection_id DESC))[1] AS pk
  FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)
  JOIN query_store_stats AS s ON s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
   AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
  GROUP BY s.database_name, s.query_id) AS g";

    private const string S1 = @"
SELECT k.database_name, k.query_id, LEFT(COALESCE(
    (SELECT x.query_sql_text FROM query_store_text AS x WHERE x.server_id = $1 AND x.database_name = k.database_name AND x.query_id = k.query_id),
    (SELECT s.query_text FROM query_store_stats AS s
      WHERE s.server_id = $1 AND s.database_name = k.database_name AND s.query_id = k.query_id
      AND s.collection_time > $2 AND s.collection_time <= $3 AND s.query_text IS NOT NULL
      ORDER BY s.collection_time DESC, s.collection_id DESC LIMIT 1)), 1001)
FROM unnest($4::text[], $5::bigint[]) AS k(database_name, query_id)";

    private static NpgsqlCommand Cmd(NpgsqlConnection c, string sql, DateTime a, DateTime b, (string Db, long Q)[] keys)
    {
        var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 600 };
        cmd.Parameters.AddWithValue(ServerId);
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(a, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(b, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, keys.Select(k => k.Db).ToArray());
        cmd.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, keys.Select(k => k.Q).ToArray());
        return cmd;
    }

    private static async Task<List<(string Db, long Q, string? T)>> Rows(NpgsqlConnection c, string sql, DateTime a, DateTime b, (string, long)[] keys, string? explain, double[] buf, CancellationToken ct)
    {
        var rows = new List<(string, long, string?)>();
        if (explain is not null)
        {
            await using var e = Cmd(c, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, a, b, keys);
            var json = (string)(await e.ExecuteScalarAsync(ct))!;
            using var doc = JsonDocument.Parse(json);
            var plan = doc.RootElement[0];
            var top = plan.GetProperty("Plan");
            var hit = top.GetProperty("Shared Hit Blocks").GetInt64();
            var read = top.TryGetProperty("Shared Read Blocks", out var rd) ? rd.GetInt64() : 0;
            buf[0] += hit; buf[1] += read;
            return rows;
        }

        await using var cmd = Cmd(c, sql, a, b, keys);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct)) rows.Add((r.GetString(0), r.GetInt64(1), r.IsDBNull(2) ? null : r.GetString(2)));
        return rows;
    }

    private static string Sig(List<(string Db, long Q, string? T)> rows) =>
        string.Join("\n", rows.OrderBy(x => x.Db, StringComparer.Ordinal).ThenBy(x => x.Q).Select(x => x.Db + "|" + x.Q + "|" + (x.T ?? "<null>")));

    private enum M { Dev, Pr, A, B, C }

    private static async Task<List<(string Db, long Q, string? T)>> Run(NpgsqlConnection c, M m, DateTime start, DateTime end, (string Db, long Q)[] keys, bool explain, double[] buf, CancellationToken ct)
    {
        string? ex = explain ? "x" : null;
        if (m == M.Dev) return await Rows(c, DevSql, start, end, keys, ex, buf, ct);
        if (m == M.Pr) return await Rows(c, PrSql, start, end, keys, ex, buf, ct);
        var bound = start > end.AddDays(-1) ? start : end.AddDays(-1);
        var s1 = await Rows(c, S1, bound, end, keys, ex, buf, ct);
        if (explain)
        {
            if (bound > start)
            {
                /* the real run knows the missing set; time the explain on the missing keys of a plain run */
                var plain = await Rows(c, S1, bound, end, keys, null, buf, ct);
                var miss0 = plain.Where(x => x.T is null).Select(x => (x.Db, x.Q)).ToArray();
                if (miss0.Length > 0) await Rows(c, m == M.A ? S2a : m == M.B ? S2b : S2c, start, bound, miss0, ex, buf, ct);
            }
            return s1;
        }
        var miss = s1.Where(x => x.T is null).Select(x => (x.Db, x.Q)).ToArray();
        if (miss.Length == 0 || bound <= start) return s1;
        var s2 = await Rows(c, m == M.A ? S2a : m == M.B ? S2b : S2c, start, bound, miss, null, buf, ct);
        var found = s2.ToDictionary(x => (x.Db, x.Q), x => x.T);
        return s1.Select(x => x.T is null && found.TryGetValue((x.Db, x.Q), out var t) ? (x.Db, x.Q, t) : x).ToList();
    }

    [Fact]
    public async Task Lab()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Base), "no pg");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Base!, ct);
        var cs = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var c = new NpgsqlConnection(cs);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, null, ct);
        if (scratch.TimescaleEnabled)
        {
            await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
            await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", c);
            await stop.ExecuteNonQueryAsync(ct);
        }
        Keep("timescale=" + scratch.TimescaleEnabled);
        await PgTableTuning.ApplyAsync(c, null, ct);
        var end = LiveClock.AnchoredEnd();
        var sw = Stopwatch.StartNew();
        for (var d = 0; d < 9; d++)
        {
            var sql = string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, query_text)
SELECT {d}::bigint * 1000000000 + q * 1000 + s,
       timestamp '{end:yyyy-MM-dd HH:mm:ss}' - ({d} * 288 + s) * interval '5 minutes' - (q % 50) * interval '1 second',
       {ServerId}, 'srv', 'db' || (q % 4), q,
       CASE WHEN q <= 1736 OR (q BETWEEN 1737 AND 1776 AND {d} = 5) THEN 'text ' || q || ' d{d} s' || s || ' ' || repeat('x', 200) END
FROM generate_series(1, 3472) AS q CROSS JOIN generate_series(0, 287) AS s");
            await using var ins = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
            await ins.ExecuteNonQueryAsync(ct);
        }
        Keep($"seeded {sw.Elapsed.TotalSeconds:F0}s");
        if (scratch.TimescaleEnabled)
        {
            await using (var enable = new NpgsqlCommand(TimescaleSupport.EnableCompressionSql("query_store_stats"), c)) await enable.ExecuteNonQueryAsync(ct);
            await using var comp = new NpgsqlCommand("SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('query_store_stats'::regclass, older_than => @cut) AS c", c) { CommandTimeout = 1800 };
            comp.Parameters.Add(new NpgsqlParameter { ParameterName = "cut", NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end.Date, DateTimeKind.Unspecified) });
            Keep("compressed chunks=" + await comp.ExecuteScalarAsync(ct));
            await using var cnt = new NpgsqlCommand("SELECT count(*) FILTER (WHERE is_compressed), count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'query_store_stats'", c);
            await using var cr = await cnt.ExecuteReaderAsync(ct);
            await cr.ReadAsync(ct);
            Keep($"chunks compressed {cr.GetInt64(0)} of {cr.GetInt64(1)}");
        }
        await using (var an = new NpgsqlCommand("ANALYZE collect.query_store_stats; ANALYZE collect.query_store_text", c) { CommandTimeout = 600 }) await an.ExecuteNonQueryAsync(ct);

        (string, long)[] Ids(int lo, int hi) => Enumerable.Range(lo, hi - lo + 1).Select(q => ("db" + (q % 4), (long)q)).ToArray();
        var cases = new (string Name, (string, long)[] Keys)[] { ("T", Ids(1, 1736)), ("N", Ids(1777, 3472)), ("M", Ids(1, 3472)) };
        var methods = new[] { M.Dev, M.Pr, M.A, M.B, M.C };
        var buf0 = new double[2];

        /* the same rows in every case */
        foreach (var (name, keys) in cases)
            foreach (var hours in new[] { 24, 168 })
            {
                var sigs = new Dictionary<M, string>();
                foreach (var m in methods) sigs[m] = Sig(await Run(c, m, end.AddHours(-hours), end, keys, false, buf0, ct));
                Keep($"{name} {hours}h same rows: pr={sigs[M.Pr] == sigs[M.Dev]} a={sigs[M.A] == sigs[M.Dev]} b={sigs[M.B] == sigs[M.Dev]} c={sigs[M.C] == sigs[M.Dev]} nonnull={sigs[M.Dev].Split('\n').Count(l => !l.EndsWith("<null>", StringComparison.Ordinal))}");
            }

        var times = new Dictionary<(string, int, M), List<double>>();
        for (var round = 0; round < 7; round++)
            foreach (var (name, keys) in cases)
                foreach (var hours in new[] { 24, 168 })
                    foreach (var m in methods)
                    {
                        var t = Stopwatch.StartNew();
                        await Run(c, m, end.AddHours(-hours), end, keys, false, buf0, ct);
                        var k = (name, hours, m);
                        if (!times.TryGetValue(k, out var l)) times[k] = l = new List<double>();
                        l.Add(t.Elapsed.TotalMilliseconds);
                    }

        foreach (var (name, _) in cases)
            foreach (var hours in new[] { 24, 168 })
                foreach (var m in methods)
                {
                    var l = times[(name, hours, m)];
                    var rest = l.Skip(1).OrderBy(x => x).ToList();
                    Keep($"{name} {hours}h {m,-3} first={l[0]:F0} med={rest[rest.Count / 2]:F0} min={rest[0]:F0} max={rest[^1]:F0}");
                }

        foreach (var (name, keys) in cases)
        {
            var sb = new List<string>();
            foreach (var m in methods)
            {
                var b = new double[2];
                await Run(c, m, end.AddHours(-168), end, keys, true, b, ct);
                sb.Add($"{m}={b[0]:F0}/{b[1]:F0}");
            }
            Keep($"{name} 168h buffers hit/read: " + string.Join(" ", sb));
        }
    }
}
