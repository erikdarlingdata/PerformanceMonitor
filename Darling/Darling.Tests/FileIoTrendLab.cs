using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>LAB ONLY (#11777): removed before the PR.</summary>
[Collection("timing")]
public sealed class FileIoTrendLab
{
    private const int Charted = 5;
    private const int Bucket = 720;

    private static string? Base => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static int StableHash(string text)
    {
        var hash = 17;
        foreach (var ch in text) { hash = unchecked(hash * 31 + ch); }
        return hash;
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 1800 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static string Hash(string e) => "(hashint8((" + e + ")::bigint)::bigint & 2147483647)";

    private static async Task SeedAsync(NpgsqlConnection c, DateTime end, CancellationToken ct, StringBuilder log)
    {
        var cols = new List<(string Name, string Type, bool NotNull, bool HasDef, char Gen, char Ident)>();
        await using (var cmd = new NpgsqlCommand(
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, a.atthasdef, a.attgenerated::text, a.attidentity::text FROM pg_attribute a WHERE a.attrelid = 'file_io_stats'::regclass AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum", c))
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                cols.Add((r.GetString(0), r.GetString(1), r.GetBoolean(2), r.GetBoolean(3), r.GetString(4).FirstOrDefault(), r.GetString(5).FirstOrDefault()));
            }
        }

        log.AppendLine("columns: " + string.Join(",", cols.Select(x => x.Name + ":" + x.Type + (x.HasDef ? "*" : ""))));
        var start = end.AddDays(-7);
        var servers = new (int Id, string Name, int Rows)[] { (9001, "SeedBusy01", 200), (9002, "SeedBlocking01", 200), (9003, "SeedQuiet01", 10), (9004, "SeedQuiet02", 10) };
        foreach (var (id, name, rows) in servers)
        {
            for (var day = 0; day < 7; day++)
            {
                var dayStart = start.AddDays(day);
                var values = new List<string>();
                var names = new List<string>();
                foreach (var col in cols)
                {
                    if (col.Gen == 's' || col.Ident == 'a' || col.Ident == 'd') { continue; }
                    var salt = Math.Abs(StableHash("file_io_stats." + col.Name)) % 100000;
                    var h = Hash("k * 131 + " + salt);
                    string? expr = null;
                    switch (col.Name)
                    {
                        case "collection_time": expr = "ts"; break;
                        case "server_id": expr = id.ToString(CultureInfo.InvariantCulture); break;
                        case "server_name": expr = "'" + name + "'"; break;
                        case "collection_id": if (!col.HasDef) { expr = (id * 1_000_000_000_000L + day * 1_000_000_000L).ToString(CultureInfo.InvariantCulture) + " + i"; } break;
                        case "database_name": expr = "'SeedDb' || lpad((k % 20)::text, 3, '0')"; break;
                        case "sample_interval_seconds": expr = "60"; break;
                        default:
                            if (col.HasDef) { break; }
                            if (col.Name.StartsWith("delta_", StringComparison.Ordinal))
                            {
                                expr = "(CASE WHEN " + Hash("i * 977") + " % 5 = 0 THEN 0 ELSE 1 + " + h + " % 997 END)::" + col.Type;
                            }
                            else if (col.Type is "bigint") { expr = "(" + h + " % 1000000)::bigint"; }
                            else if (col.Type is "integer") { expr = "(" + h + " % 100000)::int"; }
                            else if (col.Type is "smallint") { expr = "(" + h + " % 100)::smallint"; }
                            else if (col.Type.StartsWith("timestamp", StringComparison.Ordinal)) { expr = "ts"; }
                            else if (col.Type is "text" || col.Type.StartsWith("character", StringComparison.Ordinal)) { expr = "'" + col.Name + "_' || (" + h + " % 25)"; }
                            else if (col.Type is "double precision" or "real") { expr = "(" + h + " % 10000) / 100.0"; }
                            else if (col.Type.StartsWith("numeric", StringComparison.Ordinal)) { expr = "((" + h + " % 100000) / 100.0)::" + col.Type; }
                            else if (col.Type is "boolean") { expr = "false"; }
                            else if (col.NotNull) { throw new InvalidOperationException("no value for " + col.Name + " " + col.Type); }
                            break;
                    }

                    if (expr is null) { continue; }
                    names.Add("\"" + col.Name + "\"");
                    values.Add(expr);
                }

                var total = 1440L * rows;
                var sql = "INSERT INTO file_io_stats (" + string.Join(", ", names) + ") SELECT " + string.Join(", ", values)
                    + " FROM (SELECT g AS i, g % " + rows + " AS k, TIMESTAMP '" + dayStart.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)
                    + "' + (g / " + rows + ") * INTERVAL '1 minute' AS ts FROM generate_series(0::bigint, " + (total - 1) + "::bigint) AS g) s";
                await Exec(c, sql, ct);
            }
        }
    }

    private static NpgsqlCommand Cmd(NpgsqlConnection c, string sql, DateTime start, DateTime end, bool trend, Series? ranked)
    {
        var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 600 };
        DarlingMcpReadParameters.AddWindow(cmd, 9001, start, end);
        cmd.Parameters.Add(DatabaseFilter.All.Parameter());
        if (trend)
        {
            DarlingMcpReadParameters.AddInt(cmd, Charted);
            DarlingMcpReadParameters.AddInt(cmd, Bucket);
        }

        if (ranked is not null)
        {
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = ranked.Db });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = ranked.Type });
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = ranked.Name });
        }

        return cmd;
    }

    private sealed record Series(string?[] Db, string?[] Type, string?[] Name);

    private static async Task<(string Text, long Ms, Series Ranked)> RunAsync(NpgsqlConnection c, string sql, DateTime start, DateTime end, bool trend, Series? ranked, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        await using var cmd = Cmd(c, sql, start, end, trend, ranked);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var sb = new StringBuilder();
        var db = new List<string?>(); var ty = new List<string?>(); var nm = new List<string?>();
        while (await r.ReadAsync(ct))
        {
            for (var i = 0; i < r.FieldCount; i++)
            {
                sb.Append(r.IsDBNull(i) ? "~" : r.GetValue(i) switch { double d => d.ToString("R", CultureInfo.InvariantCulture), var v => Convert.ToString(v, CultureInfo.InvariantCulture) }).Append('|');
            }

            sb.AppendLine();
            if (!trend) { db.Add(r.IsDBNull(0) ? null : r.GetString(0)); ty.Add(r.IsDBNull(1) ? null : r.GetString(1)); nm.Add(r.IsDBNull(2) ? null : r.GetString(2)); }
        }

        sw.Stop();
        return (sb.ToString(), sw.ElapsedMilliseconds, new Series(db.ToArray(), ty.ToArray(), nm.ToArray()));
    }

    private static async Task ExplainAsync(NpgsqlConnection c, string name, string sql, DateTime start, DateTime end, bool trend, Series? ranked, CancellationToken ct, StringBuilder log)
    {
        await using var cmd = Cmd(c, "EXPLAIN (ANALYZE, BUFFERS) " + sql, start, end, trend, ranked);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var n = 0;
        while (await r.ReadAsync(ct))
        {
            var line = r.GetString(0);
            if (line.Contains("->") || line.Contains("Execution Time") || line.Contains("Sort Method") || line.Contains("Batches") || line.Contains("Workers Launched") || line.Contains("Memory Usage"))
            {
                if (n++ < 40) { log.AppendLine("PLAN " + name + ": " + (line.Length > 170 ? line[..170] : line)); }
            }
        }
    }

    // CANDIDATES
    public const string SeriesTwoLevel = """
        WITH per_file AS (
            SELECT database_name, file_type, file_name,
                   SUM(delta_stall_read_ms + delta_stall_write_ms) AS stall_ms,
                   SUM(delta_reads + delta_writes) AS ops
            FROM v_file_io_stats
            WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   (delta_reads > 0 OR delta_writes > 0)
            AND   sample_interval_seconds IS DISTINCT FROM 0
            GROUP BY database_name, file_type, file_name
        ),
        ranked AS (
            SELECT database_name, file_type,
                   CASE WHEN cardinality($4::text[]) = 1 THEN file_name END AS file_name,
                   COUNT(file_name) AS files,
                   CAST(SUM(stall_ms) AS bigint) AS stall_ms,
                   CAST(SUM(ops) AS bigint) AS ops,
                   ROW_NUMBER() OVER (ORDER BY SUM(stall_ms) DESC, SUM(ops) DESC, database_name, file_type,
                                      CASE WHEN cardinality($4::text[]) = 1 THEN file_name END) AS series_rank
            FROM per_file
            GROUP BY database_name, file_type, CASE WHEN cardinality($4::text[]) = 1 THEN file_name END
        )
        SELECT database_name, file_type, file_name, files, stall_ms, ops, series_rank FROM ranked ORDER BY series_rank
        """;

    public const string TrendRankedParam = """
        WITH ranking AS (
            SELECT r.database_name, r.file_type, COALESCE('v' || r.file_name, 'n') AS name_key, r.series_rank, r.file_name
            FROM unnest($7::text[], $8::text[], $9::text[]) WITH ORDINALITY AS r(database_name, file_type, file_name, series_rank)
        ),
        labelled AS (
            SELECT f.collection_time,
                CASE WHEN r.series_rank <= $5 THEN f.database_name ELSE '(other)' END AS database_name,
                CASE WHEN r.series_rank <= $5 THEN f.file_type ELSE '(other)' END AS file_type,
                CASE WHEN r.series_rank <= $5 THEN r.file_name WHEN cardinality($4::text[]) = 1 THEN '(other)' ELSE NULL END AS file_name,
                f.delta_reads, f.delta_writes, f.delta_stall_read_ms, f.delta_stall_write_ms
            FROM v_file_io_stats AS f
            JOIN ranking AS r
              ON r.database_name = f.database_name AND r.file_type = f.file_type
             AND r.name_key = COALESCE('v' || CASE WHEN cardinality($4::text[]) = 1 THEN f.file_name END, 'n')
            WHERE f.server_id = $1 AND f.collection_time > $2 AND f.collection_time <= $3
            AND   ($4::text[] IS NULL OR f.database_name = ANY($4))
            AND   f.sample_interval_seconds IS DISTINCT FROM 0
        ),
        per_collection AS (
            SELECT collection_time, database_name, file_type, file_name,
                SUM(delta_reads) AS reads, SUM(delta_writes) AS writes,
                SUM(CAST(delta_stall_read_ms AS double precision)) AS stall_read_ms,
                SUM(CAST(delta_stall_write_ms AS double precision)) AS stall_write_ms
            FROM labelled
            GROUP BY collection_time, database_name, file_type, file_name
        )
        SELECT
            GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, TIMESTAMP '2000-01-01 00:00:00'), $2) AS bucket_start,
            database_name, file_type, file_name,
            CAST(SUM(reads) AS bigint) AS reads, CAST(SUM(writes) AS bigint) AS writes,
            SUM(stall_read_ms) AS stall_read_ms, SUM(stall_write_ms) AS stall_write_ms,
            SUM(stall_read_ms) / NULLIF(CAST(SUM(reads) AS double precision), 0) AS avg_read_latency_ms,
            SUM(stall_write_ms) / NULLIF(CAST(SUM(writes) AS double precision), 0) AS avg_write_latency_ms,
            MAX(stall_read_ms / NULLIF(CAST(reads AS double precision), 0)) AS peak_read_latency_ms,
            MAX(stall_write_ms / NULLIF(CAST(writes AS double precision), 0)) AS peak_write_latency_ms
        FROM per_collection
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2, 3, 4
        """;

    public const string TrendSelfMaterialized = """
        WITH base AS MATERIALIZED (
            SELECT collection_time, database_name, file_type,
                CASE WHEN cardinality($4::text[]) = 1 THEN file_name END AS file_name,
                delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms,
                (delta_reads > 0 OR delta_writes > 0) AS active
            FROM v_file_io_stats
            WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   sample_interval_seconds IS DISTINCT FROM 0
        ),
        series AS (
            SELECT database_name, file_type, file_name,
                SUM(delta_stall_read_ms + delta_stall_write_ms) FILTER (WHERE active) AS stall_ms,
                SUM(delta_reads + delta_writes) FILTER (WHERE active) AS ops
            FROM base GROUP BY database_name, file_type, file_name
            HAVING COUNT(*) FILTER (WHERE active) > 0
        ),
        ranked_series AS MATERIALIZED (
            SELECT database_name, file_type, file_name,
                DENSE_RANK() OVER (ORDER BY stall_ms DESC, ops DESC, database_name, file_type, file_name) AS series_rank
            FROM series
        ),
        labelled AS (
            SELECT b.collection_time,
                CASE WHEN r.series_rank <= $5 THEN b.database_name ELSE '(other)' END AS database_name,
                CASE WHEN r.series_rank <= $5 THEN b.file_type ELSE '(other)' END AS file_type,
                CASE WHEN r.series_rank <= $5 THEN b.file_name WHEN cardinality($4::text[]) = 1 THEN '(other)' ELSE NULL END AS file_name,
                b.delta_reads, b.delta_writes, b.delta_stall_read_ms, b.delta_stall_write_ms
            FROM base AS b
            JOIN ranked_series AS r
              ON r.database_name = b.database_name AND r.file_type = b.file_type
             AND COALESCE('v' || r.file_name, 'n') = COALESCE('v' || b.file_name, 'n')
        ),
        per_collection AS (
            SELECT collection_time, database_name, file_type, file_name,
                SUM(delta_reads) AS reads, SUM(delta_writes) AS writes,
                SUM(CAST(delta_stall_read_ms AS double precision)) AS stall_read_ms,
                SUM(CAST(delta_stall_write_ms AS double precision)) AS stall_write_ms
            FROM labelled
            GROUP BY collection_time, database_name, file_type, file_name
        )
        SELECT
            GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, TIMESTAMP '2000-01-01 00:00:00'), $2) AS bucket_start,
            database_name, file_type, file_name,
            CAST(SUM(reads) AS bigint) AS reads, CAST(SUM(writes) AS bigint) AS writes,
            SUM(stall_read_ms) AS stall_read_ms, SUM(stall_write_ms) AS stall_write_ms,
            SUM(stall_read_ms) / NULLIF(CAST(SUM(reads) AS double precision), 0) AS avg_read_latency_ms,
            SUM(stall_write_ms) / NULLIF(CAST(SUM(writes) AS double precision), 0) AS avg_write_latency_ms,
            MAX(stall_read_ms / NULLIF(CAST(reads AS double precision), 0)) AS peak_read_latency_ms,
            MAX(stall_write_ms / NULLIF(CAST(writes AS double precision), 0)) AS peak_write_latency_ms
        FROM per_collection
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2, 3, 4
        """;

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Base is not null, "no pg");
        var ct = TestContext.Current.CancellationToken;
        var log = new StringBuilder();
        await using var scratch = await ScratchPostgres.CreateAsync(Base!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "no timescale");
        await Exec(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await Exec(c, TimescaleSupport.EnableCompressionSql("file_io_stats"), ct);
        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        end = new DateTime(end.Year, end.Month, end.Day, end.Hour, end.Minute, 0, DateTimeKind.Unspecified);
        var sw = Stopwatch.StartNew();
        try
        {
            await SeedAsync(c, end, ct, log);
            log.AppendLine("seed ms " + sw.ElapsedMilliseconds);
            await Exec(c, "SELECT compress_chunk(ch, if_not_compressed => true) FROM show_chunks('file_io_stats', older_than => TIMESTAMP '" + end.AddDays(-1).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "') AS ch", ct);
            await Exec(c, "ANALYZE file_io_stats", ct);
            log.AppendLine("compress+analyze ms " + sw.ElapsedMilliseconds);
            await using (var cmd = new NpgsqlCommand("SELECT count(*), (SELECT count(*) FROM show_chunks('file_io_stats')), (SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name='file_io_stats' AND is_compressed) FROM file_io_stats", c))
            await using (var r = await cmd.ExecuteReaderAsync(ct))
            {
                await r.ReadAsync(ct);
                log.AppendLine("rows " + r.GetInt64(0) + " chunks " + r.GetInt64(1) + " compressed " + r.GetInt64(2));
            }

            var start = end.AddHours(-168);
            var (devSeriesText, _, ranked) = await RunAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, false, null, ct);
            var (devTrendText, _, _) = await RunAsync(c, DarlingTrendReader.FileIoTrendSql, start, end, true, null, ct);
            log.AppendLine("dev series rows " + ranked.Db.Length + " trend rows " + devTrendText.Split('\n').Length);
            var times = new Dictionary<string, List<long>>();
            void Add(string k, long ms) { if (!times.TryGetValue(k, out var l)) { times[k] = l = []; } l.Add(ms); }
            var eq = new Dictionary<string, bool>();
            for (var run = 0; run < 7; run++)
            {
                var a = await RunAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, false, null, ct); Add("series.dev", a.Ms);
                var b = await RunAsync(c, SeriesTwoLevel, start, end, false, null, ct); Add("series.S2", b.Ms); eq["series.S2"] = b.Text == devSeriesText;
                var d = await RunAsync(c, DarlingTrendReader.FileIoTrendSql, start, end, true, null, ct); Add("trend.dev", d.Ms); eq["trend.dev"] = d.Text == devTrendText;
                var e = await RunAsync(c, TrendRankedParam, start, end, true, ranked, ct); Add("trend.T1", e.Ms); eq["trend.T1"] = e.Text == devTrendText;
                var f = await RunAsync(c, TrendSelfMaterialized, start, end, true, null, ct); Add("trend.T2", f.Ms); eq["trend.T2"] = f.Text == devTrendText;
            }

            foreach (var (k, l) in times)
            {
                var s = l.OrderBy(x => x).ToList();
                log.AppendLine($"TIME {k}: median {s[s.Count / 2]} min {s[0]} max {s[^1]} eq {(eq.TryGetValue(k, out var v) ? v.ToString() : "-")}");
            }

            await ExplainAsync(c, "series.dev", DarlingTrendReader.FileIoSeriesSql, start, end, false, null, ct, log);
            await ExplainAsync(c, "series.S2", SeriesTwoLevel, start, end, false, null, ct, log);
            await ExplainAsync(c, "trend.dev", DarlingTrendReader.FileIoTrendSql, start, end, true, null, ct, log);
            await ExplainAsync(c, "trend.T1", TrendRankedParam, start, end, true, ranked, ct, log);
            await ExplainAsync(c, "trend.T2", TrendSelfMaterialized, start, end, true, null, ct, log);
        }
        catch (Exception ex)
        {
            log.AppendLine("EXC " + ex.GetType().Name + ": " + ex.Message.Replace('\n', ' '));
        }
        finally
        {
            File.WriteAllText(Path.Combine(Directory.GetCurrentDirectory(), "lab-out.txt"), log.ToString());
        }
    }
}
