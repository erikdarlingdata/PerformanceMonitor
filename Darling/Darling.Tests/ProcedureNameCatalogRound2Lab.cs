using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #11583 round 2 measurements (PM_CATALOG_LAB=1): WAL per catalog batch, old SQL against new, and the catalog read on a compressed chunk, old shape against new. */
public sealed class ProcedureNameCatalogRound2Lab
{
    private const string OldUpsert = @"
INSERT INTO collect.procedure_name_catalog AS k (server_id, database_name, schema_name, object_name, first_seen, last_seen)
SELECT p.server_id, p.database_name, COALESCE(p.schema_name, ''), p.object_name, min(p.collection_time), max(p.collection_time)
FROM collect.procedure_stats AS p
WHERE p.server_id = $1 AND p.collection_time = $2 AND p.database_name IS NOT NULL AND p.object_name IS NOT NULL
GROUP BY p.server_id, p.database_name, COALESCE(p.schema_name, ''), p.object_name
ON CONFLICT (server_id, database_name, schema_name, object_name) DO UPDATE SET
    first_seen = LEAST(k.first_seen, excluded.first_seen),
    last_seen = GREATEST(k.last_seen, excluded.last_seen)
WHERE k.last_seen < excluded.last_seen - interval '1 hour' OR k.first_seen > excluded.first_seen";

    private static void Keep(string line) => Console.WriteLine("KEEP: " + line);

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct, params object[] ps)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 1800 };
        foreach (var p in ps) { cmd.Parameters.AddWithValue(p); }
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection c, string sql, CancellationToken ct, params object[] ps)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 1800 };
        foreach (var p in ps) { cmd.Parameters.AddWithValue(p); }
        return await cmd.ExecuteScalarAsync(ct);
    }

    private static async Task<List<string>> PlanAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        var lines = new List<string>();
        await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) " + sql, c) { CommandTimeout = 1800 };
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct)) { lines.Add(r.GetString(0)); }
        return lines;
    }

    private static string Median(List<long> v) => v.OrderBy(x => x).ElementAt(v.Count / 2).ToString(CultureInfo.InvariantCulture);

    [Fact]
    public async Task Lab_WalPerBatch_AndCompressedArmA()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_CATALOG_LAB") == "1", "Set PM_CATALOG_LAB=1.");
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await ExecAsync(c, ProcedureNameCatalog.MigrationSql, ct);
        Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "needs TimescaleDB");
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await ExecAsync(c, TimescaleSupport.EnableCompressionSql("collect.procedure_stats"), ct);
        await ExecAsync(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await ExecAsync(c, ProcedureStatsNameIndex.CreateSql, ct);

        /* ---- A: WAL bytes per batch of 400 names against a warm catalog ---- */
        var t0 = new DateTime(2026, 3, 2, 10, 0, 0, DateTimeKind.Unspecified);
        await ExecAsync(c,
            "INSERT INTO collect.procedure_stats(collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, execution_count, delta_execution_count, sample_interval_seconds) "
            + "SELECT row_number() OVER (), $1::timestamp + g.i * interval '1 minute', s.id, 'srv' || s.id, 'db1', 'dbo', 'usp_' || n.n, 'P', 5, 3, 60 "
            + "FROM (VALUES (1), (2)) AS s(id) CROSS JOIN generate_series(1, 400) AS n(n) CROSS JOIN generate_series(0, 11) AS g(i)", ct, t0);
        var oldWal = new List<long>(); var newWal = new List<long>(); var oldCk = new List<long>(); var newCk = new List<long>();
        foreach (var (server, sql) in new[] { (1, OldUpsert), (2, ProcedureNameCatalog.CatalogUpsertSql) })
        {
            await ExecAsync(c, sql, ct, server, t0);
        }

        async Task<long> BatchAsync(int server, string sql, int minute, bool checkpoint)
        {
            if (checkpoint) { await ExecAsync(c, "CHECKPOINT", ct); }
            var before = (string)(await ScalarAsync(c, "SELECT pg_current_wal_lsn()::text", ct))!;
            await ExecAsync(c, sql, ct, server, t0.AddMinutes(minute));
            return Convert.ToInt64(await ScalarAsync(c, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)", ct, before), CultureInfo.InvariantCulture);
        }

        for (var minute = 1; minute <= 5; minute++)
        {
            oldWal.Add(await BatchAsync(1, OldUpsert, minute, false));
            newWal.Add(await BatchAsync(2, ProcedureNameCatalog.CatalogUpsertSql, minute, false));
        }

        for (var minute = 6; minute <= 10; minute++)
        {
            oldCk.Add(await BatchAsync(1, OldUpsert, minute, true));
            newCk.Add(await BatchAsync(2, ProcedureNameCatalog.CatalogUpsertSql, minute, true));
        }

        Keep($"WAL bytes per 400-name no-change batch, warm catalog, 5 batches each: old median {Median(oldWal)} (min {oldWal.Min()}, max {oldWal.Max()}); new median {Median(newWal)} (min {newWal.Min()}, max {newWal.Max()})");
        Keep($"WAL bytes per batch with a CHECKPOINT before each (full page images), 5 batches each: old median {Median(oldCk)} (min {oldCk.Min()}, max {oldCk.Max()}); new median {Median(newCk)} (min {newCk.Min()}, max {newCk.Max()})");
        Keep($"catalog rows {await ScalarAsync(c, "SELECT count(*) FROM collect.procedure_name_catalog", ct)}; rows with a lock (xmax <> 0) per server: old-SQL server {await ScalarAsync(c, "SELECT count(*) FROM collect.procedure_name_catalog WHERE server_id = 1 AND xmax::text::bigint <> 0", ct)}, new-SQL server {await ScalarAsync(c, "SELECT count(*) FROM collect.procedure_name_catalog WHERE server_id = 2 AND xmax::text::bigint <> 0", ct)}");

        await PartBAsync(baseCs!, "default sparse indexes", false, ct);
        await PartBAsync(baseCs!, "no sparse indexes", true, ct);
    }

    /// <summary>B: the catalog read on a raw and then a compressed window: 40 servers, 70 matching keys, 800 other names per server.</summary>
    private static async Task PartBAsync(string baseCs, string label, bool noSparse, CancellationToken ct)
    {
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await ExecAsync(c, ProcedureNameCatalog.MigrationSql, ct);
        Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "needs TimescaleDB");
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        if (noSparse)
        {
            try { await ExecAsync(c, "SET timescaledb.auto_sparse_indexes = off", ct); Keep($"[{label}] auto_sparse_indexes off"); }
            catch (PostgresException e) { Keep($"[{label}] could not turn sparse indexes off: {e.Message}"); }
        }

        await ExecAsync(c, TimescaleSupport.EnableCompressionSql("collect.procedure_stats"), ct);
        await ExecAsync(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await ExecAsync(c, ProcedureStatsNameIndex.CreateSql, ct);
        var end = LiveClock.AnchoredEnd().AddDays(-2);
        await ExecAsync(c,
            "INSERT INTO collect.procedure_stats(collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, execution_count, delta_execution_count, delta_worker_time, sample_interval_seconds) "
            + "SELECT row_number() OVER (), g.t, s.id, 'srv' || s.id, k.db, 'dbo', k.obj, 'P', 1000, 3, 100 + s.id, 60 "
            + "FROM generate_series(1, 40) AS s(id) "
            + "CROSS JOIN LATERAL (SELECT 'db1' AS db, 'usp_Target' AS obj UNION ALL SELECT 'db2', 'usp_Target' WHERE s.id <= 30 "
            + "                    UNION ALL SELECT db.db, 'usp_Other_' || n.n FROM (VALUES ('db1'), ('db2')) AS db(db) CROSS JOIN generate_series(1, 400) AS n(n)) AS k "
            + "CROSS JOIN generate_series($1::timestamp - interval '5 hours', $1::timestamp + interval '1 hour', interval '5 minutes') AS g(t)", ct, end);
        await ExecAsync(c, "INSERT INTO collect.procedure_name_catalog_coverage SELECT s.id, $1::timestamp - interval '7 hours', $1::timestamp + interval '1 hour' FROM generate_series(1, 40) AS s(id)", ct, end);
        await ExecAsync(c, "INSERT INTO collect.procedure_name_catalog SELECT p.server_id, p.database_name, COALESCE(p.schema_name, ''), p.object_name, min(p.collection_time), max(p.collection_time) FROM collect.procedure_stats AS p GROUP BY 1, 2, 3, 4", ct);
        await ExecAsync(c, "ANALYZE collect.procedure_stats", ct);
        await ExecAsync(c, "ANALYZE collect.procedure_name_catalog", ct);
        Keep($"[{label}] seeded: rows {await ScalarAsync(c, "SELECT count(*) FROM collect.procedure_stats", ct)}, matching keys {await ScalarAsync(c, "SELECT count(*) FROM collect.procedure_name_catalog WHERE object_name = 'usp_Target'", ct)}");

        var start = $"'{end.AddHours(-4):yyyy-MM-dd HH:mm:ss}'::timestamp";
        var stop = $"'{end:yyyy-MM-dd HH:mm:ss}'::timestamp";
        var fact = new[] { "f.object_name = 'usp_Target'" };
        var key = new[] { "k.object_name = 'usp_Target'" };
        var newRel = ComposeCompiler.ProcedureNameCatalogRelation(start, stop, "collection_time", null, null, null, fact, key);
        var oldRel = OldRelation(start, stop, "collection_time", fact, key);
        var oldSql = $"SELECT f.* FROM {oldRel} AS f";
        var newSql = $"SELECT f.* FROM {newRel} AS f";
        if (!noSparse) { Keep("new relation: " + newSql.Replace("\n", " ").Replace("  ", " ")); }

        foreach (var stage in new[] { "raw chunk", "compressed chunk" })
        {
            if (stage == "compressed chunk")
            {
                var compressed = await ScalarAsync(c, "SELECT count(compress_chunk(x, if_not_compressed => true)) FROM show_chunks('collect.procedure_stats') AS x", ct);
                await ExecAsync(c, "ANALYZE collect.procedure_stats", ct);
                Keep($"[{label}] chunks compressed {compressed}");
            }

            var oldOnly = await ScalarAsync(c, $"SELECT count(*) FROM (SELECT f::text FROM ({oldSql}) AS f EXCEPT ALL SELECT f::text FROM ({newSql}) AS f) AS d", ct);
            var newOnly = await ScalarAsync(c, $"SELECT count(*) FROM (SELECT f::text FROM ({newSql}) AS f EXCEPT ALL SELECT f::text FROM ({oldSql}) AS f) AS d", ct);
            var rows = await ScalarAsync(c, $"SELECT count(*) FROM ({newSql}) AS f", ct);
            Keep($"[{label}] [{stage}] rows new {rows}; rows only in old {oldOnly}; rows only in new {newOnly}");

            foreach (var (name, sql) in new[] { ("old", oldSql), ("new", newSql), ("old", oldSql), ("new", newSql), ("old", oldSql), ("new", newSql) })
            {
                var sw = Stopwatch.StartNew();
                await ScalarAsync(c, $"SELECT count(*) FROM ({sql}) AS f", ct);
                Keep($"[{label}] [{stage}] {name} shape run: {sw.ElapsedMilliseconds} ms");
            }

            foreach (var (name, sql) in new[] { ("old", oldSql), ("new", newSql) })
            {
                var plan = await PlanAsync(c, $"SELECT count(*) FROM ({sql}) AS f", ct);
                foreach (var line in plan.Where(l => l.Contains("ColumnarScan", StringComparison.Ordinal) || l.Contains("DecompressChunk", StringComparison.Ordinal)
                    || l.Contains("Execution Time", StringComparison.Ordinal) || l.Contains("Gather", StringComparison.Ordinal) || l.Contains("One-Time", StringComparison.Ordinal)
                    || l.Contains("Workers", StringComparison.Ordinal) || l.Contains("Batches", StringComparison.Ordinal) || l.Contains("Index Cond", StringComparison.Ordinal)
                    || l.Contains("Index Scan", StringComparison.Ordinal) || l.Contains("Seq Scan", StringComparison.Ordinal)).Take(40))
                {
                    Keep($"[{label}] [{stage}] {name} plan: {line.Trim()}");
                }
            }
        }
    }

    /// <summary>The relation as round 1 compiled it: one LATERAL probe per catalog key in arm (a), and arm (c) with no gate.</summary>
    private static string OldRelation(string startParam, string endParam, string timeColumn, IReadOnlyList<string> factClauses, IReadOnlyList<string> keyClauses)
    {
        const string schema = "collect";
        var table = $"{schema}.procedure_stats";
        var coverage = $"{schema}.procedure_name_catalog_coverage";
        var catalog = $"{schema}.procedure_name_catalog";
        string FullName(string alias) => DurationTrendRouting.ProcedureFullNameSql.Replace("schema_name", alias + ".schema_name", StringComparison.Ordinal).Replace("object_name", alias + ".object_name", StringComparison.Ordinal);
        var factWhere = string.Concat(factClauses.Select(c => $"\n          AND {c}"));
        var covered = $"ARRAY(SELECT cov.server_id FROM {coverage} AS cov WHERE cov.covered_from <= {startParam})";
        var window = $"{timeColumn} >= {startParam} AND {timeColumn} <= {endParam}";
        var walk = $"ARRAY(WITH RECURSIVE ids(id) AS (SELECT min(server_id) FROM {table} WHERE {window} UNION ALL SELECT (SELECT min(server_id) FROM {table} WHERE server_id > ids.id AND {window}) FROM ids WHERE ids.id IS NOT NULL) SELECT id FROM ids WHERE id IS NOT NULL)";
        var keyWhere = string.Concat(keyClauses.Select(c => $"\n      AND {c}"));
        return "(\n"
            + $"    SELECT f.* FROM {coverage} AS cv\n"
            + $"    JOIN {catalog} AS k ON k.server_id = cv.server_id\n"
            + "    CROSS JOIN LATERAL (\n"
            + $"        SELECT f.* FROM {table} AS f\n"
            + "        WHERE f.server_id = k.server_id AND f.database_name = k.database_name\n"
            + $"          AND {FullName("f")} = {FullName("k")}\n"
            + "          AND f.object_name = k.object_name AND COALESCE(f.schema_name, '') = k.schema_name\n"
            + $"          AND f.{timeColumn} >= {startParam} AND f.{timeColumn} <= LEAST({endParam}, cv.covered_through){factWhere}\n"
            + "        OFFSET 0\n"
            + "    ) AS f\n"
            + $"    WHERE cv.covered_from <= {startParam} AND cv.covered_through >= {startParam}\n"
            + $"      AND k.last_seen >= {startParam} - interval '1 hour' AND k.first_seen <= {endParam}{keyWhere}\n"
            + "    UNION ALL\n"
            + $"    SELECT f.* FROM {coverage} AS cv\n"
            + "    CROSS JOIN LATERAL (\n"
            + $"        SELECT f.* FROM {table} AS f\n"
            + "        WHERE f.server_id = cv.server_id\n"
            + $"          AND f.{timeColumn} >= GREATEST(cv.covered_through + interval '1 microsecond', {startParam}) AND f.{timeColumn} <= {endParam}{factWhere}\n"
            + "        OFFSET 0\n"
            + "    ) AS f\n"
            + $"    WHERE cv.covered_from <= {startParam}\n"
            + "    UNION ALL\n"
            + $"    SELECT f.* FROM {table} AS f\n"
            + $"    WHERE f.{timeColumn} >= {startParam} AND f.{timeColumn} <= {endParam}\n"
            + $"      AND f.server_id = ANY(ARRAY(SELECT w.id FROM unnest({walk}) AS w(id) WHERE w.id <> ALL({covered}))){factWhere}\n"
            + ")";
    }
}
