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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>DIAGNOSTIC (#11222), replaced by the real tests once the plan is known.</summary>
public sealed class FileIoTrendOneDatabaseLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        foreach (var p in parameters)
        {
            cmd.Parameters.AddWithValue(p is DateTime dt ? Naive(dt) : p);
        }

        cmd.CommandTimeout = 600;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static NpgsqlCommand Build(NpgsqlConnection c, string prefix, string sql, int serverId, DateTime start, DateTime end, DatabaseFilter filter, bool trend)
    {
        var cmd = new NpgsqlCommand(prefix + sql, c);
        DarlingMcpReadParameters.AddWindow(cmd, serverId, start, end);
        cmd.Parameters.Add(filter.Parameter());
        if (trend)
        {
            DarlingMcpReadParameters.AddInt(cmd, 5);
            DarlingMcpReadParameters.AddInt(cmd, 1440);
        }

        return cmd;
    }

    private static void Walk(JsonElement node, ref long removed, ref long filterRows)
    {
        if (node.TryGetProperty("Rows Removed by Filter", out var r))
        {
            removed += r.GetInt64();
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Walk(child, ref removed, ref filterRows);
            }
        }
    }

    [Fact]
    public async Task Diagnostic()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled.");
        await ExecAsync(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(FileIoStatsCollector.Instance), ct);

        const int serverId = -911_222;
        var end = LiveClock.AnchoredEnd();
        var start = end.AddHours(-168);
        await ExecAsync(c, @"
INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type,
    delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT 911_222_000_000_000 + s.k * 1000 + f.d * 10 + f.f, $2::timestamp - interval '1 minute' - s.k * interval '5 minutes', $1, 'scale',
       'Db' || lpad(f.d::text, 2, '0'), 'File' || f.f, CASE WHEN f.f = 0 THEN 'LOG' ELSE 'ROWS' END,
       (s.k * 7 + f.d + f.f) % 50 + 1, (s.k * 3 + f.f) % 20, ((s.k * 11 + f.d) % 90) + 1, (s.k + f.f) % 15, 300
FROM generate_series(0, 2303) AS s (k)
CROSS JOIN (SELECT d, g AS f FROM generate_series(0, 39) AS d, LATERAL generate_series(0, 1 + d % 9) AS g) AS f", ct, serverId, end);
        await ExecAsync(c, "SELECT compress_chunk(ch, if_not_compressed => true) FROM show_chunks('file_io_stats', older_than => $1::timestamp) AS ch", ct, end.AddDays(-1));
        await ExecAsync(c, "ANALYZE file_io_stats", ct);

        var sb = new StringBuilder();
        await using (var cmd = new NpgsqlCommand("SELECT (SELECT count(*) FROM file_io_stats), (SELECT extversion FROM pg_extension WHERE extname = 'timescaledb')", c))
        await using (var rd = await cmd.ExecuteReaderAsync(ct))
        {
            await rd.ReadAsync(ct);
            sb.AppendLine("rows=" + rd.GetValue(0) + " tsdb=" + rd.GetValue(1));
        }

        await using (var cmd = new NpgsqlCommand("SELECT chunk_name, is_compressed FROM timescaledb_information.chunks WHERE hypertable_name='file_io_stats' ORDER BY 1", c))
        await using (var rd = await cmd.ExecuteReaderAsync(ct))
        {
            var n = 0; var comp = 0;
            while (await rd.ReadAsync(ct)) { n++; if (rd.GetBoolean(1)) comp++; }
            sb.AppendLine("chunks=" + n + " compressed=" + comp);
        }

        await using (var cmd = new NpgsqlCommand("SELECT indexdef FROM pg_indexes WHERE tablename='file_io_stats'", c))
        await using (var rd = await cmd.ExecuteReaderAsync(ct))
        {
            while (await rd.ReadAsync(ct)) { sb.AppendLine("idx: " + rd.GetString(0)); }
        }

        await using (var cmd = new NpgsqlCommand("SELECT * FROM timescaledb_information.hypertable_compression_settings WHERE hypertable::text LIKE '%file_io_stats'", c))
        await using (var rd = await cmd.ExecuteReaderAsync(ct))
        {
            while (await rd.ReadAsync(ct)) { sb.AppendLine("cs: " + string.Join("|", Enumerable.Range(0, rd.FieldCount).Select(i => rd.GetValue(i)?.ToString()))); }
        }

        var one = DatabaseFilter.One("Db05");
        var shapes = new (string Name, string Sql, DatabaseFilter F, bool Trend)[]
        {
            ("series-one", DarlingTrendReader.FileIoSeriesSql, one, false),
            ("series-all", DarlingTrendReader.FileIoSeriesSql, DatabaseFilter.All, false),
            ("trend-one", DarlingTrendReader.FileIoTrendSql, one, true),
            ("trend-all", DarlingTrendReader.FileIoTrendSql, DatabaseFilter.All, true),
        };
        for (var phase = 0; phase < 2; phase++)
        {
        if (phase == 1)
        {
            await ExecAsync(c, "SELECT decompress_chunk(ch, if_compressed => true) FROM show_chunks('file_io_stats') AS ch", ct);
            await ExecAsync(c, "ALTER TABLE file_io_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id, database_name')", ct);
            await ExecAsync(c, "SELECT compress_chunk(ch, if_not_compressed => true) FROM show_chunks('file_io_stats', older_than => $1::timestamp) AS ch", ct, end.AddDays(-1));
            await ExecAsync(c, "ANALYZE file_io_stats", ct);
            sb.AppendLine("PHASE 2: segmentby server_id, database_name");
        }

        await using (var szCmd = new NpgsqlCommand("SELECT sum(before_compression_total_bytes), sum(after_compression_total_bytes) FROM chunk_compression_stats('file_io_stats')", c))
        await using (var sz = await szCmd.ExecuteReaderAsync(ct))
        {
            await sz.ReadAsync(ct);
            sb.AppendLine("compressedBytes before=" + sz.GetValue(0) + " after=" + sz.GetValue(1));
        }

        foreach (var s in shapes)
        {
            await using var j = Build(c, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ", s.Sql, serverId, start, end, s.F, s.Trend);
            var json = (string)(await j.ExecuteScalarAsync(ct))!;
            using var doc = JsonDocument.Parse(json);
            var plan = doc.RootElement[0].GetProperty("Plan");
            long removed = 0, fr = 0;
            Walk(plan, ref removed, ref fr);
            sb.AppendLine(s.Name + ": dataPages=" + ExplainBuffers.DataPages(plan) + " removedByFilter=" + removed
                + " exec=" + doc.RootElement[0].GetProperty("Execution Time").GetDouble().ToString("0", CultureInfo.InvariantCulture));
            if (s.Name == "series-one" && phase == 1)
            {
                await using var t = Build(c, "EXPLAIN (ANALYZE, BUFFERS) ", s.Sql, serverId, start, end, s.F, s.Trend);
                await using var rd = await t.ExecuteReaderAsync(ct);
                var lines = new List<string>();
                while (await rd.ReadAsync(ct)) { lines.Add(rd.GetString(0)); }
                var keep = lines.Where(l => l.Contains("Scan", StringComparison.Ordinal) || l.Contains("Filter", StringComparison.Ordinal)
                    || l.Contains("Batches", StringComparison.Ordinal) || l.Contains("Cond", StringComparison.Ordinal) || l.Contains("Bloom", StringComparison.OrdinalIgnoreCase)
                    || l.Contains("Chunks", StringComparison.Ordinal)).Take(14);
                foreach (var l in keep) { sb.AppendLine("  " + (l.Length > 170 ? l[..170] : l)); }
            }
        }

        }

        Assert.Fail("DIAG\n" + sb.ToString().Replace("\n", "\n[FAIL] ", StringComparison.Ordinal));
    }
}
