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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #11356: the cold cost of the IO_LATENCY family read (<see cref="PgFactCollector.IoLatencySql"/>) on a fresh backend over 168 hours of
/// file_io_stats, in 6 hour chunks with the older ones compressed. It counts the chunks the plan names against the chunks that hold the window,
/// then times planning and execution on a new connection each run, interleaved across the statements it is asked to compare. It seeds many
/// chunks, so it does nothing unless PM_TIMING_HARNESS=1. The reading goes to the test output and, when PM_TIMING_OUT names a file, to it.
/// </summary>
/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
   It runs in the timing collection, alone, and only when PM_TIMING_HARNESS=1. */
[Collection("timing")]
public sealed class IoLatencyColdPlanningTimingHarness
{
    private const int ServerId = -1135610;
    private const string ServerName = "a11356-io-latency";
    private const int Runs = 9;

    [Fact]
    public async Task TheColdPlanOfTheIoLatencyRead_NamesOnlyTheWindowsChunks_AndCostsWhatItsChunksCost()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 (and DARLING_TEST_PG) to run the #11356 timing harness.");
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        void Say(string line)
        {
            report.AppendLine(line);
            Console.WriteLine(line);
        }

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "The #11356 timing harness needs TimescaleDB.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await Exec(connection, TimescaleSupport.EnableCompressionSql(FileIoStatsCollector.Instance), ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var end = LiveClock.AnchoredEnd();
        await SeedAsync(connection, end, ct);
        Say($"server version {await Scalar(connection, "SHOW server_version", ct)}, timescaledb {await Scalar(connection, "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'", ct)}");

        foreach (var (label, hours) in new[] { ("168h", 168), ("3h", 3) })
        {
            var from = end.AddHours(-hours);
            var windowChunks = await ChunksOverlappingAsync(connection, from, end, ct);
            var allChunks = await ChunksOverlappingAsync(connection, end.AddYears(-1), end.AddYears(1), ct);
            await using var fresh = await OpenFreshAsync(scratch.ConnectionString, ct);
            using var plan = await ExplainAsync(fresh, from, end, ct);
            var planned = PlannedChunks(plan.RootElement[0].GetProperty("Plan")).ToHashSet(StringComparer.Ordinal);
            var window = windowChunks.Select(c => c.Name).ToHashSet(StringComparer.Ordinal);
            if (hours == 168)
            {
                var root = plan.RootElement[0].GetProperty("Plan");
                var nodeTypes = new List<string>();
                CollectNodeTypes(root, nodeTypes);
                Say("168h plan nodes: " + string.Join(" > ", nodeTypes.Distinct().Take(12)));
                var outside = planned.Where(p => !window.Contains(p)).OrderBy(p => p, StringComparer.Ordinal).ToList();
                Say("168h outside chunks: " + string.Join(", ", outside.Take(30)));
                Say("168h window chunks: " + string.Join(", ", window.OrderBy(p => p, StringComparer.Ordinal)));
                var skipped = new List<string>();
                CollectNeverRun(root, skipped);
                Say($"168h chunks the executor never ran: {skipped.Count} ({string.Join(", ", skipped.Take(8))})");
                var rangeText = await Scalar(connection, "SELECT string_agg(chunk_name || ' ' || range_start::timestamp::text || ' ' || is_compressed::text, '; ' ORDER BY range_start) FROM timescaledb_information.chunks WHERE hypertable_name = 'file_io_stats' AND chunk_name = ANY($$1$$)".Replace("$$1$$", "ARRAY['" + string.Join("','", outside.Take(4)) + "']"), ct);
                Say("168h first outside ranges: " + rangeText);
                Say("168h window is " + from.ToString("o", CultureInfo.InvariantCulture) + " .. " + end.ToString("o", CultureInfo.InvariantCulture));
            }

            Say($"{label}: store holds {allChunks.Count} chunks ({allChunks.Count(c => c.Compressed)} compressed), the window overlaps {window.Count} ({windowChunks.Count(c => c.Compressed)} compressed), the plan names {planned.Count}, of which {planned.Count(p => !window.Contains(p))} lie outside the window and {window.Count(w => !planned.Contains(w))} of the window's are not named");
        }

        /* Cold: a new backend per run. Warm: the same statement a second time on that backend. */
        foreach (var (label, hours) in new[] { ("168h", 168), ("3h", 3) })
        {
            var from = end.AddHours(-hours);
            var cold = new List<(double Plan, double Exec, long Hit, long Read)>();
            var warm = new List<(double Plan, double Exec, long Hit, long Read)>();
            for (var run = 0; run < Runs; run++)
            {
                await using var fresh = await OpenFreshAsync(scratch.ConnectionString, ct);
                using (var first = await ExplainAsync(fresh, from, end, ct))
                {
                    cold.Add(Reading(first));
                }

                using (var second = await ExplainAsync(fresh, from, end, ct))
                {
                    warm.Add(Reading(second));
                }
            }

            Say($"{label} cold  plan {Spread(cold.Select(r => r.Plan))} ms, exec {Spread(cold.Select(r => r.Exec))} ms, planning buffers hit {Spread(cold.Select(r => (double)r.Hit))} read {Spread(cold.Select(r => (double)r.Read))}");
            Say($"{label} warm  plan {Spread(warm.Select(r => r.Plan))} ms, exec {Spread(warm.Select(r => r.Exec))} ms, planning buffers hit {Spread(warm.Select(r => (double)r.Hit))} read {Spread(warm.Select(r => (double)r.Read))}");
        }

        if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outPath)
        {
            await File.WriteAllTextAsync(outPath, report.ToString(), ct);
        }
    }

    private static (double Plan, double Exec, long Hit, long Read) Reading(JsonDocument explain)
    {
        var root = explain.RootElement[0];
        var planning = root.TryGetProperty("Planning", out var p) ? p : default;
        long Blocks(string name) => planning.ValueKind == JsonValueKind.Object && planning.TryGetProperty(name, out var v) ? v.GetInt64() : 0;
        return (root.GetProperty("Planning Time").GetDouble(), root.GetProperty("Execution Time").GetDouble(), Blocks("Shared Hit Blocks"), Blocks("Shared Read Blocks"));
    }

    private static string Spread(IEnumerable<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return string.Create(CultureInfo.InvariantCulture, $"median {sorted[sorted.Count / 2]:0.0} (min {sorted[0]:0.0}, max {sorted[^1]:0.0})");
    }

    private static async Task<NpgsqlConnection> OpenFreshAsync(string connectionString, CancellationToken ct)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false };
        var connection = new NpgsqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task<JsonDocument> ExplainAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, SUMMARY, FORMAT JSON) " + PgFactCollector.IoLatencySql, c);
        explain.Parameters.AddWithValue(ServerId);
        explain.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from);
        explain.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, to);
        return JsonDocument.Parse((string)(await explain.ExecuteScalarAsync(ct))!);
    }

    private static void CollectNodeTypes(JsonElement node, List<string> into)
    {
        if (node.TryGetProperty("Node Type", out var type))
        {
            into.Add(type.GetString()!);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                CollectNodeTypes(child, into);
            }
        }
    }

    private static void CollectNeverRun(JsonElement node, List<string> into)
    {
        if (node.TryGetProperty("Relation Name", out var name) && name.GetString() is { } relation && relation.StartsWith("_hyper_", StringComparison.Ordinal)
            && node.TryGetProperty("Actual Loops", out var loops) && loops.GetDouble() == 0)
        {
            into.Add(relation);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                CollectNeverRun(child, into);
            }
        }
    }

    private static IEnumerable<string> PlannedChunks(JsonElement node)
    {
        if (node.TryGetProperty("Relation Name", out var name) && name.GetString() is { } relation && relation.StartsWith("_hyper_", StringComparison.Ordinal))
        {
            yield return relation;
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                foreach (var nested in PlannedChunks(child))
                {
                    yield return nested;
                }
            }
        }
    }

    private static async Task<List<(string Name, bool Compressed)>> ChunksOverlappingAsync(NpgsqlConnection c, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT chunk_name, is_compressed FROM timescaledb_information.chunks
WHERE hypertable_name = 'file_io_stats' AND range_start::timestamp < $2 AND range_end::timestamp > $1", c);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, to);
        var chunks = new List<(string, bool)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add((reader.GetString(0), reader.GetBoolean(1)));
        }

        return chunks;
    }

    /// <summary>
    /// Twelve files on one server every 15 minutes from 14 days before the window's end to 2 days after it, in 6 hour chunks, the chunks that end
    /// 12 hours or more before the window's end compressed. So the window's 168 hours span many chunks of both kinds, and chunks lie on both sides of it.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection c, DateTime end, CancellationToken ct)
    {
        await Exec(c, "SELECT set_chunk_time_interval('file_io_stats', INTERVAL '6 hours')", ct);
        await using (var insert = new NpgsqlCommand($@"
INSERT INTO file_io_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
     delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT 1135600000000 + (s.k + 200) * 100 + f, $1::timestamp - s.k * interval '15 minutes', {ServerId}, '{ServerName}',
       CASE WHEN f < 3 THEN 'tempdb' ELSE 'Db' || (f / 3) END, 'File' || f, CASE WHEN f % 4 = 0 THEN 'LOG' ELSE 'ROWS' END, 'D:\data\file' || f, 1000,
       (s.k + f) % 7 * 10, (s.k * 3 + f) % 5 * 4, ((s.k + f) % 7) * 81920, ((s.k * 3 + f) % 5) * 32768,
       (s.k + f) % 7 * 25 + f, (s.k * 3 + f) % 5 * 3, 900
FROM generate_series(-192, 1344) AS s (k)
CROSS JOIN generate_series(0, 11) AS f", c) { CommandTimeout = 300 })
        {
            insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using (var compress = new NpgsqlCommand("SELECT count(compress_chunk(ch, if_not_compressed => true)) FROM show_chunks('file_io_stats', older_than => $1::timestamp) AS ch", c) { CommandTimeout = 300 })
        {
            compress.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end.AddHours(-12));
            Assert.True(Convert.ToInt64(await compress.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) >= 20, "file_io_stats holds many compressed chunks");
        }

        await Exec(c, "ANALYZE file_io_stats", ct);
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> Scalar(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
    }
}
