/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11044, #11747: the plan of <see cref="DarlingDataReader.CollectorEverSucceededSql"/> on a TimescaleDB store built the way the service builds
/// <c>collection_log</c> (hypertable, compression settings, older chunks compressed). One server's server_config runs all failed beside
/// many SUCCESS rows of its other collectors, and a second server's server_config runs all succeeded. The all-failed probe reads every
/// uncompressed chunk through <c>idx_collection_log_watermark</c> over server_config's rows only (it rejects none of the other collectors'
/// rows), and the healthy probe stops in the newest chunk without decompressing any compressed chunk.
///
/// <para><b>The seed fills the newest chunk to its end, whatever the clock says (#11747).</b> The planner reads a chunk that holds only a few
/// of the server's rows through whichever index is cheapest, and for a small chunk that is <c>idx_collection_log_time</c> or the
/// hypertable's default time index, a read that costs next to nothing there. Which side of that point the newest chunk sits on then followed
/// the time of day the test ran at, because the chunk held the day's rows up to the clock. A newest chunk that always holds a full day of the
/// per-minute collectors puts the other collectors' rows well above that point, so a plan that reads it through any other index reads many
/// more rows than the bound below allows and the test fails on the defect, not on the clock. Every uncompressed chunk the probe executes
/// has to be read through the watermark index, not just one of them.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class CollectorEverSucceededPlanLiveTests
{
    private const int AllFailedServerId = -1_104_401;
    private const int HealthyServerId = -1_104_402;
    private const int Days = 8;
    private const string WatermarkIndex = "idx_collection_log_watermark";
    private static readonly string[] s_otherCollectors =
        ["wait_stats", "cpu_utilization", "memory_stats", "file_io_stats", "perfmon_stats", "query_stats", "procedure_stats", "blocking", "deadlocks", "tempdb_stats"];

    [Fact]
    public async Task TheProbe_SeeksTheWatermarkIndex_ForOneCollector_AndStopsBeforeACompressedChunk_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11044 plan test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipUnless(timescaleEnabled, "The #11044 plan test needs TimescaleDB: the probe's plan is about compressed chunks.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct);
        /* No background policy job reshapes the chunks under the plan assertion. */
        await ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");

        /* #11747: whole days from the first to the last, so the newest chunk is full at any hour and every chunk holds the same rows. The other
           collectors write every minute, as the per-minute collectors of a store do, and server_config every hour. A chunk is one day, so the
           chunks older than 3 days before the newest are compressed and the newest 4 stay uncompressed whatever the clock says. */
        var today = DateTime.SpecifyKind(LiveClock.Now().Date, DateTimeKind.Unspecified);
        var from = today.AddDays(-Days);
        var to = today.AddDays(1);
        var nextId = 9_110_440_000_000L;
        nextId = await InsertRunsAsync(connection, ct, AllFailedServerId, s_otherCollectors, from, to, TimeSpan.FromMinutes(1), "SUCCESS", nextId);
        nextId = await InsertRunsAsync(connection, ct, AllFailedServerId, ["server_config"], from, to, TimeSpan.FromHours(1), "TIMEOUT", nextId);
        await InsertRunsAsync(connection, ct, HealthyServerId, ["server_config"], from, to, TimeSpan.FromHours(1), "SUCCESS", nextId);
        var serverConfigRuns = (Days + 1) * 24;

        /* The older chunks are compressed, as the compression policy leaves a store's past days. */
        var compressed = await ScalarLongAsync(connection, ct,
            "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('collect.collection_log', older_than => $1::timestamp) AS c",
            today.AddDays(-3));
        Assert.True(compressed >= 4, $"expected the older chunks compressed, got {compressed}");
        await ExecAsync(connection, ct, "ANALYZE collect.collection_log");
        var uncompressedChunks = await UncompressedChunksAsync(connection, ct);
        Assert.Equal(4, uncompressedChunks.Count);

        await using (var source = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            Assert.False(await DarlingDataReader.CollectorEverSucceededAsync(source, AllFailedServerId, "server_config", ct));
            Assert.True(await DarlingDataReader.CollectorEverSucceededAsync(source, HealthyServerId, "server_config", ct));
        }

        const string Explain = "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) ";
        const string ExplainJson = "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) ";
        var allFailed = await ExplainAsync(connection, ct, Explain + DarlingDataReader.CollectorEverSucceededSql, AllFailedServerId, "server_config");
        var healthy = await ExplainAsync(connection, ct, Explain + DarlingDataReader.CollectorEverSucceededSql, HealthyServerId, "server_config");
        Dump("all-failed server", allFailed);
        Dump("healthy server", healthy);
        var allFailedScans = ChunkScans(await ExplainAsync(connection, ct, ExplainJson + DarlingDataReader.CollectorEverSucceededSql, AllFailedServerId, "server_config"), uncompressedChunks);
        var healthyScans = ChunkScans(await ExplainAsync(connection, ct, ExplainJson + DarlingDataReader.CollectorEverSucceededSql, HealthyServerId, "server_config"), uncompressedChunks);

        /* All failed: the probe descends every uncompressed chunk, and each one is read through the watermark index on (server_id, collector_name),
           so no other collector's row is fetched and rejected. The status-keyed index walks the server's SUCCESS rows and rejects every other
           collector's; (server_id, collection_time) and the hypertable's time index hold no collector and walk every row the server logged in the
           chunk. One chunk read through any of them fails the test, the newest one included. */
        Assert.Equal(uncompressedChunks.Count, allFailedScans.Count);
        var offenders = allFailedScans.Where(scan => !scan.Index.EndsWith(WatermarkIndex, StringComparison.Ordinal)).ToList();
        Assert.True(offenders.Count == 0,
            $"the all-failed probe read {string.Join(", ", offenders.Select(o => $"{o.Chunk} through {o.Index}"))} instead of {WatermarkIndex}:\n{allFailed}");
        /* #11747: only the scans of the uncompressed chunks count. The status test above the subquery rejects server_config's own failed runs, and
           the decompression nodes of the compressed chunks report rows of their own on some PostgreSQL versions, so a sum over the whole plan
           measures more than the watermark index's reads. A scan of an uncompressed chunk through that index rejects no row at all, and
           server_config's own row count is the most any one of them could reject without reading another collector's rows. */
        var removed = allFailedScans.Sum(scan => scan.Removed);
        Assert.True(removed <= serverConfigRuns,
            $"the all-failed probe's scans of the uncompressed chunks rejected {removed} rows ({string.Join(", ", allFailedScans.Select(s => $"{s.Chunk} {s.Removed}"))}), so they read other collectors' rows:\n{allFailed}");
        /* A compressed chunk gives up only server_config's segment: at most its hourly rows, never the other collectors' 15-minute rows. */
        var decompressed = Regex.Matches(allFailed, @"(?:DecompressChunk|ColumnarScan)[^\n]*\(actual rows=(\d+)")
            .Sum(m => long.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture));
        Assert.True(decompressed <= serverConfigRuns, $"the all-failed probe decompressed {decompressed} rows, more than server_config's own:\n{allFailed}");

        /* Healthy: the newest chunk holds a success, so the descent stops there, through the watermark index, and no compressed chunk is decompressed. */
        Assert.DoesNotMatch(@"(?:DecompressChunk|ColumnarScan)[^\n]*\(actual rows=", healthy);
        Assert.NotEmpty(healthyScans);
        Assert.True(healthyScans.All(scan => scan.Index.EndsWith(WatermarkIndex, StringComparison.Ordinal)),
            $"the healthy probe read a chunk through an index other than {WatermarkIndex}:\n{healthy}");
    }

    /// <summary>The plans go to the file DARLING_TEST_PLAN_DUMP names, when it is set, for the PR's plan evidence.</summary>
    private static void Dump(string label, string plan)
    {
        var path = Environment.GetEnvironmentVariable("DARLING_TEST_PLAN_DUMP");
        if (!string.IsNullOrEmpty(path))
        {
            File.AppendAllText(path, $"== {label}\n{plan}\n");
        }
    }

    /// <summary>
    /// The scans the plan executed on an uncompressed chunk: the chunk, the index it was read through (or the scan's own type when it used none)
    /// and the rows the scan's filter rejected, summed over its loops.
    /// </summary>
    private static List<(string Chunk, string Index, long Removed)> ChunkScans(string planJson, HashSet<string> uncompressedChunks)
    {
        var scans = new List<(string Chunk, string Index, long Removed)>();
        using var document = JsonDocument.Parse(planJson);
        Walk(document.RootElement[0].GetProperty("Plan"));
        return scans;

        void Walk(JsonElement node)
        {
            if (node.TryGetProperty("Relation Name", out var relation)
                && uncompressedChunks.Contains(relation.GetString() ?? string.Empty)
                && (!node.TryGetProperty("Actual Loops", out var loops) || loops.GetInt64() > 0))
            {
                /* The plan reports the filter's rejected rows as the average of one loop. */
                var perLoop = node.TryGetProperty("Rows Removed by Filter", out var rejected) ? (long)Math.Round(rejected.GetDouble()) : 0;
                var loopCount = node.TryGetProperty("Actual Loops", out var executed) ? executed.GetInt64() : 1;
                scans.Add((relation.GetString()!, IndexOf(node) ?? node.GetProperty("Node Type").GetString()!, perLoop * loopCount));
            }

            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    Walk(child);
                }
            }
        }

        /* A bitmap heap scan names no index itself: its bitmap index scan child does. */
        static string? IndexOf(JsonElement node)
        {
            if (node.TryGetProperty("Index Name", out var index))
            {
                return index.GetString();
            }

            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    var found = IndexOf(child);
                    if (found is not null)
                    {
                        return found;
                    }
                }
            }

            return null;
        }
    }

    private static async Task<HashSet<string>> UncompressedChunksAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT chunk_name FROM timescaledb_information.chunks WHERE hypertable_name = 'collection_log' AND NOT is_compressed", connection);
        var chunks = new HashSet<string>(StringComparer.Ordinal);
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add(reader.GetString(0));
        }

        return chunks;
    }

    private static async Task<long> InsertRunsAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string[] collectors, DateTime from, DateTime to, TimeSpan step, string status, long firstId)
    {
        using var command = new NpgsqlCommand("""
            INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT $1 + row_number() OVER (), $2, 'Sales', c, t, 10, $3, 0
            FROM unnest($4::text[]) AS c
            CROSS JOIN generate_series($5::timestamp, $6::timestamp - interval '1 minute', $7::interval) AS t
            """, connection);
        command.Parameters.AddWithValue(firstId);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(status);
        command.Parameters.AddWithValue(collectors);
        command.Parameters.AddWithValue(from);
        command.Parameters.AddWithValue(to);
        command.Parameters.AddWithValue(step);
        var inserted = await command.ExecuteNonQueryAsync(ct);
        return firstId + inserted + 1;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ScalarLongAsync(NpgsqlConnection connection, CancellationToken ct, string sql, DateTime at)
    {
        using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(at);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<string> ExplainAsync(NpgsqlConnection connection, CancellationToken ct, string sql, int serverId, string collector)
    {
        using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(collector);
        var plan = new StringBuilder();
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            plan.AppendLine(reader.GetString(0));
        }

        return plan.ToString();
    }
}
