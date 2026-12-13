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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: the plan fetch (<see cref="PgFactCollector.PlanAdvisorySql"/>) against the statement that grouped by the plan text
/// (<see cref="PlanAdvisoryNarrowGroupLiveTests.TextGroupedSql"/>), on a store of the field's shape: a hypertable with a day per chunk, the old chunks compressed,
/// one server with 1.2 million rows in 168 hours over 30,000 distinct plans (2 percent of them legacy rows with the text inline), and a second server whose six
/// costliest plans are legacy (the read-back of a winner's text at its worst), and a third whose plans are all digests. Each statement runs as EXPLAIN (ANALYZE, BUFFERS)
/// five times on a backend of its own, serial, with the two parallel costs at zero, with those and sorts off, and with sorts off alone, and the md5 of the rows it
/// returns is held equal across the settings. It seeds a large store, so it does nothing unless PM_TIMING_HARNESS=1. The reading goes to the test
/// output and, when PM_TIMING_OUT names a file, to it.
/// </summary>
/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
   It runs in the timing collection, alone, and only when PM_TIMING_HARNESS=1. */
[Collection("timing")]
public sealed class PlanAdvisoryGroupTimingHarness
{
    private const int ServerA = 113561;
    private const int ServerB = 113562;
    private const int ServerC = 113563;

    [Fact]
    public async Task ThePlanFetch_OnAWeekOfCompressedAndRawChunks_IsTimedAgainstTheTextGroupedStatement()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 (and DARLING_TEST_PG) to run the #11356 plan fetch timing harness.");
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
        await using var connection = await GateStore.BuildAsync(scratch, ct);
        var end = LiveClock.Now();

        await ExecAsync(connection, ct, @"
INSERT INTO query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen)
SELECT sha256(convert_to('s-' || k, 'UTF8')), '<ShowPlanXML>' || repeat('y', 1400) || k || '</ShowPlanXML>', NULL, now() AT TIME ZONE 'UTC'
FROM generate_series(0, 29999) AS k");
        await SeedAsync(connection, ServerA, end, 672, legacyWinners: false, ct);
        await SeedAsync(connection, ServerB, end, 336, legacyWinners: true, ct);
        await SeedAsync(connection, ServerC, end, 672, legacyWinners: false, ct, digestOnly: true);
        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        await ExecAsync(connection, ct, "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('collect.query_stats', older_than => now() AT TIME ZONE 'UTC' - interval '1 day') AS c");
        await ExecAsync(connection, ct, "ANALYZE query_stats");

        var chunks = await GateStore.ChunksAsync(connection, "query_stats", ct);
        Say($"VARIANT store: {chunks.Count} chunks, {chunks.Count(c => c.Compressed)} compressed");
        await using (var count = new NpgsqlCommand("SELECT count(*) FILTER (WHERE server_id = 113561), count(*) FILTER (WHERE server_id = 113562), count(*) FILTER (WHERE server_id = 113563) FROM query_stats", connection) { CommandTimeout = 300 })
        {
            await using var reader = await count.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            Say($"VARIANT store: {reader.GetInt64(0)} rows for server A, {reader.GetInt64(1)} for server B, {reader.GetInt64(2)} for server C (digests only)");
        }

        var freshCs = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = false }.ConnectionString;
        var variants = new (string Name, string Sql, int Server, bool ParallelCosts, bool SortOff)[]
        {
            ("A text-grouped (before)", PlanAdvisoryNarrowGroupLiveTests.TextGroupedSql, ServerA, false, false),
            ("A narrow group, serial", PgFactCollector.PlanAdvisorySql, ServerA, false, false),
            ("A text-grouped, parallel costs", PlanAdvisoryNarrowGroupLiveTests.TextGroupedSql, ServerA, true, false),
            ("A narrow group, parallel costs", PgFactCollector.PlanAdvisorySql, ServerA, true, false),
            ("A narrow group, parallel costs and sort off", PgFactCollector.PlanAdvisorySql, ServerA, true, true),
            ("A narrow group, sort off", PgFactCollector.PlanAdvisorySql, ServerA, false, true),
            ("B text-grouped (before), legacy winners", PlanAdvisoryNarrowGroupLiveTests.TextGroupedSql, ServerB, false, false),
            ("B narrow group, serial, legacy winners", PgFactCollector.PlanAdvisorySql, ServerB, false, false),
            ("B narrow group, parallel costs, legacy winners", PgFactCollector.PlanAdvisorySql, ServerB, true, false),
            ("B narrow group, parallel costs and sort off, legacy winners", PgFactCollector.PlanAdvisorySql, ServerB, true, true),
            ("B narrow group, sort off, legacy winners", PgFactCollector.PlanAdvisorySql, ServerB, false, true),
            ("C narrow group, serial, digests only", PgFactCollector.PlanAdvisorySql, ServerC, false, false),
            ("C narrow group, parallel costs, digests only", PgFactCollector.PlanAdvisorySql, ServerC, true, false),
            ("C narrow group, parallel costs and sort off, digests only", PgFactCollector.PlanAdvisorySql, ServerC, true, true),
            ("C narrow group, sort off, digests only", PgFactCollector.PlanAdvisorySql, ServerC, false, true),
        };

        var show = (Environment.GetEnvironmentVariable("PM_TIMING_SHOW") ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries).Select(int.Parse).ToHashSet();
        var md5Seen = new Dictionary<int, string>();
        foreach (var variant in variants)
        {
            await using var fresh = new NpgsqlConnection(freshCs);
            await fresh.OpenAsync(ct);
            await using var transaction = await fresh.BeginTransactionAsync(ct);
            if (variant.ParallelCosts)
            {
                await using var set = new NpgsqlCommand(PgFactCollector.ParameterSensitivityParallelCostsSql, fresh, transaction);
                await set.ExecuteNonQueryAsync(ct);
            }

            if (variant.SortOff)
            {
                await using var set = new NpgsqlCommand(PgFactCollector.PlanAdvisorySortOffSql, fresh, transaction);
                await set.ExecuteNonQueryAsync(ct);
            }

            var times = new List<double>();
            var plan = new List<string>();
            for (var run = 0; run < 5; run++)
            {
                plan = await ExplainAnalyzeAsync(fresh, transaction, variant.Sql, variant.Server, end, ct);
                times.Add(double.Parse(Regex.Match(string.Join("\n", plan), @"Execution Time: ([0-9.]+) ms").Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture));
            }

            var md5 = await RowsMd5Async(fresh, transaction, variant.Sql, variant.Server, end, ct);
            Say($"VARIANT {variant.Name}: first run {times[0]:F0} ms, then {times[1]:F0}, {times[2]:F0}, {times[3]:F0} and {times[4]:F0} ms, rows md5 {md5}");
            if (variant.Sql == PgFactCollector.PlanAdvisorySql)
            {
                if (md5Seen.TryGetValue(variant.Server, out var first))
                {
                    Assert.Equal(first, md5);
                }
                else
                {
                    md5Seen[variant.Server] = md5;
                }
            }

            if (show.Contains(Array.IndexOf(variants, variant)))
            {
                foreach (var node in Nodes(plan))
                {
                    Say("NODE " + node);
                }
            }

            File.WriteAllText($"plan-{variant.Name.Replace(' ', '_').Replace(',', '_').Replace('(', '_').Replace(')', '_')}.txt", string.Join("\n", plan));
        }

        if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outPath)
        {
            await File.WriteAllTextAsync(outPath, report.ToString(), ct);
        }
    }

    /// <summary>The plan's nodes that matter here, costs left out, a node that repeats (one per chunk) once with its count and its slowest end time.</summary>
    private static List<string> Nodes(List<string> plan)
    {
        var order = new List<string>();
        var counts = new Dictionary<string, (int Count, double Slowest)>();
        foreach (var line in plan.Where(l => Regex.IsMatch(l, @"->|Planning Time|Execution Time|Sort Method: external|Disk Usage|Batches")))
        {
            var keep = Regex.IsMatch(line, @"Aggregate|Gather|Merge Append|Sort|Custom Scan|Bitmap Heap Scan|Seq Scan on _hyper_\d+_\d+_chunk f|Seq Scan on query_stats|WindowAgg|Planning Time|Execution Time|Disk Usage|Batches");
            if (!keep)
            {
                continue;
            }

            var text = Regex.Replace(line, @"\s*\(cost=[^)]*\)", "");
            var end = Regex.Match(text, @"actual time=[0-9.]+\.\.([0-9.]+)") is { Success: true } m ? double.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture) : 0;
            text = Regex.Replace(text, @"\s*\(actual.*$", "");
            text = Regex.Replace(text, @"^\s+", match => new string(' ', match.Length / 6));
            text = Regex.Replace(Regex.Replace(Regex.Replace(text, @"_hyper_\d+_\d+_chunk", "chunk"), @" f_\d+", " f"), @"(Disk|Disk Usage|Memory Usage): \d+kB", "$1");
            if (!counts.TryGetValue(text, out var seen))
            {
                order.Add(text);
            }

            counts[text] = (seen.Count + 1, Math.Max(seen.Slowest, end));
        }

        return order.Select(t => counts[t].Count > 1 ? $"{t} (x{counts[t].Count}, slowest {counts[t].Slowest:F0} ms)" : counts[t].Slowest > 0 ? $"{t} ({counts[t].Slowest:F0} ms)" : t).ToList();
    }

    /// <summary>The md5 of the statement's rows (the plan text, else the gz bytes, of each, in the statement's order), to hold every setting to the same ten plans.</summary>
    private static async Task<string> RowsMd5Async(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, int server, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = 600 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end.AddHours(-168), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end.AddMinutes(5), DateTimeKind.Unspecified) });
        using var md5 = System.Security.Cryptography.IncrementalHash.CreateHash(System.Security.Cryptography.HashAlgorithmName.MD5);
        var rows = 0;
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows++;
            md5.AppendData(Encoding.UTF8.GetBytes(reader.IsDBNull(0) ? "-" : reader.GetString(0)));
            md5.AppendData(reader.IsDBNull(1) ? [0] : reader.GetFieldValue<byte[]>(1));
        }

        Assert.Equal(10, rows);
        return Convert.ToHexString(md5.GetHashAndReset()).ToLowerInvariant();
    }

    private static async Task<List<string>> ExplainAnalyzeAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, int server, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, connection, transaction) { CommandTimeout = 600 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end.AddHours(-168), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end.AddMinutes(5), DateTimeKind.Unspecified) });
        var lines = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            lines.Add(reader.GetString(0));
        }

        return lines;
    }

    /// <summary>
    /// <paramref name="snapshots"/> snapshots a quarter hour apart, 1,800 queries each. A query's plan is the one of its key, so a snapshot's keys are distinct and
    /// each of the 30,000 keys turns up in about one snapshot in seventeen. A key's cost is its own (no two keys tie) plus a few units that differ by snapshot.
    /// Keys that divide by 50 are legacy rows with the plan text inline and no digest, unless <paramref name="digestOnly"/> (every row then has a digest and no inline text). With <paramref name="legacyWinners"/> six of them outrank every other key.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, int serverId, DateTime end, int snapshots, bool legacyWinners, CancellationToken ct, bool digestOnly = false)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle, query_plan_xml, query_plan_digest, delta_worker_time)
SELECT $1::bigint + row_number() OVER (), $2::timestamp - t.s * interval '15 minutes', $3::int, 'scale', 'Db' || (t.k % 5), '0xH' || t.k, '0xP' || t.k, '0xL' || t.k,
       CASE WHEN t.k % 50 = 0 AND NOT $6::boolean THEN '<ShowPlanXML>' || repeat('x', 1400) || t.k || '</ShowPlanXML>' END,
       CASE WHEN t.k % 50 = 0 AND NOT $6::boolean THEN NULL ELSE sha256(convert_to('s-' || t.k, 'UTF8')) END,
       ((t.k * 7919 % 30011) * 1000 + (t.s % 97))::bigint + CASE WHEN $4::boolean AND t.k % 50 = 0 AND t.k < 300 THEN 40000000000 ELSE 0 END
FROM
(
    SELECT s, (q * 17 + s * 101) % 30000 AS k
    FROM generate_series(0, $5::int - 1) AS s
    CROSS JOIN generate_series(0, 1799) AS q
) AS t", connection) { CommandTimeout = 900 };
        seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = 1_135_600_000_000L + ((long)serverId * 10_000_000) });
        seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = legacyWinners });
        seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = snapshots });
        seed.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = digestOnly });
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 900 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
