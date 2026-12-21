using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

[Collection("live-postgres")]
public sealed class ForcedPlanPageBuffersHarness
{
    private const string ServerName = "darling-forced-buffers";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task Measure()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        var log = new StringBuilder();
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        const int forced = 300;
        const int noise = 600;
        var sw = Stopwatch.StartNew();
        await using (var seed = new NpgsqlCommand(@"
WITH q AS (SELECT g AS qid, 'Db' || (g % 4) AS db FROM generate_series(1, $5::int) g),
     p AS (SELECT qid, db, qid * 10 + k AS pid FROM q CROSS JOIN generate_series(0, 1) k),
     t AS (SELECT generate_series($2::timestamp - interval '168 hours', $2::timestamp, interval '5 minutes') AS ts)
INSERT INTO query_store_stats
(collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, runtime_stats_interval_id,
 interval_start_time_utc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, avg_rowcount, is_forced_plan, force_failure_count)
SELECT $1 + row_number() OVER (ORDER BY t.ts, p.pid), t.ts, $3, $4, p.db, p.qid, p.pid, 'Regular', (extract(epoch FROM date_trunc('hour', t.ts)) / 3600)::bigint,
       date_trunc('hour', t.ts), date_trunc('hour', t.ts) + interval '1 minute', t.ts - interval '1 minute', 10 + extract(minute FROM t.ts)::int / 5, 5000, 7000, 1, false, 0
FROM t CROSS JOIN p ORDER BY t.ts, p.pid", connection) { CommandTimeout = 900 })
        {
            seed.Parameters.AddWithValue(CollectionIdGenerator.Next());
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, now);
            seed.Parameters.AddWithValue(ServerId);
            seed.Parameters.AddWithValue(ServerName);
            seed.Parameters.AddWithValue(forced + noise);
            await seed.ExecuteNonQueryAsync(ct);
        }

        foreach (var at in new[] { now.AddHours(-167), now.AddHours(-1), now })
        {
            for (var d = 0; d < 4; d++)
                await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.query_store_forced_plans
(collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count, last_force_failure_reason)
VALUES ($1,$2,$3,$4,$5,NULL,NULL,NULL,NULL,NULL,NULL)", CollectionIdGenerator.Next(), at, ServerId, ServerName, "Db" + d);
            await DarlingMcpTestData.ExecAsync(connection, ct, @"INSERT INTO collect.query_store_forced_plans
(collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, query_plan_hash, plan_forcing_type, force_failure_count, last_force_failure_reason)
SELECT $1 + g, $2, $3, $4, 'Db' || (g % 4), g * 10, g, '0x1', 'MANUAL', 0, NULL FROM generate_series(1, $5::int) g",
                CollectionIdGenerator.Next() + 1_000_000, at, ServerId, ServerName, forced);
        }

        await PgTableTuning.ApplyAsync(connection, NullLogger.Instance, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "VACUUM ANALYZE query_store_stats");
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_store_forced_plans");
        log.AppendLine($"seeded in {sw.Elapsed.TotalSeconds:F0}s: {forced} forces, {forced + noise} queries x 2 plans x 2017 snapshots");

        var forces = Enumerable.Range(1, forced).Select(g => (Db: "Db" + (g % 4), Query: (long)g, Plan: (long)g * 10))
            .OrderBy(f => f.Db, StringComparer.Ordinal).ThenBy(f => f.Plan).ToList();
        async Task<string> Explain(IReadOnlyList<(string Db, long Query, long Plan)> set, string label)
        {
            var since = now.AddHours(-167);
            await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + DarlingForcedPlanStateReader.StatsSql, connection) { CommandTimeout = 300 };
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, now);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, set.Select(f => f.Db).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, set.Select(f => f.Query).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, set.Select(f => f.Plan).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, set.Select(_ => since).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, set.Select(_ => since).ToArray());
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, since);
            var lines = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) lines.Add(reader.GetString(0));
            var first = lines.FirstOrDefault(l => l.Contains("Buffers:", StringComparison.Ordinal)) ?? "(no buffers line)";
            var exec = lines.FirstOrDefault(l => l.Contains("Execution Time", StringComparison.Ordinal)) ?? "";
            var shape = string.Join(" // ", lines.Where(l => l.Contains("Scan", StringComparison.Ordinal) || l.Contains("Join", StringComparison.Ordinal) || l.Contains("Loop", StringComparison.Ordinal)).Select(l => l.Trim()).Take(8));
            return $"{label}: {first.Trim()} | {exec.Trim()} | {shape}";
        }

        for (var i = 0; i < 2; i++)
        {
            log.AppendLine("run " + (i + 1));
            log.AppendLine(await Explain(forces, "before, all 300 forces' evidence"));
            log.AppendLine(await Explain(forces.Take(2).ToList(), "after, the 2 listed forces' evidence"));
        }

        var to = DateTime.SpecifyKind(now.AddMinutes(1), DateTimeKind.Utc);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        for (var i = 0; i < 2; i++)
        {
            var t = Stopwatch.StartNew();
            var json = await DarlingMcpForcedPlanTools.GetForcedPlans(postgres, ServerName, 168, null, DatabaseFilter.All, null, null, 2, 0, ct);
            log.AppendLine($"tool call limit 2, 168 h, call {i + 1}: {t.ElapsedMilliseconds} ms, {json.Length} chars");
        }

        File.WriteAllText(@"C:\runner\labout\buffers12395.txt", log.ToString());
    }
}
