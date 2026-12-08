/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>TEMPORARY measurement harness for the clock-ahead probe (#10959 round 3). Removed before the PR is final.</summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and then works entirely inside it. */
public sealed class QueryStoreClockAheadProbeRigTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SeedSql = @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT LEAST(s.ist + interval '60 minutes' + (q % 12) * interval '5 minutes', s.te),
       @sid, 'db' || (q % 4), q, q, 'Regular',
       LEAST(s.ist + (q % 55) * interval '1 minute', s.te) + make_interval(hours => @skew),
       LEAST(s.ist + (q % 55) * interval '1 minute', s.te) + make_interval(hours => @skew) + interval '1 minute',
       NULL, 'h' || q, 5, 1000 + q, 10, 100, 1, 1, 1, 'ph0', NULL, s.i, s.ist + make_interval(hours => @skew)
FROM (SELECT date_trunc('hour', @te::timestamp) - make_interval(hours => i) AS ist, @te::timestamp AS te, i
      FROM generate_series(0, 26) AS i) AS s
CROSS JOIN generate_series(1, @n) AS q;";

    private static string Variant(string name, TimeSpan margin, bool anchorAtNewestFirstExec)
    {
        var m = QueryStoreIntervalWide.EdgeMarginSqlFor(margin);
        var applied = "(SELECT c.applied_through FROM collect.query_store_interval_wide_coverage AS c WHERE c.server_id = $1)";
        var anchor = anchorAtNewestFirstExec
            ? "(SELECT max(f.first_execution_time) FROM collect.query_store_interval_wide AS f WHERE f.server_id = $1 AND f.first_execution_time >= " + applied + " - interval '1560 minutes')"
            : applied;
        return $@"
WITH recent AS
(
    SELECT w.collection_time, w.interval_start_time_utc
    FROM collect.query_store_interval_wide AS w
    WHERE w.server_id = $1
    AND   w.first_execution_time >= {anchor} - {m}
),
newest AS (SELECT max(r.collection_time) AS collection_time FROM recent AS r)
SELECT n.collection_time, max(r.interval_start_time_utc)
FROM newest AS n JOIN recent AS r ON r.collection_time > n.collection_time - interval '1 hour'
GROUP BY n.collection_time";
    }

    private const string RawSeedSql = @"
INSERT INTO collect.query_store_stats
 (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, runtime_stats_interval_id,
  first_execution_time, last_execution_time, query_hash, query_plan_hash, execution_count, avg_cpu_time_us, avg_duration_us, is_forced_plan,
  force_failure_count, interval_start_time_utc)
SELECT @sid::bigint * 1000000000 + row_number() OVER (), t.t, @sid, @name, 'db' || (q % 4), q, q, 'Regular',
       (extract(epoch from date_trunc('hour', t.t)) / 3600)::bigint,
       date_trunc('hour', t.t) + make_interval(hours => @skew) + (q % 55) * interval '1 minute',
       date_trunc('hour', t.t) + make_interval(hours => @skew) + (q % 55) * interval '1 minute' + interval '1 minute',
       'h' || q, 'ph0', 5, 10, 100, false, 0, date_trunc('hour', t.t) + make_interval(hours => @skew)
FROM (SELECT @te::timestamp - make_interval(mins => 5 * i) AS t FROM generate_series(0, @ticks) AS i) AS t
CROSS JOIN generate_series(1, @r) AS q;";

    [Fact]
    public Task RigPlain() => RigAsync(false);

    [Fact]
    public Task RigHypertable() => RigAsync(true);

    private static async Task RigAsync(bool hypertable)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "needs DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var output = new StringBuilder();
        if (hypertable)
        {
            Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        }

        output.AppendLine("MODE: " + (hypertable ? "raw query_store_stats is a hypertable" : "raw query_store_stats is a plain table"));
        var utcNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Utc);
        var now = new DateTime(utcNow.Year, utcNow.Month, utcNow.Day, utcNow.Hour, utcNow.Minute / 5 * 5, 0, DateTimeKind.Unspecified);
        var logger = Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;
        await QueryStoreIntervalPartitions.RunPromotionAsync(connection, QueryStoreIntervalPartitions.Wide, utcNow.AddDays(-12), logger,
            TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50), ct);
        await QueryStoreIntervalPartitions.CreateAheadAsync(connection, QueryStoreIntervalPartitions.Wide, utcNow, logger, ct);

        /* id, name, rows per hour, skew hours, last tick hours ago, applied_through hours ago */
        var servers = new (int Id, string Name, int N, int Skew, int Stopped, int AppliedAgo)[]
        {
            (1, "dense", 15000, 0, 0, 0),
            (2, "stopped5h", 4000, 0, 5, 5),
            (3, "skew3h", 4000, 3, 0, 0),
            (4, "skew3h-quiet5h", 3000, 3, 5, 0),
        };
        foreach (var s in servers)
        {
            var te = now.AddHours(-s.Stopped);
            await using var seed = new NpgsqlCommand(SeedSql, connection) { CommandTimeout = 600 };
            seed.Parameters.AddWithValue("sid", s.Id);
            seed.Parameters.AddWithValue("skew", s.Skew);
            seed.Parameters.AddWithValue("n", s.N);
            seed.Parameters.Add(new NpgsqlParameter("te", NpgsqlDbType.Timestamp) { Value = te });
            var sw = Stopwatch.StartNew();
            await seed.ExecuteNonQueryAsync(ct);
            output.AppendLine(string.Create(CultureInfo.InvariantCulture, $"seed {s.Name}: {sw.ElapsedMilliseconds} ms"));
            await using (var rawSeed = new NpgsqlCommand(RawSeedSql, connection) { CommandTimeout = 900 })
            {
                rawSeed.Parameters.AddWithValue("sid", s.Id);
                rawSeed.Parameters.AddWithValue("name", s.Name);
                rawSeed.Parameters.AddWithValue("skew", s.Skew);
                rawSeed.Parameters.AddWithValue("r", s.N / 5);
                rawSeed.Parameters.AddWithValue("ticks", 26 * 12);
                rawSeed.Parameters.Add(new NpgsqlParameter("te", NpgsqlDbType.Timestamp) { Value = te });
                var swr = Stopwatch.StartNew();
                await rawSeed.ExecuteNonQueryAsync(ct);
                output.AppendLine(string.Create(CultureInfo.InvariantCulture, $"raw seed {s.Name}: {swr.ElapsedMilliseconds} ms"));
            }

            await Exec(connection, $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({s.Id}, TIMESTAMP '{now.AddDays(-10):yyyy-MM-dd HH:mm:ss}', TIMESTAMP '{now.AddHours(-s.AppliedAgo):yyyy-MM-dd HH:mm:ss}')", ct);
            await Exec(connection, $"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({s.Id}, '{s.Name}', TRUE)", ct);
            await Exec(connection,
                "INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes) "
                + $"SELECT {s.Id} * 100000 + row_number() OVER (), c.c, {s.Id}, '{s.Name}', 'db' || d, 60 FROM generate_series(TIMESTAMP '{now.AddDays(-6):yyyy-MM-dd HH:mm:ss}', TIMESTAMP '{now.AddHours(1):yyyy-MM-dd HH:mm:ss}', interval '6 hours') AS c(c) CROSS JOIN generate_series(0, 3) AS d", ct);
        }

        foreach (var spec in QueryStoreBackgroundIndexes.All)
        {
            await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, logger, ct);
        }

        await Exec(connection, "ANALYZE collect.query_store_interval_wide", ct);
        await Exec(connection, "ANALYZE collect.query_store_stats", ct);
        output.AppendLine("INDEXES:");
        await using (var ix = new NpgsqlCommand("SELECT tablename || ' ' || indexdef FROM pg_indexes WHERE schemaname = 'collect' AND tablename IN ('query_store_stats') ORDER BY 1", connection))
        await using (var r = await ix.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                output.AppendLine("  " + r.GetString(0));
            }
        }

        output.AppendLine("EXTENSIONS: " + await Scalar(connection, "SELECT string_agg(extname, ',') FROM pg_extension", ct)
            + " | parts: " + await Scalar(connection, "SELECT count(*) FROM pg_inherits WHERE inhparent = 'collect.query_store_interval_wide'::regclass", ct)
            + " | wide rows: " + await Scalar(connection, "SELECT count(*) FROM collect.query_store_interval_wide", ct)
            + " | raw rows: " + await Scalar(connection, "SELECT count(*) FROM collect.query_store_stats", ct));

        foreach (var s in servers)
        {
            var margin = await QueryStoreIntervalWide.ResolveEdgeMarginAsync(connection, s.Id, now.AddHours(-s.AppliedAgo), now.AddHours(-s.AppliedAgo), 60, ct);
            output.AppendLine($"== {s.Name} (server {s.Id}) resolved margin {margin.TotalMinutes} min");
            var variants = new (string Label, string Sql)[]
            {
                ("V0 old 26h applied", Variant("V0", QueryStoreIntervalWide.PurgeEdgeMargin, false)),
                ("V1 resolved applied", Variant("V1", margin, false)),
                ("R raw probe (product)", QueryStoreClockAhead.RawProbeSql),
            };
            foreach (var (label, sql) in variants)
            {
                /* warm twice, then EXPLAIN */
                for (var i = 0; i < 2; i++)
                {
                    await RunAsync(connection, sql, s.Id, ct);
                }

                var sw = Stopwatch.StartNew();
                var answer = await RunAsync(connection, sql, s.Id, ct);
                var ms = sw.Elapsed.TotalMilliseconds;
                output.AppendLine(string.Create(CultureInfo.InvariantCulture, $"-- {label}: {ms:F0} ms, answer {answer}"));
                await using var ex = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) " + sql, connection) { CommandTimeout = 120 };
                ex.Parameters.Add(new NpgsqlParameter<int> { TypedValue = s.Id });
                await using var rd = await ex.ExecuteReaderAsync(ct);
                var lines = new List<string>();
                while (await rd.ReadAsync(ct))
                {
                    lines.Add(rd.GetString(0));
                }

                foreach (var l in lines)
                {
                    if (l.Contains("Execution Time", StringComparison.Ordinal) || l.Contains("Planning Time", StringComparison.Ordinal)
                        || l.Contains("Scan", StringComparison.Ordinal) || l.Contains("Append", StringComparison.Ordinal) || l.Contains("Aggregate", StringComparison.Ordinal))
                    {
                        output.AppendLine("     " + (l.Length > 170 ? l[..170] : l));
                    }
                }
            }

            var swp = Stopwatch.StartNew();
            await using var tx = await connection.BeginTransactionAsync(ct);
            var product = await QueryStoreClockAhead.ReadRawAsync(connection, tx, s.Id, 60, ct);
            output.AppendLine(string.Create(CultureInfo.InvariantCulture, $"-- product ReadRawAsync: {swp.Elapsed.TotalMilliseconds:F0} ms, skew {product}"));
            await tx.CommitAsync(ct);
        }

        File.WriteAllText(Path.Combine(Path.GetTempPath(), "probe-rig-" + (hypertable ? "hyper" : "plain") + ".txt"), output.ToString());
        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, async (_, _) => { });
    }

    private static async Task Exec(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 600 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> Scalar(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        return Convert.ToString(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? "";
    }

    private static async Task<string> RunAsync(NpgsqlConnection c, string sql, int serverId, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 120 };
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var r = await cmd.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct))
        {
            return "no row";
        }

        var skew = QueryStoreClockAhead.Measure(r.IsDBNull(0) ? null : r.GetDateTime(0), r.IsDBNull(1) ? null : r.GetDateTime(1));
        return skew is { } t ? $"ahead {t.TotalMinutes:F0} min" : "null";
    }
}
