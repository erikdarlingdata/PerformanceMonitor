/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
}
