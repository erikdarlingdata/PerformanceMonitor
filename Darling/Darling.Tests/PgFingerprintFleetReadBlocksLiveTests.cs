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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>#12409 probe: blocks the fleet read touches against how many days of raw rows and built hours the store holds.</summary>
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

    private static async Task<List<string>> ExplainAsync(NpgsqlConnection c, string sql, IEnumerable<NpgsqlParameter> ps, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " + sql, c);
        foreach (var p in ps) command.Parameters.Add(p);
        var lines = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) lines.Add(reader.GetString(0));
        return lines;
    }

    private static string RootBuffers(List<string> plan) =>
        plan.FirstOrDefault(l => l.TrimStart().StartsWith("Buffers:", StringComparison.Ordinal))?.Trim() ?? "no buffers line";

    private static async Task ProbeAsync(NpgsqlConnection store, string label, StreamWriter output, CancellationToken ct)
    {
        var from = new DateTime(Now.Year, Now.Month, Now.Day, Now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-4);
        var slower = await ExplainAsync(store, PgStatementFingerprintHourly.SlowerDatabaseFleetRowsSql,
            [Ts(from), Ts(Now), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 1 }, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = 5L }, new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 100 }], ct);
        var exec = slower.First(l => l.StartsWith("Execution Time", StringComparison.Ordinal));
        await output.WriteLineAsync($"== {label} slower: {RootBuffers(slower)} | {exec}");
        foreach (var l in slower.Where(l => l.Contains("Scan", StringComparison.Ordinal) || l.Contains("Buffers", StringComparison.Ordinal) && l.Contains("read", StringComparison.Ordinal)).Take(40))
            await output.WriteLineAsync(l.Length > 190 ? l[..190] : l);
        var fleetFrom = Ceiling.AddHours(-24);
        var one = await ExplainAsync(store, PgStatementFingerprintHourly.FingerprintRowsSql,
            [Ts(fleetFrom), Ts(Now), new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = Guid.Parse(Fingerprints.Uuid("SELECT a7 FROM t7 WHERE id = $1")) }], ct);
        await output.WriteLineAsync($"== {label} fingerprint 24h: {RootBuffers(one)} | {one.First(l => l.StartsWith("Execution Time", StringComparison.Ordinal))}");
        await output.FlushAsync(ct);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(6)]
    public async Task Probe_BlocksAgainstDaysOfHistory(int days)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAsync(store, postgres, days, ct);
        await using var output = new StreamWriter($"probe12409-{days}d.txt", append: false);
        await ProbeAsync(store, $"days={days} watermark-current", output, ct);

        /* The watermark 10 hours behind, as after a held tick. */
        await ExecAsync(store, FormattableString.Invariant($"UPDATE collect.pg_statement_fingerprint_hourly_state SET built_through = '{Ceiling.AddHours(-10):yyyy-MM-dd HH:mm:ss}'"), ct);
        await ProbeAsync(store, $"days={days} watermark-10h-behind", output, ct);

        /* A server with no state row yet. */
        await ExecAsync(store, "DELETE FROM collect.pg_statement_fingerprint_hourly_state WHERE server_id = 3", ct);
        await ProbeAsync(store, $"days={days} server3-no-state", output, ct);
    }
}
