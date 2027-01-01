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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516: the Storage and Service plan content readers read through the routed read (<see cref="PayloadDimensions.RoutedPlanContentLateral"/>
/// and <see cref="PayloadDimensions.RoutedPlanContentExists"/>). One seed serves every reader: digest 1 is a NULL-routed stamp with a row in
/// <c>query_plan_dim</c>, digest 2 is routed to a day whose partition holds the newer copy while an older partition holds a superseded copy
/// (and <c>query_plan_dim</c> a third), digest 3 is routed to a day with no day partition (and <c>query_plan_dim</c> holds a copy that must not be
/// read), and digest 4 is a NULL-routed stamp with no <c>query_plan_dim</c> row. Rows are seeded in SQL, so the reads are tested without any writer.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentRoutedReadersStorageLiveTests
{
    private const int ServerId = 11516;
    private const string ServerName = "routed-readers-storage";
    private const string Db = "app";

    private static readonly DateOnly Superseded = new(2026, 3, 9);
    private static readonly DateOnly Current = new(2026, 3, 10);
    private static readonly DateOnly NoPartition = new(2026, 3, 20);

    private static readonly DateTime At = new(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Now = new(2026, 3, 10, 13, 0, 0, DateTimeKind.Unspecified);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string D(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private static string Dg(int n) => $"decode('{n.ToString("x32", CultureInfo.InvariantCulture)}', 'hex')";

    /* What a reader returns for each digest of the seed: the newer copy, the legacy row, and no plan. */
    private static readonly string[] ByDigest = ["legacy-1", "new-2", "-", "-"];

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        QueryStoreIntervalWideBrinIndexLiveTests.ExecAsync(connection, sql, ct);

    private static async Task<NpgsqlConnection> OpenSeededAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Superseded), ct);
        await ExecAsync(connection, PlanContentPartitions.CreateDaySql(Current), ct);
        await ExecAsync(
            connection,
            $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES
                   ({Dg(1)}, 'legacy-1', timestamp '2026-03-10 00:00:00'),
                   ({Dg(2)}, 'legacy-2', timestamp '2026-03-10 00:00:00'),
                   ({Dg(3)}, 'legacy-3', timestamp '2026-03-10 00:00:00');
               INSERT INTO collect.query_plan_dim_seen (digest, last_seen) VALUES ({Dg(4)}, timestamp '2026-03-10 00:00:00');
               UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(Current)}' WHERE digest = {Dg(2)};
               UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(NoPartition)}' WHERE digest = {Dg(3)};
               INSERT INTO collect.plan_content (digest, query_plan_xml, day) VALUES
                   ({Dg(2)}, 'old-2', DATE '{D(Superseded)}'),
                   ({Dg(2)}, 'new-2', DATE '{D(Current)}');
               INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date)
                   VALUES ({ServerId}, '{ServerName}', '{ServerName}', TRUE, timestamp '2026-03-01 00:00:00', timestamp '2026-03-01 00:00:00');",
            ct);
        return connection;
    }

    private static NpgsqlParameter P(NpgsqlDbType type, object? value) => new() { NpgsqlDbType = type, Value = value ?? DBNull.Value };

    private static NpgsqlParameter Ts(DateTime value) => P(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(value, DateTimeKind.Unspecified));

    private static NpgsqlParameter Int(int value) => P(NpgsqlDbType.Integer, value);

    private static NpgsqlParameter Text(string value) => P(NpgsqlDbType.Text, value);

    private static NpgsqlParameter Texts(params string[] values) => P(NpgsqlDbType.Array | NpgsqlDbType.Text, values);

    /// <summary>Runs <paramref name="sql"/> and maps each row through <paramref name="row"/>, in the statement's own order.</summary>
    private static async Task<List<string>> RowsAsync(
        NpgsqlConnection connection, string sql, Func<NpgsqlDataReader, string> row, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(parameter);
        }

        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(row(reader));
        }

        return rows;
    }

    private static string Cell(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? "-" : reader.GetString(ordinal);

    private static async Task RunAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = await OpenSeededAsync(scratch, ct);
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* Map readers: four plan ids, one per digest of the seed. */
    private static async Task SeedMapAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var n = 1; n <= 4; n++)
        {
            await ExecAsync(
                connection,
                $@"INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen)
                       VALUES ({ServerId}, '{Db}', {n}, {Dg(n)}, '0x{n}', timestamp '2026-03-10 00:00:00');
                   INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, last_execution_time, query_text)
                       VALUES ({n}, timestamp '2026-03-10 11:59:00', {ServerId}, '{ServerName}', '{Db}', {n}, {n}, timestamp '2026-03-10 11:59:00', 'SELECT {n}');",
                ct);
        }
    }

    [Fact]
    public async Task TheQueryStoreMapReaders_ReadTheNewerCopyTheLegacyRowAndNoPlan_OneRowPerPlan()
    {
        await RunAsync(async (connection, ct) =>
        {
            await SeedMapAsync(connection, ct);

            /* The forced-plan state read: every plan id of the database in one statement. */
            var forced = await RowsAsync(
                connection, DarlingForcedPlanStateReader.StoredPlansSql, r => $"{r.GetInt64(1)}:{Cell(r, 2)}", ct,
                Int(ServerId), Texts(Db, Db, Db, Db), P(NpgsqlDbType.Array | NpgsqlDbType.Bigint, new long[] { 1, 2, 3, 4 }));
            forced.Sort(StringComparer.Ordinal);
            Assert.Equal(new[] { "1:legacy-1", "2:new-2", "3:-", "4:-" }, forced);

            /* The MCP reader's single-plan read, one plan id at a time. */
            for (var n = 1; n <= 4; n++)
            {
                var viaMap = await RowsAsync(
                    connection, DarlingStoredPlanReader.QueryStorePlanViaMapSql, r => Cell(r, 0), ct,
                    Int(ServerId), Text(Db), P(NpgsqlDbType.Bigint, (long)n));
                Assert.Equal(new[] { ByDigest[n - 1] }, viaMap);
            }

            /* The actual-plan resolver: the plan of one query id. */
            for (var n = 1; n <= 4; n++)
            {
                var resolved = await RowsAsync(
                    connection, DarlingWorker.ResolveStoredQueryStoreForActualPlanSql, r => Cell(r, 1), ct,
                    Int(ServerId), Text(Db), P(NpgsqlDbType.Bigint, (long)n));
                Assert.Equal(new[] { ByDigest[n - 1] }, resolved);
            }

            /* The recent plan of every group on a page: one row per group. */
            var recent = await RowsAsync(
                connection, DarlingStoredPlanReader.QueryStoreRecentPlansSql, r => $"{r.GetInt64(1)}:{Cell(r, 3)}", ct,
                Int(ServerId), Texts(Db, Db, Db, Db), P(NpgsqlDbType.Array | NpgsqlDbType.Bigint, new long[] { 1, 2, 3, 4 }),
                P(NpgsqlDbType.Array | NpgsqlDbType.Bigint, new long[] { 1, 2, 3, 4 }), Ts(At.AddDays(-2)), Ts(At), P(NpgsqlDbType.Timestamp, null),
                P(NpgsqlDbType.Array | NpgsqlDbType.Text, null));
            recent.Sort(StringComparer.Ordinal);
            Assert.Equal(new[] { "1:legacy-1", "2:new-2", "3:-", "4:-" }, recent);
        });
    }

    [Fact]
    public async Task TheProcedureReaders_ReadTheNewerCopyTheLegacyRowAndNoPlan_OneRowPerHandle()
    {
        await RunAsync(async (connection, ct) =>
        {
            for (var n = 1; n <= 4; n++)
            {
                await ExecAsync(
                    connection,
                    $@"INSERT INTO collect.procedure_plan_locator (server_id, sql_handle, collection_time, query_plan_digest)
                           VALUES ({ServerId}, '0xL{n}', timestamp '2026-03-10 12:00:00', {Dg(n)});
                       INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                                                            delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_digest)
                           VALUES ({n}, timestamp '2026-03-10 12:00:00', {ServerId}, '{ServerName}', '{Db}', 'dbo', 'usp_Work', '0xL{n}', 1000, 1000, 1, 0, 60, {Dg(n)});",
                    ct);
            }

            for (var n = 1; n <= 4; n++)
            {
                var handle = $"0xL{n}";

                /* The locator read: its row, with the content the digest routes to (a missing content reads NULL, the row stays). */
                var located = await RowsAsync(connection, ProcedurePlanLocator.ReadSql, r => Cell(r, 2), ct, Int(ServerId), Text(handle));
                Assert.Equal(new[] { ByDigest[n - 1] }, located);

                /* The two procedure_stats reads answer only a row whose plan resolves, so a digest with no plan has no row. */
                var inline = await RowsAsync(
                    connection, ProcedurePlanLocator.InlinePlanSql, r => Cell(r, 0), ct, Int(ServerId), Ts(At), Text(handle));
                var bySqlHandle = await RowsAsync(
                    connection, DarlingStoredPlanReader.ProcedurePlanXmlBySqlHandleSql, r => Cell(r, 0), ct, Int(ServerId), Text(handle));
                var expected = ByDigest[n - 1] == "-" ? Array.Empty<string>() : new[] { ByDigest[n - 1] };
                Assert.Equal(expected, inline);
                Assert.Equal(expected, bySqlHandle);
            }
        });
    }

    /* One query_stats row per digest, hash h{n}, with the digest and no inline plan. */
    private static async Task SeedQueryStatsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var n = 1; n <= 4; n++)
        {
            await ExecAsync(
                connection,
                $@"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, plan_handle,
                                                    statement_start_offset, statement_end_offset, query_text, query_plan_digest, max_grant_kb,
                                                    delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_spills, sample_interval_seconds)
                       VALUES ({100 + n}, timestamp '2026-03-10 12:00:00', {ServerId}, '{ServerName}', '{Db}', 'h{n}', '0xS{n}', '0xP{n}',
                               0, 400, 'SELECT {n}', {Dg(n)}, {n}, 1000, 1000, 1, 10, 0, 60);",
                ct);
        }
    }

    [Fact]
    public async Task TheHeadroomCeilingsPlanReads_ReadTheNewerCopyAndTheLegacyRow_AndProbeOnlyWhereTheContentIs()
    {
        await RunAsync(async (connection, ct) =>
        {
            await SeedQueryStatsAsync(connection, ct);

            /* Digest 3 (a routed stamp with no content row) is left out: whether a routed stamp with no content counts as present is not what this read decides.
               The probe says present for digests 1 and 2 and absent for digest 4, a NULL-routed stamp with no legacy row. */
            var newest = await RowsAsync(
                connection, DarlingHeadroomReader.CeilingsNewestPlansSql, r => $"{r.GetString(0)}:{Cell(r, 3)}", ct,
                Int(ServerId), Texts("h1", "h2", "h4"), Ts(At.AddHours(-1)), Ts(Now));
            Assert.Equal(new[] { "h1:legacy-1", "h2:new-2" }, newest);

            var older = await RowsAsync(
                connection, DarlingHeadroomReader.CeilingsOlderPlansSql, r => $"{r.GetString(0)}:{Cell(r, 3)}", ct,
                Int(ServerId), Texts("h1", "h2", "h4"), Texts(Db, Db, Db),
                P(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, new[] { At, At, At }), Ts(At.AddHours(-1)), Ts(Now));
            older.Sort(StringComparer.Ordinal);
            Assert.Equal(new[] { "h1:legacy-1", "h2:new-2" }, older);
        });
    }

    [Fact]
    public async Task ThePlanRiskRead_PicksTheRowWhoseContentResolves_AndReadsTheNewerCopy()
    {
        await RunAsync(async (connection, ct) =>
        {
            await SeedQueryStatsAsync(connection, ct);

            await using var command = new NpgsqlCommand(DarlingHeadroomReader.PlanRiskPlanReadSql, connection);
            command.Parameters.Add(Int(ServerId));
            command.Parameters.Add(Texts("h1", "h2", "h3", "h4"));
            command.Parameters.Add(Ts(Now));
            command.Parameters.Add(P(NpgsqlDbType.Bigint, 2_000_000L));
            command.Parameters.Add(Ts(Now.AddDays(-21)));
            command.Parameters.Add(Int(10));
            command.Parameters.Add(P(NpgsqlDbType.Array | NpgsqlDbType.Bytea, Array.Empty<byte[]>()));
            command.Parameters.Add(Texts(Db, Db, Db, Db));
            command.Parameters.Add(Int(10));

            var rows = new List<string>();
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    rows.Add($"{reader.GetString(0)}:{reader.GetBoolean(1)}:{Cell(reader, 3)}");
                }
            }

            /* A hash whose plan has no content to read is not picked, and its row stays (no plan, never an error). */
            rows.Sort(StringComparer.Ordinal);
            Assert.Equal(new[] { "h1:True:legacy-1", "h2:True:new-2", "h3:False:-", "h4:False:-" }, rows);
        });
    }

    [Fact]
    public async Task TheFinOpsReads_ReadTheNewerCopyTheLegacyRowAndNoPlan_OneRowPerStatement()
    {
        await RunAsync(async (connection, ct) =>
        {
            await SeedQueryStatsAsync(connection, ct);

            /* The optimization read: one row per statement, its plan the content its digest routes to. */
            var expensive = await RowsAsync(
                connection, DarlingFinOpsOptimizationReader.ExpensiveQueriesSql, r => $"{r.GetString(10)}:{Cell(r, 8)}", ct,
                Int(ServerId), Ts(Now.AddDays(-1)), Int(10));
            expensive.Sort(StringComparer.Ordinal);
            Assert.Equal(new[] { "h1:legacy-1", "h2:new-2", "h3:-", "h4:-" }, expensive);

            /* The high-impact read: one row per kept hash. */
            var kept = new List<HighImpactQuery>();
            for (var n = 1; n <= 4; n++)
            {
                kept.Add(new HighImpactQuery { QueryHash = $"h{n}", LastHourUtc = At });
            }

            await using var command = new NpgsqlCommand(DarlingFinOpsHighImpactReader.HighImpactSampleLookupSql, connection);
            DarlingFinOpsHighImpactReader.BindSampleLookup(command, ServerId, Now.AddDays(-1), Now, kept);
            var picked = new List<string>();
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    picked.Add($"{reader.GetString(0)}:{Cell(reader, 3)}");
                }
            }

            picked.Sort(StringComparer.Ordinal);
            Assert.Equal(new[] { "h1:legacy-1", "h2:new-2", "h3:-", "h4:-" }, picked);
        });
    }
}
