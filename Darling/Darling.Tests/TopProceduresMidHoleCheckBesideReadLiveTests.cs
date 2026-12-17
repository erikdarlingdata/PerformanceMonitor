/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Line = (string Database, string Schema, string Object, string Type, long Executions, long CpuUs, long ElapsedUs);

namespace Darling.Tests;

/// <summary>
/// #11988: the top-procedures mid route starts its per-server hole check beside the mid statement and uses the mid rows only when the check
/// finds no hole. A window with a hole answers the raw statement's rows and is not served by the mid. A hole-free window answers the mid's
/// rows. With the check's relation held, both statements are seen waiting at once, so the mid statement does not wait behind the check.
///
/// <para><b>The seed.</b> A window of 48 whole hours ending at the current hour, an anchor row in the first mid hour and one keyed procedure
/// with a row 36 hours back and a row 6 hours back. The hole test writes one more procedure's row 20 hours back after the rollups refresh, so
/// the rollup has no row of the server for that hour while raw holds one.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database, because it builds continuous aggregates the shared fixture must never inherit.</para>
/// </summary>
public sealed class TopProceduresMidHoleCheckBesideReadLiveTests
{
    private const int ServerId = -1198801;
    private const string ServerName = "a11988-mid-hole-check";
    private const int Top = 10;

    private static readonly Line Anchor = ("Sales", "dbo", "usp_Anchor", "P", 1, 10, 20);
    private static readonly Line Keyed = ("Sales", "dbo", "usp_Keyed", "P", 5, 1200, 2000);
    private static readonly Line Late = ("Sales", "dbo", "usp_Late", "P", 4, 3000, 3500);

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A raw row sits in a mid hour the rollup never built for the server: the mid is not used, the page is the raw page.</summary>
    [Fact]
    public Task AWindowWithAHole_AnswersTheRawRows_AndIsNotServedByTheMid() =>
        WithMidStoreAsync(lateRow: true, async (source, start, end, ct) =>
        {
            var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct);

            Assert.Equal(RetentionTier.Raw, result.Tier);
            Assert.False(result.ServedByHourlyMid);
            Assert.Equal(new[] { Late, Keyed, Anchor }, Lines(result));
        });

    /// <summary>No hour of the mid is a hole: the mid serves the page, with the rows the raw statement gives.</summary>
    [Fact]
    public Task AHoleFreeWindow_AnswersTheMidRows_AndIsServedByTheMid() =>
        WithMidStoreAsync(lateRow: false, async (source, start, end, ct) =>
        {
            var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct);

            Assert.Equal(RetentionTier.Raw, result.Tier);
            Assert.True(result.ServedByHourlyMid);
            Assert.Equal(new[] { Keyed, Anchor }, Lines(result));
        });

    /// <summary>
    /// A lock on the mid's rollup relation makes both the hole check and the mid statement wait on it. The read is started with the lock held,
    /// and both statements are seen waiting together. A read that checks first would show the check alone. The lock is then released and the
    /// read answers the mid's page.
    /// </summary>
    [Fact]
    public Task TheMidStatement_StartsWhileTheHoleCheckIsStillRunning() =>
        WithMidStoreAsync(lateRow: false, async (source, start, end, ct) =>
        {
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
            Assert.True(await ProcedureStatsNameIndex.IsPresentAsync(source, ct));
            var mid = DarlingDataReader.PlanProceduresHourlyMid(rollups, coverage, TopRanking.Cpu, start, end);
            Assert.NotNull(mid);

            await using var holder = await source.OpenConnectionAsync(ct);
            await using var observer = await source.OpenConnectionAsync(ct);
            await Exec(holder, "BEGIN", ct);
            await Exec(holder, $"LOCK TABLE collect.{mid!.View} IN ACCESS EXCLUSIVE MODE", ct);

            var read = DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct);
            var bothWaiting = false;
            try
            {
                /* Only the hole check and the mid statement read the locked relation, so two waiting clients are those two.
                   A bounded look: the read cannot finish while the lock is held, so the loop ends on what it sees or on its count. */
                for (var look = 0; look < 400 && !bothWaiting; look++)
                {
                    await using var probe = new NpgsqlCommand("""
                        SELECT count(*)
                        FROM pg_catalog.pg_stat_activity
                        WHERE datname = pg_catalog.current_database() AND pid <> pg_catalog.pg_backend_pid()
                        AND backend_type = 'client backend' AND state = 'active' AND wait_event_type = 'Lock'
                        """, observer);
                    await using var reader = await probe.ExecuteReaderAsync(ct);
                    Assert.True(await reader.ReadAsync(ct));
                    bothWaiting = reader.GetInt64(0) >= 2;
                    if (!bothWaiting)
                    {
                        await reader.CloseAsync();
                        await Task.Delay(50, ct);
                    }
                }
            }
            finally
            {
                await Exec(holder, "ROLLBACK", ct);
            }

            var result = await read;
            Assert.True(bothWaiting, "the mid statement and the hole check were both waiting on the held relation");
            Assert.True(result.ServedByHourlyMid);
            Assert.Equal(new[] { Keyed, Anchor }, Lines(result));
        });

    private static List<Line> Lines(DarlingDataReader.TopProceduresReadResult result) =>
        result.Rows
            .Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.ObjectType.Trim(), r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs))
            .ToList();

    /// <summary>Mints a scratch TimescaleDB store with the rollups and the name index, seeds it, refreshes the rollups, then runs the body.</summary>
    private static async Task WithMidStoreAsync(bool lateRow, Func<NpgsqlDataSource, DateTime, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live top procedures hole check tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The mid route reads a TimescaleDB continuous aggregate.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await Exec(connection, ProcedureStatsNameIndex.CreateSql, ct);

        var end = FloorToHour(DateTime.UtcNow);
        var start = end.AddHours(-48);
        var bodySucceeded = false;
        try
        {
            await PlantAsync(connection, 0, end.AddHours(-47).AddMinutes(5), ("Sales", "dbo", "usp_Anchor", "P", 1, 10, 20), ct);
            await PlantAsync(connection, 1, end.AddHours(-36).AddMinutes(5), ("Sales", "dbo", "usp_Keyed", "P", 2, 500, 900), ct);
            await PlantAsync(connection, 2, end.AddHours(-6), ("Sales", "dbo", "usp_Keyed", "P", 3, 700, 1100), ct);

            foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start.AddHours(-1));
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
                await refresh.ExecuteNonQueryAsync(ct);
            }

            if (lateRow)
            {
                await PlantAsync(connection, 3, end.AddHours(-20).AddMinutes(10), ("Sales", "dbo", "usp_Late", "P", 4, 3000, 3500), ct);
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(source, start, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task PlantAsync(NpgsqlConnection connection, int index, DateTime at, Line row, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats
                (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                 delta_execution_count, delta_worker_time, delta_elapsed_time, last_execution_time, sample_interval_seconds)
            VALUES ({ServerId}::bigint * 1000 + $1, $2, {ServerId}, '{ServerName}', $3, $4, $5, $6, $7, $8, $9, $10, $2, 300)
            """, connection);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, (long)index);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Database);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Schema);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Object);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Type);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, "0x" + row.Object);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Executions);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.CpuUs);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.ElapsedUs);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
