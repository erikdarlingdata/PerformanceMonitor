/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13645: one collection stores samples measured hours earlier (a first run, or the first run after an outage). The readers go by the
/// time a sample was measured, not the time it was stored.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test works inside its own ScratchPostgres database. */
public sealed class CpuMeasuredTimeReadersLiveTests
{
    private const int ServerId = -136_451;
    private const string ServerName = "cpu-measured-time";
    private static readonly DateTime Day = new(2026, 1, 10, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public Task TheWindowNotice_StartsNoLaterThanTheFirstPoint() => InStoreAsync(async (connection, ct) =>
    {
        var stored = Day.AddHours(12);
        await SampleAsync(connection, stored, stored.AddMinutes(-55), 10, ct);
        await SampleAsync(connection, stored, stored.AddSeconds(-30), 20, ct);

        await using var postgres = NpgsqlDataSource.Create(connection.ConnectionString);
        var root = JsonDocument.Parse(await DarlingMcpDataTools.GetCpuUtilization(
            postgres, ServerName, 12, stored.AddHours(1).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), 5, ct)).RootElement;

        Assert.True(root.TryGetProperty("samples", out var samples), root.GetRawText());
        Assert.Equal(2, samples.GetArrayLength());
        Assert.True(root.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(Day.AddHours(11).AddMinutes(5), Utc(samples[0].GetProperty("sample_time")));
        Assert.Equal(Day.AddHours(11).AddMinutes(5), Utc(root.GetProperty("effective_start")));
    });

    [Fact]
    public Task TheDaysHighCpuCount_AndTheSpikePeak_GoByTheMeasuredTime() => InStoreAsync(async (connection, ct) =>
    {
        /* Stored at 02:00 on the next day: one busy sample of 23:00, one at midnight exactly and the newest. */
        var nextDay = Day.AddDays(1);
        var stored = nextDay.AddHours(2);
        await SampleAsync(connection, stored, Day.AddHours(23), 95, ct);
        await SampleAsync(connection, stored, nextDay, 90, ct);
        await SampleAsync(connection, stored, stored.AddSeconds(-30), 85, ct);

        Assert.Equal([(Day, 1L)], await HighCpuDaysAsync(connection, Day, nextDay, ct));
        Assert.Equal([(nextDay, 2L)], await HighCpuDaysAsync(connection, nextDay, nextDay.AddDays(1), ct));

        await using var command = new NpgsqlCommand(PgDrillDownCollector.SpikePeakSql, connection) { CommandTimeout = 30 };
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Day.AddHours(22));
        command.Parameters.AddWithValue(stored);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(Day.AddHours(23), reader.GetDateTime(0));
        Assert.Equal(95, reader.GetInt32(1));
    });

    private static async Task<(DateTime Day, long HighCpu)[]> HighCpuDaysAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT day, high_cpu_events FROM (" + DailySummarySql.RangeSql + ") AS calendar ORDER BY day", connection) { CommandTimeout = 30 };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = from });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = to });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(from) });
        await DailySummaryRunBinder.BindAsync(connection, command, ServerId, from, to, false, ct);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var days = new System.Collections.Generic.List<(DateTime, long)>();
        while (await reader.ReadAsync(ct))
        {
            days.Add((reader.GetDateTime(0), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture)));
        }

        return days.ToArray();
    }

    private static DateTime Utc(JsonElement stamp) =>
        DateTime.Parse(stamp.GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);

    private static Task SampleAsync(NpgsqlConnection connection, DateTime storedAt, DateTime measuredAt, int sqlCpu, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc) VALUES ($1, $2, $3, $4, $5, $6, 0, $5)",
            CollectionIdGenerator.Next(), storedAt, ServerId, ServerName, measuredAt, sqlCpu);

    private static async Task InStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live CPU measured time tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            /* The body opens a second data source from this connection's own string. */
            var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { PersistSecurityInfo = true }.ConnectionString;
            await using var connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "SET search_path = " + PgSchemaGenerator.SearchPath);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
