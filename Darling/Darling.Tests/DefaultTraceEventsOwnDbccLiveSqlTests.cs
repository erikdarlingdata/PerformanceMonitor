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
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12830: the default trace collector leaves out the monitor's own DBCC reads and keeps every other DBCC event.
/// Gated like <see cref="DefaultTraceEventsEofRetryLiveSqlTests"/>. Writes only temp tables.
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class DefaultTraceEventsOwnDbccLiveSqlTests
{
    private const string TraceStatus = "DBCC TRACESTATUS(-1) WITH NO_INFOMSGS";
    private const string OtherDbcc = "DBCC TRACESTATUS(-1)";

    private static string? ConnectionString(string applicationName)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host))
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = "master",
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = applicationName,
            IntegratedSecurity = string.IsNullOrEmpty(user),
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD") ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /* The column statistics batch names tables of the current database, so it reads a temp table of its own session. */
    private static async Task RunColumnStatsBatchAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await connection.ChangeDatabaseAsync("tempdb", ct);
        await using var setup = new SqlCommand(
            "CREATE TABLE #s (i int NOT NULL, INDEX ix_s CLUSTERED (i)); INSERT #s (i) VALUES (1), (2); SELECT OBJECT_ID(N'tempdb..#s');",
            connection);
        var objectId = (int)(await setup.ExecuteScalarAsync(ct))!;
        await using var batch = new SqlCommand(ColumnStatsQueries.BuildReadBatch([(objectId, 1)], true), connection);
        await batch.ExecuteNonQueryAsync(ct);
    }

    /* The trace writes its events a few seconds late, so wait until the file holds every statement run above. */
    private static async Task WaitForTraceAsync(string connectionString, string token, int expected, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        var seen = 0;
        for (var attempt = 0; attempt < 120; attempt++)
        {
            await using var command = new SqlCommand(
                """
                SELECT COUNT(*)
                FROM sys.traces AS t
                CROSS APPLY sys.fn_trace_gettable(t.path, DEFAULT) AS ft
                JOIN sys.trace_events AS te ON ft.EventClass = te.trace_event_id
                WHERE t.is_default = 1 AND te.name = N'Audit DBCC Event' AND CHARINDEX(@token, ft.ApplicationName) > 0;
                """,
                connection);
            command.Parameters.AddWithValue("@token", token);
            try
            {
                seen = (int)(await command.ExecuteScalarAsync(ct))!;
            }
            catch (SqlException ex) when (ex.Number == 568)
            {
                /* The trace file is growing (#6381): read it again. */
            }

            if (seen >= expected)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromSeconds(1), ct);
        }

        Assert.Fail($"The default trace holds {seen} of the {expected} DBCC events the test raised.");
    }

    [Fact]
    public async Task OwnDbccReads_AreLeftOut_AndEveryOtherDbccEventStays()
    {
        var token = Guid.NewGuid().ToString("N")[..12];
        var ownName = MonitorApplicationNames.Lite + "-" + token;
        var otherName = "pm-12830-other-" + token;
        var own = ConnectionString(ownName);
        Assert.SkipWhen(own is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live default trace DBCC test.");
        var other = ConnectionString(otherName)!;
        var ct = TestContext.Current.CancellationToken;

        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-sql",
            CollectionTime = DateTime.UtcNow,
            Deltas = null!,
            Target = new CollectorTargetInfo(),
            State = new Dictionary<string, string>(StringComparer.Ordinal),
            HasCollectedBefore = false,
        };

        /* The collectors' own batches. */
        await ExecuteAsync(own!, TraceFlagsCollector.Instance.BuildQuery(context).Text, ct);
        await RunColumnStatsBatchAsync(own!, ct);
        await ExecuteAsync(own!, $"EXECUTE(N'{OtherDbcc};');", ct);
        await ExecuteAsync(other, $"EXECUTE(N'{TraceStatus};');", ct);
        await WaitForTraceAsync(other, token, 5, ct);

        await using var connection = new SqlConnection(own);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(
            DefaultTraceEventsCollector.Instance.BuildQuery(context), connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await DefaultTraceEventsCollector.Instance.ReadAsync(reader, context, ct);

        string[] TextsFrom(string applicationName) => rows
            .Where(r => r.EventName == "Audit DBCC Event" && r.ApplicationName == applicationName)
            .Select(r => r.TextData!)
            .ToArray();

        Assert.Equal(new[] { OtherDbcc }, TextsFrom(ownName));
        Assert.Equal(new[] { TraceStatus }, TextsFrom(otherName));
    }
}
