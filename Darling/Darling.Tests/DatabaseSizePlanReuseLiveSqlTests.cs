/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11294: the database_size_stats collector's per-database file-space read is cached once per database and reused
/// by every session. The read used to be an INSERT into #file_space that the collector's own batch created, and a
/// dynamic statement that names a temp table its caller created is cached with the session id in its cache key, so
/// each collection on a new connection compiled and cached a fresh single-use plan per database. The test runs the
/// collector's on-premises batch on two separate connections (no pooling, so two sessions) and reads the plan cache
/// for the per-database statement: the second session adds no plan, and the statement's plans have run more than once.
/// Needs <c>DARLING_TEST_SQL</c> with <c>DARLING_TEST_SQL_USER</c> / <c>DARLING_TEST_SQL_PASSWORD</c> for a login that
/// may read the plan cache (VIEW SERVER STATE); skips without. The Lite collector is this same shared definition.
/// </summary>
[Collection("remediation-live-sql")]
[Trait("LiveSql", "leg")]
public sealed class DatabaseSizePlanReuseLiveSqlTests
{
    /* The per-database statement's own cached batches. The collector's outer batch also holds this text (inside a
       string), so a batch that creates the temp table is left out, and so is this probe. The read is the same before and
       after the fix, which is what lets it fail on the old text. */
    private const string PlanCacheRead = @"
SELECT
    plans = COUNT(DISTINCT qs.plan_handle),
    max_executions = ISNULL(MAX(qs.execution_count), 0)
FROM sys.dm_exec_query_stats AS qs
CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) AS st
WHERE st.text LIKE N'%FROM sys.database_files AS PerformanceMonitorLite%'
AND   st.text LIKE N'%FILEPROPERTY%'
AND   st.text NOT LIKE N'%CREATE TABLE%'
AND   st.text NOT LIKE N'%dm_exec_query_stats%';";

    private static SqlConnectionStringBuilder? Connection()
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        if (string.IsNullOrEmpty(host) || string.IsNullOrEmpty(user))
        {
            return null;
        }

        return new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = "master",
            UserID = user,
            Password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD") ?? string.Empty,
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            Pooling = false,
        };
    }

    private static async Task RunCollectorAsync(SqlConnection connection, string collectorText, CancellationToken ct)
    {
        await using var command = new SqlCommand(collectorText, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<(int Plans, long MaxExecutions)> ReadPlanCacheAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(PlanCacheRead, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt32(0), reader.GetInt64(1));
    }

    [Fact]
    public async Task SecondSession_ReusesThePerDatabasePlans_AndAddsNone()
    {
        var builder = Connection();
        Assert.SkipWhen(builder is null, "Set DARLING_TEST_SQL, DARLING_TEST_SQL_USER and DARLING_TEST_SQL_PASSWORD (a login that can read the plan cache) to run the database size plan reuse test.");

        var ct = TestContext.Current.CancellationToken;
        var collectorText = DatabaseSizeStatsCollector.Instance.BuildQuery(new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-sql",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { IsAzureSqlDb = false },
        }).Text;

        /* Both sessions stay open together: SQL Server hands a closed session's id to the next connection, and a plan
           keyed by session id would then be reused by that connection and hide the defect. */
        await using var first = new SqlConnection(builder!.ConnectionString);
        await using var second = new SqlConnection(builder.ConnectionString);
        await first.OpenAsync(ct);
        await second.OpenAsync(ct);

        await RunCollectorAsync(first, collectorText, ct);
        var afterFirst = await ReadPlanCacheAsync(builder.ConnectionString, ct);

        await RunCollectorAsync(second, collectorText, ct);
        var afterSecond = await ReadPlanCacheAsync(builder.ConnectionString, ct);

        Assert.True(afterFirst.Plans > 0, "The first collection left no per-database plan in the cache, so the read proves nothing.");

        /* A plan keyed by the session id is compiled again by every new connection: one more plan per database. */
        Assert.Equal(afterFirst.Plans, afterSecond.Plans);
        Assert.True(afterSecond.MaxExecutions >= 2, "No per-database plan was reused by the second session.");
    }
}
