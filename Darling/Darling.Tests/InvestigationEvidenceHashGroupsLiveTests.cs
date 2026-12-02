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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.TestsShared;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10260: the investigation evidence read compares plans as the PLAN_REGRESSION fact does, by <c>query_plan_hash</c>. A plan_id Query Store reused for a second plan is two
/// plans with their own costs, a hash group with fewer than 25 executions or with no hash is never compared, and the two sides of a pair are two different hashes. Each side
/// names the plan_id of its hash group that no other hash group holds, when the group has one. Every query below runs in one store.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: the test creates and drops its own database through ScratchPostgres. */
public sealed class InvestigationEvidenceHashGroupsLiveTests
{
    private const int ServerId = -10260001;
    private const string Database = "qsH";

    private static readonly DateTime End = new(2026, 9, 11, 0, 0, 0, DateTimeKind.Unspecified);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// Query 700 has one plan_id with a cheap plan in the morning and a costly plan after it (a pair on one plan_id). Query 701 has a costly plan with one execution
    /// (below the floor: no pair). Query 702 has a costly plan and a newest cheap group with no hash (the group takes neither rank, so the pair stands). Query 703 has a
    /// costly newest group with no hash against a cheap one (no pair). Query 704 has a cheap plan under plan_id 2 and, newer, under plan_id 1, which also holds the costly
    /// plan (the cheap plan is named by plan_id 2, the one no other hash group holds). Query 705 has the same plan under two plan_ids (one group of both).
    /// </summary>
    [Fact]
    public async Task TheRegressionTargets_PairTwoHashGroups_NotTwoPlanIds()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10260 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        var day = End.AddDays(-1);
        var interval = 7000L;
        await WriteAsync(runner,
        [
            Row(700, 1, ++interval, day.AddHours(8), 200, 100, "0xPA"),
            Row(700, 1, ++interval, day.AddHours(10), 200, 1000, "0xPB"),

            Row(701, 1, ++interval, day.AddHours(8), 200, 100, "0xPA"),
            Row(701, 2, ++interval, day.AddHours(10), 1, 5000, "0xPB"),

            Row(702, 1, ++interval, day.AddHours(8), 200, 100, "0xPA"),
            Row(702, 2, ++interval, day.AddHours(9), 200, 1000, "0xPB"),
            Row(702, 3, ++interval, day.AddHours(10), 200, 100, null),

            Row(703, 1, ++interval, day.AddHours(8), 200, 100, "0xPA"),
            Row(703, 2, ++interval, day.AddHours(10), 200, 1000, null),

            Row(704, 2, ++interval, day.AddHours(8), 200, 100, "0xPA"),
            Row(704, 1, ++interval, day.AddHours(9), 200, 100, "0xPA"),
            Row(704, 1, ++interval, day.AddHours(10), 200, 1000, "0xPB"),

            Row(705, 1, ++interval, day.AddHours(8), 200, 100, "0xPA"),
            Row(705, 2, ++interval, day.AddHours(9), 200, 100, "0xPA"),
            Row(705, 3, ++interval, day.AddHours(10), 200, 1000, "0xPB"),
        ], End, ct);

        var sql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(connection, null, 60, InvestigationEvidenceCapture.RegressionTargetsSql, ct);
        var targets = await TargetsAsync(connection, sql, ct);

        /* Each scenario is judged on its own, so one run names every scenario that went wrong. */
        var wrong = new List<string>();
        if (!targets.Contains("700|1|0xPA|1|0xPB"))
            wrong.Add("a plan_id that carries two hashes gives no pair");
        if (targets.Any(t => t.StartsWith("701|", StringComparison.Ordinal)))
            wrong.Add("a hash group below the execution floor pairs");
        if (!targets.Contains("702|1|0xPA|2|0xPB"))
            wrong.Add("a hash group with no hash takes a rank or blocks the pair");
        if (targets.Any(t => t.StartsWith("703|", StringComparison.Ordinal)))
            wrong.Add("a hash group with no hash pairs");
        if (!targets.Contains("704|2|0xPA|1|0xPB"))
            wrong.Add("a plan_id another hash group holds is named while the group has another");
        if (!targets.Contains("705|2|0xPA|3|0xPB"))
            wrong.Add("one hash over two plan_ids is not one group");
        Assert.True(wrong.Count == 0, string.Join(", ", wrong) + " (rows: " + string.Join(" ", targets.OrderBy(t => t, StringComparer.Ordinal)) + ")");

        var expected = new List<string>
        {
            "700|1|0xPA|1|0xPB",
            "702|1|0xPA|2|0xPB",
            "704|2|0xPA|1|0xPB",
            "705|2|0xPA|3|0xPB",
        };
        Assert.Equal(expected, targets.OrderBy(t => t, StringComparer.Ordinal).ToList());
    }

    /// <summary>
    /// #10260: the rows both products' evidence reads are run over (<see cref="EvidenceTargetsFixture"/>: the shapes of the equivalence queries 12, 13 and 20, a group with no
    /// hash, one hash under two plan_ids, groups of one execution, and a hash under an id another hash holds). Lite's test reads the same rows and asserts the same targets, so the
    /// two reads give one candidate set.
    /// </summary>
    [Fact]
    public async Task TheRegressionTargets_OnTheFixtureLitesReadAlsoRuns_AreTheSameCandidates()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10260 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        var day = End.AddDays(-1);
        await WriteAsync(runner,
            EvidenceTargetsFixture.Rows.Select(r => Row(r.Query, r.Plan, 70000 + r.Interval, day.AddHours(7 + r.Rank), r.Executions, r.CpuUs, r.Hash)).ToList(),
            End, ct);

        var sql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(connection, null, 60, InvestigationEvidenceCapture.RegressionTargetsSql, ct);
        var targets = await TargetsAsync(connection, sql, ct);

        Assert.Equal(EvidenceTargetsFixture.Expected, targets.OrderBy(t => t, StringComparer.Ordinal).ToList());
    }

    private static QueryStoreCollector.Row Row(long queryId, long planId, long intervalId, DateTime first, long executions, long cpuUs, string? hash) => new()
    {
        DatabaseName = Database,
        QueryId = queryId,
        PlanId = planId,
        ExecutionTypeDesc = "Regular",
        FirstExecutionTime = first,
        LastExecutionTime = first.AddMinutes(50),
        QueryHash = "0xQ" + queryId.ToString(CultureInfo.InvariantCulture),
        QueryPlanHash = hash,
        ExecutionCount = executions,
        AvgCpuTimeUs = cpuUs,
        AvgDurationUs = cpuUs * 3,
        IsForcedPlan = false,
        ForceFailureCount = 0,
        ReplicaRole = null,
        RuntimeStatsIntervalId = intervalId,
    };

    private static (CollectorContext Context, ServerRuntime Server) Harness()
    {
        var context = new CollectorContext
        {
            ServerId = ServerId,
            ServerName = "qsil-10260-host",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
        };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "qsil-10260", Host = "qsil-10260-host" },
            ConnectionString = "Server=qsil-10260-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = "qsil-10260-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };
        return (context, server);
    }

    /// <summary>Ships each row as an open snapshot and its closed one, the closed one collected at <paramref name="closedCollection"/>.</summary>
    private static async Task WriteAsync(DarlingCollectorRunner runner, IReadOnlyList<QueryStoreCollector.Row> rows, DateTime closedCollection, CancellationToken ct)
    {
        var (context, server) = Harness();
        foreach (var half in new[] { true, false })
        {
            var batch = rows.Select(r => half
                ? Row(r.QueryId, r.PlanId, r.RuntimeStatsIntervalId!.Value, r.FirstExecutionTime!.Value, r.ExecutionCount / 2, r.AvgCpuTimeUs, r.QueryPlanHash)
                : r).ToList();
            var collectionTime = half ? closedCollection.AddMinutes(-20) : closedCollection;
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, batch, server, collectionTime, context, ct);
        }
    }

    /// <summary>The investigation read, bound as the capture binds it. A row is the query id, the good plan id and hash and the bad plan id and hash.</summary>
    private static async Task<List<string>> TargetsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, End - InvestigationEvidenceCapture.RegressionLookback);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, End.AddHours(-1));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, End);
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = InvestigationEvidenceCapture.RegressionFactor });
        command.Parameters.AddWithValue(InvestigationEvidenceCapture.SectionRows);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        var queryId = reader.GetOrdinal("query_id");
        var goodId = reader.GetOrdinal("good_plan_id");
        var goodHash = reader.GetOrdinal("good_plan_hash");
        var badId = reader.GetOrdinal("bad_plan_id");
        var badHash = reader.GetOrdinal("bad_plan_hash");
        /* A side with no hash shows as NULL, so a pair that names one is a row the scenarios judge, not a read that throws. */
        string Hash(int ordinal) => reader.IsDBNull(ordinal) ? "NULL" : reader.GetString(ordinal);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Convert.ToString(reader.GetValue(queryId), CultureInfo.InvariantCulture), Convert.ToString(reader.GetValue(goodId), CultureInfo.InvariantCulture),
                Hash(goodHash), Convert.ToString(reader.GetValue(badId), CultureInfo.InvariantCulture), Hash(badHash)));
        }

        return rows;
    }
}
