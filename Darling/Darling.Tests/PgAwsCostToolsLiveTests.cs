using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Both FinOps tools over a seeded Aurora cluster: the three stored tables, then a failover inside the window.</summary>
[Collection("live-postgres")]
public sealed class PgAwsCostToolsLiveTests
{
    private const int ServerId = -128410;
    private const string ServerName = "pg-aws-cost-tools";

    private const string Members = """
        INSERT INTO collect.pg_instance_cluster (collection_id, collection_time, server_id, server_name, row_kind, item_id, role, instance_class, storage_type)
        SELECT 1, $1, $2, $3, 'member', m.id, CASE WHEN m.id = $4 THEN 'writer' ELSE 'reader' END, 'db.r6g.large', 'aurora'
        FROM unnest(ARRAY['w', 'r1', 'r2', 'r3', 'r4']) AS m(id)
        """;

    private const string Cpu = """
        INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent,
            memory_total_bytes, memory_free_bytes, memory_cached_bytes)
        SELECT 2, t, $2, $3, t, 10, 100, 30, 30
        FROM generate_series($1::timestamp - interval '30 days', $1::timestamp, interval '1 minute') AS t
        """;

    private const string Metrics = """
        INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
        SELECT 3, t, $2, $3, t, s.source, s.metric, s.value, 'count'
        FROM generate_series($1::timestamp - interval '30 days', $1::timestamp, interval '5 minutes') AS t
        CROSS JOIN (VALUES ('c', 'VolumeReadIOPs', 500), ('c', 'VolumeWriteIOPs', 500),
            ('r1', 'DatabaseConnections', 1), ('r1', 'CPUUtilization', 5), ('r2', 'DatabaseConnections', 2), ('r2', 'CPUUtilization', 5),
            ('r3', 'DatabaseConnections', 1), ('r3', 'CPUUtilization', 5), ('r4', 'DatabaseConnections', 1), ('r4', 'CPUUtilization', 5)) AS s(source, metric, value)
        """;

    [Fact]
    public async Task BothTools_AnswerAnAuroraCluster_AndAFailoverStartsTheCountAgain()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the live cost tool tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE servers SET engine_kind = 'aurora-postgres', monthly_cost_usd = 1000 WHERE server_id = $1", ServerId);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var end = DarlingMcpTestData.Naive(now);
        foreach (var sql in new[] { Cpu, Metrics })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, sql, end, ServerId, ServerName);
        }

        foreach (var daysAgo in new[] { 20, 0 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, Members, DarlingMcpTestData.Naive(now.AddDays(-daysAgo)), ServerId, ServerName, "w");
        }

        using (var doc = JsonDocument.Parse(await DarlingMcpFinOpsRecommendationsTools.GetFinOpsRecommendations(postgres, ServerName, cancellationToken: ct)))
        {
            var rows = doc.RootElement.GetProperty("recommendations").EnumerateArray().ToList();
            Assert.Equal(["Medium", "Medium", "Medium", "Medium", "Low"], rows.Select(r => r.GetProperty("severity").GetString()));
            Assert.All(rows, r => Assert.Equal(JsonValueKind.Null, r.GetProperty("est_savings_usd_month").ValueKind));
            Assert.Equal(["io:finding", "instance_class:finding", "readers:finding"], Checks(doc.RootElement));
        }

        using (var doc = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(postgres, "optimization", ServerName, cancellationToken: ct)))
        {
            var section = doc.RootElement.GetProperty("aws_cost");
            Assert.Equal("ok", section.GetProperty("status").GetString());
            Assert.Equal(5, section.GetProperty("recommendations").GetArrayLength());
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, Members, DarlingMcpTestData.Naive(now.AddDays(-3)), ServerId, ServerName, "r1");

        using (var doc = JsonDocument.Parse(await DarlingMcpFinOpsRecommendationsTools.GetFinOpsRecommendations(postgres, ServerName, cancellationToken: ct)))
        {
            Assert.Equal(["io:finding", "instance_class:unavailable", "readers:unavailable"], Checks(doc.RootElement));
            Assert.Equal(1, doc.RootElement.GetProperty("recommendations").GetArrayLength());
        }
    }

    [Fact]
    public async Task TheViewerLoad_ShowsTheCostChecksForAnAwsTarget_AndNotCollectedForAnotherPostgres()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the live cost tool tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var aws = await viewer.GetRecommendationsViewAsync(Server("aurora-postgres"), ct);
        Assert.False(aws.NotCollected);
        Assert.Null(aws.EmptyText);
        Assert.Contains("I/O: ", aws.Note);
        Assert.Contains("Instance size: ", aws.Note);

        var other = await viewer.GetRecommendationsViewAsync(Server("postgres"), ct);
        Assert.True(other.NotCollected);
        Assert.Equal(FinOpsServerChoice.PostgresNotCollected, other.EmptyText);

        /* The sub-tab is open to the target the read can answer. */
        Assert.Null(FinOpsServerChoice.NotCollectedLine(Server("aurora-postgres"), crossServer: false, recommendations: true));
        Assert.NotNull(FinOpsServerChoice.NotCollectedLine(Server("aurora-postgres"), crossServer: false));
    }

    private static DarlingServer Server(string engineKind) =>
        new(ServerId, ServerName, ServerName, true, null, 0m, engineKind: engineKind);

    private static string[] Checks(JsonElement root) => root.GetProperty("checks").EnumerateArray()
        .Select(c => $"{c.GetProperty("check").GetString()}:{c.GetProperty("status").GetString()}").ToArray();
}
