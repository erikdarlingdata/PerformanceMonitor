/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#14512: get_analysis_findings' <c>root_fact</c> filter, its <c>summary</c> form and the response budget. Lite's twin is <c>McpAnalysisFindingsFormsTests</c>.</summary>
[Collection("live-postgres")]
public sealed class DarlingMcpAnalysisFindingsFormsLiveTests
{
    private const string ServerName = "darling-mcp-analysis-findings-forms-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private readonly ITestOutputHelper _output;

    public DarlingMcpAnalysisFindingsFormsLiveTests(ITestOutputHelper output) => _output = output;

    [Fact]
    public Task RootFact_FindsAKeyPastTheDefaultLimit_InAnyCase() => WithFindingsAsync(30, 300, async call =>
    {
        var root = await call("fact_key_029", false, null, false);

        var finding = Assert.Single(root.GetProperty("findings").EnumerateArray());
        Assert.Equal("FACT_KEY_029", finding.GetProperty("root_fact").GetProperty("key").GetString());
        Assert.Equal(1, root.GetProperty("total_finding_count").GetInt32());
        Assert.False(root.GetProperty("findings_truncated").GetBoolean());
        /* The run's other findings still show beside the one that matched. */
        Assert.NotEqual(0, finding.GetProperty("co_fired").GetArrayLength());

        var row = Assert.Single((await call("FACT_KEY_029", true, null, false)).GetProperty("findings").EnumerateArray());
        Assert.Equal("FACT_KEY_029", row.GetProperty("root_fact").GetString());
    });

    [Fact]
    public Task RootFact_ThatDidNotFire_AnswersEmpty_WithTheKeysThatDid() => WithFindingsAsync(30, 300, async call =>
    {
        var root = await call("FACT_KEY", false, null, false);

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal(
            Enumerable.Range(0, 30).Select(i => $"FACT_KEY_{i:000}"),
            root.GetProperty("hints").GetProperty("root_fact_keys").EnumerateArray().Select(k => k.GetString()));
    });

    [Fact]
    public Task Summary_ReturnsOneShortRowPerFinding_PastTheDefaultLimit() => WithFindingsAsync(30, 300, async call =>
    {
        var root = await call(null, true, null, false);

        var rows = root.GetProperty("findings").EnumerateArray().ToList();
        Assert.Equal(Enumerable.Range(0, 30).Select(i => $"FACT_KEY_{i:000}"), rows.Select(r => r.GetProperty("root_fact").GetString()));
        Assert.Equal("Headline of finding 0", rows[0].GetProperty("headline").GetString());
        Assert.Equal("Waits", rows[0].GetProperty("category_name").GetString());
        Assert.Equal(1, rows[0].GetProperty("occurrences").GetInt32());
        Assert.False(root.GetProperty("findings_truncated").GetBoolean());
        Assert.True(Encoding.UTF8.GetByteCount(root.GetRawText()) < 10_000);

        Assert.Equal(5, (await call(null, true, 5, false)).GetProperty("findings").GetArrayLength());
    });

    [Fact]
    public Task EveryForm_StaysUnderTheBudget_AndAccountsForEachFinding() => WithFindingsAsync(600, 3_000, async call =>
    {
        var full = await call(null, false, null, true);
        var left = full.GetProperty("findings_left_out").EnumerateArray().ToList();
        Assert.Equal(18, full.GetProperty("finding_count").GetInt32() + left.Count);
        Assert.NotEqual(0, full.GetProperty("finding_count").GetInt32());
        Assert.True(full.GetProperty("findings_truncated").GetBoolean());
        Assert.All(left, l => Assert.Equal(
            $"Headline of finding {int.Parse(l.GetProperty("root_fact").GetString()![^3..], System.Globalization.CultureInfo.InvariantCulture)}",
            l.GetProperty("headline").GetString()));

        foreach (var summary in new[] { true, false })
        {
            var all = await call(null, summary, 600, true);
            Assert.NotEqual(0, all.GetProperty("finding_count").GetInt32());
            Assert.Equal(600, all.GetProperty("finding_count").GetInt32()
                + all.GetProperty("findings_left_out").GetArrayLength() + all.GetProperty("findings_left_out_unnamed").GetInt32());
        }
    });

    /// <summary>Plants one run of <paramref name="count"/> findings, most severe first by number, and hands the body a call that checks the budget.</summary>
    private async Task WithFindingsAsync(int count, int proseLength, Func<Func<string?, bool, int?, bool, Task<JsonElement>>, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live analysis-findings forms tests.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-1);
            var prose = new string('p', proseLength);
            for (var i = 0; i < count; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO analysis_findings
    (finding_id, analysis_time, server_id, server_name, time_range_start, time_range_end, severity, confidence, category,
     story_path, story_path_hash, story_text, root_fact_key, root_fact_value, fact_count, incident_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, 0.55, 'waits', $8, $9, $10, $11, 1.5, 1, $12)",
                    CollectionIdGenerator.Next(), at, ServerId, ServerName, at.AddHours(-4), at, 9.0 - (i * 0.01),
                    $"FACT_KEY_{i:000}", $"AF14512_HASH_{i}",
                    FactAdvice.SerializeForStoryText(new AdviceBlock($"Headline of finding {i}", prose, prose)),
                    $"FACT_KEY_{i:000}", $"AF14512_INCIDENT_{i}");
            }

            var service = new DarlingAnalysisService(postgres);
            await body(async (rootFact, summary, limit, fullText) =>
            {
                var clock = System.Diagnostics.Stopwatch.StartNew();
                var json = await DarlingMcpTools.GetAnalysisFindings(
                    service, postgres, ServerName, limit: limit, full_text: fullText, root_fact: rootFact, summary: summary, cancellationToken: ct);
                var bytes = Encoding.UTF8.GetByteCount(json);
                _output.WriteLine($"{count} findings, root_fact {rootFact}, summary {summary}, limit {limit}, full_text {fullText}: {bytes:N0} bytes in {clock.ElapsedMilliseconds:N0} ms");
                Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"{bytes:N0} bytes is over the budget");
                return JsonDocument.Parse(json).RootElement;
            });
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
