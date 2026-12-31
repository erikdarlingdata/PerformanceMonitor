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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3299: the evaluate-now half of <c>test_custom_alert_rule</c>. The value computation itself is the shared
/// <see cref="CustomAlertEvaluator.EvaluateScalarNowAsync"/> seam (exercised live in
/// <c>CustomAlertEvaluateNowLiveTests</c>); these pin the pure verdict mapping
/// (<see cref="CustomAlertEvaluator.ClassifyTestValue"/>) and the tool's input handling — that a bad
/// definition returns the validator error rather than throwing, and that exactly one of rule_id/definition is
/// required. All are DB-free: the input-guard paths return before the tool ever touches the store.
/// </summary>
public class CustomAlertEvaluateNowTests
{
    /// <summary>op ge, warn 1000, critical 2000.</summary>
    private static CustomAlertRuleDefinition TieredRule() => Parse(
        "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":1}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1000,\"criticalThreshold\":2000}}");

    private static CustomAlertRuleDefinition WarnOnlyRule() => Parse(
        "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":1}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1000}}");

    /// <summary>Range ops (#3351): a two-sided band [10, 100]. between = fire inside, outside = fire beyond; both Warning-only.</summary>
    private static CustomAlertRuleDefinition BetweenRule() => Parse(
        "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":1}," +
        "\"predicate\":{\"op\":\"between\",\"lowerBound\":10,\"upperBound\":100}}");

    private static CustomAlertRuleDefinition OutsideRule() => Parse(
        "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":1}," +
        "\"predicate\":{\"op\":\"outside\",\"lowerBound\":10,\"upperBound\":100}}");

    private static CustomAlertRuleDefinition Parse(string json)
    {
        var (def, error) = CustomAlertRuleDefinition.TryParse(json);
        Assert.Null(error);
        Assert.NotNull(def);
        return def!;
    }

    // ─────────────────────────── the time limit and the caller's token (#13393) ────────────────────────

    /// <summary>Three servers, the second read hanging until its token fires. <paramref name="stop"/> is cancelled once that read has started.</summary>
    private static async Task<(DarlingMcpCustomAlertTools.RuleTestRun Run, List<string> Asked)> RunWithAHangingReadAsync(
        CancellationTokenSource stop, CancellationToken timeLimit, CancellationToken caller, List<string> asked)
    {
        var hanging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var run = DarlingMcpCustomAlertTools.TestServersAsync(
            TieredRule(),
            new[] { ("s1", "One"), ("s2", "Two"), ("s3", "Three") },
            async (server, ct) =>
            {
                asked.Add(server);
                if (server == "s2")
                {
                    hanging.SetResult();
                    await Task.Delay(Timeout.Infinite, ct);
                }

                return 1500;
            },
            (_, _) => Task.FromResult<string?>(null),
            timeLimit, caller);
        await hanging.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        await stop.CancelAsync();
        return (await run.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken), asked);
    }

    [Fact]
    public async Task TheTimeLimit_EndsAHangingRead_AndTheAnswerNamesTheServersNotReached()
    {
        using var limit = new CancellationTokenSource();
        var (run, asked) = await RunWithAHangingReadAsync(limit, limit.Token, CancellationToken.None, new List<string>());

        Assert.Equal(new[] { "s1", "s2" }, asked);
        var answer = ParseResponse(DarlingMcpCustomAlertTools.FormatRuleTest(7, "r", run));
        Assert.Equal("partial", (string?)answer["status"]);
        Assert.Equal(new[] { "Two", "Three" }, answer["servers_not_reached"]!.AsArray().Select(n => (string?)n));
        var row = Assert.Single(answer["results"]!.AsArray())!;
        Assert.Equal("One", (string?)row["server"]);
        Assert.True((bool)row["breaching"]!);
    }

    [Fact]
    public async Task TheCallersToken_EndsAHangingRead_AndReadsNoOtherServer()
    {
        using var caller = new CancellationTokenSource();
        var asked = new List<string>();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => RunWithAHangingReadAsync(caller, CancellationToken.None, caller.Token, asked));
        Assert.Equal(new[] { "s1", "s2" }, asked);
    }

    // ─────────────────────────── ClassifyTestValue (would-fire verdict) ───────────────────────────

    [Fact]
    public void BelowThreshold_WouldNotFire()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(TieredRule(), 500);
        Assert.False(breaching);
        Assert.Null(severity);
    }

    [Fact]
    public void AboveWarnBelowCritical_WouldFire_Warning()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(TieredRule(), 1500);
        Assert.True(breaching);
        Assert.Equal(AlertSeverityLevel.Warning, severity);
    }

    [Fact]
    public void AboveCritical_WouldFire_Critical()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(TieredRule(), 2500);
        Assert.True(breaching);
        Assert.Equal(AlertSeverityLevel.Critical, severity);
    }

    [Fact]
    public void WarnOnlyRule_AboveThreshold_WouldFire_Warning()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(WarnOnlyRule(), 999999);
        Assert.True(breaching);
        Assert.Equal(AlertSeverityLevel.Warning, severity);
    }

    [Fact]
    public void NoData_IsNeverABreach()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(TieredRule(), null);
        Assert.False(breaching);
        Assert.Null(severity);
    }

    // ─────────────────────────── range ops (#3351): between / outside would-fire ───────────────────────────

    [Fact]
    public void Between_InsideBand_WouldFire_Warning()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(BetweenRule(), 55);
        Assert.True(breaching);
        Assert.Equal(AlertSeverityLevel.Warning, severity); // a range op has no critical tier in v1
    }

    [Fact]
    public void Between_OutsideBand_WouldNotFire()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(BetweenRule(), 500);
        Assert.False(breaching);
        Assert.Null(severity);
    }

    [Fact]
    public void Outside_BeyondBand_WouldFire_Warning()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(OutsideRule(), 500);
        Assert.True(breaching);
        Assert.Equal(AlertSeverityLevel.Warning, severity);
    }

    [Fact]
    public void Outside_InsideBand_WouldNotFire()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(OutsideRule(), 55);
        Assert.False(breaching);
        Assert.Null(severity);
    }

    [Fact]
    public void Range_NoData_IsNeverABreach()
    {
        var (breaching, severity) = CustomAlertEvaluator.ClassifyTestValue(OutsideRule(), null);
        Assert.False(breaching);
        Assert.Null(severity);
    }

    // ─────────────────────────── tool input handling (DB-free early returns) ───────────────────────────

    /// <summary>A data source that is created but never opened — the input-guard paths return before any query,
    /// so no connection is ever made.</summary>
    private static NpgsqlDataSource UnusedDataSource() => NpgsqlDataSource.Create("Host=127.0.0.1;Username=none;Database=none");

    private static JsonObject ParseResponse(string json) => (JsonObject)JsonNode.Parse(json)!;

    [Fact]
    public async Task BadDefinition_ReturnsTheValidatorError_NotAThrow()
    {
        await using var ds = UnusedDataSource();

        // '{}' is well-formed JSON but not a valid rule (no metric) — TryParse returns the validator message.
        var response = ParseResponse(await DarlingMcpCustomAlertTools.TestCustomAlertRule(ds, rule_id: null, definition: "{}"));

        Assert.Equal("invalid", (string?)response["status"]);
        Assert.Contains("metric", (string?)response["message"]!, System.StringComparison.Ordinal);
    }

    [Fact]
    public async Task BothRuleIdAndDefinition_IsRejected()
    {
        await using var ds = UnusedDataSource();

        var response = ParseResponse(await DarlingMcpCustomAlertTools.TestCustomAlertRule(ds, rule_id: 1, definition: "{}"));

        Assert.Equal("invalid", (string?)response["status"]);
        Assert.Contains("exactly one", (string?)response["message"]!, System.StringComparison.Ordinal);
    }

    [Fact]
    public async Task NeitherRuleIdNorDefinition_IsRejected()
    {
        await using var ds = UnusedDataSource();

        var response = ParseResponse(await DarlingMcpCustomAlertTools.TestCustomAlertRule(ds, rule_id: null, definition: null));

        Assert.Equal("invalid", (string?)response["status"]);
        Assert.Contains("exactly one", (string?)response["message"]!, System.StringComparison.Ordinal);
    }
}
