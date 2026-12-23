/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12845: a rule checks one value. A grouped metric is refused when written, and a saved one checks the group its
/// operator puts first.</summary>
// #1776 own-store: every live test mints its own ScratchPostgres database, so it cannot race the shared one.
public sealed class CustomAlertGroupedRuleTests
{
    private static string Rule(string predicate, bool grouped, string? labelBy = null) =>
        "{\"metric\":{\"source\":\"running_jobs\",\"measure\":\"runningjob_current_duration_s\",\"aggregate\":\"max\",\"hours\":0.25"
        + ",\"viz\":\"table\"" + (grouped ? ",\"groupBy\":[\"job_name\"]" : string.Empty)
        + (labelBy is null ? string.Empty : ",\"labelBy\":\"" + labelBy + "\"") + "},"
        + "\"predicate\":{" + predicate + "},\"scope\":{\"mode\":\"all\"}}";

    private const string Above = "\"op\":\"gt\",\"warnThreshold\":100";
    private const string Below = "\"op\":\"lt\",\"warnThreshold\":100";
    private const string Between = "\"op\":\"between\",\"lowerBound\":40,\"upperBound\":60";
    private const string Outside = "\"op\":\"outside\",\"lowerBound\":10,\"upperBound\":1000,\"criticalLowerBound\":6,\"criticalUpperBound\":2000";

    [Fact]
    public void AGroupedMetric_IsRefusedWhenWritten_AndStillLoadsWhenSaved()
    {
        var (written, error) = CustomAlertRuleDefinition.TryParse(Rule(Above, grouped: true));
        Assert.Null(written);
        Assert.Equal("A rule checks one value. Remove groupBy, and use a filter for the group to watch.", error);

        var (saved, savedError) = CustomAlertRuleDefinition.TryParse(Rule(Above, grouped: true), enforceWriteRules: false);
        Assert.True(saved is not null, savedError);
    }

    [Fact]
    public async Task ASavedGroupedRule_CanBePaused_ButNotGivenAGroupedDefinition()
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = RequireLivePostgres();
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString, ct);
        await using var dataSource = await MigrateAndOpenAsync(scratch.ConnectionString, ct);
        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var saved = Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync("grouped", null, Rule(Above, grouped: true), true, "test", ct)).Rule!;

        var changed = await DarlingMcpCustomAlertTools.UpdateCustomAlertRule(dataSource, saved.Id, saved.Version, definition: Rule(Above, grouped: true));
        Assert.Contains(CustomAlertRuleDefinition.OneValueRefusal, changed, StringComparison.Ordinal);

        await DarlingMcpCustomAlertTools.UpdateCustomAlertRule(dataSource, saved.Id, saved.Version, enabled: false);
        var paused = Assert.IsType<CustomAlertRuleResult.Ok>(await rules.GetAsync(saved.Id, ct)).Rule!;
        Assert.False(paused.Enabled);
    }

    [Fact]
    public async Task TheWebPut_PausesASavedGroupedRule_AndRefusesAChangedGroupedDefinition()
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = RequireLivePostgres();
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString, ct);
        await using var dataSource = await MigrateAndOpenAsync(scratch.ConnectionString, ct);
        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var saved = Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync("grouped", null, Rule(Above, grouped: true), true, "test", ct)).Rule!;

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        await using var app = builder.Build();
        app.Use(async (context, next) =>
        {
            context.Items[DarlingWebSeat.HttpContextItemKey] = DarlingWebSeat.SharedToken;
            await next();
        });
        DarlingWebEndpoints.MapCustomAlerts(app, dataSource, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        await app.StartAsync(ct);
        using var client = app.GetTestClient();

        async Task<(HttpStatusCode Status, string Text)> PutAsync(string definition)
        {
            using var body = new StringContent(
                "{\"name\":\"grouped\",\"enabled\":false,\"version\":" + saved.Version + ",\"definition\":" + definition + "}", Encoding.UTF8, "application/json");
            using var response = await client.PutAsync(new Uri("/api/alerts/" + saved.Id, UriKind.Relative), body, ct);
            return (response.StatusCode, await response.Content.ReadAsStringAsync(ct));
        }

        var changed = await PutAsync(Rule(Below, grouped: true));
        Assert.Equal(HttpStatusCode.BadRequest, changed.Status);
        Assert.Equal(CustomAlertRuleDefinition.OneValueRefusal, JsonDocument.Parse(changed.Text).RootElement.GetProperty("error").GetString());

        var paused = await PutAsync(Rule(Above, grouped: true));
        Assert.True(paused.Status == HttpStatusCode.OK, paused.Text);
        Assert.False(Assert.IsType<CustomAlertRuleResult.Ok>(await rules.GetAsync(saved.Id, ct)).Rule!.Enabled);
    }

    [Theory]
    [InlineData(Above, 500d)]
    [InlineData(Below, 5d)]
    [InlineData(Between, 50d)]
    [InlineData(Outside, 5d)]
    public async Task ASavedGroupedRule_ReadsTheGroupItsOperatorPutsFirst_InEveryRowOrder(string predicate, double expected)
    {
        (string, int?)[] jobs = [("a-null", null), ("b-low", 5), ("c-mid", 50), ("d-high", 500), ("e-null", null)];

        Assert.Equal(expected, await ReadAsync(Rule(predicate, grouped: true), jobs));
        Assert.Equal(expected, await ReadAsync(Rule(predicate, grouped: true), jobs.Reverse().ToArray()));
    }

    [Fact]
    public async Task ARuleWithNoGroupBy_ReadsTheSameValueAsBefore()
    {
        Assert.Equal(500d, await ReadAsync(Rule(Below, grouped: false), [("a", 5), ("b", 500)]));
    }

    [Fact]
    public async Task AGroupedRuleThatReadsTheLowestGroup_NamesNoLabelFromTheHighestRow()
    {
        await ReadAsync(Rule(Below, grouped: true, labelBy: "job_name"), [("a", 5), ("b", 500)], async (source, definition, storage, now, rollups, coverage, ct) =>
            Assert.Null(await CustomAlertEvaluator.ReadExtremeLabelAsync(source, definition, storage, now, rollups, coverage, 30, null, ct)));
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the grouped rule live tests.");
        return connectionString!;
    }

    private static async Task<NpgsqlDataSource> MigrateAndOpenAsync(string connectionString, CancellationToken ct)
    {
        await using (var migrate = new NpgsqlConnection(connectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        return NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(connectionString) { SearchPath = "collect,config,public" }.ConnectionString);
    }

    /// <summary>Seeds one running job per pair on a scratch store and reads the rule's value, by the single read and by the backtest's set read.</summary>
    private static async Task<double?> ReadAsync(
        string json, (string Job, int? Seconds)[] jobs,
        Func<NpgsqlDataSource, CustomAlertRuleDefinition, string, DateTime, RollupAvailability, RollupCoverage, CancellationToken, Task>? also = null)
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = RequireLivePostgres();
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString, ct);
        await using var source = await MigrateAndOpenAsync(scratch.ConnectionString, ct);
        const string storage = "grouped_srv";
        await ExecAsync(source, "INSERT INTO servers (server_id, server_name, display_name) VALUES (1, 'grouped_srv', 'grouped_srv')", ct);
        var now = DateTime.UtcNow;
        var number = 0;
        foreach (var (job, seconds) in jobs)
        {
            number++;
            await ExecAsync(
                source,
                "INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds) VALUES "
                + "((now() AT TIME ZONE 'UTC') - interval '1 minute', 1, 'grouped_srv', '" + job + "', 'job-" + number + "', (now() AT TIME ZONE 'UTC') - interval '2 hours', "
                + (seconds?.ToString(CultureInfo.InvariantCulture) ?? "NULL") + ")",
                ct);
        }

        var (definition, error) = CustomAlertRuleDefinition.TryParse(json, enforceWriteRules: false);
        Assert.True(definition is not null, error);
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        var value = await CustomAlertEvaluator.EvaluateScalarNowAsync(source, definition!, storage, now, rollups, coverage, 30, null, ct);
        var set = await CustomAlertEvaluator.EvaluateScalarSetAsync(
            source, definition!, storage, [now, now.AddSeconds(1)], rollups, coverage, 30, Array.Empty<string>(), [1], ct);
        Assert.Equal(new[] { value, value }, set.OrderBy(a => a.Key).Select(a => a.Value));
        if (also is not null)
        {
            await also(source, definition!, storage, now, rollups, coverage, ct);
        }

        return value;
    }

    private static async Task ExecAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }
}
