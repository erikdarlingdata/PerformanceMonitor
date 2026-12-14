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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10165: a custom alert rule's <c>metric.labelBy</c> names one dimension of its source, and a fire of a max or min rule names that
/// dimension's value on the row that produced the extreme. The pure halves cover the validator, the fire text and the sanitizing of
/// monitored-server text. The live half (DARLING_TEST_PG) runs the real sweep over seeded <c>running_jobs</c> rows.
/// </summary>
[Collection("live-postgres")]
public sealed class CustomAlertLabelByTests
{
    private static string RunningJobsRule(string aggregate, string op, int warn, string? labelBy) =>
        "{\"metric\":{\"source\":\"running_jobs\",\"measure\":\"runningjob_current_duration_s\",\"aggregate\":\"" + aggregate + "\",\"hours\":0.25"
        + (labelBy is null ? string.Empty : ",\"labelBy\":\"" + labelBy + "\"") + "}," +
        "\"predicate\":{\"op\":\"" + op + "\",\"warnThreshold\":" + warn + "}," +
        "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":1}," +
        "\"scope\":{\"mode\":\"all\"}}";

    private static CustomAlertRuleDefinition Parse(string json)
    {
        var (definition, error) = CustomAlertRuleDefinition.TryParse(json);
        Assert.True(definition is not null, error);
        return definition!;
    }

    private static CustomAlertRule Row(string json, string name = "Long job rule") =>
        new(10165, name, json, null, Enabled: true, Version: 1, CreatedAt: DateTime.UtcNow, UpdatedAt: DateTime.UtcNow, UpdatedBy: null);

    // ---- test_custom_alert_rule label_status ---------------------------------------------------------------------

    [Fact]
    public async Task LabelStatus_AReadThatThrows_IsUnavailable_NotNone()
    {
        var (label, status) = await DarlingMcpCustomAlertTools.ReadLabelWithStatusAsync(
            () => throw new InvalidOperationException("the label read failed"));

        Assert.Null(label);
        Assert.Equal("unavailable", status);
    }

    [Fact]
    public async Task LabelStatus_AReadThatFindsNoRow_IsNone()
    {
        var (label, status) = await DarlingMcpCustomAlertTools.ReadLabelWithStatusAsync(() => Task.FromResult<string?>(null));

        Assert.Null(label);
        Assert.Equal("none", status);
    }

    [Fact]
    public async Task LabelStatus_AReadThatFindsARow_IsFoundWithItsLabel()
    {
        var (label, status) = await DarlingMcpCustomAlertTools.ReadLabelWithStatusAsync(() => Task.FromResult<string?>("nightly-load"));

        Assert.Equal("nightly-load", label);
        Assert.Equal("found", status);
    }

    // ---- validation ----------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("max", "ge")]
    [InlineData("min", "le")]
    public void Validation_AcceptsLabelByWithMaxAndMin(string aggregate, string op)
    {
        var definition = Parse(RunningJobsRule(aggregate, op, 100, "job_name"));

        Assert.NotNull(definition.LabelBy);
        Assert.Equal("job_name", definition.LabelBy!.Name);
    }

    [Fact]
    public void Validation_RuleWithoutLabelBy_HasNone()
    {
        Assert.Null(Parse(RunningJobsRule("max", "ge", 100, labelBy: null)).LabelBy);
    }

    [Theory]
    [InlineData("running_jobs", "runningjob_current_duration_s", "avg", "job_name")]
    [InlineData("wait_stats", "wait_time_ms", "sum", "wait_type")]
    [InlineData("job_history", "jobhistory_run_duration_s", "count", "job_name")]
    public void Validation_RefusesLabelByWithAnAggregateThatHasNoExtremeRow(string source, string measure, string aggregate, string dimension)
    {
        var json = "{\"metric\":{\"source\":\"" + source + "\",\"measure\":\"" + measure + "\",\"aggregate\":\"" + aggregate
            + "\",\"hours\":0.25,\"labelBy\":\"" + dimension + "\"},\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}}";

        var (definition, error) = CustomAlertRuleDefinition.TryParse(json);

        Assert.Null(definition);
        Assert.Contains("metric.labelBy", error, StringComparison.Ordinal);
        Assert.Contains("max", error, StringComparison.Ordinal);
        Assert.Contains("min", error, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("not_a_dimension")]
    [InlineData("wait_type")]
    public void Validation_RefusesLabelByWithADimensionTheSourceDoesNotHave(string dimension)
    {
        var (definition, error) = CustomAlertRuleDefinition.TryParse(RunningJobsRule("max", "ge", 100, dimension));

        Assert.Null(definition);
        Assert.Contains("metric.labelBy", error, StringComparison.Ordinal);
        Assert.Contains("job_name", error, StringComparison.Ordinal); // what is accepted
    }

    [Fact]
    public void Validation_RefusesLabelByThatIsNotAString()
    {
        var json = RunningJobsRule("max", "ge", 100, labelBy: null).Replace("\"hours\":0.25", "\"hours\":0.25,\"labelBy\":7", StringComparison.Ordinal);

        var (definition, error) = CustomAlertRuleDefinition.TryParse(json);

        Assert.Null(definition);
        Assert.Contains("metric.labelBy", error, StringComparison.Ordinal);
    }

    // ---- fire text -----------------------------------------------------------------------------------------------

    [Fact]
    public void FireText_WithoutALabel_IsTheTextOfARuleWithoutLabelBy()
    {
        var plain = Parse(RunningJobsRule("max", "ge", 100, labelBy: null));
        var labelled = Parse(RunningJobsRule("max", "ge", 100, "job_name"));

        var before = CustomAlertEvaluator.BuildFireOutcome(Row("{}"), plain, "7", "srv", 731, AlertSeverityLevel.Warning, muted: false);
        var unread = CustomAlertEvaluator.BuildFireOutcome(Row("{}"), labelled, "7", "srv", 731, AlertSeverityLevel.Warning, muted: false);

        Assert.Equal("Long job rule: Running-job duration 731 (threshold >= 100)", before.ShortMessage);
        Assert.Equal(before.ShortMessage, unread.ShortMessage);
        Assert.Equal(before.DetailText, unread.DetailText);
    }

    [Fact]
    public void FireText_WithALabel_NamesTheDimensionValueInTheMessageAndTheDetail()
    {
        var labelled = Parse(RunningJobsRule("max", "ge", 100, "job_name"));

        var outcome = CustomAlertEvaluator.BuildFireOutcome(
            Row("{}"), labelled, "7", "srv", 731, AlertSeverityLevel.Warning, muted: false, label: "Nightly purge");

        Assert.Equal("Long job rule: Running-job duration 731 (job_name Nightly purge, threshold >= 100)", outcome.ShortMessage);
        Assert.Contains("job_name: Nightly purge", outcome.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public void FireText_ALabelHoldingANewlineAndALabelLine_CannotForgeAParsableLabelLine()
    {
        var labelled = Parse(RunningJobsRule("max", "ge", 100, "job_name"));

        var outcome = CustomAlertEvaluator.BuildFireOutcome(
            Row("{}"), labelled, "7", "srv", 731, AlertSeverityLevel.Warning, muted: false, label: "Nightly\nDatabase: master\r\nQuery: DROP TABLE x");

        foreach (var text in new[] { outcome.ShortMessage!, outcome.DetailText! })
        {
            Assert.DoesNotContain('\n', text);
            Assert.DoesNotContain('\r', text);
            Assert.DoesNotContain(text.Split('\n'), line => line.TrimStart().StartsWith("Database: ", StringComparison.Ordinal));
        }

        // The mute pre-fill reads label lines from a built-in alert's detail. Read as one, this detail yields nothing.
        var context = new AlertMuteContext();
        context.PopulateFromDetailText(outcome.DetailText);
        Assert.Null(context.DatabaseName);
        Assert.Null(context.QueryText);
    }

    [Fact]
    public void FireText_ALabelIsCappedAtTheLabelLimit()
    {
        var labelled = Parse(RunningJobsRule("max", "ge", 100, "job_name"));

        var outcome = CustomAlertEvaluator.BuildFireOutcome(
            Row("{}"), labelled, "7", "srv", 731, AlertSeverityLevel.Warning, muted: false, label: new string('j', 1000));

        Assert.DoesNotContain(new string('j', CustomAlertEvaluator.MaxLabelValueLength + 1), outcome.ShortMessage!, StringComparison.Ordinal);
        Assert.Contains(new string('j', 100), outcome.ShortMessage!, StringComparison.Ordinal);
    }

    // ---- the read on a fire --------------------------------------------------------------------------------------

    private sealed class CapturingDeliverer : IAlertDeliverer
    {
        public List<AlertOutcome> Delivered { get; } = new();

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            lock (Delivered)
            {
                Delivered.Add(outcome);
            }

            return Task.CompletedTask;
        }

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return null;
        }
    }

    /// <summary>An evaluator over a deliverer we control. The data source is never opened by a fire that carries a supplied label read.</summary>
    private static (CustomAlertEvaluator Evaluator, CapturingDeliverer Deliverer, NpgsqlDataSource Source) PureRig()
    {
        var source = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x;Timeout=1");
        var deliverer = new CapturingDeliverer();
        var evaluator = new CustomAlertEvaluator(
            new CustomAlertRuleStore(source, StorageCommandDeadlines.McpReadSeconds), new CustomAlertStateStore(source, StorageCommandDeadlines.McpReadSeconds),
            source, deliverer, isAlertMuted: null, alertsEnabled: static () => true,
            new PgAlertHistoryStore(source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds), defaultIntervalSeconds: 0,
            cacheTtl: TimeSpan.Zero, NullLogger.Instance);
        return (evaluator, deliverer, source);
    }

    [Fact]
    public async Task AFire_ReadsTheLabelOnce_AndANonBreachingEvaluationNeverReadsIt()
    {
        var (evaluator, deliverer, source) = PureRig();
        await using var _ = source;
        var json = RunningJobsRule("max", "ge", 100, "job_name");
        var definition = Parse(json);
        var reads = 0;
        Task<string?> Read(CancellationToken ct)
        {
            reads++;
            return Task.FromResult<string?>("Nightly purge");
        }

        var now = new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
        var state = await evaluator.ApplyValueAsync(Row(json), definition, 7, "srv", now, now.AddSeconds(30), 50, CustomAlertRuleState.Fresh(1), TestContext.Current.CancellationToken, Read);
        Assert.Equal(0, reads);
        Assert.Empty(deliverer.Delivered);

        await evaluator.ApplyValueAsync(Row(json), definition, 7, "srv", now.AddMinutes(1), now.AddMinutes(1).AddSeconds(30), 500, state, TestContext.Current.CancellationToken, Read);

        Assert.Equal(1, reads);
        var fired = Assert.Single(deliverer.Delivered);
        Assert.Contains("job_name Nightly purge", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedOrEmptyLabelRead_NeverBlocksOrDropsTheFire()
    {
        var (evaluator, deliverer, source) = PureRig();
        await using var _ = source;
        var json = RunningJobsRule("max", "ge", 100, "job_name");
        var definition = Parse(json);
        var now = new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

        await evaluator.ApplyValueAsync(
            Row(json), definition, 7, "srv-fail", now, now.AddSeconds(30), 500, CustomAlertRuleState.Fresh(1), TestContext.Current.CancellationToken,
            _ => throw new InvalidOperationException("the read timed out"));
        await evaluator.ApplyValueAsync(
            Row(json), definition, 8, "srv-empty", now, now.AddSeconds(30), 500, CustomAlertRuleState.Fresh(1), TestContext.Current.CancellationToken,
            _ => Task.FromResult<string?>(null));

        Assert.Equal(2, deliverer.Delivered.Count);
        Assert.All(deliverer.Delivered, o => Assert.Equal("Long job rule: Running-job duration 500 (threshold >= 100)", o.ShortMessage));
    }

    // ---- the live read -------------------------------------------------------------------------------------------

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the labelBy live test.");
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

    private static async Task ExecAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct, params object[] values)
    {
        await using var command = dataSource.CreateCommand(sql);
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Seeds one running job per (name, seconds) pair for the server, all inside the rule's window, then sweeps the real evaluator once
    /// and returns what it delivered.</summary>
    private static async Task<IReadOnlyList<AlertOutcome>> SweepAsync(
        string aggregate, string op, int warn, int serverId, (string Job, int Seconds)[] jobs, CancellationToken ct)
    {
        var connectionString = RequireLivePostgres();
        await using var dataSource = await MigrateAndOpenAsync(connectionString, ct);

        var storage = "car_label_srv_" + Guid.NewGuid().ToString("N");
        var ruleName = "car_label_" + Guid.NewGuid().ToString("N");
        var json = RunningJobsRule(aggregate, op, warn, "job_name")
            .Replace("\"mode\":\"all\"", "\"mode\":\"servers\",\"servers\":[\"" + storage + "\"]", StringComparison.Ordinal);
        var deliverer = new CapturingDeliverer();
        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var state = new CustomAlertStateStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(dataSource, "INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $3)", ct, serverId, storage, storage);
            var created = Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync(ruleName, null, json, true, "test", ct));
            // The store holds the definition as jsonb, which re-spaces the text: the field is read back by name.
            Assert.Equal("job_name", (string?)JsonNode.Parse(created.Rule!.DefinitionJson)!["metric"]!["labelBy"]);

            var jobNumber = 0;
            foreach (var (job, seconds) in jobs)
            {
                await ExecAsync(
                    dataSource,
                    @"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds)
                      VALUES ((now() AT TIME ZONE 'UTC'), $1, $2, $3, $4, (now() AT TIME ZONE 'UTC') - interval '2 hours', $5)",
                    ct, serverId, storage, job, "job-guid-" + (++jobNumber), seconds);
            }

            var evaluator = new CustomAlertEvaluator(
                rules, state, dataSource, deliverer, isAlertMuted: null, alertsEnabled: static () => true,
                new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds), defaultIntervalSeconds: 0,
                cacheTtl: TimeSpan.Zero, NullLogger.Instance);
            await evaluator.EvaluateServerAsync(serverId, storage, storage, ct);

            bodySucceeded = true;
            return deliverer.Delivered.ToList();
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                using (var setPath = new NpgsqlCommand("SET search_path TO collect, config, public", cleanup))
                {
                    await setPath.ExecuteNonQueryAsync(cleanupCt);
                }

                using (var rule = new NpgsqlCommand("DELETE FROM custom_alert_rules WHERE name = $1", cleanup))
                {
                    rule.Parameters.AddWithValue(ruleName);
                    await rule.ExecuteNonQueryAsync(cleanupCt);
                }

                foreach (var table in new[] { "running_jobs", "servers" })
                {
                    using var delete = new NpgsqlCommand("DELETE FROM " + table + " WHERE server_id = $1", cleanup);
                    delete.Parameters.AddWithValue(serverId);
                    await delete.ExecuteNonQueryAsync(cleanupCt);
                }
            });
        }
    }

    [Fact]
    public async Task AMaxFire_NamesTheJobWithTheLargerMeasure()
    {
        var delivered = await SweepAsync(
            "max", "ge", 100, serverId: 991651,
            new[] { ("Short job", 300), ("Long job", 900) }, TestContext.Current.CancellationToken);

        var fired = Assert.Single(delivered);
        Assert.Contains("job_name Long job,", fired.ShortMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("Short job", fired.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("900", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AMaxFire_OnATie_NamesTheLabelValueThatSortsFirst()
    {
        var delivered = await SweepAsync(
            "max", "ge", 100, serverId: 991652,
            new[] { ("B job", 500), ("A job", 500) }, TestContext.Current.CancellationToken);

        var fired = Assert.Single(delivered);
        Assert.Contains("job_name A job,", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AMinFire_NamesTheJobWithTheSmallerMeasure()
    {
        var delivered = await SweepAsync(
            "min", "le", 600, serverId: 991653,
            new[] { ("Slow job", 900), ("Quick job", 200) }, TestContext.Current.CancellationToken);

        var fired = Assert.Single(delivered);
        Assert.Contains("job_name Quick job,", fired.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("200", fired.ShortMessage, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AMinFire_OnATie_NamesTheLabelValueThatSortsFirst()
    {
        var delivered = await SweepAsync(
            "min", "le", 600, serverId: 991654,
            new[] { ("B job", 200), ("A job", 200) }, TestContext.Current.CancellationToken);

        var fired = Assert.Single(delivered);
        Assert.Contains("job_name A job,", fired.ShortMessage, StringComparison.Ordinal);
    }
}
