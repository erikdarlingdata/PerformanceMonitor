/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10279, live: one custom-alert sweep of one server resolves the server's registry ids once and every rule of that server reuses
/// the array instead of resolving its own. The count is the registry lookups (<see cref="ServerScopeSql.ResolveIdsSql"/>)
/// Npgsql ran on a scratch database during the sweep, taken with a control command first so a renamed driver tag reads as a failure and not
/// as a silent zero. Every rule is evaluated (each fires), so a count of one is not a sweep that read nothing.
/// </summary>
[Collection("live-postgres")]
public sealed class CustomAlertSweepServerIdsLookupLiveTests
{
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

    private const int ServerId = 1027901;
    private const string Storage = "car_ids_srv";
    private const int Rules = 4;

    private static string DefinitionFor(string storage) =>
        "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25}," +
        "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":1}," +
        "\"scope\":{\"mode\":\"servers\",\"servers\":[\"" + storage + "\"]}}";

    [Fact]
    public async Task ASweepOfOneServer_ResolvesItsRegistryIdsOnce_AndEveryRuleReusesThem()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the custom-alert id lookup live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var dataSourceConnectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
        {
            SearchPath = "collect,config,public",
        }.ConnectionString;
        await using var dataSource = NpgsqlDataSource.Create(dataSourceConnectionString);

        await using (var register = dataSource.CreateCommand("INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $2)"))
        {
            register.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            register.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Storage });
            await register.ExecuteNonQueryAsync(ct);
        }

        /* The evaluator windows each rule from the host clock, so the sample is placed from the host clock too: a store clock a few seconds
           apart from the host's does not move it out of the quarter-hour window. */
        var sampleTime = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using (var seed = dataSource.CreateCommand(@"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, $4, $2, 30, 0)"))
        {
            seed.Parameters.Add(new NpgsqlParameter<long> { TypedValue = sampleTime.Ticks });
            seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = sampleTime });
            seed.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            seed.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Storage });
            await seed.ExecuteNonQueryAsync(ct);
        }

        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var state = new CustomAlertStateStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var definition = DefinitionFor(Storage);
        for (var i = 0; i < Rules; i++)
        {
            Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync("car_ids_rule_" + i, null, definition, true, "test", null, ct));
        }

        var deliverer = new CapturingDeliverer();
        var evaluator = new CustomAlertEvaluator(
            rules, state, dataSource, deliverer, isAlertMuted: null, alertsEnabled: static () => true,
            new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds), defaultIntervalSeconds: 0,
            cacheTtl: TimeSpan.Zero, NullLogger.Instance);

        /* Both counters are process-wide listeners on Npgsql's ActivitySource, scoped to this scratch database by name. */
        using var lookups = new NpgsqlCommandCounter(scratch.DatabaseName, "FROM collect.servers AS reg", "ORDER BY reg.server_id");
        using var controlLookups = new NpgsqlCommandCounter(scratch.DatabaseName, "custom_alert_ids_lookup_control");

        /* The control: one command through the same data source the sweep reads through. If the listener cannot see the database name or the
           command text, this fails here with a reason, and the lookup count below is never read as a silent zero. */
        await using (var control = dataSource.CreateCommand("SELECT 1 AS custom_alert_ids_lookup_control"))
        {
            await control.ExecuteScalarAsync(ct);
        }

        Assert.True(controlLookups.Count == 1,
            $"The Npgsql activity listener counted {controlLookups.Count} control commands on '{scratch.DatabaseName}' instead of 1, so it cannot see the database name or the command text.");

        await evaluator.EvaluateServerAsync(ServerId, Storage, Storage, ct);

        Assert.Equal(Rules, deliverer.Delivered.Count);
        Assert.True(lookups.Count == 1,
            $"One sweep of one server ran {lookups.Count} registry id lookups for {Rules} rules; the sweep resolves once and every rule reuses the array.");
    }
}
