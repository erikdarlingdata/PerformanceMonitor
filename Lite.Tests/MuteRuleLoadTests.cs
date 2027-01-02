/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Investigations;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14632: a failed first load of the mute rules is tried again before the next alert sweep, and an investigation lists
/// a rule by server name whatever its case.</summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class MuteRuleLoadTests
{
    private sealed class FailsOnceStore : IMuteRuleStore
    {
        public int Loads { get; private set; }

        public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default) =>
            ++Loads == 1
                ? throw new InvalidOperationException("store read failed")
                : Task.FromResult<IReadOnlyList<MuteRule>>([new MuteRule { Id = "a", Enabled = true, MetricName = "High CPU" }]);

        public Task InsertAsync(MuteRule rule) => Task.CompletedTask;
        public Task UpdateAsync(MuteRule rule) => Task.CompletedTask;
        public Task SetEnabledAsync(string ruleId, bool enabled) => Task.CompletedTask;
        public Task DeleteAsync(string ruleId) => Task.CompletedTask;
        public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds) => Task.CompletedTask;
    }

    [Fact]
    public async Task AFailedFirstLoad_IsTriedAgainBeforeTheNextSweepsChecks_AndNotAfterItSucceeded()
    {
        var store = new FailsOnceStore();
        var rules = new MuteRuleService(store, NullLogger<MuteRuleService>.Instance);
        await MuteRuleLoad.LoadIfOwedAsync(rules);
        Assert.False(rules.HasLoaded);

        var muted = new List<bool>();
        var runner = new AlertSweepRunner(
            summary =>
            {
                muted.Add(rules.IsAlertMuted(new AlertMuteContext { ServerName = summary.DisplayName, MetricName = "High CPU" }));
                return Task.CompletedTask;
            },
            prepareSweep: () => MuteRuleLoad.LoadIfOwedAsync(rules));
        ServerSummaryItem[] servers = [new() { ServerId = 1, DisplayName = "Server 1" }];

        await runner.RequestAsync(servers);
        await runner.RequestAsync(servers);

        Assert.Equal(new[] { true, true }, muted);
        Assert.Equal(2, store.Loads);
    }

    [Fact]
    public async Task AnInvestigation_ListsARuleThatNamesItsServerInAnotherCase_AndNoneOfAnotherId()
    {
        var ct = TestContext.Current.CancellationToken;
        var directory = Path.Combine(Path.GetTempPath(), "MuteRuleLoadTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(directory);
        try
        {
            using var initializer = new DuckDbInitializer(Path.Combine(directory, "lite.duckdb"));
            await initializer.InitializeFromTemplateAsync();
            var now = DateTime.UtcNow;
            var at = now.AddMinutes(-20).ToString("yyyy-MM-dd HH:mm:ss");
            var id = Guid.NewGuid();

            using (initializer.AcquireWriteLock())
            using (var connection = initializer.CreateConnection())
            {
                await connection.OpenAsync(ct);
                using var command = connection.CreateCommand();
                command.CommandText = $@"
INSERT INTO investigation_requests
    (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, state, opened_at, expires_at)
VALUES ('{id}', 1, 7, 'Prod OLTP', 'blocking', 'Blocking', '{at}', '{at}', '{at}', 'open', '{at}', '{at}');
INSERT INTO config_mute_rules (id, enabled, created_at_utc, server_id, server_name, reason)
VALUES ('m1', true, '{at}', NULL, 'PROD oltp', 'by-name'),
       ('m2', true, '{at}', 7, 'Older name', 'own-id'),
       ('m3', true, '{at}', 8, 'Prod OLTP', 'other-id');";
                await command.ExecuteNonQueryAsync(ct);
            }

            var sources = await new DuckDbInvestigationBriefSourceReader(initializer, () => now).ReadAsync(id, ct);

            var listed = sources!.RecentChanges.Where(c => c.Kind == "mute_rule").Select(c => c.Text.Split("reason: ")[1]).Order();
            Assert.Equal(new[] { "by-name", "own-id" }, listed);
        }
        finally
        {
            try { Directory.Delete(directory, recursive: true); } catch (IOException) { }
        }
    }
}
