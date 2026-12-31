/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14085: the agent identity store, the capture gate and the three alerts, over a real DuckDB store. The cases are Darling's.</summary>
/* A store reset takes process-wide locks, so this class joins the serialized collection of the other reset tests. */
[Collection("CollectionResetGate")]
public sealed class AgentIdentityTests : IDisposable
{
    private const int ServerId = 140851;
    private const string ServerName = "agent-audit";
    private static readonly DateTime Start = new(2026, 3, 2, 12, 0, 0, DateTimeKind.Utc);
    private static readonly AgentGrant Login = new(AgentGrant.Principal, ClassDesc: "SQL_LOGIN", ObjectName: "0x01");
    private static readonly AgentGrant Reader = new(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");
    private static readonly AgentGrant Absent = new(AgentGrant.Absent);

    private readonly string _root = Path.Combine(Path.GetTempPath(), "lite-agent-identity-" + Guid.NewGuid().ToString("N"));
    private readonly DuckDbInitializer _db;
    private readonly AgentIdentityStore _store;

    public AgentIdentityTests()
    {
        Directory.CreateDirectory(_root);
        _db = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        _store = new AgentIdentityStore(_db);
    }

    public void Dispose()
    {
        _db.Dispose();
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    [Fact]
    public async Task AV96Store_GainsTheTables_AndAStoredMarkSurvivesTheNextStart()
    {
        var path = Path.Combine(_root, "v96.duckdb");
        using (var old = new DuckDbInitializer(path))
        {
            await old.InitializeAsync();
            Run(old, "DROP VIEW IF EXISTS v_agent_permission_snapshots");
            foreach (var table in new[] { "agent_identities", "agent_permission_changes", "agent_alert_marks", "agent_permission_snapshots" })
            {
                Run(old, "DROP TABLE " + table);
            }

            Run(old, "UPDATE schema_version SET version = 96");
        }

        using (var upgraded = new DuckDbInitializer(path))
        {
            await upgraded.InitializeAsync();
            Assert.Equal(DuckDbInitializer.CurrentSchemaVersion.ToString(CultureInfo.InvariantCulture), Scalar(upgraded, "SELECT max(version) FROM schema_version"));
            Assert.Equal("0", Scalar(upgraded, "SELECT count(*) FROM v_agent_permission_snapshots"));
            var store = new AgentIdentityStore(upgraded);
            var id = (await store.MarkAsync(ServerId, "agent", AgentIdentity.Login, [1, 171], "test", null)).IdentityId;
            Capture(upgraded, new AgentIdentity(id, "agent", AgentIdentity.Login, [1, 171]), Start, Absent);
        }

        using var again = new DuckDbInitializer(path);
        await again.InitializeAsync();
        Assert.Equal([1, 171], Assert.Single(await new AgentIdentityStore(again).ListAsync()).Identity.Sid!);
        Assert.Equal("1", Scalar(again, "SELECT count(*) FROM agent_permission_changes"));
    }

    [Fact]
    public async Task AMark_KeepsItsIdWhenRepeated_AndTheServerMarkWins_AndANewMarkGetsANewId()
    {
        await _db.InitializeAsync();
        var fleet = (await _store.MarkAsync(null, "agent", AgentIdentity.Login, null, "a", null)).IdentityId;
        Assert.Equal(fleet, (await _store.MarkAsync(null, "agent", AgentIdentity.Login, [1], "b", "again")).IdentityId);
        var mark = Assert.Single(await _store.ListAsync());
        Assert.Equal((null, "b", "again"), (mark.ServerId, mark.MarkedBy, mark.Note));
        Assert.True(Assert.Single(await _store.ReadForServerAsync(ServerId)).EveryServer);

        var own = (await _store.MarkAsync(ServerId, "agent", AgentIdentity.Login, null, "a", null)).IdentityId;
        Assert.Equal(own, Assert.Single(await _store.ReadForServerAsync(ServerId)).IdentityId);
        Assert.Equal(fleet, Assert.Single(await _store.ReadForServerAsync(ServerId + 1)).IdentityId);

        /* Two users of one name with different sids are two identities, and a user needs its sid. */
        var first = (await _store.MarkAsync(ServerId, "user", AgentIdentity.ContainedUser, [1], "a", null)).IdentityId;
        Assert.NotEqual(first, (await _store.MarkAsync(ServerId, "user", AgentIdentity.ContainedUser, [2], "a", null)).IdentityId);
        await Assert.ThrowsAsync<ArgumentException>(() => _store.MarkAsync(ServerId, "user", AgentIdentity.ContainedUser, null, "a", null));

        Assert.True(await _store.UnmarkAsync(own));
        Assert.False(await _store.UnmarkAsync(own));
        Assert.NotEqual(own, (await _store.MarkAsync(ServerId, "agent", AgentIdentity.Login, null, "a", null)).IdentityId);
    }

    [Fact]
    public async Task TheGate_StoresAChangedOrDayOldCapture_WithItsDifferences_AndComparesAgainstTheArchive()
    {
        await _db.InitializeAsync();
        var identity = await MarkAsync("agent");
        Assert.Equal(2, Capture(identity, Start, Login, Reader));
        Assert.Equal(0, Capture(identity, Start.AddHours(1), Reader, Login));
        Assert.Equal("0", Scalar("SELECT count(*) FROM agent_permission_changes"));
        Assert.Equal(2, Capture(identity, Start.AddDays(1), Login, Reader));

        /* The captures move to the archive, and the next read still compares with the newest of them. */
        var archive = Path.Combine(_root, "archive");
        Directory.CreateDirectory(archive);
        Run(_db, $"COPY agent_permission_snapshots TO '{Path.Combine(archive, "202603_agent_permission_snapshots.parquet").Replace('\\', '/')}' (FORMAT PARQUET)");
        Run(_db, "DELETE FROM agent_permission_snapshots");
        await _db.CreateArchiveViewsAsync();
        Assert.Equal(2, Capture(identity, Start.AddDays(9), Login, Reader with { ObjectName = "db_owner" }));
        Assert.Equal("appeared db_owner,vanished db_datareader",
            Scalar("SELECT string_agg(change_kind || ' ' || object_name, ',' ORDER BY change_kind) FROM agent_permission_changes"));
        Assert.Equal("2026-03-03 12:00:00", Scalar("SELECT CAST(min(previous_capture_time) AS VARCHAR) FROM agent_permission_changes"));

        /* A database that cannot be read keeps its grants and says so. */
        Assert.Equal(3, Capture(identity, Start.AddDays(10), Login, new AgentGrant(AgentGrant.Unread, "app")));
        Assert.Equal("2", Scalar("SELECT count(*) FROM agent_permission_changes"));
        Assert.Contains((await _store.ReadNewestCapturesAsync(ServerId, [identity.IdentityId]))[identity.IdentityId].Grants,
            static g => g is { RowType: AgentGrant.Unread, PermissionState: AgentGrant.Carried });

        Assert.Equal(0, await _store.PurgeOldChangesAsync(Start.AddDays(9 + 365)));
        Assert.Equal(2, await _store.PurgeOldChangesAsync(Start.AddDays(10 + 365)));
    }

    [Fact]
    public async Task EachAlert_FiresOnTheChangeThatDefinesIt()
    {
        await _db.InitializeAsync();
        await _store.MarkAsync(null, "agent", AgentIdentity.Login, null, "test", null);
        var identity = Assert.Single(await _store.ReadForServerAsync(ServerId));
        var host = new Host(_store);
        Capture(identity, Start, Login, Reader);
        Assert.Empty(await host.PassAsync(Start));

        /* A plain role is a Warning. */
        var writer = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_datawriter");
        Capture(identity, Start.AddDays(2), Login, Reader, writer);
        var plain = Assert.Single(await host.PassAsync(Start.AddDays(2)));
        Assert.Equal((AgentIdentityAlertEvaluator.EscalationMetric, AlertSeverityLevel.Warning), (plain.MetricName, plain.Severity));
        Assert.Empty(await host.PassAsync(Start.AddDays(2.5)));

        /* An administrative role is Critical and also a standing grant, repeated after a week, across a restart. */
        var owner = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
        Capture(identity, Start.AddDays(3), Login, Reader, writer, owner);
        var fired = await host.PassAsync(Start.AddDays(3));
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(fired, o => o.MetricName == AgentIdentityAlertEvaluator.EscalationMetric).Severity);
        var standing = Assert.Single(fired, o => o.MetricName == AgentIdentityAlertEvaluator.AdministrativeGrantMetric);
        Assert.Contains("Finding: Holds database role db_owner in database app.", standing.DetailText, StringComparison.Ordinal);
        host = new Host(_store);
        Assert.Empty(await host.PassAsync(Start.AddDays(9)));
        Assert.Equal(AgentIdentityAlertEvaluator.AdministrativeGrantMetric, Assert.Single(await host.PassAsync(Start.AddDays(10))).MetricName);

        /* A login the catalog does not have. Its lost grants are not an escalation. */
        Capture(identity, Start.AddDays(11), Absent);
        Assert.Equal(AgentIdentityAlertEvaluator.IdentityChangedMetric, Assert.Single(await host.PassAsync(Start.AddDays(11))).MetricName);

        /* A new login with an agent-like program name, after the first day. A plain driver name is not one. */
        Sample("bot", "mssql-mcp-server", Start.AddDays(12));
        Sample("app", "pyodbc", Start.AddDays(12));
        var suggested = Assert.Single(await host.PassAsync(Start.AddDays(12).AddMinutes(1)));
        Assert.Equal(AgentIdentityAlertEvaluator.IdentityChangedMetric, suggested.MetricName);
        Assert.Contains("bot", suggested.CurrentValue, StringComparison.Ordinal);
        Assert.Empty(await host.PassAsync(Start.AddDays(12).AddMinutes(50)));
    }

    [Fact]
    public async Task AMissingIdentity_IsABaselineForAFleetMark_AndReportedForAServerMark_AndOneThatWasThereVanishesForBoth()
    {
        await _db.InitializeAsync();
        await _store.MarkAsync(null, "fleet_agent", AgentIdentity.Login, null, "test", null);
        var fleet = Assert.Single(await _store.ReadForServerAsync(ServerId));
        var host = new Host(_store);
        Capture(fleet, Start, Absent);
        Assert.Empty(await host.PassAsync(Start));

        var own = await MarkAsync("own_agent");
        Capture(own, Start.AddHours(2), Absent);
        var notFound = Assert.Single(await host.PassAsync(Start.AddHours(2)));
        Assert.Contains("Not found", notFound.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("fleet_agent", notFound.DetailText, StringComparison.Ordinal);

        Capture(fleet, Start.AddDays(1), Login);
        Capture(own, Start.AddDays(1), Login);
        Assert.Contains("Appeared", Assert.Single(await host.PassAsync(Start.AddDays(1))).DetailText, StringComparison.Ordinal);
        Capture(fleet, Start.AddDays(2), Absent);
        Capture(own, Start.AddDays(2), Absent);
        var gone = Assert.Single(await host.PassAsync(Start.AddDays(2)));
        Assert.Contains("Vanished", gone.DetailText, StringComparison.Ordinal);
        Assert.StartsWith("2 identity change(s)", gone.CurrentValue, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(5, 15)]
    [InlineData(60, 90)]
    public async Task News_ThrottledByTheDeliveryCooldown_IsSentOnceWhenItEnds(int alertCooldown, int deliveryCooldown)
    {
        await _db.InitializeAsync();
        await _store.StampAlertMarksAsync(ServerId, ["baseline"], Start.AddDays(-2));
        var first = await MarkAsync("first_agent");
        var second = await MarkAsync("second_agent");
        var host = new Host(_store) { Cooldown = TimeSpan.FromMinutes(alertCooldown), DeliveryCooldown = TimeSpan.FromMinutes(deliveryCooldown) };
        Capture(first, Start.AddHours(-1), Login);
        Capture(second, Start.AddHours(-1), Login);
        Capture(first, Start, Login with { ObjectName = "0x02" });
        Assert.Contains("Recreated", Assert.Single(await host.PassAsync(Start)).DetailText, StringComparison.Ordinal);

        /* The identity change and the new login share the metric, so they wait together and go in one message. */
        Capture(second, Start.AddMinutes(5), Login with { ObjectName = "0x03" });
        Sample("new_bot", "claude-worker", Start.AddMinutes(5));
        for (var minute = 5; minute <= 2 * deliveryCooldown + 10; minute += 5)
        {
            await host.PassAsync(Start.AddMinutes(minute));
        }

        Assert.Equal(2, host.Sent.Count);
        Assert.Equal(Start.AddMinutes(deliveryCooldown), host.Sent[1].At);
        var detail = host.Sent[1].Outcome.DetailText!;
        Assert.Contains("second_agent", detail, StringComparison.Ordinal);
        Assert.Contains("Recreated", detail, StringComparison.Ordinal);
        Assert.Contains("new_bot", detail, StringComparison.Ordinal);
        Assert.DoesNotContain("first_agent", detail, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AThrottledNewLogin_IsSentAfterTheStoreResetMovedItsSampleToTheArchive()
    {
        await _db.InitializeAsync();
        await _store.StampAlertMarksAsync(ServerId, ["baseline"], Start.AddDays(-2));
        var host = new Host(_store) { Cooldown = TimeSpan.FromMinutes(5), DeliveryCooldown = TimeSpan.FromMinutes(15) };
        Sample("first_bot", "claude", Start.AddMinutes(-1));
        Assert.Single(await host.PassAsync(Start));
        Sample("new_bot", "claude", Start.AddMinutes(4));
        Assert.Empty(await host.PassAsync(Start.AddMinutes(5)));

        Assert.True(await new ArchiveService(_db, Path.Combine(_root, "archive")).ArchiveAllAndResetAsync(), "the reset did not run");
        Assert.Equal("0", Scalar("SELECT count(*) FROM query_snapshots"));

        var sent = Assert.Single(await host.PassAsync(Start.AddMinutes(20)));
        Assert.Contains("new_bot", sent.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("first_bot", sent.DetailText, StringComparison.Ordinal);
        Assert.Empty(await host.PassAsync(Start.AddMinutes(40)));
    }

    [Fact]
    public async Task AFailedLoginRead_DoesNotHoldTheStoredChanges()
    {
        await _db.InitializeAsync();
        var identity = await MarkAsync("agent");
        Capture(identity, Start.AddHours(-1), Login);
        Capture(identity, Start, Absent);
        Run(_db, "DROP VIEW IF EXISTS v_query_snapshots");
        Run(_db, "DROP TABLE query_snapshots");
        var host = new Host(_store);
        await Assert.ThrowsAnyAsync<DuckDBException>(() => host.PassAsync(Start));
        Assert.Contains("Vanished", Assert.Single(host.Sent).Outcome.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ASuggestion_LeavesOutAMarkedIdentity_UnderItsMarkedAndItsCurrentName()
    {
        await _db.InitializeAsync();
        var sid = new byte[] { 1 };
        var login = new AgentIdentity((await _store.MarkAsync(ServerId, "agent", AgentIdentity.Login, sid, "test", null)).IdentityId, "agent", AgentIdentity.Login, sid);
        await _store.MarkAsync(null, "worker", AgentIdentity.ContainedUser, [2], "test", null);
        var user = new AgentIdentity((await _store.MarkAsync(ServerId, "worker", AgentIdentity.ContainedUser, [2], "test", null)).IdentityId, "worker", AgentIdentity.ContainedUser, [2]);
        Capture(login, Start, Login, new AgentGrant(AgentGrant.LoginName, ObjectName: "agent"));
        Capture(login, Start.AddHours(1), Login, new AgentGrant(AgentGrant.LoginName, ObjectName: "renamed"));
        Capture(user, Start, new AgentGrant(AgentGrant.DatabaseUser, "app", ObjectName: "worker"), new AgentGrant(AgentGrant.NoDatabaseUser, "other"));

        Sample("agent", "claude", Start.AddMinutes(30));
        Sample("renamed", "claude", Start.AddHours(2));
        Sample("worker", "claude", Start.AddHours(2), "app");
        Sample("worker", "claude", Start.AddHours(2), "unread");
        Assert.Empty(await _store.SuggestAsync(ServerId, Start));

        /* The old login name after the rename, and the user's name in a database that was read and lacks the user, are someone else. */
        Sample("agent", "claude", Start.AddHours(3));
        Sample("worker", "openai", Start.AddHours(3), "other");
        Sample("plain", "pyodbc", Start.AddHours(3));
        Assert.Equal(
            [("agent", "claude", null), ("worker", "openai", "other")],
            (await _store.SuggestAsync(ServerId, Start)).Select(static s => (s.LoginName, s.ProgramName, s.DatabaseName)));

        await _store.StampAlertMarksAsync(ServerId, ["login:agent"], Start);
        Assert.Equal("worker", Assert.Single(await _store.SuggestAsync(ServerId, Start, unrecordedOnly: true)).LoginName);
    }

    /// <summary>The evaluator over a clock and a deliverer that answers as the send core does: one message per metric in each delivery cooldown.</summary>
    private sealed class Host : IAlertDeliverer
    {
        private readonly AgentIdentityAlertEvaluator _evaluator;
        private readonly Dictionary<string, DateTime> _lastSent = [];
        private DateTime _now;

        public Host(AgentIdentityStore store) =>
            _evaluator = new AgentIdentityAlertEvaluator(store, this, static _ => false, () => Cooldown, utcNow: () => _now);

        public TimeSpan Cooldown { get; init; } = TimeSpan.FromMinutes(15);

        public TimeSpan DeliveryCooldown { get; init; }

        public List<(DateTime At, AlertOutcome Outcome)> Sent { get; } = [];

        public async Task<List<AlertOutcome>> PassAsync(DateTime at)
        {
            var before = Sent.Count;
            _now = at;
            await _evaluator.CheckAsync(ServerId, ServerName);
            return Sent.Skip(before).Select(static s => s.Outcome).ToList();
        }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            var throttled = _lastSent.TryGetValue(outcome.MetricName, out var last) && _now - last < DeliveryCooldown;
            if (!throttled)
            {
                _lastSent[outcome.MetricName] = _now;
                Sent.Add((_now, outcome));
            }

            return Task.FromResult<AlertDelivery?>(AlertDelivery.FromFanout(
                new EmailFanoutResult(
                    EmailOutcome: throttled ? AlertChannelOutcome.Throttled : AlertChannelOutcome.Delivered, SendError: null,
                    WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
                muted: false, trayChannelPresent: false));
        }
    }

    private async Task<AgentIdentity> MarkAsync(string name) =>
        new((await _store.MarkAsync(ServerId, name, AgentIdentity.Login, null, "test", null)).IdentityId, name, AgentIdentity.Login, null);

    private int Capture(AgentIdentity identity, DateTime at, params AgentGrant[] grants) => Capture(_db, identity, at, grants);

    /// <summary>One batch through the collector's own write path.</summary>
    private static int Capture(DuckDbInitializer db, AgentIdentity identity, DateTime at, params AgentGrant[] grants)
    {
        using var connection = db.CreateConnection();
        connection.Open();
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName, CollectionTime = at, Deltas = new DeltaCalculator() };
        return RemoteCollectorService.WriteBatch(
            connection, AgentPermissionSnapshotsCollector.Instance, grants.Select(g => new AgentPermissionSnapshotsCollector.Row(identity, g)).ToList(),
            ServerId, ServerName, at, context);
    }

    private void Sample(string login, string program, DateTime at, string? database = null) => Run(_db, $@"
INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, login_name, program_name, database_name)
VALUES ({CollectionIdGenerator.Next()}, TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}', {ServerId}, '{ServerName}', '{login}', '{program}', {(database is null ? "NULL" : $"'{database}'")})");

    private string? Scalar(string sql) => Scalar(_db, sql);

    private static string? Scalar(DuckDbInitializer db, string sql)
    {
        using var connection = db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private static void Run(DuckDbInitializer db, string sql)
    {
        using var connection = db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }
}
