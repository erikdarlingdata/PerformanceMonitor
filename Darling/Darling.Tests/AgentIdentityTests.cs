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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#14039: the comparison of two captures of an agent identity's grants.</summary>
public sealed class AgentPermissionDiffTests
{
    private static AgentGrant Select(string table, int id = 1) =>
        new(AgentGrant.DatabasePermission, "app", "SELECT", "GRANT", "OBJECT_OR_COLUMN", "dbo", table, MajorId: id);

    [Fact]
    public void TheHash_IgnoresRowOrderAndCatalogIds_AndChangesWhenAGrantMovesToAnotherTable()
    {
        var role = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");
        var hash = AgentPermissionDiff.Hash([Select("a"), role]);

        Assert.Equal(hash, AgentPermissionDiff.Hash([role, Select("a", id: 99)]));
        Assert.NotEqual(hash, AgentPermissionDiff.Hash([Select("b"), role]));

        var changes = AgentPermissionDiff.Compare([Select("a"), role], [Select("b"), role]);
        Assert.Equal([(true, "b"), (false, "a")], changes.Select(c => (c.Appeared, c.Grant.ObjectName)));
    }

    [Fact]
    public void ADatabaseThatCannotBeRead_KeepsItsGrants_AndItsFirstReadIsABaseline()
    {
        AgentGrant[] before = [Select("a")];
        var unread = new AgentGrant(AgentGrant.Unread, "app");

        var carried = AgentPermissionDiff.CarryForward(before, [unread]);
        Assert.Empty(AgentPermissionDiff.Compare(before, carried));
        Assert.Equal("b", Assert.Single(AgentPermissionDiff.Compare(carried, [Select("a"), Select("b")])).Grant.ObjectName);

        var never = AgentPermissionDiff.CarryForward(null, [unread]);
        Assert.Empty(AgentPermissionDiff.Compare(never, [Select("a")]));
    }

    [Fact]
    public void ADatabaseTheServerDidNotHaveBefore_IsABaseline_AndAReadOneWithoutTheUserIsNot()
    {
        AgentGrant[] before = [Select("a"), new(AgentGrant.NoDatabaseUser, "empty")];
        var restored = Select("a") with { DatabaseName = "restored" };

        Assert.Empty(AgentPermissionDiff.Compare(before, [.. before, restored]));
        var unread = AgentPermissionDiff.CarryForward(before, [.. before, new(AgentGrant.Unread, "restored")]);
        Assert.Empty(AgentPermissionDiff.Compare(unread, [.. before, restored]));

        var first = Select("a") with { DatabaseName = "empty" };
        Assert.Equal("empty", Assert.Single(AgentPermissionDiff.Compare(before, [Select("a"), first])).Grant.DatabaseName);
        var carried = AgentPermissionDiff.CarryForward(before, [Select("a"), new(AgentGrant.Unread, "empty")]);
        Assert.Equal("empty", Assert.Single(AgentPermissionDiff.Compare(carried, [Select("a"), first])).Grant.DatabaseName);
    }
}

/// <summary>#14039: the marks, the captures, the change rows and the alerts on a migrated store. #1776 own-store: each test runs on its own scratch database.</summary>
[Trait("Category", "LivePostgres")]
public sealed class AgentIdentityLiveTests
{
    private const int ServerId = 140391;
    private const string ServerName = "agent-audit";
    private static readonly DateTime Start = new(2026, 3, 2, 12, 0, 0, DateTimeKind.Utc);
    private static readonly AgentGrant Login = new(AgentGrant.Principal, ClassDesc: "SQL_LOGIN", ObjectName: "0x01");
    private static readonly AgentGrant Reader = new(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");

    private static async Task RunAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(cs), "DARLING_TEST_PG not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await using var connection = await store.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        if (scratch.TimescaleEnabled)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        }

        await body(store, connection, ct);
    }

    /// <summary>One pass of the collector's store half, for the grants a read returned.</summary>
    private static async Task<int> CaptureAsync(NpgsqlConnection connection, AgentIdentity identity, DateTime at, CancellationToken ct, params AgentGrant[] grants)
    {
        var batch = await AgentPermissionGate.PrepareAsync(
            connection, ServerId, ServerName, grants.Select(g => new AgentPermissionSnapshotsCollector.Row(identity, g)).ToList(), at, 30, ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        foreach (var row in batch.Rows)
        {
            var g = row.Grant;
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)",
                CollectionIdGenerator.Next(), DateTime.SpecifyKind(at, DateTimeKind.Unspecified), ServerId, ServerName, identity.IdentityId, identity.PrincipalName, identity.Kind,
                row.GrantSetHash, g.RowType, g.DatabaseName, g.PermissionName, g.PermissionState, g.ClassDesc, g.SchemaName, g.ObjectName, g.ColumnName, g.MajorId, g.MinorId);
        }

        await batch.WriteChangesAsync(connection, transaction, ct);
        await transaction.CommitAsync(ct);
        return batch.Rows.Count;
    }

    [Fact]
    public Task EachAlert_FiresOnTheChangeThatDefinesIt() => RunAsync(async (store, connection, ct) =>
    {
        var id = await AgentIdentityStore.MarkAsync(store, null, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        Assert.Equal(id, await AgentIdentityStore.MarkAsync(store, null, "agent", AgentIdentity.Login, null, "test", "again", 30, ct));
        var identity = Assert.Single(await AgentIdentityStore.ReadForServerAsync(store, ServerId, 30, ct));
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();
        async Task<List<AlertOutcome>> PassAsync(DateTime at)
        {
            var before = harness.Deliverer.Outcomes.Count;
            harness.Now = at;
            await evaluator.CheckAgentIdentitiesAsync(store, ServerId, ServerName, ct);
            return harness.Deliverer.Outcomes.Skip(before).ToList();
        }

        /* A first capture is a baseline. An unchanged set is not stored again until the capture is a day old. */
        Assert.Equal(2, await CaptureAsync(connection, identity, Start, ct, Login, Reader));
        Assert.Empty(await PassAsync(Start));
        Assert.Equal(0, await CaptureAsync(connection, identity, Start.AddHours(1), ct, Reader, Login));
        Assert.Equal(2, await CaptureAsync(connection, identity, Start.AddDays(1), ct, Reader, Login));

        /* A plain role is a Warning. */
        var writer = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_datawriter");
        await CaptureAsync(connection, identity, Start.AddDays(2), ct, Login, Reader, writer);
        var plain = Assert.Single(await PassAsync(Start.AddDays(2)));
        Assert.Equal((DarlingSelfAlertEvaluator.AgentEscalationMetric, AlertSeverityLevel.Warning), (plain.MetricName, plain.Severity));
        Assert.Empty(await PassAsync(Start.AddDays(2.5)));

        /* An administrative role is Critical and also a standing grant, repeated after a week, across a restart. */
        var owner = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
        await CaptureAsync(connection, identity, Start.AddDays(3), ct, Login, Reader, writer, owner);
        var fired = await PassAsync(Start.AddDays(3));
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentEscalationMetric).Severity);
        Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentAdministrativeGrantMetric);
        evaluator = harness.Build();
        Assert.Empty(await PassAsync(Start.AddDays(9)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentAdministrativeGrantMetric, Assert.Single(await PassAsync(Start.AddDays(10))).MetricName);

        /* A login the catalog does not have. Its lost grants are not an escalation. */
        await CaptureAsync(connection, identity, Start.AddDays(11), ct, new AgentGrant(AgentGrant.Absent));
        var gone = Assert.Single(await PassAsync(Start.AddDays(11)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentIdentityChangedMetric, gone.MetricName);

        /* A new login with an agent-like program name, after the first day. A plain driver name is not one. */
        foreach (var (login, program) in new[] { ("bot", "mssql-mcp-server"), ("app", "pyodbc") })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.query_snapshots (collection_id, collection_time, server_id, server_name, login_name, program_name) VALUES ($1, $2, $3, $4, $5, $6)",
                CollectionIdGenerator.Next(), DateTime.SpecifyKind(Start.AddDays(12), DateTimeKind.Unspecified), ServerId, ServerName, login, program);
        }

        var suggested = Assert.Single(await PassAsync(Start.AddDays(12).AddMinutes(1)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentIdentityChangedMetric, suggested.MetricName);
        Assert.Contains("bot", suggested.CurrentValue, StringComparison.Ordinal);
        Assert.Empty(await PassAsync(Start.AddDays(12).AddMinutes(50)));
    });

    private static async Task<List<AlertOutcome>> PassAsync(
        DarlingSelfAlertTests.Harness harness, DarlingSelfAlertEvaluator evaluator, NpgsqlDataSource store, DateTime at, CancellationToken ct)
    {
        var before = harness.Deliverer.Outcomes.Count;
        harness.Now = at;
        await evaluator.CheckAgentIdentitiesAsync(store, ServerId, ServerName, ct);
        return harness.Deliverer.Outcomes.Skip(before).ToList();
    }

    private static async Task<AgentIdentity> MarkAsync(NpgsqlDataSource store, string name, string kind, byte[]? sid, CancellationToken ct)
    {
        var id = await AgentIdentityStore.MarkAsync(store, ServerId, name, kind, sid, "test", null, 30, ct);
        return new AgentIdentity(id, name, kind, sid);
    }

    private static async Task<long> CountChangesAsync(NpgsqlConnection connection, AgentIdentity identity, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM collect.agent_permission_changes WHERE identity_id = $1", connection);
        command.Parameters.AddWithValue(identity.IdentityId);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<AgentIdentity> MarkEveryServerAsync(NpgsqlDataSource store, string name, string kind, byte[]? sid, CancellationToken ct)
    {
        var id = await AgentIdentityStore.MarkAsync(store, null, name, kind, sid, "test", null, 30, ct);
        return Assert.Single(await AgentIdentityStore.ReadForServerAsync(store, ServerId, 30, ct), i => i.IdentityId == id);
    }

    [Fact]
    public Task AMarkForEveryServer_IsABaselineOnAServerThatNeverHadTheIdentity() => RunAsync(async (store, connection, ct) =>
    {
        var login = await MarkEveryServerAsync(store, "agent", AgentIdentity.Login, null, ct);
        var user = await MarkEveryServerAsync(store, "agent_user", AgentIdentity.UserWithoutLogin, [1, 2], ct);
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();

        /* The user's first capture has an unreadable database, so only the second one can say that the user is absent. */
        await CaptureAsync(connection, login, Start, ct, new AgentGrant(AgentGrant.Absent));
        await CaptureAsync(connection, user, Start, ct, new AgentGrant(AgentGrant.Unread, "app"));
        await CaptureAsync(connection, user, Start.AddHours(1), ct, new AgentGrant(AgentGrant.Absent), new AgentGrant(AgentGrant.NoDatabaseUser, "app"));

        Assert.Equal(0, await CountChangesAsync(connection, login, ct));
        Assert.Equal(0, await CountChangesAsync(connection, user, ct));
        Assert.Empty(await PassAsync(harness, evaluator, store, Start.AddHours(1), ct));
    });

    [Fact]
    public Task AMarkForOneServer_ReportsAnIdentityThatWasNeverThere_AsNotFound() => RunAsync(async (store, connection, ct) =>
    {
        var login = await MarkAsync(store, "agnet", AgentIdentity.Login, null, ct);
        var user = await MarkAsync(store, "agnet_user", AgentIdentity.UserWithoutLogin, [1, 2], ct);
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();

        await CaptureAsync(connection, login, Start, ct, new AgentGrant(AgentGrant.Absent));
        await CaptureAsync(connection, user, Start, ct, new AgentGrant(AgentGrant.Unread, "app"));
        await CaptureAsync(connection, user, Start.AddHours(1), ct, new AgentGrant(AgentGrant.Absent), new AgentGrant(AgentGrant.NoDatabaseUser, "app"));

        var fired = Assert.Single(await PassAsync(harness, evaluator, store, Start.AddHours(1), ct));
        Assert.Equal(2, fired.DetailText!.Split("Not found: ").Length - 1);
        Assert.DoesNotContain("Vanished", fired.DetailText, StringComparison.Ordinal);
    });

    [Fact]
    public Task AnIdentityThatWasThere_Vanishes_ForBothKindsOfMark() => RunAsync(async (store, connection, ct) =>
    {
        var one = await MarkAsync(store, "agent_one", AgentIdentity.Login, null, ct);
        var every = await MarkEveryServerAsync(store, "agent_every", AgentIdentity.Login, null, ct);
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();
        foreach (var identity in new[] { one, every })
        {
            await CaptureAsync(connection, identity, Start, ct, Login);
            await CaptureAsync(connection, identity, Start.AddHours(1), ct, new AgentGrant(AgentGrant.Absent));
        }

        var fired = Assert.Single(await PassAsync(harness, evaluator, store, Start.AddHours(1), ct));
        Assert.Equal(2, fired.DetailText!.Split("Vanished: ").Length - 1);
        Assert.DoesNotContain("Not found", fired.DetailText, StringComparison.Ordinal);
    });

    [Fact]
    public Task ARecreatedLogin_HeldByTheCooldown_IsAnnouncedOnceAfterIt() => RunAsync(async (store, connection, ct) =>
    {
        var identity = await MarkAsync(store, "agent", AgentIdentity.Login, null, ct);
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        harness.Settings.CooldownMinutes = 30;
        var evaluator = harness.Build();

        await CaptureAsync(connection, identity, Start, ct, Login);
        await CaptureAsync(connection, identity, Start.AddHours(1), ct, Login with { ObjectName = "0x02" });
        Assert.Single(await PassAsync(harness, evaluator, store, Start.AddHours(1), ct));

        await CaptureAsync(connection, identity, Start.AddMinutes(70), ct, Login with { ObjectName = "0x03" });
        Assert.Empty(await PassAsync(harness, evaluator, store, Start.AddMinutes(70), ct));
        var retried = Assert.Single(await PassAsync(harness, evaluator, store, Start.AddMinutes(95), ct));
        Assert.Contains("Recreated", retried.DetailText, StringComparison.Ordinal);
        Assert.Empty(await PassAsync(harness, evaluator, store, Start.AddMinutes(130), ct));
    });

    [Fact]
    public Task PendingCaptures_AreJudgedOneByOne_AndAnUnmarkedIdentityOnlyKeepsItsHistory() => RunAsync(async (store, connection, ct) =>
    {
        var identity = await MarkAsync(store, "agent", AgentIdentity.Login, null, ct);
        var unmarked = await MarkAsync(store, "former", AgentIdentity.Login, null, ct);
        var grant = new AgentGrant(AgentGrant.DatabasePermission, "app", "SELECT", "GRANT", "OBJECT_OR_COLUMN", "dbo", "orders");
        var withOption = grant with { PermissionState = "GRANT_WITH_GRANT_OPTION" };
        var other = Reader with { DatabaseName = "other" };
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();

        /* The login leaves with its grant option and comes back with the same sid and a plain grant. */
        await CaptureAsync(connection, identity, Start, ct, Login, withOption, other);
        await CaptureAsync(connection, identity, Start.AddHours(1), ct, new AgentGrant(AgentGrant.Absent), new AgentGrant(AgentGrant.NoDatabaseUser, "app"), other);
        await CaptureAsync(connection, identity, Start.AddHours(2), ct, Login, grant, other);
        await CaptureAsync(connection, unmarked, Start, ct, Login, Reader);
        await CaptureAsync(connection, unmarked, Start.AddHours(1), ct, Login, Reader, Reader with { ObjectName = "db_owner" });
        Assert.True(await AgentIdentityStore.UnmarkAsync(store, unmarked.IdentityId, 30, ct));

        var fired = await PassAsync(harness, evaluator, store, Start.AddHours(2), ct);
        Assert.DoesNotContain(fired, o => o.DetailText!.Contains("former", StringComparison.Ordinal));
        Assert.Contains("SELECT", Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentEscalationMetric).DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Recreated", Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentIdentityChangedMetric).DetailText, StringComparison.Ordinal);

        /* One full page of older changes ends inside the next capture, which only takes the grant option away. */
        await CaptureAsync(connection, identity, Start.AddHours(3), ct, Login, withOption, other);
        Assert.Single(await PassAsync(harness, evaluator, store, Start.AddHours(3), ct));
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_permission_changes
    (server_id, server_name, identity_id, principal_name, identity_kind, change_kind, row_type, database_name, permission_name,
     permission_state, class_desc, schema_name, object_name, column_name, capture_time)
SELECT $1, $2, $3, 'agent', 'login', 'vanished', 'database_role', 'app', '', '', '', '', 'role ' || n, '', $4
FROM generate_series(1, 4999) AS n", ServerId, ServerName, identity.IdentityId, DateTime.SpecifyKind(Start.AddHours(3.5), DateTimeKind.Unspecified));
        await CaptureAsync(connection, identity, Start.AddHours(4), ct, Login, grant, other);
        Assert.Empty(await PassAsync(harness, evaluator, store, Start.AddHours(4), ct));

        /* The history of an identity with no more captures still ends after a year. */
        Assert.Equal(1, await CountChangesAsync(connection, unmarked, ct));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.agent_permission_changes SET capture_time = (now() AT TIME ZONE 'UTC') - INTERVAL '400 days' WHERE identity_id = $1", unmarked.IdentityId);
        await DarlingRetention.PurgeAsync(store, timescaleAvailable: false, logger: null, ct);
        Assert.Equal(0, await CountChangesAsync(connection, unmarked, ct));
    });

    [Fact]
    public Task ARenamedIdentity_IsNeitherLostNorNew() => RunAsync(async (store, connection, ct) =>
    {
        var user = await MarkAsync(store, "agent_user", AgentIdentity.UserWithoutLogin, [1, 2], ct);
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();
        var name = new AgentGrant(AgentGrant.DatabaseUser, "app", ClassDesc: "SQL_USER", ObjectName: "agent_user");
        await CaptureAsync(connection, user, Start, ct, name, Reader);
        await CaptureAsync(connection, user, Start.AddHours(1), ct, name with { ObjectName = "renamed_user" }, Reader);
        Assert.Equal(2, await CountChangesAsync(connection, user, ct));
        Assert.Empty(await PassAsync(harness, evaluator, store, Start.AddHours(1), ct));

        await CaptureAsync(connection, user, Start.AddHours(2), ct, new AgentGrant(AgentGrant.Absent), new AgentGrant(AgentGrant.NoDatabaseUser, "app"));
        Assert.Contains("renamed_user", Assert.Single(await PassAsync(harness, evaluator, store, Start.AddHours(2), ct)).DetailText, StringComparison.Ordinal);

        var login = await MarkAsync(store, "agent_login", AgentIdentity.Login, [1], ct);
        await CaptureAsync(connection, login, Start.AddHours(2), ct, Login, new AgentGrant(AgentGrant.LoginName, ObjectName: "renamed_login"));
        await InsertSampleAsync(connection, "agent_login", "mssql-mcp-server", Start.AddHours(1), ct);
        await InsertSampleAsync(connection, "renamed_login", "mssql-mcp-server", Start.AddHours(2), ct);
        await InsertSampleAsync(connection, "unknown_login", "mssql-mcp-server", Start.AddHours(2), ct);
        Assert.Equal("unknown_login", Assert.Single(await AgentIdentityStore.SuggestAsync(store, ServerId, Start, 30, ct)).LoginName);

        /* A different login that takes the marked name after the rename is a new one, and stays one after the next full capture. */
        await InsertSampleAsync(connection, "agent_login", "mssql-mcp-server", Start.AddHours(26), ct);
        Assert.Contains("agent_login", Assert.Single(await PassAsync(harness, evaluator, store, Start.AddHours(26).AddMinutes(1), ct)).DetailText, StringComparison.Ordinal);
        Assert.Equal(2, await CaptureAsync(connection, login, Start.AddHours(27), ct, Login, new AgentGrant(AgentGrant.LoginName, ObjectName: "renamed_login")));
        Assert.Equal(["agent_login", "unknown_login"], (await AgentIdentityStore.SuggestAsync(store, ServerId, Start, 30, ct)).Select(l => l.LoginName));

        /* Marking that login replaces the sid, and the capture of the other sid does not free its name. */
        await MarkAsync(store, "agent_login", AgentIdentity.Login, [2], ct);
        Assert.Equal("unknown_login", Assert.Single(await AgentIdentityStore.SuggestAsync(store, ServerId, Start, 30, ct)).LoginName);
        await MarkAsync(store, "agent_login", AgentIdentity.Login, [1], ct);

        /* Once that login is gone, another login that takes its last name is a new one. */
        await CaptureAsync(connection, login, Start.AddHours(28), ct, new AgentGrant(AgentGrant.Absent));
        Assert.Single(await PassAsync(harness, evaluator, store, Start.AddHours(28), ct));
        await InsertSampleAsync(connection, "renamed_login", "mssql-mcp-server", Start.AddDays(2), ct);
        Assert.Equal("renamed_login", Assert.Single(await AgentIdentityStore.SuggestAsync(store, ServerId, Start.AddDays(1.5), 30, ct)).LoginName);
        Assert.Contains("renamed_login", Assert.Single(await PassAsync(harness, evaluator, store, Start.AddDays(2).AddMinutes(1), ct)).DetailText, StringComparison.Ordinal);
    });

    [Fact]
    public Task ANewLogin_IsAnnouncedPastAFullPageOfRecordedOnes_WithItsNewestProgram() => RunAsync(async (store, connection, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.agent_alert_marks (server_id, mark_key, alerted_at) VALUES ($1, 'baseline', $2)", ServerId, DateTime.SpecifyKind(Start.AddDays(-2), DateTimeKind.Unspecified));
        for (var i = 0; i < 200; i++)
        {
            var known = $"a{i:000}";
            await InsertSampleAsync(connection, known, "mssql-mcp-server", Start, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.agent_alert_marks (server_id, mark_key, alerted_at) VALUES ($1, $2, $3)", ServerId, "login:" + known, DateTime.SpecifyKind(Start, DateTimeKind.Unspecified));
        }

        await InsertSampleAsync(connection, "zoe", "openai-worker", Start.AddMinutes(-10), ct);
        await InsertSampleAsync(connection, "zoe", "claude-worker", Start, ct);
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var fired = Assert.Single(await PassAsync(harness, harness.Build(), store, Start.AddMinutes(1), ct));
        Assert.Contains("zoe", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("claude-worker", fired.DetailText, StringComparison.Ordinal);
    });

    /// <summary>Email as the send core answers for it: one message per metric in each delivery cooldown, the rest throttled.</summary>
    private sealed class ThrottlingDeliverer(DarlingSelfAlertTests.Harness harness, int cooldownMinutes) : IAlertDeliverer
    {
        private readonly Dictionary<string, DateTime> _lastSent = [];

        public List<(DateTime At, AlertOutcome Outcome)> Sent { get; } = [];

        private static AlertDelivery ByEmail(AlertChannelOutcome outcome) => AlertDelivery.FromFanout(
            new EmailFanoutResult(
                EmailOutcome: outcome, SendError: null, WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
            muted: false, trayChannelPresent: false);

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            if (_lastSent.TryGetValue(outcome.MetricName, out var last) && harness.Now - last < TimeSpan.FromMinutes(cooldownMinutes))
            {
                return Task.FromResult<AlertDelivery?>(ByEmail(AlertChannelOutcome.Throttled));
            }

            _lastSent[outcome.MetricName] = harness.Now;
            Sent.Add((harness.Now, outcome));
            return Task.FromResult<AlertDelivery?>(ByEmail(AlertChannelOutcome.Delivered));
        }
    }

    [Theory]
    [InlineData(5, 15)]
    [InlineData(60, 90)]
    public Task ANewLogin_ThrottledByTheDeliveryCooldown_IsSentOnceWhenItEnds(int alertCooldown, int deliveryCooldown) => RunAsync(async (store, connection, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.agent_alert_marks (server_id, mark_key, alerted_at) VALUES ($1, 'baseline', $2)", ServerId, DateTime.SpecifyKind(Start.AddDays(-2), DateTimeKind.Unspecified));
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        harness.Settings.CooldownMinutes = alertCooldown;
        var deliverer = new ThrottlingDeliverer(harness, deliveryCooldown);
        harness.Deliverer.Inner = deliverer;
        var evaluator = harness.Build();

        await InsertSampleAsync(connection, "first_bot", "claude-worker", Start, ct);
        await PassAsync(harness, evaluator, store, Start, ct);
        Assert.Contains("first_bot", Assert.Single(deliverer.Sent).Outcome.DetailText, StringComparison.Ordinal);

        await InsertSampleAsync(connection, "second_bot", "claude-worker", Start.AddMinutes(5), ct);
        for (var minute = 5; minute <= 2 * deliveryCooldown + 10; minute += 5)
        {
            await PassAsync(harness, evaluator, store, Start.AddMinutes(minute), ct);
        }

        Assert.Equal(2, deliverer.Sent.Count);
        Assert.Equal(Start.AddMinutes(deliveryCooldown), deliverer.Sent[1].At);
        Assert.Contains("second_bot", deliverer.Sent[1].Outcome.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("first_bot", deliverer.Sent[1].Outcome.DetailText, StringComparison.Ordinal);
    });

    [Theory]
    [InlineData(5, 15)]
    [InlineData(60, 90)]
    public Task AStoredChange_ThrottledByTheDeliveryCooldown_IsSentOnceWhenItEnds(int alertCooldown, int deliveryCooldown) => RunAsync(async (store, connection, ct) =>
    {
        var first = await MarkAsync(store, "first_agent", AgentIdentity.Login, null, ct);
        var second = await MarkAsync(store, "second_agent", AgentIdentity.Login, null, ct);
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        harness.Settings.CooldownMinutes = alertCooldown;
        var deliverer = new ThrottlingDeliverer(harness, deliveryCooldown);
        harness.Deliverer.Inner = deliverer;
        var evaluator = harness.Build();

        await CaptureAsync(connection, first, Start.AddHours(-1), ct, Login);
        await CaptureAsync(connection, second, Start.AddHours(-1), ct, Login);
        await CaptureAsync(connection, first, Start, ct, Login with { ObjectName = "0x02" });
        await PassAsync(harness, evaluator, store, Start, ct);
        Assert.Contains("first_agent", Assert.Single(deliverer.Sent).Outcome.DetailText, StringComparison.Ordinal);

        await CaptureAsync(connection, second, Start.AddMinutes(5), ct, Login with { ObjectName = "0x03" });
        for (var minute = 5; minute <= 2 * deliveryCooldown + 10; minute += 5)
        {
            await PassAsync(harness, evaluator, store, Start.AddMinutes(minute), ct);
        }

        Assert.Equal(2, deliverer.Sent.Count);
        Assert.Equal(Start.AddMinutes(deliveryCooldown), deliverer.Sent[1].At);
        Assert.Contains("second_agent", deliverer.Sent[1].Outcome.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("first_agent", deliverer.Sent[1].Outcome.DetailText, StringComparison.Ordinal);
    });

    private static Task InsertSampleAsync(NpgsqlConnection connection, string login, string program, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.query_snapshots (collection_id, collection_time, server_id, server_name, login_name, program_name) VALUES ($1, $2, $3, $4, $5, $6)",
            CollectionIdGenerator.Next(), DateTime.SpecifyKind(at, DateTimeKind.Unspecified), ServerId, ServerName, login, program);

    [Fact]
    public Task TheTools_MarkListAndUnmark_AndAUserNeedsItsSid() => RunAsync(async (store, _, ct) =>
    {
        var refused = JsonNode.Parse(await DarlingMcpAgentIdentityTools.MarkAsync(store, "svc", AgentIdentity.UserWithoutLogin, null, null, null, "test", ct))!;
        Assert.Equal("invalid", (string?)refused["code"]);

        var marked = JsonNode.Parse(await DarlingMcpAgentIdentityTools.MarkAsync(store, "svc", AgentIdentity.UserWithoutLogin, null, "0x0A0B", "n", "test", ct))!;
        var row = Assert.Single(JsonNode.Parse(await DarlingMcpAgentIdentityTools.ListAsync(store, ct))!["identities"]!.AsArray())!;
        Assert.Equal(("0x0A0B", "test"), ((string?)row["sid"], (string?)row["marked_by"]));

        var id = (long)marked["identity_id"]!;
        Assert.Equal("unmarked", (string?)JsonNode.Parse(await DarlingMcpAgentIdentityTools.UnmarkAsync(store, id, ct))!["status"]);
        Assert.Equal("not_found", (string?)JsonNode.Parse(await DarlingMcpAgentIdentityTools.UnmarkAsync(store, id, ct))!["code"]);
    });
}
