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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using Xunit;
using Edit = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpServerAdminTools;

namespace Darling.Tests;

/// <summary>
/// The edit core (#5240) over a stand-in store and probe: field validation, the refused keys, the optimistic token,
/// the credential rules, the audit line and the rule that no secret value reaches an answer. The statements the core
/// really runs are proved against a store in <see cref="ServerEditLiveTests"/>.
/// </summary>
[Collection("darling-owned-secrets")]
public sealed class ServerEditCoreTests : IDisposable
{
    private const string Secret = "Synth-Edit-Pw-1";
    private const string LiteralSecret = "Lit3ral-Sw0rd-Value";

    private readonly DarlingOwnedSet _ownedBefore = DarlingOwnedSecrets.Current;

    public ServerEditCoreTests() => DarlingOwnedSecrets.Set(DarlingOwnedSet.Empty);

    public void Dispose() => DarlingOwnedSecrets.Set(_ownedBefore);

    private static readonly DateTime Stamp = new(2026, 10, 5, 12, 0, 0, 123, DateTimeKind.Unspecified);

    private static Edit.ServerEditRow SqlRow(string host = "alpha-01.example.test", string auth = "sql", string engine = "sqlserver") => new(
        ServerId: 41, Name: "alpha-01", Host: host, Port: 0, Database: null, ReadOnlyIntent: false, Engine: engine,
        Auth: auth, Username: auth == "integrated" ? null : "monitor", EncryptMode: "Mandatory", TrustServerCertificate: false,
        MultiSubnetFailover: false, MonthlyCostUsd: 10m, ModifiedAt: Stamp.AddTicks(7));

    private static readonly Edit.ServerProbe Reachable = (_, _) => Task.FromResult(
        new ConnectionProbeResult(true, 15, 3, "Enterprise", false, false, false, true, null));

    private static Edit.ServerProbe Unreachable(string error) => (_, _) => Task.FromResult(
        new ConnectionProbeResult(false, 0, 0, null, false, false, false, false, error));

    private static readonly Edit.ServerProbe ThrowingProbe =
        (_, _) => throw new InvalidOperationException("the probe must not run for this request");

    private sealed class FakeStore : Edit.IServerEditStore
    {
        public Edit.ServerEditRow? Row { get; set; }
        public List<string> OtherKeys { get; } = [];
        public int Reads { get; private set; }
        public int Writes { get; private set; }
        public List<Edit.EditColumnValue> LastSets { get; private set; } = [];
        public string? LastNewKey { get; private set; }
        public string? LastActualKey { get; private set; }
        public Edit.ServerEditWriteKind WriteResult { get; set; } = Edit.ServerEditWriteKind.Written;

        public Task<Edit.ServerEditRow?> ReadRowAsync(int serverId, CancellationToken cancellationToken)
        {
            Reads++;
            return Task.FromResult(Row);
        }

        public Task<List<string>> LoadOtherStorageKeysAsync(int serverId, CancellationToken cancellationToken) =>
            Task.FromResult(OtherKeys.ToList());

        public List<RegisteredServer> Others { get; } = [];
        public bool OthersCannotBeListed { get; set; }
        public int LastWrittenId { get; private set; }

        public Task<IReadOnlyList<RegisteredServer>> LoadOtherRegistrationsAsync(int serverId, CancellationToken cancellationToken) =>
            OthersCannotBeListed
                ? Task.FromException<IReadOnlyList<RegisteredServer>>(new InvalidOperationException("the store did not answer"))
                : Task.FromResult<IReadOnlyList<RegisteredServer>>(Others.ToList());

        public Task<Edit.ServerEditWrite> WriteAsync(
            int serverId, DateTime expectedModifiedAt, IReadOnlyList<Edit.EditColumnValue> sets, string? newStorageKey, string? actualStorageKey, Edit.HeldCheck? heldCheck, CancellationToken cancellationToken)
        {
            Writes++;
            LastWrittenId = serverId;
            LastSets = sets.ToList();
            LastNewKey = newStorageKey;
            LastActualKey = actualStorageKey;
            return Task.FromResult(new Edit.ServerEditWrite(WriteResult, Stamp.AddSeconds(1)));
        }
    }

    private sealed class CapturingLogger : ILogger
    {
        public List<string> Lines { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add(formatter(state, exception));
    }

    private static Task<string> Run(FakeStore store, string changes, Edit.ServerProbe? probe = null, IPasswordKeyRing? ring = null, ILogger? logger = null) =>
        Edit.EditServerCoreAsync(store, 41, changes, probe ?? ThrowingProbe, ring ?? TestKeyRings.Healthy, logger, CancellationToken.None);

    private static Task<string> RunAsMcp(FakeStore store, string changes, DarlingMcpAddServersPolicy policy, Edit.ServerProbe? probe = null) =>
        Edit.EditServerCoreAsync(store, 41, changes, probe ?? ThrowingProbe, TestKeyRings.Healthy, null, CancellationToken.None, policy: policy);

    [Theory]
    [InlineData("{\"host\":\"other.example.test\",\"trust_server_certificate\":true}")]
    [InlineData("{\"host\":\"other.example.test\",\"encrypt_mode\":\"Optional\"}")]
    [InlineData("{\"trust_server_certificate\":true}")]
    public async Task McpEdit_OfAWindowsServer_ToAnUnverifiedConnection_IsRefusedBeforeTheProbe_AndNothingIsWritten(string changes)
    {
        var store = new FakeStore { Row = SqlRow(auth: "integrated") };

        /* The probe throws if it runs: the screen has to answer first. */
        var answer = await RunAsMcp(store, changes, DarlingMcpAddServersPolicy.Default);

        Assert.Equal("invalid", Status(answer));
        Assert.Contains(DarlingMcpAddServersPolicy.UnverifiedWindowsAuthSetting, answer, StringComparison.Ordinal);
        Assert.Contains("Not saved", answer, StringComparison.Ordinal);
        Assert.DoesNotContain("Not added", answer, StringComparison.Ordinal);
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task McpEdit_SwitchingToWindowsAuth_WithAnUnverifiedConnection_IsRefused()
    {
        var store = new FakeStore { Row = SqlRow() };

        var answer = await RunAsMcp(store, "{\"auth\":\"Windows\",\"trust_server_certificate\":true}", DarlingMcpAddServersPolicy.Default);

        Assert.Equal("invalid", Status(answer));
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task McpEdit_OfAWindowsServer_ToAVerifiedConnection_IsProbedAndSaved()
    {
        var store = new FakeStore { Row = SqlRow(auth: "integrated") };

        var answer = await RunAsMcp(store, "{\"host\":\"other.example.test\"}", DarlingMcpAddServersPolicy.Default, Reachable);

        Assert.Equal("updated", Status(answer));
        Assert.Equal(1, store.Writes);
    }

    [Fact]
    public async Task McpEdit_WithTheOperatorSettingOn_ProbesAnUnverifiedWindowsServer()
    {
        var store = new FakeStore { Row = SqlRow(auth: "integrated") };

        var answer = await RunAsMcp(
            store, "{\"host\":\"other.example.test\",\"trust_server_certificate\":true}",
            new DarlingMcpAddServersPolicy(allowWindowsAuthOverUnverifiedTls: true), Reachable);

        Assert.Equal("updated", Status(answer));
    }

    [Fact]
    public async Task TheWebRoute_PassesNoMcpPolicy_SoTheScreenDoesNotApplyToIt()
    {
        var store = new FakeStore { Row = SqlRow(auth: "integrated") };

        var answer = await Edit.EditServerCoreAsync(
            store, 41, "{\"host\":\"other.example.test\",\"trust_server_certificate\":true}", Reachable, TestKeyRings.Healthy, null, CancellationToken.None);

        Assert.Equal("updated", Status(answer));
    }

    private static string Status(string answer) => JsonNode.Parse(answer)!["status"]!.GetValue<string>();

    [Theory]
    [InlineData("pg1", """{"host":"pg1,pg2"}""", false)]
    [InlineData("pg1,pg2", """{"display_name":"renamed"}""", true)]
    [InlineData("pg1,pg2", """{"host":"pg1,pg2","display_name":"renamed"}""", true)]
    public void AnEdit_HoldsOnlyAChangedPostgresHostToTheCommaRule(string stored, string changes, bool accepted)
    {
        var (plan, error) = Plan(SqlRow(host: stored, engine: "postgres"), changes);

        Assert.Equal(accepted, plan is not null);
        Assert.Equal(accepted ? null : PerformanceMonitor.Darling.Storage.PostgresHostSetting.OneServerMessage, error);
    }

    /* ---------------- parse ---------------- */

    [Theory]
    [InlineData("engine")]
    [InlineData("is_enabled")]
    [InlineData("excluded_databases")]
    [InlineData("xe_session_databases")]
    [InlineData("server_id")]
    [InlineData("capture_plans")]
    [InlineData("alert_delivery_mode_override")]
    [InlineData("plan_force_bot_enabled")]
    [InlineData("remediation_username")]
    [InlineData("remediation_encrypted_password")]
    public async Task ARefusedKey_IsInvalid_AndNothingIsReadOrWritten(string key)
    {
        var store = new FakeStore { Row = SqlRow() };
        var answer = await Run(store, $"{{\"display_name\":\"x\",\"{key}\":1}}");

        Assert.Equal("invalid", Status(answer));
        Assert.Contains(key.StartsWith("remediation_", StringComparison.Ordinal) ? "remediation_*" : key, answer, StringComparison.Ordinal);
        Assert.Contains("cannot be changed here", answer, StringComparison.Ordinal);
        Assert.Equal(0, store.Reads);
        Assert.Equal(0, store.Writes);
    }

    /* #9635: the MCP tool's parse allows the two per-server settings the Viewer's dialog sets. The web route's parse (the default) does not. */
    private static async Task<(string Answer, FakeStore Store)> RunSettings(string changes, Edit.ServerEditRow? row = null)
    {
        var store = new FakeStore { Row = row ?? SqlRow() };
        var (parsed, error) = Edit.ParseEditChanges(changes, allowSettings: true);
        if (error is not null)
        {
            return (JsonSerializer.Serialize(new { status = "invalid", message = error }), store);
        }

        var answer = await Edit.EditServerCoreAsync(store, 41, parsed!, ThrowingProbe, TestKeyRings.Healthy, null, CancellationToken.None);
        return (answer, store);
    }

    [Theory]
    [InlineData("{\"capture_plans\":true}", "capture_plans", true)]
    [InlineData("{\"capture_plans\":false}", "capture_plans", false)]
    [InlineData("{\"alert_delivery_mode_override\":\"PerEvent\"}", "alert_delivery_mode_override", "PerEvent")]
    [InlineData("{\"alert_delivery_mode_override\":\"summary\"}", "alert_delivery_mode_override", "Summary")]
    public async Task ThePerServerSettings_AreWrittenWithTheValuesTheViewerStores_WithNoProbe(string changes, string column, object expected)
    {
        var (answer, store) = await RunSettings(changes);

        Assert.Equal("updated", Status(answer));
        var set = Assert.Single(store.LastSets);
        Assert.Equal(column, set.Column);
        Assert.Equal(expected, set.Value);
        Assert.Contains(column, JsonNode.Parse(answer)!["changed"]!.AsArray().Select(n => n!.GetValue<string>()));
        Assert.False(JsonNode.Parse(answer)!["reconnects"]!.GetValue<bool>());
        Assert.False(JsonNode.Parse(answer)!["tested"]!.GetValue<bool>());
    }

    [Fact]
    public async Task ANullSetting_ClearsTheOverride_AndThePreviousValuesAreReturned()
    {
        var (text, store) = await RunSettings(
            "{\"capture_plans\":null,\"alert_delivery_mode_override\":null}",
            SqlRow() with { CapturePlans = true, AlertDeliveryModeOverride = "PerEvent" });
        var answer = JsonNode.Parse(text)!;

        Assert.Equal("updated", answer["status"]!.GetValue<string>());
        Assert.Equal(2, store.LastSets.Count);
        Assert.All(store.LastSets, set => Assert.Null(set.Value));
        Assert.True(answer["previous"]!["capture_plans"]!.GetValue<bool>());
        Assert.Equal("PerEvent", answer["previous"]!["alert_delivery_mode_override"]!.GetValue<string>());
    }

    [Fact]
    public async Task ASettingEqualToTheStoredValue_IsUnchanged_AndNothingIsWritten()
    {
        var (answer, store) = await RunSettings(
            "{\"capture_plans\":false,\"alert_delivery_mode_override\":\"Summary\"}",
            SqlRow() with { CapturePlans = false, AlertDeliveryModeOverride = "Summary" });

        Assert.Equal("unchanged", Status(answer));
        Assert.Equal(0, store.Writes);
    }

    [Theory]
    [InlineData("{\"capture_plans\":\"yes\"}", "capture_plans must be true, false, or null")]
    [InlineData("{\"capture_plans\":1}", "capture_plans must be true, false, or null")]
    [InlineData("{\"alert_delivery_mode_override\":\"Bogus\"}", "alert_delivery_mode_override must be")]
    [InlineData("{\"alert_delivery_mode_override\":\"1\"}", "alert_delivery_mode_override must be")]
    [InlineData("{\"alert_delivery_mode_override\":true}", "alert_delivery_mode_override must be")]
    public async Task AnInvalidSettingValue_IsRefusedWithAClearMessage_AndNothingIsWritten(string changes, string message)
    {
        var (answer, store) = await RunSettings(changes);

        Assert.Equal("invalid", Status(answer));
        Assert.Contains(message, answer, StringComparison.Ordinal);
        Assert.Equal(0, store.Writes);
    }

    /* #9635: add_servers takes the same two settings, with the values and the refusals edit_server gives. */
    [Theory]
    [InlineData("\"capture_plans\":true", true, null)]
    [InlineData("\"capture_plans\":false", false, null)]
    [InlineData("\"capture_plans\":null", null, null)]
    [InlineData("\"alert_delivery_mode_override\":\"PerEvent\"", null, AlertNotificationMode.PerEvent)]
    [InlineData("\"alert_delivery_mode_override\":\" summary \"", null, AlertNotificationMode.Summary)]
    [InlineData("\"alert_delivery_mode_override\":null", null, null)]
    [InlineData("\"unrelated\":1", null, null)]
    public void AnAddedEntry_CarriesTheTwoSettingsToTheInsert_AndNullWhenItNamesNone(string keys, bool? capture, AlertNotificationMode? delivery)
    {
        var (entries, invalid, whole) = Edit.ParseRequest("[{\"host\":\"sql01\"," + keys + "}]");

        Assert.Null(whole);
        Assert.Empty(invalid);
        var config = Assert.Single(entries).ProbeConfig;
        Assert.Equal(capture, config.CapturePlans);
        Assert.Equal(delivery, config.AlertDeliveryModeOverride);
    }

    [Theory]
    [InlineData("\"capture_plans\":\"yes\"", "capture_plans must be true, false, or null")]
    [InlineData("\"capture_plans\":1", "capture_plans must be true, false, or null")]
    [InlineData("\"alert_delivery_mode_override\":\"Bogus\"", "alert_delivery_mode_override must be")]
    [InlineData("\"alert_delivery_mode_override\":\"1\"", "alert_delivery_mode_override must be")]
    [InlineData("\"alert_delivery_mode_override\":true", "alert_delivery_mode_override must be")]
    public void AnAddedEntryWithAnInvalidSetting_IsRefusedWithTheMessageEditServerGives(string keys, string message)
    {
        var (entries, invalid, whole) = Edit.ParseRequest("[{\"host\":\"sql01\"," + keys + "}]");

        Assert.Null(whole);
        Assert.Empty(entries);
        var refused = Assert.Single(invalid);
        Assert.Equal("invalid", refused.Status);
        Assert.StartsWith(message, refused.Detail, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("excluded_databases")]
    [InlineData("is_enabled")]
    [InlineData("plan_force_bot_enabled")]
    public async Task AKeyStillOnTheRefusedList_StillRefuses_BesideAllowedSettings(string key)
    {
        var (answer, store) = await RunSettings("{\"capture_plans\":true,\"" + key + "\":1}");

        Assert.Equal("invalid", Status(answer));
        Assert.Contains(key, answer, StringComparison.Ordinal);
        Assert.Contains("cannot be changed here", answer, StringComparison.Ordinal);
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public void TheSettingColumns_AreLeftOutOfTheFunctionsColumnList()
    {
        var parameters = Edit.BuildEditFunctionParameters(
            41, Stamp,
            [
                new Edit.EditColumnValue("display_name", "name", NpgsqlDbType.Text, "x"),
                new Edit.EditColumnValue("capture_plans", "capture_plans", NpgsqlDbType.Boolean, true),
            ]);

        Assert.Equal(new[] { "name" }, (string[])parameters[2].Value!);
        Assert.Equal(18, parameters.Count);
    }

    [Fact]
    public void AnUnknownKey_IsRefused_NamingTheEditableKeys_AndNeverEchoingAValue()
    {
        var (changes, error) = Edit.ParseEditChanges("{\"passwrd\":\"" + LiteralSecret + "\"}");

        Assert.Null(changes);
        Assert.Contains("not an editable field", error, StringComparison.Ordinal);
        Assert.Contains("display_name", error, StringComparison.Ordinal);
        Assert.DoesNotContain(LiteralSecret, error, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("not json")]
    [InlineData("[]")]
    [InlineData("{}")]
    [InlineData("{\"display_name\":\"a\",\"display_name\":\"b\"}")]
    [InlineData("{\"port\":70000}")]
    [InlineData("{\"port\":\"abc\"}")]
    [InlineData("{\"host\":\"  \"}")]
    [InlineData("{\"host\":5}")]
    [InlineData("{\"read_only_intent\":\"yes\"}")]
    [InlineData("{\"trust_server_certificate\":1}")]
    [InlineData("{\"multi_subnet_failover\":null}")]
    [InlineData("{\"auth\":\"EntraMFA\"}")]
    [InlineData("{\"auth\":\"\"}")]
    [InlineData("{\"encrypt_mode\":\"Sometimes\"}")]
    [InlineData("{\"monthly_cost_usd\":-1}")]
    [InlineData("{\"monthly_cost_usd\":\"lots\"}")]
    [InlineData("{\"monthly_cost_usd\":\"120,50\"}")] // #7197: a thousands separator was accepted, so this stored 12050
    [InlineData("{\"monthly_cost_usd\":\"$120\"}")]
    [InlineData("{\"expected_modified_at\":\"\"}")]
    public void ABadBody_IsInvalid_BeforeAnyStoreAccess(string json)
    {
        var (changes, error) = Edit.ParseEditChanges(json);

        Assert.Null(changes);
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    [Fact]
    public void AGoodBody_ParsesEveryField_AndLeavesTheUnnamedOnesUntouched()
    {
        var (c, error) = Edit.ParseEditChanges(
            "{\"display_name\":\" Orders \",\"host\":\"b.example.test\",\"port\":\"5433\",\"database\":null,\"read_only_intent\":true," +
            "\"auth\":\"sql\",\"username\":\"u\",\"password\":\"" + Secret + "\",\"encrypt_mode\":\"strict\"," +
            "\"trust_server_certificate\":true,\"multi_subnet_failover\":true,\"monthly_cost_usd\":12.5,\"expected_modified_at\":\"t\"}");

        Assert.Null(error);
        Assert.Equal("Orders", c!.DisplayName);
        Assert.Equal("b.example.test", c.Host);
        Assert.Equal(5433, c.Port);
        Assert.True(c.HasDatabase);
        Assert.Null(c.Database);
        Assert.Equal("sql", c.StoreAuth);
        Assert.Equal("Strict", c.EncryptMode);
        Assert.Equal(12.5m, c.MonthlyCostUsd);

        var (only, _) = Edit.ParseEditChanges("{\"monthly_cost_usd\":1}");
        Assert.False(only!.HasDatabase);
        Assert.False(only.HasUsername);
        Assert.Null(only.Host);
        Assert.Null(only.Port);
    }

    /* ---------------- the SET list ---------------- */

    [Fact]
    public void TheWritableColumns_NeverIncludeAnIdentityOrAnOwnerOnlyColumn()
    {
        var forbidden = new[]
        {
            "server_id", "engine", "is_enabled", "excluded_databases",
            "plan_force_bot_enabled", "remediation_username", "remediation_encrypted_password", "created_at",
        };

        Assert.Empty(Edit.EditColumnOfField.Values.Intersect(forbidden));
        Assert.Equal(20, Edit.EditColumnOfField.Count); // #13213: the Google resource name is the 20th.
    }

    [Fact]
    public void TheFunctionCall_NamesOnlyTheColumnsGiven_PassesTheTokenUnrounded_AndLeavesTheRestNull()
    {
        var token = Stamp.AddTicks(7);
        var parameters = Edit.BuildEditFunctionParameters(
            41, token,
            [
                new Edit.EditColumnValue("display_name", "name", NpgsqlDbType.Text, "x"),
                new Edit.EditColumnValue("password", "encrypted_password", NpgsqlDbType.Text, "blob"),
            ]);

        Assert.Equal(18, parameters.Count);
        Assert.Equal(["name", "encrypted_password"], (string[])parameters[2].Value!);
        Assert.Equal(token, (DateTime)parameters[1].Value!);
        Assert.Equal("x", parameters[3].Value);
        Assert.Equal("blob", parameters[10].Value);
        Assert.Equal(DBNull.Value, parameters[4].Value);
        Assert.DoesNotContain("encrypted_password", Edit.EditFunctionSql, StringComparison.Ordinal);
        Assert.Equal(
            Edit.EditColumnOfField.Values.Except(["capture_plans", "alert_delivery_mode_override", Edit.AzureResourceColumn, Edit.PatroniUrlsColumn, Edit.GoogleResourceColumn]).Order(StringComparer.Ordinal).ToArray(),
            Edit.EditFunctionColumns.Select(c => c.Column).Order(StringComparer.Ordinal).ToArray());
    }

    // #6254: the Query Store replica is a field of how the server is reached, so an edit that changes only it needs the password again.
    [Fact]
    public void AReplicaOnlyEdit_OfASqlServer_NeedsThePassword_AndWithOneSealsItForTheNewReplica()
    {
        var (refusedPlan, refusal) = Plan(SqlRow(), """{"query_store_replica":" replica-a,1433 "}""");
        Assert.Null(refusedPlan);
        Assert.Equal(Edit.EditPasswordNeededText, refusal);

        var (plan, error) = Plan(SqlRow(), """{"query_store_replica":" replica-a,1433 ","password":"not-a-real-password"}""");
        Assert.Null(error);
        Assert.Equal("replica-a,1433", plan!.ProbeConfig!.QueryStoreReplica);
        Assert.Equal("replica-a,1433", plan.Sets.Single(set => set.Column == "query_store_replica").Value);
    }

    [Fact]
    public void ABlankReplica_RemovesIt_AnAbsentOneKeepsIt_AndAPostgresTargetRefusesOne()
    {
        var row = SqlRow() with { QueryStoreReplica = "replica-a" };

        var (cleared, clearError) = Plan(row, """{"query_store_replica":"","password":"not-a-real-password"}""");
        Assert.Null(clearError);
        Assert.Null(cleared!.Sets.Single(set => set.Column == "query_store_replica").Value);

        var (kept, keptError) = Plan(row, """{"display_name":"renamed"}""");
        Assert.Null(keptError);
        Assert.DoesNotContain(kept!.Sets, set => set.Column == "query_store_replica");
        Assert.Equal("replica-a", kept.ProbeConfig!.QueryStoreReplica);

        var (_, postgresError) = Plan(SqlRow(auth: "sql", engine: "postgres"), """{"query_store_replica":"replica-a","password":"not-a-real-password"}""");
        Assert.Equal("query_store_replica is for SQL Server servers only.", postgresError);
    }

    [Fact]
    public void ASetOnAnUnlistedColumn_ThrowsBeforeAnySql()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            Edit.BuildEditFunctionParameters(41, Stamp, [new Edit.EditColumnValue("x", "is_enabled", NpgsqlDbType.Boolean, false)]));
        Assert.Contains("is_enabled", ex.Message, StringComparison.Ordinal);
    }

    /* ---------------- plan: the credential rules ---------------- */

    private static (Edit.ServerEditPlan? Plan, string? Error) Plan(Edit.ServerEditRow row, string json, PasswordKeyStatus? key = null)
    {
        var (changes, error) = Edit.ParseEditChanges(json);
        Assert.Null(error);
        return Edit.PlanEdit(row, changes!, key ?? TestKeyRings.Healthy.Status);
    }

    [Fact]
    public void ANonConnectionEdit_OnASqlRow_NeedsNoSecret_NoProbe_AndNoReconnectForCost()
    {
        var (cost, error) = Plan(SqlRow(), "{\"monthly_cost_usd\":99}");
        Assert.Null(error);
        Assert.Equal(["monthly_cost_usd"], cost!.ChangedFields);
        Assert.False(cost.NeedsProbe);
        Assert.False(cost.Reconnects);
        Assert.DoesNotContain(cost.Sets, s => s.Column == "encrypted_password");

        var (rename, _) = Plan(SqlRow(), "{\"display_name\":\"renamed\"}");
        Assert.False(rename!.NeedsProbe);
        Assert.True(rename.Reconnects, "the worker compares the display name, so a rename reconnects");

        var (patroni, _) = Plan(SqlRow(engine: "postgres"), "{\"patroni_urls\":\"https://pg1:8008\"}");
        Assert.False(patroni!.NeedsProbe);
        Assert.True(patroni.Reconnects);
    }

    [Theory]
    [InlineData("{\"host\":\"beta-01.example.test\"}")]
    [InlineData("{\"database\":\"Orders\"}")]
    [InlineData("{\"read_only_intent\":true}")]
    [InlineData("{\"username\":\"someone-else\"}")]
    [InlineData("{\"encrypt_mode\":\"Strict\"}")]
    [InlineData("{\"trust_server_certificate\":true}")]
    [InlineData("{\"multi_subnet_failover\":true}")]
    public void AConnectionEdit_OnASqlRow_WithoutTheSecret_IsRefused_WithTheDocumentedSentence(string json)
    {
        var (plan, error) = Plan(SqlRow(), json);

        Assert.Null(plan);
        Assert.Equal(Edit.EditPasswordNeededText, error);
    }

    [Fact]
    public void AConnectionEdit_WithTheSecret_IsProbed_AndWritesTheSecretColumn()
    {
        var (plan, error) = Plan(SqlRow(), "{\"host\":\"beta-01.example.test\",\"password\":\"" + Secret + "\"}");

        Assert.Null(error);
        Assert.True(plan!.NeedsProbe);
        Assert.True(plan.Reconnects);
        Assert.True(plan.AddressChanged);
        Assert.Equal(["host", "password"], plan.ChangedFields);
        Assert.Equal(Secret, plan.PlaintextSecret);
    }

    [Fact]
    public void APortOnASqlServerRow_IsRefused_ThePortGoesInTheHost()
    {
        var (plan, error) = Plan(SqlRow(), "{\"port\":1444}");

        Assert.Null(plan);
        Assert.Equal(SqlServerPortAdvice.Refusal, error);
    }

    [Fact]
    public void APortOfZeroOnASqlServerRow_IsAccepted_SoAStoredPortCanBeCleared()
    {
        var (plan, error) = Plan(SqlRow(), "{\"port\":0}");

        Assert.Null(error);
        Assert.NotNull(plan);
    }

    [Fact]
    public void APortOnAPostgresRow_IsAccepted_AndNeedsTheSecret()
    {
        var (needs, needsError) = Plan(SqlRow(engine: "postgres"), "{\"port\":5433}");
        Assert.Null(needs);
        Assert.Equal(Edit.EditPasswordNeededText, needsError);

        var (plan, error) = Plan(SqlRow(engine: "postgres"), "{\"port\":5433,\"password\":\"" + Secret + "\"}");
        Assert.Null(error);
        Assert.Contains("port", plan!.ChangedFields);
    }

    [Fact]
    public void ACaseOnlyEncryptModeChange_IsUnchanged_NotAWriteOrAReconnect()
    {
        var (plan, error) = Plan(SqlRow(), "{\"encrypt_mode\":\"mandatory\"}");

        Assert.Null(error);
        Assert.Empty(plan!.Sets);
        Assert.False(plan.NeedsProbe);
    }

    [Theory]
    [InlineData("integrated")]
    [InlineData("managedidentity")]
    public void ACostOnlyEdit_OnANonSecretAuthRow_DoesNotReconnect(string auth)
    {
        var (plan, error) = Plan(SqlRow(auth: auth), "{\"monthly_cost_usd\":99}");

        Assert.Null(error);
        Assert.Equal(["monthly_cost_usd"], plan!.ChangedFields);
        Assert.False(plan.Reconnects);
    }

    [Fact]
    public void ASwitchFromASecretModeToANonSecretMode_StillReconnects()
    {
        var (plan, error) = Plan(SqlRow(), "{\"auth\":\"Windows\"}");

        Assert.Null(error);
        Assert.True(plan!.Reconnects);
    }

    [Fact]
    public async Task ARefusedKey_IsTruncated_AndARemediationKeyNamesOnlyThePrefix()
    {
        var longKey = new string('k', 60);
        var answer = await Run(new FakeStore { Row = SqlRow() }, "{\"remediation_password_hint_" + longKey + "\":1}");
        Assert.Equal("invalid", Status(answer));
        Assert.Contains("remediation_*", answer, StringComparison.Ordinal);
        Assert.DoesNotContain(longKey, answer, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AConflictInsideTheWrite_CarriesTheCurrentValues_LikeThePreProbeConflict()
    {
        var store = new FakeStore { Row = SqlRow(), WriteResult = Edit.ServerEditWriteKind.Conflict };

        var answer = await Run(store, "{\"monthly_cost_usd\":5}");

        Assert.Equal("conflict", Status(answer));
        var current = JsonNode.Parse(answer)!["current"]!;
        Assert.Equal("alpha-01", current["display_name"]!.GetValue<string>());
        Assert.Equal(Edit.ModifiedAtToken(store.Row!.ModifiedAt), current["modified_at"]!.GetValue<string>());
    }

    [Fact]
    public void AWindowsRow_NeedsNoSecret_ToChangeItsHost_ButIsProbed()
    {
        var (plan, error) = Plan(SqlRow(auth: "integrated"), "{\"host\":\"beta-01.example.test\"}");

        Assert.Null(error);
        Assert.True(plan!.NeedsProbe);
        Assert.DoesNotContain(plan.Sets, s => s.Column == "encrypted_password");
    }

    [Fact]
    public void ASwitchIntoSql_RequiresThePassword_AndASwitchOutClearsTheStoredSecret()
    {
        var (refused, error) = Plan(SqlRow(auth: "integrated"), "{\"auth\":\"SQL\",\"username\":\"u\"}");
        Assert.Null(refused);
        Assert.Contains("needs the password", error, StringComparison.Ordinal);

        var (into, _) = Plan(SqlRow(auth: "integrated"), "{\"auth\":\"SQL\",\"username\":\"u\",\"password\":\"" + Secret + "\"}");
        Assert.Equal(["auth", "username", "password"], into!.ChangedFields);

        var (spRefused, spError) = Plan(SqlRow(), "{\"auth\":\"ServicePrincipal\",\"username\":\"app-id\"}");
        Assert.Null(spRefused);
        Assert.Contains("client secret", spError, StringComparison.Ordinal);

        var (outOf, outError) = Plan(SqlRow(), "{\"auth\":\"Windows\"}");
        Assert.Null(outError);
        var cleared = Assert.Single(outOf!.Sets, s => s.Column == "encrypted_password");
        Assert.Null(cleared.Value);
        Assert.Contains(outOf.Sets, s => s.Column == "username" && s.Value is null);
        Assert.Null(outOf.PlaintextSecret);
    }

    [Fact]
    public void APasswordSentToAWindowsRow_IsIgnored_AsAddIgnoresIt()
    {
        var (plan, error) = Plan(SqlRow(auth: "integrated"), "{\"monthly_cost_usd\":1,\"password\":\"" + Secret + "\"}");

        Assert.Null(error);
        Assert.Null(plan!.PlaintextSecret);
        Assert.DoesNotContain(plan.Sets, s => s.Column == "encrypted_password");
    }

    [Fact]
    public void ALiteralSecret_WhileTheKeyIsNotReady_IsRefused_AsAddRefusesIt_AndTheTextNeverHoldsIt()
    {
        var (plan, error) = Plan(SqlRow(), "{\"host\":\"b.example.test\",\"password\":\"" + LiteralSecret + "\"}", TestKeyRings.NotReady.Status);

        Assert.Null(plan);
        Assert.Equal(Edit.LiteralSecretRefusal(LiteralSecret, TestKeyRings.NotReady.Status, isServicePrincipal: false), error);
        Assert.DoesNotContain(LiteralSecret, error, StringComparison.Ordinal);
    }

    [Fact]
    public void AReferenceToDarlingsOwnSecrets_IsRefused_WithTheEditsSentenceForAReference()
    {
        DarlingOwnedSecrets.Set(new DarlingOwnedSet(Array.Empty<string>(), new[] { "DARLING_CONFIG" }));

        var (plan, error) = Plan(SqlRow(), "{\"host\":\"b.example.test\",\"password\":\"env:DARLING_CONFIG\"}");

        Assert.Null(plan);
        Assert.Equal(Edit.EditReferenceRefusedText, error);
    }

    [Fact]
    public void APostgresRow_CannotLeaveSqlAuth()
    {
        var row = SqlRow() with { Engine = "postgres", Port = 5432 };

        var (plan, error) = Plan(row, "{\"auth\":\"Windows\"}");

        Assert.Null(plan);
        Assert.Contains("PostgreSQL target requires", error, StringComparison.Ordinal);
    }

    [Fact]
    public void ABlankDisplayName_FallsBackToTheHost_AsAddDoes()
    {
        var (plan, _) = Plan(SqlRow(), "{\"display_name\":\"  \"}");

        Assert.Equal("alpha-01.example.test", plan!.NewName);
    }

    /* ---------------- the core ---------------- */

    [Fact]
    public async Task AStaleToken_IsAConflict_WithTheCurrentValues_AndNothingIsWritten()
    {
        var store = new FakeStore { Row = SqlRow() };

        var answer = await Run(store, "{\"monthly_cost_usd\":5,\"expected_modified_at\":\"2026-10-05T11:00:00.0000000\"}");

        Assert.Equal("conflict", Status(answer));
        Assert.Equal("alpha-01", JsonNode.Parse(answer)!["current"]!["display_name"]!.GetValue<string>());
        Assert.Equal(Edit.ModifiedAtToken(store.Row!.ModifiedAt), JsonNode.Parse(answer)!["current"]!["modified_at"]!.GetValue<string>());
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task TheCurrentToken_KeepsMicroseconds_AndIsAccepted()
    {
        var store = new FakeStore { Row = SqlRow() };
        var token = Edit.ModifiedAtToken(store.Row!.ModifiedAt);
        Assert.EndsWith("1230007", token, StringComparison.Ordinal);

        var answer = await Run(store, $"{{\"monthly_cost_usd\":5,\"expected_modified_at\":\"{token}\"}}");

        Assert.Equal("updated", Status(answer));
        Assert.Equal(1, store.Writes);
    }

    [Fact]
    public async Task ARequestEqualToTheStoredValues_IsUnchanged_WithZeroWrites_AndNoProbe()
    {
        var store = new FakeStore { Row = SqlRow() };

        var answer = await Run(store, "{\"monthly_cost_usd\":10,\"host\":\"alpha-01.example.test\"}");

        Assert.Equal("unchanged", Status(answer));
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task AMissingRow_IsNotFound()
    {
        var answer = await Run(new FakeStore { Row = null }, "{\"monthly_cost_usd\":5}");

        Assert.Equal("not_found", Status(answer));
    }

    [Fact]
    public async Task AnAddressAnotherServerHolds_Collides_AsOccupied_BeforeTheProbe()
    {
        var store = new FakeStore { Row = SqlRow() };
        store.OtherKeys.Add("BETA-01.example.test");

        var answer = await Run(store, "{\"host\":\"beta-01.example.test\",\"password\":\"" + Secret + "\"}");

        Assert.Equal("collides", Status(answer));
        Assert.Equal("occupied", JsonNode.Parse(answer)!["reason"]!.GetValue<string>());
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task AProbeThatLandsInADatabaseAnotherServerCovers_Collides_AndNothingIsWritten()
    {
        var store = new FakeStore { Row = SqlRow() };
        store.OtherKeys.Add("alpha-01.example.test:Covered");
        Edit.ServerProbe lands = (_, _) => Task.FromResult(new ConnectionProbeResult(
            true, 15, 3, "Enterprise", false, false, false, true, null, ConnectedDatabase: "Covered"));

        var answer = await Run(store, "{\"read_only_intent\":false,\"database\":\"Wrong\",\"password\":\"" + Secret + "\"}", lands);

        Assert.Equal("collides", Status(answer));
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task AFailedProbe_IsConnectionFailed_NothingIsWritten_AndTheSecretIsRedactedFromTheDetail()
    {
        var store = new FakeStore { Row = SqlRow() };

        var answer = await Run(store, "{\"host\":\"b.example.test\",\"password\":\"" + Secret + "\"}", Unreachable("login failed for " + Secret));

        Assert.Equal("connection_failed", Status(answer));
        Assert.DoesNotContain(Secret, answer, StringComparison.Ordinal);
        Assert.Equal(0, store.Writes);
    }

    [Theory]
    [InlineData(0, "updated")]
    [InlineData(1, "not_found")]
    [InlineData(2, "conflict")]
    [InlineData(3, "collides")]
    public async Task TheStoresWriteVerdict_IsTheAnswer(int verdict, string expected)
    {
        var store = new FakeStore { Row = SqlRow(), WriteResult = (Edit.ServerEditWriteKind)verdict };

        var answer = await Run(store, "{\"monthly_cost_usd\":5}");

        Assert.Equal(expected, Status(answer));
    }

    [Fact]
    public async Task AnUpdated_NamesWhatChanged_TheToken_AndTheOneTimeAddressSentence()
    {
        var store = new FakeStore { Row = SqlRow() };

        var answer = JsonNode.Parse(await Run(store, "{\"host\":\"b.example.test\",\"display_name\":\"Beta\",\"password\":\"" + Secret + "\"}", Reachable))!;

        Assert.Equal("updated", answer["status"]!.GetValue<string>());
        Assert.Equal(41, answer["server_id"]!.GetValue<int>());
        Assert.Equal(["display_name", "host", "password"], answer["changed"]!.AsArray().Select(n => n!.GetValue<string>()).ToArray());
        Assert.True(answer["reconnects"]!.GetValue<bool>());
        Assert.True(answer["tested"]!.GetValue<bool>());
        Assert.Equal(Edit.ModifiedAtToken(Stamp.AddSeconds(1)), answer["modified_at"]!.GetValue<string>());
        Assert.Contains("keeps its id and history", answer["note"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal("b.example.test", store.LastNewKey);

        var costOnly = JsonNode.Parse(await Run(new FakeStore { Row = SqlRow() }, "{\"monthly_cost_usd\":5}"))!;
        Assert.DoesNotContain("keeps its id", costOnly["note"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.False(costOnly["tested"]!.GetValue<bool>());
        Assert.False(costOnly["reconnects"]!.GetValue<bool>());
    }

    [Fact]
    public async Task TheColumnsWritten_AreExactlyTheChangedOnes_NeverAnIdentityOrOwnerColumn()
    {
        var store = new FakeStore { Row = SqlRow(engine: "postgres") };

        await Run(store, "{\"host\":\"b.example.test\",\"port\":1444,\"database\":\"D\",\"read_only_intent\":true,\"monthly_cost_usd\":3," +
                         "\"encrypt_mode\":\"Strict\",\"trust_server_certificate\":true,\"multi_subnet_failover\":true,\"username\":\"u2\"," +
                         "\"display_name\":\"n\",\"password\":\"" + Secret + "\"}", Reachable);

        var columns = store.LastSets.Select(s => s.Column).OrderBy(c => c, StringComparer.Ordinal).ToArray();
        Assert.Equal(
            ["database", "encrypt_mode", "encrypted_password", "host", "monthly_cost_usd", "multi_subnet_failover", "name", "port",
             "read_only_intent", "trust_server_certificate", "username"],
            columns);
        var listed = (string[])Edit.BuildEditFunctionParameters(41, Stamp, store.LastSets)[2].Value!;
        foreach (var banned in new[] { "server_id", "engine", "is_enabled", "excluded_databases", "remediation_username", "remediation_encrypted_password", "plan_force_bot_enabled", "capture_plans" })
        {
            Assert.DoesNotContain(banned, listed);
        }
    }

    [Fact]
    public async Task TheStoredSecret_IsTheProtectedForm_NotThePlaintextForm()
    {
        var store = new FakeStore { Row = SqlRow() };

        await Run(store, "{\"host\":\"b.example.test\",\"password\":\"" + Secret + "\"}", Reachable);

        var stored = Assert.Single(store.LastSets, s => s.Column == "encrypted_password");
        /* Sealed for the connection the row has after the edit: the new host, everything else as the row held it. */
        var row = SqlRow();
        var binding = PasswordBinding.ForServer(ServerConnectionIdentity.FromStoredColumns(
            "b.example.test", row.Port, row.Engine, row.Database, row.ReadOnlyIntent, row.Auth, row.Username, row.EncryptMode,
            row.TrustServerCertificate, row.MultiSubnetFailover, null));
        Assert.Equal(Secret, TestKeyRings.Healthy.Open((string)stored.Value!, binding));
        Assert.NotEqual(Secret, stored.Value);
        var movedAgain = PasswordBinding.ForServer(ServerConnectionIdentity.FromStoredColumns(
            row.Host, row.Port, row.Engine, row.Database, row.ReadOnlyIntent, row.Auth, row.Username, row.EncryptMode,
            row.TrustServerCertificate, row.MultiSubnetFailover, null));
        Assert.Throws<PasswordSealException>(() => { _ = TestKeyRings.Healthy.Open((string)stored.Value!, movedAgain); });
    }

    [Fact]
    public async Task NoAnswerAndNoLogLine_ForAnyStatus_HoldsTheSubmittedSecret()
    {
        var logger = new CapturingLogger();
        var answers = new List<string>();
        var secretBody = "\"password\":\"" + Secret + "\"";

        answers.Add(await Run(new FakeStore { Row = SqlRow() }, "{\"host\":\"b.example.test\"," + secretBody + "}", Reachable, logger: logger));
        answers.Add(await Run(new FakeStore { Row = SqlRow() }, "{\"host\":\"b.example.test\"," + secretBody + ",\"expected_modified_at\":\"stale\"}", Reachable, logger: logger));
        answers.Add(await Run(new FakeStore { Row = SqlRow() }, "{\"host\":\"b.example.test\"," + secretBody + "}", Unreachable("bad " + Secret), logger: logger));
        answers.Add(await Run(new FakeStore { Row = null }, "{\"host\":\"b.example.test\"," + secretBody + "}", Reachable, logger: logger));
        answers.Add(await Run(new FakeStore { Row = SqlRow(), OtherKeys = { "b.example.test" } }, "{\"host\":\"b.example.test\"," + secretBody + "}", Reachable, logger: logger));
        answers.Add(await Run(new FakeStore { Row = SqlRow() }, "{\"engine\":\"postgres\"," + secretBody + "}", Reachable, logger: logger));
        answers.Add(await Run(new FakeStore { Row = SqlRow() }, "{\"passwrd\":\"" + Secret + "\"}", Reachable, logger: logger));
        answers.Add(await Run(new FakeStore { Row = SqlRow(), WriteResult = Edit.ServerEditWriteKind.Conflict }, "{\"host\":\"b.example.test\"," + secretBody + "}", Reachable, logger: logger));
        answers.Add(await Run(new FakeStore { Row = SqlRow() }, "{\"host\":\"b.example.test\",\"password\":\"" + LiteralSecret + "\"}", Reachable, ring: TestKeyRings.NotReady, logger: logger));

        Assert.Equal(9, answers.Count);
        Assert.All(answers, a =>
        {
            Assert.DoesNotContain(Secret, a, StringComparison.Ordinal);
            Assert.DoesNotContain(LiteralSecret, a, StringComparison.Ordinal);
        });
        Assert.All(logger.Lines, l =>
        {
            Assert.DoesNotContain(Secret, l, StringComparison.Ordinal);
            Assert.DoesNotContain("SYNTH_EDIT_SECRET_REF", l, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task TheAuditLine_NamesTheIdAndTheFieldNames_NeverAValue()
    {
        var logger = new CapturingLogger();
        var store = new FakeStore { Row = SqlRow() };

        await Run(store, "{\"display_name\":\"Distinct-New-Name\",\"host\":\"distinct-new-host.example.test\",\"password\":\"" + Secret + "\"}", Reachable, logger: logger);

        var line = Assert.Single(logger.Lines);
        Assert.Contains("41", line, StringComparison.Ordinal);
        Assert.Contains("display_name,host,password", line, StringComparison.Ordinal);
        Assert.DoesNotContain("Distinct-New-Name", line, StringComparison.Ordinal);
        Assert.DoesNotContain("distinct-new-host", line, StringComparison.Ordinal);
        Assert.DoesNotContain("SYNTH_EDIT_SECRET_REF", line, StringComparison.Ordinal);

        var quiet = new CapturingLogger();
        await Run(new FakeStore { Row = SqlRow() }, "{\"monthly_cost_usd\":10}", logger: quiet);
        await Run(new FakeStore { Row = SqlRow(), WriteResult = Edit.ServerEditWriteKind.Conflict }, "{\"monthly_cost_usd\":11}", logger: quiet);
        Assert.Empty(quiet.Lines);
    }

    /* ---------------- a move of host or port asks for the password BEFORE any connection test (#5240) ---------------- */

    [Theory]
    [InlineData("sql", "sqlserver", "{\"host\":\"beta-01.example.test\"}")]
    [InlineData("serviceprincipal", "sqlserver", "{\"host\":\"beta-01.example.test\"}")]
    [InlineData("sql", "postgres", "{\"port\":5433}")]
    [InlineData("sql", "postgres", "{\"host\":\"beta-01.example.test\"}")]
    public async Task AMoveOfHostOrPort_OnASecretRow_AsksForThePasswordBeforeTheTest_WithNoProbeAndNoWrite(string auth, string engine, string changes)
    {
        var probed = 0;
        Edit.ServerProbe counting = (config, ct) =>
        {
            probed++;
            return Reachable(config, ct);
        };
        var store = new FakeStore { Row = SqlRow(auth: auth, engine: engine) };

        var answer = JsonNode.Parse(await Run(store, changes, counting))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Equal(Edit.EditPasswordNeededText, answer["message"]!.GetValue<string>());
        // #6455: the refusal is about the move, not only the password: it names the host and port and why the password is needed.
        var message = answer["message"]!.GetValue<string>();
        Assert.Contains("host", message, StringComparison.Ordinal);
        Assert.Contains("port", message, StringComparison.Ordinal);
        Assert.Contains("only ever sent to the server it was saved for", message, StringComparison.Ordinal);
        Assert.Equal(0, probed);
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task AMoveOfHost_WithThePassword_TestsWithTheNewOne_AndSavesIt()
    {
        string? testedWith = null;
        Edit.ServerProbe capturing = (config, ct) =>
        {
            testedWith = config.Password;
            return Reachable(config, ct);
        };
        var store = new FakeStore { Row = SqlRow() };

        var answer = await Run(store, "{\"host\":\"beta-01.example.test\",\"password\":\"" + Secret + "\"}", capturing);

        Assert.Equal("updated", Status(answer));
        Assert.Equal(Secret, testedWith);
        Assert.Contains(store.LastSets, s => s.Column == "encrypted_password");
    }

    [Fact]
    public async Task AStoreThatRefusesAMoveWithoutASecret_GivesTheSameAnswerThePlanGives()
    {
        var store = new FakeStore { Row = SqlRow(), WriteResult = Edit.ServerEditWriteKind.PasswordNeeded };

        var answer = JsonNode.Parse(await Run(store, "{\"monthly_cost_usd\":5}"))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Equal(Edit.EditPasswordNeededText, answer["message"]!.GetValue<string>());
    }

    [Fact]
    public async Task AStoreThatRefusesAReferenceAsThePassword_GivesTheOneSentenceForIt()
    {
        var store = new FakeStore { Row = SqlRow(), WriteResult = Edit.ServerEditWriteKind.ReferenceRefused };

        var answer = JsonNode.Parse(await Run(store, "{\"monthly_cost_usd\":5}"))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Equal(Edit.EditReferenceRefusedText, answer["message"]!.GetValue<string>());
        Assert.NotEqual(ServerConnectionRule.ReferenceRefusedText, answer["message"]!.GetValue<string>());
    }

    [Theory]
    [InlineData("sqlserver", "{\"patroni_urls\":\"https://pg1:8008\"}", PatroniUrlsSetting.NeedsPostgresMessage)]
    [InlineData("postgres", "{\"patroni_urls\":\"https://pg1:8008/patroni\"}", PatroniUrlsSetting.InvalidMessage)]
    [InlineData("postgres", "{\"patroni_urls\":5}", "patroni_urls must be text, or null to remove it.")]
    public async Task APatroniValueTheRulesRefuse_IsInvalid_AndNothingIsWritten(string engine, string changes, string message)
    {
        var store = new FakeStore { Row = SqlRow(engine: engine) };

        var answer = JsonNode.Parse(await Run(store, changes))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Equal(message, answer["message"]!.GetValue<string>());
    }

    [Fact]
    public async Task AStoreThatRefusesAnAzureResourceId_GivesTheAppsOwnRefusalText()
    {
        var store = new FakeStore { Row = SqlRow(), WriteResult = Edit.ServerEditWriteKind.AzureResourceRefused };

        var answer = JsonNode.Parse(await Run(store, "{\"monthly_cost_usd\":5}"))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Equal(AzureResourceSettings.InvalidResourceIdMessage, answer["message"]!.GetValue<string>());
    }

    [Fact]
    public async Task AStoreThatKeepsARemediationLoginOnAMove_GivesTheOneSentenceForIt()
    {
        var store = new FakeStore { Row = SqlRow(), WriteResult = Edit.ServerEditWriteKind.RemediationKept };

        var answer = JsonNode.Parse(await Run(store, "{\"monthly_cost_usd\":5}"))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Equal("This server has a remediation, hypothetical-index or PgBouncer login stored. Change how it is reached on the service host, in the configuration file or with --add-server.", answer["message"]!.GetValue<string>());
        Assert.Equal(Edit.EditRemediationKeptText, answer["message"]!.GetValue<string>());
    }

    /* #6352: a changed host is never a named pipe, an admin connection or a path; an unchanged one stays editable. */
    [Theory]
    [InlineData("np:beta-01.example.test")]
    [InlineData("admin:beta-01.example.test")]
    [InlineData("\\\\beta-01.example.test\\pipe\\sql\\query")]
    [InlineData("//beta-01.example.test/pipe/sql/query")]
    public async Task AnEditThatMovesTheHostToAPipeOrAdminOrPath_IsRefusedBeforeTheProbe_AndNothingIsWritten(string host)
    {
        var store = new FakeStore { Row = SqlRow() };
        var changes = new JsonObject { ["host"] = host, ["password"] = Secret }.ToJsonString();

        var answer = JsonNode.Parse(await Run(store, changes))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Contains("is not accepted", answer["message"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public async Task ARowSavedWithAPipeHostBeforeTheRule_StaysEditableWhileItsHostIsLeftAlone()
    {
        var store = new FakeStore { Row = SqlRow(host: "np:legacy-host.example.test") };

        var answer = JsonNode.Parse(await Run(store, "{\"host\":\"np:legacy-host.example.test\",\"display_name\":\"renamed\"}"))!;

        Assert.Equal("updated", answer["status"]!.GetValue<string>());
        Assert.Equal(1, store.Writes);
    }

    [Fact]
    public async Task AnEditThatMovesAnUnrecognisedEngineRowToAPipeHost_IsRefused_BecauseThatRowIsSqlServer()
    {
        // A darling.json seed stores the engine as written; "mssql" is read as SQL Server everywhere else.
        var store = new FakeStore { Row = SqlRow(engine: "mssql") };

        var answer = JsonNode.Parse(await Run(store, new JsonObject { ["host"] = "np:attacker.example.test", ["password"] = Secret }.ToJsonString()))!;

        Assert.Equal("invalid", answer["status"]!.GetValue<string>());
        Assert.Contains("is not accepted", answer["message"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(0, store.Writes);
    }

    [Fact]
    public void AnUnrecognisedEngineRow_IsNotHeldToThePostgreSqlSqlAuthRule()
    {
        var (plan, error) = Plan(SqlRow(auth: "integrated", engine: "mssql"), "{\"display_name\":\"renamed\"}");

        Assert.Null(error);
        Assert.NotNull(plan);
    }

    /// <summary>
    /// #9693: a storage name another registration has as its display name answers for both of them, and an edit refuses a
    /// name that answers for two. The printed undo names the edited server by its id, so the name it prints picks that one
    /// server, and running the undo writes to it.
    /// </summary>
    [Fact]
    public async Task TheUndoOfAServerWhoseStorageNameAnotherRegistrationHasAsItsDisplayName_NamesItsId_AndEditsThatServer()
    {
        const string edit = """{"monthly_cost_usd": 25}""";
        var row = SqlRow();
        var key = JsonNode.Parse(await Run(new FakeStore { Row = row }, edit))!["server"]!.GetValue<string>();
        var store = new FakeStore { Row = row };
        store.Others.Add(new RegisteredServer(42, "beta-01.example.test", key));

        var answer = JsonNode.Parse(await Run(store, edit))!;

        Assert.Equal("updated", answer["status"]!.GetValue<string>());
        var undo = answer["undo"]!["arguments"]!;
        var undoName = undo["server_name"]!.GetValue<string>();
        Assert.Equal("id:41", undoName);

        // The registry as the edit left it: the storage name answers for both, the printed name for the edited one.
        List<RegisteredServer> registry = [new RegisteredServer(41, key, row.Name), .. store.Others];
        Assert.Equal(2, Edit.ResolveForEdit(registry, key).Candidates.Count);
        var picked = Assert.Single(Edit.ResolveForEdit(registry, undoName).Candidates);
        Assert.Equal(41, picked.ServerId);

        // The printed undo, run against the row as the edit left it.
        store.Row = row with { MonthlyCostUsd = 25m, ModifiedAt = Stamp.AddSeconds(1) };
        var undone = await Edit.EditServerCoreAsync(
            store, picked.ServerId, undo["changes_json"]!.GetValue<string>(), ThrowingProbe, TestKeyRings.Healthy, null, CancellationToken.None);

        Assert.Equal("updated", Status(undone));
        Assert.Equal(2, store.Writes);
        Assert.Equal(41, store.LastWrittenId);
        var cost = Assert.Single(store.LastSets);
        Assert.Equal("monthly_cost_usd", cost.Column);
        Assert.Equal(row.MonthlyCostUsd, cost.Value);
    }

    /// <summary>#9693: a storage name no other registration answers to is the name the undo prints.</summary>
    [Fact]
    public async Task TheUndoOfAServerWhoseStorageNameNoOtherRegistrationAnswersTo_NamesTheStorageName()
    {
        var store = new FakeStore { Row = SqlRow() };
        store.Others.Add(new RegisteredServer(42, "beta-01.example.test", "Beta"));

        var answer = JsonNode.Parse(await Run(store, """{"monthly_cost_usd": 25}"""))!;

        Assert.Equal(answer["server"]!.GetValue<string>(), answer["undo"]!["arguments"]!["server_name"]!.GetValue<string>());
    }

    /// <summary>
    /// #9693: the edit is committed before the other registrations are read for the undo. A read that fails leaves the
    /// answer an update, and the undo names the server by its id.
    /// </summary>
    [Fact]
    public async Task AnEditWhoseOtherRegistrationsCannotBeListed_StillAnswersUpdated_AndItsUndoNamesTheId()
    {
        var store = new FakeStore { Row = SqlRow(), OthersCannotBeListed = true };

        var answer = JsonNode.Parse(await Run(store, """{"monthly_cost_usd": 25}"""))!;

        Assert.Equal("updated", answer["status"]!.GetValue<string>());
        Assert.Equal(1, store.Writes);
        Assert.Equal("id:41", answer["undo"]!["arguments"]!["server_name"]!.GetValue<string>());
    }
}
