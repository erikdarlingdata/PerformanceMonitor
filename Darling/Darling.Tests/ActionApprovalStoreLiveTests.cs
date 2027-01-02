/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Chat;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// The approval outcome of a Level 3 server action against a live store (#7109, slice 4a): the gate reports it and never refuses for it, a route
/// set to <c>required</c> after the gate makes the agent's write refuse <c>approval_required</c> with nothing run, a chat request needs a press
/// on a route that is off, a route that is off still runs the action, and <see cref="InvestigationRequestStore.NobodyCanApproveAsync"/> follows the
/// #7107 people and grants.
/// </summary>
public sealed class ActionApprovalStoreLiveTests
{
    private const string Admin = "person:alice";
    private static readonly DateTime T0 = new(2026, 10, 18, 12, 0, 0, DateTimeKind.Utc);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static NotificationRoute RouteAt(string approval) =>
        new(1, "*", "", "", "", "", "", Enabled: true) { AgentLevel = 3, ActionApproval = approval };

    private static ServerActionHooks GateHooks(InvestigationRequestStore store, NpgsqlDataSource source, Func<NotificationRoute?> route) => new()
    {
        LoadRoutes = (_, _, _) => Task.FromResult<Func<string, int, AlertSeverityLevel?, NotificationRoute?>>((_, _, _) => route()),
        ReadCredential = (serverId, ct) => store.ReadServerCredentialStateAsync(source, serverId, ct),
    };

    private int _writes;

    private AgentActionHooks WriteHooks(Func<NotificationRoute?> route, Func<CancellationToken, Task>? inFlight = null) => new()
    {
        LoadRoutes = (_, _, _) => Task.FromResult<Func<string, int, AlertSeverityLevel?, NotificationRoute?>>((_, _, _) => route()),
        ReadBefore = async (_, _, token) =>
        {
            if (inFlight is not null)
                await inFlight(token);
            return "{\"reason\":\"old\"}";
        },
        Write = (_, _, _) => { _writes++; return Task.FromResult<string?>("{\"reason\":\"new\"}"); },
    };

    private static ServerActionCall Call(Guid request, Guid claim, string action = ServerActionNames.ForcePlan) =>
        new(action, action, new AgentAction(request, claim, "agent-a", "the plan regressed",
            "[{\"tool\":\"get_query_store_top\",\"arguments\":{},\"key_numbers\":\"12\"}]"),
            new AgentActionTarget(7, "srv-7", null, null));

    private static AgentActionCall WriteCall(Guid request, Guid claim)
    {
        var call = Call(request, claim);
        return new AgentActionCall("force_plan", AgentChangeKinds.PlanForce, call.Action, call.Target);
    }

    private async Task<(Guid Request, Guid Claim)> OpenAndClaimAsync(InvestigationRequestStore store, NpgsqlConnection connection, bool chat, CancellationToken ct)
    {
        var alert = new InvestigationAlert(1, 7, "srv-7", "blocking", "Blocking", T0, Array.Empty<string>(), null, 20, 100, LeaseMinutes: 15, ExpiryMinutes: 240)
        { AutonomyLevel = 3 };
        var opened = await store.OpenOrJoinAsync(alert, ct);
        var claim = await store.ClaimAsync(opened.RequestId!.Value, "agent-a", ct);
        if (chat)
            await ExecAsync(connection, $"UPDATE config.investigation_requests SET trigger_kind = '{InvestigationTriggerKinds.Chat}' WHERE request_id = '{opened.RequestId}'", ct);
        return (opened.RequestId.Value, claim.ClaimId!.Value);
    }

    private static async Task ArmAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT DO NOTHING", ct);
        await ExecAsync(connection,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, remediation_username, remediation_encrypted_password) VALUES (7, 'srv-7', 'host-7', 'svc', 'env:X')", ct);
        await ExecAsync(connection, "INSERT INTO config.config_server_actions (server_id, action, enabled, set_by) VALUES (7, 'force_plan', true, 'test')", ct);
    }

    private async Task<string?> EventsAsync(NpgsqlConnection connection, Guid request, CancellationToken ct) =>
        await ScalarAsync(connection,
            $"SELECT string_agg(event, '|' ORDER BY journal_id) FROM config.investigation_journal WHERE request_id = '{request}' AND event LIKE 'action_%'", ct);

    [Fact]
    public async Task TheGate_ReportsApproval_NeverRefusesForIt_AndAnOffRouteStillRunsTheWrite()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            await ArmAsync(connection, ct);
            var (request, claim) = await OpenAndClaimAsync(store, connection, chat: false, ct);

            var required = await store.AuthorizeServerActionAsync(Call(request, claim), GateHooks(store, source, () => RouteAt(NotificationRouteKinds.ActionApprovalRequired)), ct);
            Assert.Null(required.Refusal);
            Assert.NotNull(required.Permit);
            Assert.True(required.NeedsApproval);
            Assert.False(required.Approval!.SinglePerson);
            Assert.Equal(1, required.Approval.ClaimNo);

            var off = await store.AuthorizeServerActionAsync(Call(request, claim), GateHooks(store, source, () => RouteAt(NotificationRouteKinds.ActionApprovalOff)), ct);
            Assert.Null(off.Refusal);
            Assert.False(off.NeedsApproval);

            /* A gate that reports does not write: no refused row, no action row. */
            Assert.Equal("0", await ScalarAsync(connection, "SELECT count(*) FROM config.investigation_journal WHERE event = 'refused' OR event LIKE 'action_%'", ct));

            /* A route that is off runs the write as it did before approval existed. */
            var result = await store.RunAgentActionAsync(WriteCall(request, claim), WriteHooks(() => RouteAt(NotificationRouteKinds.ActionApprovalOff)), ct);
            Assert.True(result.Done);
            Assert.Equal(1, _writes);
            Assert.Equal("action_called|action_done", await EventsAsync(connection, request, ct));
        });
    }

    [Fact]
    public async Task ARouteSetToRequiredAfterTheGate_MakesTheWriteRefuseApprovalRequired_AndNothingReachesTheServer()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            await ArmAsync(connection, ct);
            var (request, claim) = await OpenAndClaimAsync(store, connection, chat: false, ct);
            var approval = NotificationRouteKinds.ActionApprovalOff;

            var gate = await store.AuthorizeServerActionAsync(Call(request, claim), GateHooks(store, source, () => RouteAt(approval)), ct);
            Assert.False(gate.NeedsApproval);

            /* A person sets the route to required after the gate, before the write's own transaction. */
            var hooks = WriteHooks(() => RouteAt(approval), _ => { approval = NotificationRouteKinds.ActionApprovalRequired; return Task.CompletedTask; });
            var result = await store.RunAgentActionAsync(WriteCall(request, claim), hooks, ct);
            Assert.Equal(AgentActionCodes.ApprovalRequired, result.Refusal?.Reason);
            Assert.NotNull(result.CalledId);
            Assert.Equal(0, _writes);
            Assert.Equal("action_called|action_failed", await EventsAsync(connection, request, ct));
        });
    }

    [Fact]
    public async Task AChatRequest_NeedsAPress_OnARouteThatIsOff_AtTheGate_AndTheWriteRefuses()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            await ArmAsync(connection, ct);
            var (request, claim) = await OpenAndClaimAsync(store, connection, chat: true, ct);
            var off = () => RouteAt(NotificationRouteKinds.ActionApprovalOff);

            var gate = await store.AuthorizeServerActionAsync(Call(request, claim), GateHooks(store, source, off), ct);
            Assert.Null(gate.Refusal);
            Assert.True(gate.NeedsApproval);

            var result = await store.RunAgentActionAsync(WriteCall(request, claim), WriteHooks(off), ct);
            Assert.Equal(AgentActionCodes.ApprovalRequired, result.Refusal?.Reason);
            Assert.Equal(0, _writes);
        });
    }

    [Fact]
    public async Task NobodyCanApprove_FollowsTheMappedPeopleAndTheirGrants()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            await ArmAsync(connection, ct);
            await ExecAsync(connection, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES (8, 'srv-8', 'host-8')", ct);
            const string kind = ServerActionNames.KillSession;

            /* Nobody holds the grant. */
            Assert.True(await store.NobodyCanApproveAsync(7, kind, singlePerson: false, ct));
            /* Single-person approval is the other way to approve: nobody-can-approve is never true then. */
            Assert.False(await store.NobodyCanApproveAsync(7, kind, singlePerson: true, ct));

            var ann = (await PersonDirectory.AddPersonAsync(source, "Ann", Admin, ServerActionSurfaces.Viewer, ct)).PersonId!.Value;
            var grant = (await PersonDirectory.AddGrantAsync(source, ann, 7, null, "approve", [kind], Admin, ServerActionSurfaces.Viewer, ct)).GrantId!.Value;
            /* A grant without an identity is not a mapped person. */
            Assert.True(await store.NobodyCanApproveAsync(7, kind, singlePerson: false, ct));

            var key = DarlingWebSeat.ComputeOwnerKey("https://issuer.example.test", "sub-ann")!;
            Assert.True((await PersonDirectory.AddIdentityAsync(source, ann, "web", key, Admin, ServerActionSurfaces.Web, ct)).Succeeded);
            Assert.False(await store.NobodyCanApproveAsync(7, kind, singlePerson: false, ct));
            Assert.False(await store.NobodyCanApproveAsync(7, kind, singlePerson: true, ct));

            /* The grant is for that server and that kind only. */
            Assert.True(await store.NobodyCanApproveAsync(8, kind, singlePerson: false, ct));
            Assert.True(await store.NobodyCanApproveAsync(7, ServerActionNames.ForcePlan, singlePerson: false, ct));

            /* A disabled person approves nothing, and approves again once enabled. */
            Assert.True((await PersonDirectory.SetPersonEnabledAsync(source, ann, false, Admin, ServerActionSurfaces.Viewer, ct)).Succeeded);
            Assert.True(await store.NobodyCanApproveAsync(7, kind, singlePerson: false, ct));
            Assert.True((await PersonDirectory.SetPersonEnabledAsync(source, ann, true, Admin, ServerActionSurfaces.Viewer, ct)).Succeeded);
            Assert.False(await store.NobodyCanApproveAsync(7, kind, singlePerson: false, ct));

            /* A removed grant leaves nobody. */
            Assert.True((await PersonDirectory.RemoveGrantAsync(source, grant, Admin, ServerActionSurfaces.Viewer, ct)).Succeeded);
            Assert.True(await store.NobodyCanApproveAsync(7, kind, singlePerson: false, ct));

            /* A fleet grant covers every server, and a tag grant covers the servers that carry the tag. */
            Assert.True((await PersonDirectory.AddGrantAsync(source, ann, null, null, "approve", [kind], Admin, ServerActionSurfaces.Viewer, ct)).Succeeded);
            Assert.False(await store.NobodyCanApproveAsync(7, kind, singlePerson: false, ct));
            Assert.False(await store.NobodyCanApproveAsync(8, kind, singlePerson: false, ct));
        });
    }

    [Fact]
    public async Task NobodyCanApprove_ATagGrantCountsOnlyForServersCarryingTheTag()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            await ArmAsync(connection, ct);
            await ExecAsync(connection, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES (8, 'srv-8', 'host-8')", ct);
            var tag = Convert.ToInt32(await ScalarAsync(connection, "INSERT INTO config.server_tags (name) VALUES ('oltp') RETURNING id", ct), CultureInfo.InvariantCulture);
            await ExecAsync(connection, $"INSERT INTO config.server_tag_map (server_id, tag_id) VALUES (7, {tag})", ct);
            var ann = (await PersonDirectory.AddPersonAsync(source, "Ann", Admin, ServerActionSurfaces.Viewer, ct)).PersonId!.Value;
            var key = DarlingWebSeat.ComputeOwnerKey("https://issuer.example.test", "sub-ann")!;
            Assert.True((await PersonDirectory.AddIdentityAsync(source, ann, "web", key, Admin, ServerActionSurfaces.Web, ct)).Succeeded);
            Assert.True((await PersonDirectory.AddGrantAsync(source, ann, null, tag, "approve", [ServerActionNames.KillSession], Admin, ServerActionSurfaces.Viewer, ct)).Succeeded);

            Assert.False(await store.NobodyCanApproveAsync(7, ServerActionNames.KillSession, singlePerson: false, ct));
            Assert.True(await store.NobodyCanApproveAsync(8, ServerActionNames.KillSession, singlePerson: false, ct));
        });
    }

    private static async Task RanAsync(NpgsqlConnection connection, Guid request, string kind, string before, DateTime at, CancellationToken ct,
        int server = 7, string result = "action_done")
    {
        await using var command = new NpgsqlCommand(@"
WITH c AS (
    INSERT INTO config.investigation_journal (event_time, request_id, server_id, event, actor, detail)
    VALUES ($1, $2, $3, 'action_called', 'agent:agent-a', jsonb_build_object('kind', $4::text, 'before', $5::jsonb))
    RETURNING journal_id)
INSERT INTO config.investigation_journal (event_time, request_id, server_id, event, actor, detail)
SELECT $1, $2, $3, $6, 'agent:agent-a', jsonb_build_object('called_id', journal_id) FROM c", connection);
        foreach (var value in new object[] { at, request, server, kind, before, result })
            command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string?> LineAsync(InvestigationRequestStore store, Guid request, string tool, string target, string binding, CancellationToken ct)
    {
        var made = await store.CreateProposalAsync(new ActionProposalDraft(request, 1, "agent-a", tool, 7,
            JsonNode.Parse(target)!.AsObject(), JsonNode.Parse(binding)!.AsObject(), "why"), ct);
        return await store.ProposalRepeatLineAsync(made.ProposalId, ex => Assert.Fail(ex.Message), ct);
    }

    private static string Force(string database, int query, int plan) => $$"""{"database":"{{database}}","query_id":{{query}},"plan_id":{{plan}}}""";

    [Fact]
    public async Task EarlierRuns_CountOnlyChangesToThisTargetOnThisServerInThirtyDays_AndReachTheApprovalAndTheBrief()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            var (request, _) = await OpenAndClaimAsync(store, connection, chat: false, ct);
            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Shop", 42, 1), T0.AddDays(-20), ct);
            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Shop", 42, 2), T0.AddDays(-2), ct);
            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Shop", 43, 1), T0.AddDays(-3), ct);
            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Other", 42, 1), T0.AddDays(-4), ct);
            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Shop", 42, 1), T0.AddDays(-1), ct, server: 8);
            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Shop", 42, 1), T0.AddDays(-1), ct, result: "action_failed");
            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Shop", 42, 1), T0.AddDays(-31), ct);
            await ExecAsync(connection, "INSERT INTO config.investigation_journal (event_time, server_id, event, actor, reason, detail) VALUES (now(), 7, 'refused', 'agent:agent-a', 'dry', '{}')", ct);

            const string expected = "Ran 2 times on this target in the last 30 days, last on 2026-10-16 12:00 UTC.";
            Assert.Equal(expected, await LineAsync(store, request, "force_query_store_plan", Force("Shop", 42, 9), "{}", ct));
            Assert.Null(await LineAsync(store, request, "force_query_store_plan", Force("Shop", 99, 9), "{}", ct));
            Assert.Null(await LineAsync(store, request, "unforce_query_store_plan", Force("Shop", 42, 9), "{}", ct));

            var viewer = await ProposalCommands.ReadAsync(source, null, request, null, McpDataDetail.Full, null, ct);
            var listed = JsonNode.Parse(viewer.ResultJson!)!["proposals"]!.AsArray();
            Assert.Equal(3, listed.Count);
            Assert.Equal(expected, Assert.Single(listed, p => p!["repeat_text"] is not null)!["repeat_text"]!.GetValue<string>());

            var reader = new PgInvestigationBriefSourceReader(source, utcNow: () => T0);
            var json = await new InvestigationBriefComposer(reader, new McpDataDetailSetting(McpDataDetail.Full), DarlingInvestigationBriefTools.Tools, () => T0)
                .ComposeAsync(request, ct);
            var brief = JsonNode.Parse(json!)!;
            var ran = brief["repeated_actions"]!.AsArray();
            Assert.Equal(new[] { "Shop/42/2", "Shop/43/1", "Other/42/1" }, ran.Select(r => $"{r!["database"]}/{r["query_id"]}/{r["runs"]}").ToArray());
            Assert.Contains(brief["read_rules"]!.AsArray(), r => r!.GetValue<string>() == InvestigationBriefComposer.RepeatedActionsRule);
        });
    }

    [Fact]
    public async Task EarlierRuns_EachActionFindsItsOwnTarget_AndAKillCountsTheServer()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            var (request, _) = await OpenAndClaimAsync(store, connection, chat: false, ct);
            var at = T0.AddDays(-1);
            await RanAsync(connection, request, AgentChangeKinds.PlanEvict, """{"plan_handle":"0x01","statements":[{"query_hash":"0xAA"},{"query_hash":"0xAA"},{"query_hash":"0xBB"}]}""", at, ct);
            await RanAsync(connection, request, AgentChangeKinds.ModuleRecompile, """{"database":"Shop","module":"[dbo].[Pay]"}""", at, ct);
            await RanAsync(connection, request, AgentChangeKinds.PlanGuideDrop, """{"database":"Shop","guide":{"name":"g1","statement":"SELECT 1","module_or_batch":null}}""", at, ct);
            await RanAsync(connection, request, AgentChangeKinds.SessionKill, """{"session":{"session_id":51,"login_name":"app","program_name":"etl","database_name":"Shop"}}""", at, ct);
            await RanAsync(connection, request, AgentChangeKinds.SessionKill, """{"session":{"session_id":60,"login_name":"app","application_name":"etl","database":"Shop"}}""", T0.AddDays(-2), ct);
            await RanAsync(connection, request, AgentChangeKinds.SessionKill, """{"session":null}""", T0.AddDays(-3), ct);
            await ExecAsync(connection, $"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, query_hash, plan_handle) VALUES (1, '{T0.AddHours(-1):yyyy-MM-dd HH:mm}', 7, 'srv-7', '0xBB', '0x02')", ct);

            const string once = "Ran 1 time on this target in the last 30 days, last on 2026-10-17 12:00 UTC.";
            Assert.Equal(once, await LineAsync(store, request, "evict_cached_plan", """{"plan_handle":"0x02"}""", "{}", ct));
            Assert.Null(await LineAsync(store, request, "evict_cached_plan", """{"plan_handle":"0x03"}""", "{}", ct));
            Assert.Equal(once, await LineAsync(store, request, "recompile_module", """{"database":"shop","module":"[dbo].[pay]"}""", "{}", ct));
            Assert.Equal(once, await LineAsync(store, request, "drop_plan_guide", """{"database":"Shop","guide_name":"g2"}""", """{"guide":{"name":"g2","statement":"SELECT 1","module_or_batch":null}}""", ct));
            Assert.Equal("3 sessions ended on this server in the last 30 days, last on 2026-10-17 12:00 UTC.",
                await LineAsync(store, request, "kill_session", """{"session_id":77}""", "{}", ct));

            var sources = await new PgInvestigationBriefSourceReader(source, utcNow: () => T0).ReadAsync(request, ct);
            var ran = sources!.RepeatedActions!;
            Assert.Equal(new[] { "0xAA", "0xBB" }, Assert.Single(ran, r => r.Tool == "evict_cached_plan").QueryHashes!.Order());
            Assert.Equal(2, Assert.Single(ran, r => r.Login == "app" && r.Program == "etl" && r.Database == "Shop").Runs);
            Assert.Equal("3 sessions ended on this server in the last 30 days", Assert.Single(ran, r => r.Scope is not null).Scope);

            await ExecAsync(connection, $"UPDATE config.investigation_requests SET practice_of = request_id WHERE request_id = '{request}'", ct);
            Assert.Empty(await store.RepeatedActionsAsync(7, T0.AddDays(-30), ct));
        });
    }

    /* RepeatedActionsSql at 9ae3ac5021, before #14562 read several starts at once. Delete with its test after the next release. */
    private const string OneStartSql = @"
WITH runs AS (
    SELECT c.journal_id, d.event_time AS run_at, c.detail->>'kind' AS kind, c.detail->'before' AS b
    FROM config.investigation_journal AS d
    JOIN config.investigation_journal AS c
      ON c.journal_id = CASE WHEN d.detail->>'called_id' ~ '^[0-9]{1,18}$' THEN (d.detail->>'called_id')::bigint END
    LEFT JOIN config.investigation_requests AS r ON r.request_id = c.request_id
    WHERE d.event = 'action_done'
      AND d.event_time >= $2
      AND d.server_id = $1
      AND c.event = 'action_called'
      AND r.practice_of IS NULL
), kills AS (
    SELECT kind, run_at,
           nullif(coalesce(b->'session'->>'database_name', b->'session'->>'database'), '') AS db,
           nullif(b->'session'->>'login_name', '') AS login,
           nullif(coalesce(b->'session'->>'program_name', b->'session'->>'application_name'), '') AS program
    FROM runs
    WHERE kind = '" + AgentChangeKinds.SessionKill + @"'
), targets AS (
    SELECT kind, run_at, b->>'database' AS db, b->>'query_id' AS item, NULL::text AS guide, NULL::text AS login, NULL::text AS program
    FROM runs
    WHERE kind IN ('" + AgentChangeKinds.PlanForce + "', '" + AgentChangeKinds.PlanUnforce + @"')
      AND b->>'database' IS NOT NULL AND b->>'query_id' IS NOT NULL
    UNION ALL
    SELECT kind, run_at, NULL, hash, NULL, NULL, NULL
    FROM (
        SELECT DISTINCT r.journal_id, r.kind, r.run_at, s.value->>'query_hash' AS hash
        FROM runs AS r
        CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(r.b->'statements') = 'array' THEN r.b->'statements' ELSE '[]'::jsonb END) AS s
        WHERE r.kind = '" + AgentChangeKinds.PlanEvict + @"') AS e
    WHERE hash IS NOT NULL
    UNION ALL
    SELECT kind, run_at, b->>'database', b->>'module', NULL, NULL, NULL
    FROM runs
    WHERE kind = '" + AgentChangeKinds.ModuleRecompile + @"'
      AND b->>'database' IS NOT NULL AND b->>'module' IS NOT NULL
    UNION ALL
    SELECT kind, run_at, b->>'database',
           encode(sha256(convert_to((b->'guide'->>'statement') || chr(31) || coalesce(b->'guide'->>'module_or_batch', ''), 'UTF8')), 'hex'),
           b->'guide'->>'name', NULL, NULL
    FROM runs
    WHERE kind IN ('" + AgentChangeKinds.PlanGuideCreate + "', '" + AgentChangeKinds.PlanGuideDrop + @"')
      AND b->>'database' IS NOT NULL AND b->'guide'->>'statement' IS NOT NULL
    UNION ALL
    SELECT kind, run_at, db, NULL, NULL, login, program
    FROM kills
    WHERE db IS NOT NULL AND login IS NOT NULL AND program IS NOT NULL
    UNION ALL
    SELECT kind, run_at, NULL, NULL, NULL, NULL, NULL
    FROM kills
)
SELECT kind, (array_agg(db ORDER BY run_at DESC))[1], (array_agg(item ORDER BY run_at DESC))[1], (array_agg(guide ORDER BY run_at DESC))[1],
       login, program, count(*)::int, max(run_at) AS last_at
FROM targets
GROUP BY kind, lower(db), lower(item), login, program
ORDER BY last_at DESC, kind, lower(db), lower(item), login, program";

    [Fact]
    public async Task EarlierRuns_ReadForSeveralStarts_ReturnTheRowsOfOneReadPerStart()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            var (request, _) = await OpenAndClaimAsync(store, connection, chat: false, ct);
            var start = T0.AddDays(-5);
            foreach (var at in new[] { start.AddDays(-9), start.AddMicroseconds(-1), start, start.AddMicroseconds(1), T0 })
            {
                await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("Shop", 42, 1), at, ct);
                await RanAsync(connection, request, AgentChangeKinds.PlanUnforce, Force("SHOP", 42, 1), at, ct);
                await RanAsync(connection, request, AgentChangeKinds.PlanForce, """{"database":null,"query_id":42}""", at, ct);
                await RanAsync(connection, request, AgentChangeKinds.PlanEvict, """{"statements":[{"query_hash":"0xAA"},{"query_hash":"0xAA"},{"query_hash":"0xBB"},{"query_hash":null}]}""", at, ct);
                await RanAsync(connection, request, AgentChangeKinds.PlanGuideDrop, """{"database":"Shop","guide":{"name":"g1","statement":"SELECT 1","module_or_batch":null}}""", at, ct);
                await RanAsync(connection, request, AgentChangeKinds.SessionKill, """{"session":{"login_name":"app","program_name":"etl","database_name":"Shop"}}""", at, ct);
                await RanAsync(connection, request, AgentChangeKinds.SessionKill, """{"session":null}""", at, ct);
                await RanAsync(connection, request, AgentChangeKinds.ModuleRecompile, """{"database":"Shop","module":"[dbo].[Pay]"}""", at, ct, server: 8);
            }

            await RanAsync(connection, request, AgentChangeKinds.PlanForce, Force("shop", 42, 1), start.AddDays(1), ct);

            /* Every run, the boundary run, one run only, and none. */
            var starts = new[] { start.AddDays(-20), start, T0, T0.AddDays(1) };
            const string columns = "SELECT kind, db, item, guide, login, program, runs, last_at FROM (";
            var counts = new List<int>();
            for (var i = 0; i < starts.Length; i++)
            {
                var n = i;
                counts.Add(await StoreQueryDifferential.AssertSameRowsAsync(connection,
                    columns + OneStartSql + ") AS q(kind, db, item, guide, login, program, runs, last_at)",
                    c =>
                    {
                        c.Parameters.AddWithValue(7);
                        c.Parameters.AddWithValue(starts[n]);
                    },
                    columns + InvestigationRequestStore.RepeatedActionsSql + ") AS q(kind, db, item, guide, login, program, runs, last_at, start_no) WHERE start_no = $4",
                    c =>
                    {
                        c.Parameters.AddWithValue(7);
                        c.Parameters.AddWithValue(starts.Min());
                        c.Parameters.AddWithValue(starts);
                        c.Parameters.AddWithValue(n + 1L);
                    }, cancellationToken: ct));
            }

            Assert.Equal(new[] { 7, 7, 7, 0 }, counts);
        });
    }

    private sealed class NoticeSends : IInvestigationEventSends
    {
        public List<string> Details { get; } = [];

        public Task<string?> PostEventAsync(int routeId, string url, string payload, string eventId, CancellationToken cancellationToken) =>
            Task.FromResult<string?>(null);

        public Task<IReadOnlyList<string>> SendNoticeAsync(IReadOnlyList<(string Channel, string Destination)> targets, string title,
            string serverName, string currentValue, string detail, CancellationToken cancellationToken)
        {
            Details.Add(detail);
            return Task.FromResult<IReadOnlyList<string>>(["Slack"]);
        }

        public Task<bool> RaiseSelfAlertAsync(Guid requestId, string serverName, int serverId, string shortMessage, string detail, CancellationToken cancellationToken) =>
            Task.FromResult(true);
    }

    private sealed class BotPosts : ISlackBotPosts
    {
        private int _count;

        public Task<SlackPostResult> PostAsync(string channel, string text, IReadOnlyList<object>? blocks, string? threadTs, CancellationToken cancellationToken) =>
            Task.FromResult(new SlackPostResult(true, "1700000000." + (++_count).ToString("D6", CultureInfo.InvariantCulture), channel, null));
    }

    private sealed class WarningLog : ILogger
    {
        public List<string> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
                Warnings.Add(formatter(state, exception));
        }
    }

    /// <summary>Two pending evictions on a server where an eviction already ran, in a store that lost the table their earlier-runs read needs.</summary>
    private async Task<Guid[]> TwoProposalsWhoseRunsCannotBeReadAsync(InvestigationRequestStore store, NpgsqlConnection connection, CancellationToken ct)
    {
        await ArmAsync(connection, ct);
        await ExecAsync(connection, "INSERT INTO config.config_notification_routes (route_id, metric_match, slack_bot_channel, enabled) OVERRIDING SYSTEM VALUE VALUES (1, 'Blocking', 'C07658A1', true) ON CONFLICT DO NOTHING", ct);
        var (request, _) = await OpenAndClaimAsync(store, connection, chat: false, ct);
        await RanAsync(connection, request, AgentChangeKinds.PlanEvict, """{"statements":[{"query_hash":"0xAA"}]}""", T0.AddDays(-1), ct);
        var ids = new List<Guid>();
        foreach (var handle in new[] { "0x01", "0x02" })
        {
            var made = await store.CreateProposalAsync(new ActionProposalDraft(request, 1, "agent-a", "evict_cached_plan", 7,
                new JsonObject { ["plan_handle"] = handle }, [], "why"), ct);
            ids.Add(made.ProposalId);
        }

        await ExecAsync(connection, "ALTER TABLE collect.query_stats RENAME TO query_stats_gone", ct);
        return [.. ids];
    }

    [Fact]
    public async Task AFailedReadOfTheEarlierRuns_StillSendsEveryProposalNotice_AndLogsEachOnce()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            var ids = await TwoProposalsWhoseRunsCannotBeReadAsync(store, connection, ct);
            var sends = new NoticeSends();
            var log = new WarningLog();
            var route = new NotificationRoute(1, "Blocking", "", "https://hooks.example/slack", "", "", "", Enabled: true) { AgentLevel = 3 };
            var delivery = new InvestigationEventDelivery(store, () => [route], sends, null, log, () => T0.AddMinutes(1));

            Assert.Equal(2, (await delivery.RunOnceAsync(ct)).Notices);

            Assert.Equal(2, sends.Details.Count);
            Assert.All(sends.Details, d => Assert.Contains(InvestigationRequestStore.RunsNotReadText, d, StringComparison.Ordinal));
            Assert.All(ids, id => Assert.Single(log.Warnings, w => w.Contains(id.ToString(), StringComparison.OrdinalIgnoreCase)));
        });
    }

    [Fact]
    public async Task AFailedReadOfTheEarlierRuns_StillPostsTheProposalsToTheSlackThread()
    {
        await RunAsync(async (store, connection, source, ct) =>
        {
            await TwoProposalsWhoseRunsCannotBeReadAsync(store, connection, ct);
            var now = T0.AddMinutes(1);
            async Task<int> PendingAsync() => (await store.PendingSlackThreadRowsAsync(SlackThreadPass.PostedEvents, now.AddDays(-7), now.AddMinutes(-10), 100, ct))
                .Count(r => r.Event == ProposalEvents.Created);
            var poster = new SlackThreadPoster(store, new BotPosts(), NullLogger<SlackThreadPoster>.Instance);
            var route = new NotificationRoute(1, "Blocking", "", "", "", "", "", Enabled: true) { SlackBotChannel = "C07658A1" };
            var pass = new SlackThreadPass(store, store, poster, poster.Throttle, () => [route], NullLogger.Instance, McpDataDetail.Full, () => "", () => now);

            Assert.Equal(2, await PendingAsync());
            await pass.RunOnceAsync(ct);
            Assert.Equal(0, await PendingAsync());
        });
    }

    private async Task RunAsync(Func<InvestigationRequestStore, NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the approval live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var store = new InvestigationRequestStore(dataSource, 30, () => T0);
            await body(store, connection, dataSource, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }
}
