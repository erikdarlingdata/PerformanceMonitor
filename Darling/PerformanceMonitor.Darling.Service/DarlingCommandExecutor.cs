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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Claims one <c>config.config_command</c> row at a time (<c>FOR UPDATE SKIP LOCKED</c>, so services sharing a store
/// never grab the same row), executes it and reports the outcome on the row. A bad command is reported <c>failed</c>,
/// never thrown. Desired-state commands only write <c>config.*</c>. <c>snapshot_now</c>/<c>analyze_now</c> go to
/// <see cref="IDarlingCommandHost"/>.
/// </summary>
public sealed class DarlingCommandExecutor
{
    /// <summary>
    /// The atomic claim: marks the oldest <c>pending</c> row <c>in_progress</c> and returns it, with
    /// <c>FOR UPDATE SKIP LOCKED</c> in the sub-select so concurrent services never claim the same row.
    /// </summary>
    public const string ClaimCommandSql = @"
WITH expired AS (
    UPDATE config.config_command
    SET status = 'failed',
        completed_at = now() AT TIME ZONE 'UTC',
        result_status = $3::text,
        result_json = jsonb_build_object('success', false, 'error', $3::text),
        args_json = NULL
    WHERE status = 'pending'
      AND created_at < (now() AT TIME ZONE 'UTC') - $2
    RETURNING command_id
)
UPDATE config.config_command
SET status = 'in_progress',
    claimed_at = now() AT TIME ZONE 'UTC',
    service_instance = $1
WHERE command_id = (
    SELECT command_id
    FROM config.config_command
    WHERE status = 'pending'
      AND created_at >= (now() AT TIME ZONE 'UTC') - $2
    ORDER BY command_id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING command_id, command_type, target_server_id, args_json, requested_by";

    /// <summary>
    /// How long a <c>pending</c> command stays runnable (#6247). An older unclaimed command is failed, never run:
    /// a pause, purge or undo that fires days later acts on a request the person gave up on. Age is measured on
    /// the store's clock, and applies to every <c>config_command</c> row.
    /// </summary>
    public const int CommandLifetimeMinutes = 15;

    /// <summary>The same lifetime as the interval the claim statement binds as <c>$2</c>.</summary>
    public static readonly TimeSpan CommandLifetime = TimeSpan.FromMinutes(CommandLifetimeMinutes);

    /// <summary>
    /// The error text an expired command is failed with (bound as <c>$3</c> of <see cref="ClaimCommandSql"/>), shown
    /// as-is wherever the command's result is read.
    /// </summary>
    public static readonly string ExpiredErrorText =
        FormattableString.Invariant($"expired: the service did not pick this up within {CommandLifetimeMinutes} minutes of the request");

    /// <summary>
    /// Writes the terminal outcome on the claimed row. $1 command_id, $2 status, $3 result_status, $4 result_json.
    /// Nulls <c>args_json</c> (#1262): <c>test_connect</c> args carry an inline credential blob.
    /// <see cref="ReclaimStaleCommandsSql"/> scrubs it the same way. result_json never holds a secret.
    /// </summary>
    internal const string ReportCommandSql = @"
UPDATE config.config_command
SET status = $2,
    completed_at = now() AT TIME ZONE 'UTC',
    result_status = $3,
    result_json = $4,
    args_json = NULL
WHERE command_id = $1";

    /// <summary>
    /// The stale-command reaper (#1262): fails a command left <c>in_progress</c> past the timeout ($1, a PG interval)
    /// and nulls its <c>args_json</c>. It never re-queues: <c>snapshot_now</c> is not idempotent, and a command that
    /// crashed the service would crash it again. <see cref="StaleCommandTimeout"/> is wide enough for a slow live
    /// command.
    /// </summary>
    public const string ReclaimStaleCommandsSql = @"
UPDATE config.config_command
SET status = 'failed',
    completed_at = now() AT TIME ZONE 'UTC',
    result_status = 'reclaimed (service restart or timeout)',
    result_json = '{""success"": false, ""error"": ""command reclaimed: the claiming service did not report a result within the stale-command timeout (a service restart or a crash mid-command)""}'::jsonb,
    args_json = NULL
WHERE status = 'in_progress'
  AND claimed_at < (now() AT TIME ZONE 'UTC') - $1";

    /// <summary>
    /// The stale-command reaper timeout. It is a wide margin over the slowest command (<c>test_connect</c> is bounded
    /// by the connect timeout, <c>analyze_now</c> self-caps at 120s), so only an abandoned command is reclaimed.
    /// <c>purge_now</c> answers at once since #4825. Hardcoded, not a config knob.
    /// </summary>
    public static readonly TimeSpan StaleCommandTimeout = TimeSpan.FromMinutes(5);

    private static readonly JsonSerializerOptions s_jsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
    };

    private readonly NpgsqlDataSource _postgres;
    private readonly IDarlingCommandHost _host;
    private readonly string _serviceInstance;
    private readonly ILogger? _logger;

    private readonly PerformanceMonitor.Common.McpDataDetail _dataDetail;
    private readonly Func<string>? _webBaseUrl;
    private readonly NpgsqlDataSource? _customAlertStore;
    private readonly PostgresConfig? _postgresConfig;
    private readonly PersonalTokenCommands _personalTokens;

    /// <param name="dataDetail">#7109: the <c>mcp.dataDetail</c> level the proposal commands' statement text follows (full unless told).</param>
    /// <param name="webBaseUrl">#7109: the web dashboard's public base URL (empty for no links), read per proposal command.</param>
    /// <param name="customAlertStore">#12805: the restricted login's pool that custom alert rules are read with. Null when this deployment has none.</param>
    public DarlingCommandExecutor(NpgsqlDataSource postgres, IDarlingCommandHost host, string serviceInstance, ILogger? logger = null,
        PerformanceMonitor.Common.McpDataDetail dataDetail = PerformanceMonitor.Common.McpDataDetail.Full, Func<string>? webBaseUrl = null,
        NpgsqlDataSource? customAlertStore = null, PostgresConfig? postgresConfig = null, PersonalTokenCommands? personalTokens = null)
    {
        _postgresConfig = postgresConfig;
        _personalTokens = personalTokens ?? new PersonalTokenCommands(null, null, null);
        _dataDetail = dataDetail;
        _webBaseUrl = webBaseUrl;
        _customAlertStore = customAlertStore;
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _host = host ?? throw new ArgumentNullException(nameof(host));
        _serviceInstance = serviceInstance ?? throw new ArgumentNullException(nameof(serviceInstance));
        _logger = logger;
    }

    /// <summary>
    /// Claims and executes at most one pending command and reports its outcome. Returns true if a command was
    /// claimed, so the caller can drain a backlog. Failures are logged, never thrown: the poller must not die.
    /// </summary>
    public async Task<bool> PollOnceAsync(CancellationToken cancellationToken)
    {
        ClaimedCommand? claimed;
        try
        {
            claimed = await ClaimNextAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning("Could not poll the command queue — will retry next tick: {Message}", ex.Message);
            return false;
        }

        if (claimed is null)
        {
            return false;
        }

        await ExecuteAndReportAsync(claimed, cancellationToken);
        return true;
    }

    /// <summary>
    /// Runs one stale-command reaper sweep (<see cref="ReclaimStaleCommandsSql"/>) and returns the number reclaimed.
    /// A store failure logs and returns 0. Cheap enough to run every tick: the status index serves the WHERE.
    /// </summary>
    public async Task<int> ReclaimStaleCommandsAsync(CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CommandPlane, cancellationToken);
            using var command = new NpgsqlCommand(ReclaimStaleCommandsSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CommandPlaneSeconds;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = StaleCommandTimeout });

            var reclaimed = await command.ExecuteNonQueryAsync(cancellationToken);
            if (reclaimed > 0)
            {
                _logger?.LogWarning(
                    "Reclaimed {Count} stale in_progress command(s) claimed over {Timeout} ago with no result reported (a service restart or a crash mid-command) — marked failed so the Viewer's poll completes",
                    reclaimed, StaleCommandTimeout);
            }

            return reclaimed;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning("Could not run the stale-command reaper — will retry next tick: {Message}", ex.Message);
            return 0;
        }
    }

    /// <summary>
    /// Atomically claims the oldest pending command still inside its <see cref="CommandLifetime"/>, or null when
    /// the queue is empty. The same statement fails every older pending row (#6247).
    /// </summary>
    public async Task<ClaimedCommand?> ClaimNextAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CommandPlane, cancellationToken);
        using var command = new NpgsqlCommand(ClaimCommandSql, connection);
        command.CommandTimeout = ServiceCommandDeadlines.CommandPlaneSeconds;
        command.Parameters.AddWithValue(_serviceInstance);                                                          // $1
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = CommandLifetime }); // $2
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = ExpiredErrorText });                       // $3

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new ClaimedCommand(
            CommandId: reader.GetInt64(0),
            CommandType: reader.GetString(1),
            TargetServerId: reader.IsDBNull(2) ? null : reader.GetInt32(2),
            ArgsJson: reader.IsDBNull(3) ? null : reader.GetFieldValue<string>(3),
            RequestedBy: reader.IsDBNull(4) ? null : reader.GetString(4));
    }

    /// <summary>
    /// Executes one claimed command and writes its terminal result. Never throws out (an unexpected
    /// exception is caught and reported as <c>failed</c>/<c>error</c>), so the poller keeps running.
    /// </summary>
    public async Task ExecuteAndReportAsync(ClaimedCommand command, CancellationToken cancellationToken)
    {
        CommandOutcome outcome;
        try
        {
            outcome = await RunAsync(command, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Command {Id} ({Type}) failed: {Message}", command.CommandId, command.CommandType, ex.Message);
            outcome = new CommandOutcome(false, "error", ErrorJson(ex.Message));
        }

        await ReportAsync(command.CommandId, outcome, cancellationToken);
    }

    private async Task<CommandOutcome> RunAsync(ClaimedCommand command, CancellationToken cancellationToken)
    {
        var plan = ResolvePlan(command);
        switch (plan.Kind)
        {
            case CommandKind.Fail:
                _logger?.LogWarning("Command {Id}: {Reason} (type '{Type}')", command.CommandId, plan.FailReason, command.CommandType);
                return new CommandOutcome(false, plan.FailReason!, ErrorJson(plan.FailReason!));

            case CommandKind.StoreWrite:
                await ExecuteStoreWriteAsync(plan, cancellationToken);
                _logger?.LogInformation("Command {Id} ({Type}) => {Result}", command.CommandId, command.CommandType, plan.SuccessStatus);
                return new CommandOutcome(true, plan.SuccessStatus, DetailJson(plan.SuccessStatus));

            case CommandKind.Probe:
            {
                var server = DeserializeServer(command.ArgsJson!);
                if (server is null)
                {
                    return new CommandOutcome(false, "invalid args_json", ErrorJson("test_connect args_json did not deserialize to a server definition"));
                }

                /* The test resolves a reference only for the server that already stores it, with the settings it stores it
                   for. Asked BEFORE the probe, so a refused test resolves nothing and connects to nothing. */
                if (await TestConnectReferenceRefusalAsync(server, StoredSettingsOfReferenceAsync, cancellationToken) is { } refusal)
                {
                    _logger?.LogInformation("Command {Id} (test_connect '{Server}') => refused", command.CommandId, ServerFieldText.Escape(server.DisplayName));
                    return new CommandOutcome(false, "refused", ErrorJson(refusal));
                }

                var columnStatsDatabases = await ReadColumnStatsGrantDatabasesAsync(server, cancellationToken);
                var probe = await DarlingServerConnector.ProbeAsync(server, _logger, cancellationToken, columnStatsDatabases: columnStatsDatabases);
                var (resultStatus, resultJson) = MapProbeResult(probe, server);
                _logger?.LogInformation("Command {Id} (test_connect '{Server}') => {Result}", command.CommandId, ServerFieldText.Escape(server.DisplayName), resultStatus);
                return new CommandOutcome(probe.Success, resultStatus, resultJson);
            }

            case CommandKind.Snapshot:
            {
                /* args_json {"collectors":[...]} (#5941); ResolvePlan already refused a bad one, so this parse cannot fail. */
                SnapshotNowArgs.TryParse(command.ArgsJson, out var snapshotCollectors, out _);
                return await _host.SnapshotNowAsync(command.TargetServerId!.Value, snapshotCollectors, cancellationToken);
            }

            case CommandKind.Analyze:
                return await _host.AnalyzeNowAsync(command.TargetServerId!.Value, cancellationToken);

            case CommandKind.Purge:
            {
                /* Fleet-wide over the shared tables (no target server). The optional custom retention comes
                   from args_json (default = the configured fleet horizons); parse it here like the other
                   host-delegated branches re-derive their args. */
                var customRetentionDays = TryReadInt(command.ArgsJson, "retention_days", "retentionDays");
                return await _host.PurgeNowAsync(customRetentionDays, cancellationToken);
            }

            case CommandKind.FetchPlan:
            {
                /* Re-parse args_json here (the pure dispatch already validated it parses) so the host receives
                   the structured request — mirrors the Probe branch re-deriving its MonitoredServer. */
                if (!PlanFetchRequest.TryParse(command.ArgsJson, out var fetchRequest))
                {
                    return new CommandOutcome(false, "invalid args_json",
                        ErrorJson("fetch_plan args_json did not carry a plan_handle or sql_handle"));
                }

                return await _host.FetchPlanAsync(command.TargetServerId!.Value, fetchRequest, cancellationToken);
            }

            case CommandKind.ExecuteActualPlan:
            {
                /* Re-parse args_json here (the pure dispatch already validated it parses) so the host receives
                   the structured request — mirrors the FetchPlan branch. The payload is an IDENTIFIER ONLY
                   (query_hash + database_name); the host resolves the text/plan from the store and re-executes. */
                if (!ActualPlanRequest.TryParse(command.ArgsJson, out var actualPlanRequest))
                {
                    return new CommandOutcome(false, "invalid args_json",
                        ErrorJson("execute_actual_plan args_json did not carry a query_hash"));
                }

                return await _host.ExecuteActualPlanAsync(command.TargetServerId!.Value, actualPlanRequest, cancellationToken);
            }

            case CommandKind.TestHypotheticalIndex:
            {
                /* Re-parsed here so the host receives the structured request, mirroring the two branches
                   above. The payload is an IDENTIFIER plus a candidate; the host resolves the statement
                   text from the store and never takes it from the caller. */
                if (!HypotheticalIndexRequest.TryParse(command.ArgsJson, out var hypotheticalRequest))
                {
                    return new CommandOutcome(false, "invalid args_json",
                        ErrorJson("test_hypothetical_index args_json was missing or malformed"));
                }

                return await _host.TestHypotheticalIndexAsync(
                    command.TargetServerId!.Value, hypotheticalRequest, cancellationToken);
            }

            case CommandKind.TestHypotheticalIndexes:
            {
                if (!HypotheticalIndexBatchRequest.TryParse(command.ArgsJson, out var batchRequest))
                {
                    return new CommandOutcome(false, "invalid args_json",
                        ErrorJson("test_hypothetical_indexes args_json was missing or malformed"));
                }

                return await _host.TestHypotheticalIndexesAsync(
                    command.TargetServerId!.Value, batchRequest, cancellationToken);
            }

            case CommandKind.FetchAlertReadHealth:
                var reading = AlertReadFailureCounter.Shared.ReadFor(command.TargetServerId!.Value.ToString(CultureInfo.InvariantCulture));
                return new CommandOutcome(true, "alert read health fetched",
                    JsonSerializer.Serialize(Mcp.DarlingMcpDataTools.AlertReadHealthBlock(reading), McpHelpers.JsonOptions));

            case CommandKind.TestCustomAlertRule:
            {
                /* The web route's tool method, so the viewer's answer cannot differ from the web's (#12805). A rule's metric is read only with
                   the restricted login the evaluator uses, never with this executor's own pool. */
                if (_customAlertStore is null)
                {
                    return new CommandOutcome(true, "no login for custom alerts", JsonSerializer.Serialize(
                        new { status = "error", message = "This deployment has no web login to read custom alert rules with, so they are neither tested nor evaluated." },
                        McpHelpers.JsonOptions));
                }

                TestCustomAlertRuleArgs.TryParse(command.ArgsJson, out var testRuleId, out var testDefinition);
                var tested = await Mcp.DarlingMcpCustomAlertTools.TestCustomAlertRule(_customAlertStore, testRuleId, testDefinition, CancellationToken.None);
                return new CommandOutcome(true, "alert rule tested", tested);
            }

            case CommandKind.FetchStoreHost:
                return new CommandOutcome(true, "store host fetched",
                    await Mcp.DarlingMcpStoreHostTools.GetStoreHost(_postgres, _postgresConfig, StoreHostProfileCache.Shared,
                        Mcp.StoreProcessOwnership.Shared, cancellationToken: cancellationToken));

            case CommandKind.FetchDailyHealthReport:
                return new CommandOutcome(true, "daily health report built",
                    await Mcp.DarlingMcpDailyReportTools.GetDailyHealthReportWithin(_postgres, date: null, responseByteBudget: null, cancellationToken));

            case CommandKind.FetchActiveQueries:
                /* Worker-delegated like fetch_plan (needs the target's LIVE connection to read the running-request
                   DMVs). Takes NO args — the target_server_id on the command row is the whole request; the host
                   runs the shared Active Queries collector's query on demand and returns the rows in result_json. */
                return await _host.FetchActiveQueriesLiveAsync(command.TargetServerId!.Value, cancellationToken);

            case CommandKind.UndoPlanChange:
            {
                /* #5632 step 9: a person's undo of an agent's plan force or unforce, from the Viewer. It runs the same code as the web route
                   (DarlingMcpPlanForceTools.UndoPlanChangeAsync), as the person named in requested_by. The service's own store source is the
                   owner source here: the remediation slot is read through it, and the secret never leaves the service. */
                if (!UndoPlanChangeArgs.TryParse(command.ArgsJson, out var undoArgs))
                {
                    return new CommandOutcome(false, "invalid args_json", ErrorJson("undo_plan_change args_json did not carry a called_id"));
                }

                var answer = await Mcp.DarlingMcpPlanForceTools.UndoPlanChangeAsync(
                    new AgentChangeUndo(_postgres, McpCommandDeadlines.ReadSeconds), _postgres, _logger, undoArgs.CalledId,
                    command.RequestedBy ?? string.Empty, undoArgs.Confirm, undoArgs.Statement, cancellationToken);
                _logger?.LogInformation("Command {Id} (undo_plan_change {CalledId}) => {Status} {Code}", command.CommandId, undoArgs.CalledId, answer.Status, answer.Code);
                return new CommandOutcome(answer.Succeeded, answer.Code ?? answer.Status, answer.ToJson().ToJsonString());
            }

            case CommandKind.SetServerAction:
            {
                /* #6269: a person's change to one server action switch, from the Viewer. The service's own store source is the owner source
                   here (the only role that can write the table); the change is journaled as person:<requested_by>, surface viewer. */
                if (!SetServerActionArgs.TryParse(command.ArgsJson, out var switchArgs) || command.TargetServerId is not int switchServer)
                {
                    return new CommandOutcome(false, "invalid args_json", ErrorJson("set_server_action needs target_server_id and args_json {action, enabled}"));
                }

                var result = await ServerActionSwitches.SetAsync(_postgres, switchServer, switchArgs.Action, switchArgs.Enabled,
                    AgentChangeUndo.PersonActor(command.RequestedBy ?? string.Empty), ServerActionSurfaces.Viewer, cancellationToken);
                _logger?.LogInformation("Command {Id} (set_server_action {Action} on server {ServerId}) => {Status} {Code}",
                    command.CommandId, result.Action ?? "unknown action", switchServer, result.Status, result.Code); /* only an action that matched the fixed list is logged; the caller's text never is (#6269) */
                return new CommandOutcome(result.Succeeded, result.Code ?? result.Status, result.ToJson().ToJsonString());
            }

            case CommandKind.ProposalCommand:
            {
                /* #7109: the Viewer's approval of an action proposal, run in the service as the store owner. The Viewer is an administrator path
                   with no person, so the press API approves only on a single-person route; requested_by is not a person here. */
                if (command.CommandType == Investigations.ProposalCommands.ReadType)
                {
                    Investigations.ProposalCommands.TryParseReadArgs(command.ArgsJson, out var readRequest);
                    return await Investigations.ProposalCommands.ReadAsync(_postgres, _logger, readRequest, command.TargetServerId, _dataDetail,
                        _webBaseUrl?.Invoke(), cancellationToken);
                }

                if (!Investigations.ProposalCommands.TryParsePressArgs(command.ArgsJson, out var pressProposal))
                {
                    return new CommandOutcome(false, "invalid args_json", ErrorJson(command.CommandType + " needs args_json {proposal_id}"));
                }

                return await Investigations.ProposalCommands.PressAsync(_postgres, _logger, command.CommandType, pressProposal, _dataDetail, cancellationToken);
            }

            case CommandKind.PersonDirectoryWrite:
            {
                /* #7107: an administrator's people directory write from the Viewer. The service's own store source is the owner source here
                   (the only role that can write the people tables); the change is journaled as person:<requested_by>, surface viewer. */
                if (!PersonDirectoryCommands.TryParse(command.CommandType, command.ArgsJson, out var personWrite, out var personUsage))
                {
                    return new CommandOutcome(false, "invalid args_json", ErrorJson(personUsage));
                }

                var result = await personWrite(_postgres, AgentChangeUndo.PersonActor(command.RequestedBy ?? string.Empty), ServerActionSurfaces.Viewer, cancellationToken);
                _logger?.LogInformation("Command {Id} ({Type}) => {Status} {Code}", command.CommandId, (command.CommandType ?? string.Empty).Trim().ToLowerInvariant(),
                    result.Status, result.Code); /* the type matched the fixed list; no caller text is logged */
                return new CommandOutcome(result.Succeeded, result.Code ?? result.Status, result.ToJson().ToJsonString());
            }

            case CommandKind.ListPersonalTokens:
                return PersonalTokenCommands.TryParseList(command.ArgsJson, out var listKey)
                    ? await _personalTokens.ListAsync(listKey, cancellationToken)
                    : new CommandOutcome(false, "invalid args_json", ErrorJson("invalid args_json"));

            case CommandKind.RevokePersonalToken:
                return PersonalTokenCommands.TryParseRevoke(command.ArgsJson, out var tokenId)
                    ? await _personalTokens.RevokeAsync(tokenId, command.RequestedBy ?? string.Empty, _logger, cancellationToken)
                    : new CommandOutcome(false, "invalid args_json", ErrorJson("invalid args_json"));

            default:
                return new CommandOutcome(false, "unknown command_type", ErrorJson("unknown command_type"));
        }
    }

    /// <summary>
    /// Pure dispatch: maps a claimed command to a plan without touching the store. Store-write commands carry
    /// parameterized SQL (the toggled boolean is a compile-time literal). Imperative and probe commands carry only a kind.
    /// </summary>
    internal static CommandPlan ResolvePlan(ClaimedCommand command)
    {
        switch ((command.CommandType ?? string.Empty).Trim().ToLowerInvariant())
        {
            case "pause":
                /* The pause waits for an agent change in progress, which holds the service row until its remote work ends (#5632). */
                return StoreWrite("UPDATE config.config_service SET paused = TRUE WHERE id = 1", null, "paused",
                    PerformanceMonitor.Darling.Storage.InvestigationRequestStore.AgentOffSwitchWaitSeconds);

            case "resume":
                return StoreWrite("UPDATE config.config_service SET paused = FALSE WHERE id = 1", null, "resumed");

            case "reload":
                /* No state change — an UPDATE bumps config_version via the self-bump trigger, forcing the
                   worker's next-sweep reload (an explicit resync). */
                return StoreWrite("UPDATE config.config_service SET updated_at = now() AT TIME ZONE 'UTC' WHERE id = 1", null, "reload signaled");

            case "enable_server":
                return command.TargetServerId is int enableId
                    ? StoreWrite(
                        "UPDATE config.config_monitored_servers SET is_enabled = TRUE, modified_at = now() AT TIME ZONE 'UTC' WHERE server_id = $1",
                        new object?[] { enableId }, "server enabled")
                    : Fail("enable_server requires target_server_id");

            case "disable_server":
                return command.TargetServerId is int disableId
                    ? StoreWrite(
                        "UPDATE config.config_monitored_servers SET is_enabled = FALSE, modified_at = now() AT TIME ZONE 'UTC' WHERE server_id = $1",
                        new object?[] { disableId }, "server disabled")
                    : Fail("disable_server requires target_server_id");

            case "enable_collector":
                return ResolveCollectorToggle(command, enabled: true);

            case "disable_collector":
                return ResolveCollectorToggle(command, enabled: false);

            case "set_collector_run_at":
                return ResolveCollectorRunAt(command);

            case "set_collector_frequency":
                return ResolveCollectorColumn(command, CollectorScheduleColumn.FrequencyMinutes);

            case "set_collector_retention":
                return ResolveCollectorColumn(command, CollectorScheduleColumn.RetentionDays);

            case "set_collector_databases":
                return ResolveCollectorDatabases(command);

            case "test_connect":
                return string.IsNullOrWhiteSpace(command.ArgsJson)
                    ? Fail("test_connect requires args_json with the server definition")
                    : new CommandPlan(CommandKind.Probe, null, null, "connected", null);

            case "snapshot_now":
                if (command.TargetServerId is null)
                {
                    return Fail("snapshot_now requires target_server_id");
                }

                /* #5941: an optional collector list. A name that is not in the catalog refuses the command, naming it. */
                return SnapshotNowArgs.TryParse(command.ArgsJson, out _, out var snapshotArgsError)
                    ? new CommandPlan(CommandKind.Snapshot, null, null, "snapshot complete", null)
                    : Fail(snapshotArgsError!);

            case "analyze_now":
                return command.TargetServerId is int
                    ? new CommandPlan(CommandKind.Analyze, null, null, "analysis complete", null)
                    : Fail("analyze_now requires target_server_id");

            case "purge_now":
                /* The daily retention purge on demand. Fleet-wide over the SHARED store tables, so — unlike
                   snapshot_now/analyze_now — it needs NO target_server_id. An optional custom retention
                   (args_json.retention_days) is read at execution time; absent = the configured fleet horizons.
                   Always resolvable: there are no required arguments. */
                return new CommandPlan(CommandKind.Purge, null, null, "purge started", null);

            case "fetch_plan":
                /* Worker-delegated like snapshot_now (needs the target's LIVE runtime connection to read its
                   plan cache). Requires a target server AND args_json carrying a plan_handle or sql_handle. */
                if (command.TargetServerId is null)
                {
                    return Fail("fetch_plan requires target_server_id");
                }

                return PlanFetchRequest.TryParse(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.FetchPlan, null, null, "plan fetched", null)
                    : Fail("fetch_plan requires args_json with a plan_handle or sql_handle");

            case "execute_actual_plan":
                // Worker-delegated: needs the target's live connection and the store. This one command writes to a target
                // (it re-applies a modifying query's changes), so it rides the read-write-seat-only enqueue.
                if (command.TargetServerId is null)
                {
                    return Fail("execute_actual_plan requires target_server_id");
                }

                return ActualPlanRequest.TryParse(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.ExecuteActualPlan, null, null, "actual plan captured", null)
                    : Fail("execute_actual_plan requires args_json with a query_hash");

            case "test_hypothetical_index":
                // Worker-delegated (live connection to plan against the target's statistics, store for the statement text).
                // #2612: the one PostgreSQL command that acts rather than reads, and a lesser class than execute_actual_plan:
                // EXPLAIN without ANALYZE does not run the statement and a hypothetical index is undone before the call returns.
                if (command.TargetServerId is null)
                {
                    return Fail("test_hypothetical_index requires target_server_id");
                }

                return HypotheticalIndexRequest.TryParse(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.TestHypotheticalIndex, null, null, "hypothetical index tested", null)
                    : Fail("test_hypothetical_index requires args_json with queryid, schemaName, tableName and a "
                           + "non-empty columns array of plain identifiers");

            case "test_hypothetical_indexes":
                /* #12277 part B: the batch form of test_hypothetical_index, on the same terms (worker-delegated, read-write seat only). Up to
                   ten candidates in one request. A request over the bound parses and is refused by the worker with the bound in its answer. */
                if (command.TargetServerId is null)
                {
                    return Fail("test_hypothetical_indexes requires target_server_id");
                }

                return HypotheticalIndexBatchRequest.TryParse(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.TestHypotheticalIndexes, null, null, "hypothetical indexes tested", null)
                    : Fail("test_hypothetical_indexes requires args_json with databaseName and a candidates array of createStatement and queryIds");

            case "undo_plan_change":
                /* #5632 step 9: a person's undo of a plan force or unforce, run in the service because only the service can read the remediation
                   credential. requested_by is the person (the web route's login): a name PersonActor refuses is refused here, before anything runs.
                   args_json {called_id, confirm, statement}: without confirm the answer is the statement and the state, and nothing is written. */
                if (!UndoPlanChangeArgs.TryParse(command.ArgsJson, out _))
                {
                    return Fail("undo_plan_change requires args_json with a called_id");
                }

                return UndoPlanChangeArgs.LoginIsValid(command.RequestedBy)
                    ? new CommandPlan(CommandKind.UndoPlanChange, null, null, "plan change undone", null)
                    : Fail("undo_plan_change requires requested_by to be the person's login (1 to 256 characters: letters, digits, spaces and a few punctuation marks)");

            case "set_server_action":
                /* #6269: a person's switch change, run in the service as the store owner. args_json {action, enabled}; the action name and the
                   server's engine are checked when it runs, and requested_by is the person (a name PersonActor refuses is refused here). */
                if (command.TargetServerId is not int)
                {
                    return Fail("set_server_action requires target_server_id");
                }

                if (!SetServerActionArgs.TryParse(command.ArgsJson, out _))
                {
                    return Fail("set_server_action requires args_json with an action and a true or false enabled");
                }

                return UndoPlanChangeArgs.LoginIsValid(command.RequestedBy)
                    ? new CommandPlan(CommandKind.SetServerAction, null, null, "server action switch set", null)
                    : Fail("set_server_action requires requested_by to be the person's login (1 to 64 letters, digits or . _ : - @ \\)");

            case Investigations.ProposalCommands.ReadType:
                return Investigations.ProposalCommands.TryParseReadArgs(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.ProposalCommand, null, null, "ok", null)
                    : Fail(command.CommandType + " takes an optional args_json {request_id}");

            case Investigations.ProposalCommands.FirstPressType:
            case Investigations.ProposalCommands.ConfirmType:
                return Investigations.ProposalCommands.TryParsePressArgs(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.ProposalCommand, null, null, "proposal pressed", null)
                    : Fail(command.CommandType + " requires args_json with a proposal_id");

            case PersonDirectoryCommands.AddPerson:
            case PersonDirectoryCommands.RenamePerson:
            case PersonDirectoryCommands.SetPersonEnabled:
            case PersonDirectoryCommands.AddIdentity:
            case PersonDirectoryCommands.RemoveIdentity:
            case PersonDirectoryCommands.AddGrant:
            case PersonDirectoryCommands.RemoveGrant:
            case PersonDirectoryCommands.DeletePerson:
                /* #7107: an administrator's people directory write, run in the service as the store owner. The arguments' shape is checked
                   here and their values when it runs; requested_by is the administrator (a name PersonActor refuses is refused here). */
                if (!PersonDirectoryCommands.TryParse(command.CommandType, command.ArgsJson, out _, out var personUsage))
                {
                    return Fail(personUsage);
                }

                return UndoPlanChangeArgs.LoginIsValid(command.RequestedBy)
                    ? new CommandPlan(CommandKind.PersonDirectoryWrite, null, null, "people directory changed", null)
                    : Fail(command.CommandType!.Trim().ToLowerInvariant() + " requires requested_by to be the person's login (1 to 256 characters: letters, digits, spaces and a few punctuation marks)");

            case "fetch_active_queries":
                /* Worker-delegated like fetch_plan (needs the target's LIVE runtime connection to read what is
                   running now). Requires a target server; takes NO args_json (the whole request is "read this
                   server's active queries"). Read-only DMV read — NOT consent-class like execute_actual_plan —
                   but it rides the same read-write-seat-only enqueue as every other command. */
                return command.TargetServerId is int
                    ? new CommandPlan(CommandKind.FetchActiveQueries, null, null, "active queries fetched", null)
                    : Fail("fetch_active_queries requires target_server_id");

            case PersonalTokenCommands.ListType:
                /* #12805: an administrator's token list. The arguments hold the key the answer is sealed with. */
                return PersonalTokenCommands.TryParseList(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.ListPersonalTokens, null, null, "personal tokens listed", null)
                    : Fail("list_personal_tokens needs args_json {key}");

            case PersonalTokenCommands.RevokeType:
                /* #12805: requested_by is the administrator who is recorded as the revoker. */
                return PersonalTokenCommands.TryParseRevoke(command.ArgsJson, out _) && UndoPlanChangeArgs.LoginIsValid(command.RequestedBy)
                    ? new CommandPlan(CommandKind.RevokePersonalToken, null, null, "personal token revoked", null)
                    : Fail("revoke_personal_token needs args_json {token_id} and requested_by");

            case "fetch_alert_read_health":
                /* #12805: answered from this process's memory, so no connection to the monitored server. */
                return command.TargetServerId is int
                    ? new CommandPlan(CommandKind.FetchAlertReadHealth, null, null, "alert read health fetched", null)
                    : Fail("fetch_alert_read_health requires target_server_id");

            case "test_custom_alert_rule":
                /* #12805: reads the store only; no target server. */
                return TestCustomAlertRuleArgs.TryParse(command.ArgsJson, out _, out _)
                    ? new CommandPlan(CommandKind.TestCustomAlertRule, null, null, "alert rule tested", null)
                    : Fail("test_custom_alert_rule args_json was missing or malformed");

            case "fetch_store_host":
                return new CommandPlan(CommandKind.FetchStoreHost, null, null, "store host fetched", null);

            case "fetch_daily_health_report":
                return new CommandPlan(CommandKind.FetchDailyHealthReport, null, null, "daily health report built", null);

            default:
                return Fail("unknown command_type");
        }
    }

    /// <summary>
    /// enable/disable_collector: upserts only the <c>enabled</c> column, so a frequency/retention override is kept.
    /// Scope is <c>target_server_id</c>, else args_json.server_id, else fleet-wide. The ON CONFLICT arbiters match V17's
    /// partial unique indexes. The CLI verbs run this plan too, so validation lives only here (#3752).
    /// </summary>
    private static CommandPlan ResolveCollectorToggle(ClaimedCommand command, bool enabled)
    {
        var verb = enabled ? "enable_collector" : "disable_collector";
        var collectorName = TryReadString(command.ArgsJson, "collector_name", "collectorName");
        if (string.IsNullOrWhiteSpace(collectorName))
        {
            return Fail($"{verb} requires args_json.collector_name");
        }

        /* The catalog's own spelling is what gets bound: the table's unique indexes compare the name exactly, so a typed
           'Wait_Stats' would become a second row beside the viewer's 'wait_stats'. */
        if (DarlingCliCommands.CanonicalCollectorName(collectorName) is not string canonical)
        {
            return Fail($"{verb}: unknown collector '{collectorName}'");
        }

        collectorName = canonical;

        var flag = enabled ? "TRUE" : "FALSE";
        var successStatus = enabled ? "collector enabled" : "collector disabled";
        var serverId = command.TargetServerId ?? TryReadInt(command.ArgsJson, "server_id", "serverId");

        /* V206 (#6227): inherit = true puts the row's enabled flag back to NULL, which reads "the fleet-wide row's value, else the shipped
           default", so a later fleet-wide enable or disable reaches this scope again. It is the same command for either verb: the flag
           it would have set is not written. A row that is not there is left alone. */
        if (TryReadBool(command.ArgsJson, "inherit") == true)
        {
            return serverId is int inheritId
                ? StoreWrite(CollectorScheduleSql.InheritServerEnabled, new object?[] { inheritId, collectorName }, "collector enabled state set to inherit")
                : StoreWrite(CollectorScheduleSql.InheritFleetEnabled, new object?[] { collectorName }, "collector enabled state set to inherit (fleet-wide)");
        }

        if (serverId is int scopedId)
        {
            return StoreWrite(
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled) VALUES ($1, $2, " + flag + ") " +
                "ON CONFLICT (server_id, collector_name) WHERE server_id IS NOT NULL DO UPDATE SET enabled = EXCLUDED.enabled",
                new object?[] { scopedId, collectorName }, successStatus);
        }

        return StoreWrite(
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled) VALUES (NULL, $1, " + flag + ") " +
            "ON CONFLICT (collector_name) WHERE server_id IS NULL DO UPDATE SET enabled = EXCLUDED.enabled",
            new object?[] { collectorName }, successStatus + " (fleet-wide)");
    }

    /// <summary>
    /// set_collector_run_at (#4938): sets or clears the time of day a once-a-day collector runs, scoped like
    /// <see cref="ResolveCollectorToggle"/>. args_json.run_at is <c>HH:MM</c> (monitored server's clock), <c>none</c> or
    /// <c>default</c> (deletes the scope's row). <c>none</c> writes -1 on a server and deletes the fleet row on the
    /// fleet, where the CHECK refuses -1.
    /// <para>Run times have their own table because the viewer's schedule Save deletes and re-inserts schedule rows with
    /// a fixed column list. A time never creates a schedule row, so it cannot switch a collector on or off.</para>
    /// <para>The plan is pure, so the CLI verb checks the once-a-day rule, and the service ignores a time on a collector
    /// that runs more often than daily.</para>
    /// </summary>
    private static CommandPlan ResolveCollectorRunAt(ClaimedCommand command)
    {
        const string Verb = "set_collector_run_at";
        var collectorName = TryReadString(command.ArgsJson, "collector_name", "collectorName");
        if (string.IsNullOrWhiteSpace(collectorName))
        {
            return Fail($"{Verb} requires args_json.collector_name");
        }

        /* The catalog's own spelling is what gets bound: the table's unique indexes compare the name exactly, so a typed
           'Wait_Stats' would become a second row beside the viewer's 'wait_stats'. */
        if (DarlingCliCommands.CanonicalCollectorName(collectorName) is not string canonical)
        {
            return Fail($"{Verb}: unknown collector '{collectorName}'");
        }

        collectorName = canonical;

        var runAt = TryReadString(command.ArgsJson, "run_at", "runAt");
        if (runAt is null)
        {
            return Fail($"{Verb} requires args_json.run_at (HH:MM, none or default)");
        }

        var word = runAt.Trim();
        var useDefault = string.Equals(word, "default", StringComparison.OrdinalIgnoreCase);
        var none = string.Equals(word, "none", StringComparison.OrdinalIgnoreCase);
        var minute = 0;
        if (!useDefault && !none && !CollectorRunTime.TryParse(runAt, out minute))
        {
            return Fail(CollectorRunTime.InvalidRunAtMessage);
        }

        var serverId = command.TargetServerId ?? TryReadInt(command.ArgsJson, "server_id", "serverId");

        if (useDefault || (none && serverId is null))
        {
            var cleared = "collector run time cleared";
            return serverId is int clearedId
                ? StoreWrite(
                    "DELETE FROM config.config_collector_run_times WHERE server_id = $1 AND collector_name = $2",
                    new object?[] { clearedId, collectorName }, cleared)
                : StoreWrite(
                    "DELETE FROM config.config_collector_run_times WHERE server_id IS NULL AND collector_name = $1",
                    new object?[] { collectorName }, cleared + " (fleet-wide)");
        }

        /* The stored value is a smallint (V160): -1 for "none" on a server, else the minute after midnight. Boxed as a
           short so it binds as smallint and the plan's parameters say what the column holds. */
        var stored = none ? (short)-1 : (short)minute;
        if (serverId is int scopedId)
        {
            return StoreWrite(
                "INSERT INTO config.config_collector_run_times (server_id, collector_name, run_at_minute) VALUES ($1, $2, $3) " +
                "ON CONFLICT (server_id, collector_name) WHERE server_id IS NOT NULL DO UPDATE SET run_at_minute = EXCLUDED.run_at_minute",
                new object?[] { scopedId, collectorName, stored }, "collector run time set");
        }

        return StoreWrite(
            "INSERT INTO config.config_collector_run_times (server_id, collector_name, run_at_minute) VALUES (NULL, $1, $2) " +
            "ON CONFLICT (collector_name) WHERE server_id IS NULL DO UPDATE SET run_at_minute = EXCLUDED.run_at_minute",
            new object?[] { collectorName, stored }, "collector run time set (fleet-wide)");
    }

    /// <summary>
    /// set_collector_frequency / set_collector_retention (#6227): sets or clears ONE column of the collector's
    /// <c>config_collector_schedules</c> row, within <see cref="CollectorScheduleBounds"/>. <c>default</c> or
    /// <c>none</c> falls back to the next level. A new row stores a NULL enabled state (V206, "inherit"), so it never
    /// switches a collector on or off.
    /// </summary>
    private static CommandPlan ResolveCollectorColumn(ClaimedCommand command, CollectorScheduleColumn column)
    {
        var frequency = column == CollectorScheduleColumn.FrequencyMinutes;
        var verb = frequency ? "set_collector_frequency" : "set_collector_retention";
        var valueName = frequency ? "frequency_minutes" : "retention_days";

        var collectorName = TryReadString(command.ArgsJson, "collector_name", "collectorName");
        if (string.IsNullOrWhiteSpace(collectorName))
        {
            return Fail($"{verb} requires args_json.collector_name");
        }

        if (DarlingCliCommands.CanonicalCollectorName(collectorName) is not string canonical)
        {
            return Fail($"{verb}: unknown collector '{collectorName}'");
        }

        collectorName = canonical;

        var raw = TryReadProperty(command.ArgsJson, new[] { valueName });
        var clear = raw is { ValueKind: JsonValueKind.String } word
            && (string.Equals(word.GetString()?.Trim(), "default", StringComparison.OrdinalIgnoreCase)
                || string.Equals(word.GetString()?.Trim(), "none", StringComparison.OrdinalIgnoreCase));
        var serverId = command.TargetServerId ?? TryReadInt(command.ArgsJson, "server_id", "serverId");

        /* #11043: the purge reads only the fleet-wide retention, so a retention set for one server would be stored and never used. The
           MCP tool and the CLI verb refuse it with this text, and a queued command takes the same refusal. It comes before the bounds and the
           baseline floor: no per-server retention is ever used, so a value that also falls under a floor gets this answer, not a floor to
           raise it to. Clearing one stays allowed. */
        if (!frequency && !clear && serverId is not null)
        {
            return Fail(DarlingCliCommands.PerServerRetentionRefusalText);
        }

        var value = 0;
        if (!clear)
        {
            if (raw is not { ValueKind: JsonValueKind.Number } number || !number.TryGetInt32(out value))
            {
                return Fail($"{verb} requires args_json.{valueName} as a whole number, or \"default\" to clear it");
            }

            var error = frequency
                ? CollectorScheduleBounds.FrequencyError(collectorName, value)
                : CollectorScheduleBounds.RetentionError(collectorName, value);
            if (error is not null)
            {
                return Fail(error);
            }
        }

        var what = frequency ? "collector frequency" : "collector retention";

        if (clear)
        {
            return serverId is int clearedId
                ? StoreWrite(CollectorScheduleSql.ClearServerColumn(column), new object?[] { clearedId, collectorName }, what + " cleared")
                : StoreWrite(CollectorScheduleSql.ClearFleetColumn(column), new object?[] { collectorName }, what + " cleared (fleet-wide)");
        }

        return serverId is int scopedId
            ? StoreWrite(CollectorScheduleSql.SetServerColumn(column), new object?[] { scopedId, collectorName, value }, what + " set")
            : StoreWrite(CollectorScheduleSql.SetFleetColumn(column), new object?[] { collectorName, value }, what + " set (fleet-wide)");
    }

    /// <summary>
    /// set_collector_databases (#6396): sets or clears the V125 <c>databases</c> allow-list, scoped like
    /// <see cref="ResolveCollectorColumn"/>. <c>default</c> clears to NULL. An empty list is NULL at the fleet scope, but
    /// on a server it is the explicit "no scope" that stops the fall-through to the fleet row.
    /// </summary>
    private static CommandPlan ResolveCollectorDatabases(ClaimedCommand command)
    {
        const string Verb = "set_collector_databases";
        var collectorName = TryReadString(command.ArgsJson, "collector_name", "collectorName");
        if (string.IsNullOrWhiteSpace(collectorName))
        {
            return Fail($"{Verb} requires args_json.collector_name");
        }

        if (DarlingCliCommands.CanonicalCollectorName(collectorName) is not string canonical)
        {
            return Fail($"{Verb}: unknown collector '{collectorName}'");
        }

        /* Only "default" clears, where the frequency and retention verbs also take "none": a database can be named none, and a string
           here is a database list. */
        var raw = TryReadProperty(command.ArgsJson, new[] { "databases" });
        List<string> names;
        var clear = false;
        switch (raw)
        {
            case { ValueKind: JsonValueKind.String } text when string.Equals(text.GetString()?.Trim(), "default", StringComparison.OrdinalIgnoreCase):
                names = new List<string>();
                clear = true;
                break;
            case { ValueKind: JsonValueKind.String } text:
                names = CollectorDatabaseScope.Parse(text.GetString());
                break;
            case { ValueKind: JsonValueKind.Array } array:
                names = new List<string>();
                foreach (var item in array.EnumerateArray())
                {
                    if (item.ValueKind != JsonValueKind.String)
                    {
                        return Fail($"{Verb} requires args_json.databases as an array of names");
                    }

                    names.AddRange(CollectorDatabaseScope.Parse(item.GetString()));
                }

                break;
            default:
                return Fail($"{Verb} requires args_json.databases as an array of database names, a comma-separated string, or \"default\" to clear it");
        }

        var serverId = command.TargetServerId ?? TryReadInt(command.ArgsJson, "server_id", "serverId");
        if (serverId is null && names.Count == 0)
        {
            clear = true;
        }

        if (clear)
        {
            return serverId is int clearedId
                ? StoreWrite(CollectorScheduleSql.ClearServerDatabases, new object?[] { clearedId, canonical }, "collector database scope cleared")
                : StoreWrite(CollectorScheduleSql.ClearFleetDatabases, new object?[] { canonical }, "collector database scope cleared (fleet-wide)");
        }

        var scope = names.ToArray();
        return serverId is int scopedId
            ? StoreWrite(CollectorScheduleSql.SetServerDatabases, new object?[] { scopedId, canonical, scope }, "collector database scope set")
            : StoreWrite(CollectorScheduleSql.SetFleetDatabases, new object?[] { canonical, scope }, "collector database scope set (fleet-wide)");
    }

    /// <summary>
    /// test_connect result mapping (pure): success carries the probe facts, failure the error. <paramref name="server"/> is the entry
    /// that was tested: a failed Strict test adds the Strict line after the error (#9674). Null adds none.
    /// </summary>
    internal static (string ResultStatus, string ResultJson) MapProbeResult(ConnectionProbeResult probe, MonitoredServer? server = null)
    {
        if (probe.Success)
        {
            /* The PostgreSQL facts ride alongside rather than replacing anything: an existing consumer
               reading majorVersion/engineEdition keeps working, and one that knows about engine can tell
               why those are 0 on a Postgres target instead of reading it as a half-failed probe. */
            var json = JsonSerializer.Serialize(new
            {
                success = true,
                majorVersion = probe.MajorVersion,
                engineEdition = probe.EngineEdition,
                engineEditionDescription = probe.EngineEditionDescription,
                isAzureSqlDb = probe.IsAzureSqlDb,
                isAzureManagedInstance = probe.IsAzureManagedInstance,
                isAwsRds = probe.IsAwsRds,
                isCloudSql = probe.IsCloudSql,
                hasMsdbAccess = probe.HasMsdbAccess,
                engine = probe.Engine.ToString(),
                postgresMajorVersion = probe.PostgresMajorVersion,
                postgresVersionNum = probe.PostgresVersionNum,
                isAurora = probe.IsAurora,
                isAzurePostgres = probe.IsAzurePostgres,
                isHorizonDb = probe.IsHorizonDb,
                isCloudSqlPostgres = probe.IsCloudSqlPostgres,
                isAlloyDb = probe.IsAlloyDb,
                isInRecovery = probe.IsInRecovery,
                facts = DarlingServerConnector.DescribeProbeFacts(probe),
                /* #6476: what the command line needs to register a server from a service-side test (the same two facts add_servers compares). */
                connectedDatabase = probe.ConnectedDatabase,
                machineIdentity = probe.MachineIdentity,
                /* #6254: the Query Store replica's own result, beside the primary's (null on a server with none). A replica that
                   would not open leaves this a "connected" result: collection reads the primary. The dialogs show the note. */
                queryStoreReplica = probe.QueryStoreReplica,
                queryStoreReplicaError = probe.QueryStoreReplicaError,
                queryStoreReplicaNote = DarlingServerConnector.DescribeQueryStoreReplica(probe),
                /* #6472: the base grants the connecting login lacks, with the statement for each; null when none is missing. */
                missingGrantsNote = probe.MissingGrantsNote,
            });
            return ("connected", json);
        }

        var strict = server is null ? null : Mcp.DarlingMcpServerAdminTools.StrictHintFor(server, probe);
        var error = probe.Error ?? "connection failed";
        return ("connection_failed", ErrorJson(strict is null ? error : error + Environment.NewLine + strict));
    }

    private Task<int> ExecuteStoreWriteAsync(CommandPlan plan, CancellationToken cancellationToken) =>
        ExecuteStoreWriteAsync(_postgres, plan, cancellationToken);

    /// <summary>
    /// Runs one <see cref="CommandKind.StoreWrite"/> plan against the store on the command plane's deadline. Static
    /// and internal (#3752) so the CLI's collector verbs execute the same plan <see cref="ResolvePlan"/> hands the
    /// service. Returns the rows written, so a caller can tell a row that is gone from one it changed (#9693).
    /// </summary>
    internal static async Task<int> ExecuteStoreWriteAsync(NpgsqlDataSource postgres, CommandPlan plan, CancellationToken cancellationToken)
    {
        if (plan.Kind != CommandKind.StoreWrite || plan.Sql is null)
        {
            throw new ArgumentException($"Only a {nameof(CommandKind.StoreWrite)} plan can be executed against the store; got {plan.Kind}.", nameof(plan));
        }

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CommandPlane, cancellationToken);
        using var command = new NpgsqlCommand(plan.Sql, connection);
        command.CommandTimeout = ServiceCommandDeadlines.CommandPlaneSeconds;
        if (plan.TimeoutSeconds is { } ownSeconds)
            command.CommandTimeout = ownSeconds;
        if (plan.Parameters is not null)
        {
            foreach (var parameter in plan.Parameters)
            {
                command.Parameters.AddWithValue(parameter ?? (object)DBNull.Value);
            }
        }

        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task ReportAsync(long commandId, CommandOutcome outcome, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CommandPlane, cancellationToken);
            using var command = new NpgsqlCommand(ReportCommandSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CommandPlaneSeconds;
            command.Parameters.AddWithValue(commandId);
            command.Parameters.AddWithValue(outcome.Success ? "succeeded" : "failed");
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)outcome.ResultStatus ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = (object?)outcome.ResultJson ?? DBNull.Value });
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Failure-isolated: a store blip writing the result must not kill the poller; the row stays
               in_progress and a later reader can see it never terminated. */
            _logger?.LogWarning("Could not write result for command {Id}: {Message}", commandId, ex.Message);
        }
    }

    /// <summary>What a <c>test_connect</c> answers when its password is a reference to a server that is not stored with
    /// these connection settings: the plain ask for the password, with no value in it.</summary>
    internal const string TestConnectPasswordNeededText =
        "Enter the password again to test this server at a different address or with different connection settings: its stored password is only used for the server as it was saved.";

    /// <summary>
    /// Null when a <c>test_connect</c> may resolve its credential, else the refusal text. A secret reference passes only
    /// when a stored server holds that exact text and matches the test on every setting
    /// <see cref="ServerConnectionIdentity.Differ"/> compares, so a stored password is never used elsewhere or with other
    /// trust settings. The plain <c>password</c> slot never carries a reference from a command.
    /// </summary>
    internal static async Task<string?> TestConnectReferenceRefusalAsync(
        MonitoredServer server,
        Func<string, CancellationToken, Task<IReadOnlyList<ServerConnectionIdentity>>> storedSettingsOfReference,
        CancellationToken cancellationToken)
    {
        if (DarlingSecretSource.RequestReferenceRefusal(server.Password) is { } plainSlotRefusal)
        {
            return plainSlotRefusal;
        }

        var reference = server.EncryptedPassword;
        if (!DarlingSecretSource.IsReference(reference))
        {
            return null;
        }

        /* The tested settings with the defaults a command's blank fields mean (SQL Server, integrated authentication,
           mandatory encryption), read through the one mapping every stored row is read through. */
        var tested = ServerConnectionIdentity.FromStoredColumns(
            server.Host, server.Port, server.Engine ?? "sqlserver", server.Database, server.ReadOnlyIntent,
            server.Auth ?? "integrated", server.Username, server.EncryptMode ?? "Mandatory", server.TrustServerCertificate,
            server.MultiSubnetFailover, server.QueryStoreReplica);
        foreach (var stored in await storedSettingsOfReference(reference!, cancellationToken))
        {
            if (!ServerConnectionIdentity.Differ(tested, stored))
            {
                return null;
            }
        }

        return TestConnectPasswordNeededText;
    }

    /// <summary>
    /// #8798: the databases the connection test checks for the column_stats SELECT grant, resolved like the runner
    /// resolves the collector (<see cref="StoreConfigProvider.ResolveDatabaseScope"/>): the explicit list when
    /// column_stats is enabled for the server, else null. An empty scope (every database) is null too.
    /// </summary>
    internal static IReadOnlyList<string>? ResolveColumnStatsGrantDatabases(int serverId, IReadOnlyList<ScheduleOverride> overrides)
    {
        var name = ColumnStatsCollector.Instance.Name;
        if (!StoreConfigProvider.ResolveSchedule(name, serverId, overrides).Enabled)
        {
            return null;
        }

        var scope = StoreConfigProvider.ResolveDatabaseScope(name, serverId, overrides);
        return scope.Count == 0 ? null : scope;
    }

    /// <summary>
    /// Reads the schedule rows for the tested server and resolves <see cref="ResolveColumnStatsGrantDatabases"/>. A PostgreSQL target has no such
    /// grant. A store that cannot be read gives null (the grant check is left out) and a log line: the connection test itself goes on.
    /// </summary>
    private async Task<IReadOnlyList<string>?> ReadColumnStatsGrantDatabasesAsync(MonitoredServer server, CancellationToken cancellationToken)
    {
        if (server.IsPostgres)
        {
            return null;
        }

        try
        {
            var overrides = await Mcp.DarlingDataReader.ReadScheduleOverridesAsync(_postgres, server.ServerId, cancellationToken, throwOnFailure: true);
            return ResolveColumnStatsGrantDatabases(server.ServerId, overrides);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "test_connect could not read the column_stats schedule, so the column_stats grant is not checked");
            return null;
        }
    }

    /// <summary>The connection settings of every stored server that holds exactly this reference text.</summary>
    private async Task<IReadOnlyList<ServerConnectionIdentity>> StoredSettingsOfReferenceAsync(string reference, CancellationToken cancellationToken)
    {
        var found = new List<ServerConnectionIdentity>();
        await using var command = _postgres.CreateCommand(
            "SELECT " + ServerConnectionIdentity.StoredColumns + " " +
            "FROM config.config_monitored_servers WHERE encrypted_password = $1");
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = reference });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* The one raw-row mapping; a NULL engine is SQL Server and a NULL authentication is integrated, as a test's
               own blank fields are read above. */
            found.Add(ServerConnectionIdentity.FromStoredColumns(
                reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetInt32(1),
                reader.IsDBNull(2) ? "sqlserver" : reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetString(3),
                !reader.IsDBNull(4) && reader.GetBoolean(4), reader.IsDBNull(5) ? "integrated" : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6), reader.IsDBNull(7) ? "Mandatory" : reader.GetString(7),
                !reader.IsDBNull(8) && reader.GetBoolean(8), !reader.IsDBNull(9) && reader.GetBoolean(9),
                reader.IsDBNull(10) ? null : reader.GetString(10)));
        }

        return found;
    }


    private static MonitoredServer? DeserializeServer(string argsJson)
    {
        try
        {
            return JsonSerializer.Deserialize<MonitoredServer>(argsJson, s_jsonOptions);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string? TryReadString(string? json, params string[] names)
    {
        var value = TryReadProperty(json, names);
        return value.HasValue && value.Value.ValueKind == JsonValueKind.String ? value.Value.GetString() : null;
    }

    private static int? TryReadInt(string? json, params string[] names)
    {
        var value = TryReadProperty(json, names);
        return value.HasValue && value.Value.ValueKind == JsonValueKind.Number && value.Value.TryGetInt32(out var i) ? i : null;
    }

    private static bool? TryReadBool(string? json, params string[] names)
    {
        var value = TryReadProperty(json, names);
        return value.HasValue && value.Value.ValueKind is JsonValueKind.True or JsonValueKind.False ? value.Value.GetBoolean() : null;
    }

    private static JsonElement? TryReadProperty(string? json, string[] names)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        try
        {
            using var document = JsonDocument.Parse(json);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            foreach (var name in names)
            {
                if (document.RootElement.TryGetProperty(name, out var element))
                {
                    return element.Clone();
                }
            }
        }
        catch (JsonException)
        {
            /* Malformed args_json — the caller degrades to "missing". */
        }

        return null;
    }

    private static CommandPlan StoreWrite(string sql, object?[]? parameters, string successStatus, int? timeoutSeconds = null) =>
        new(CommandKind.StoreWrite, sql, parameters, successStatus, null) { TimeoutSeconds = timeoutSeconds };

    private static CommandPlan Fail(string reason) =>
        new(CommandKind.Fail, null, null, string.Empty, reason);

    private static string ErrorJson(string error) => JsonSerializer.Serialize(new { success = false, error });

    private static string DetailJson(string detail) => JsonSerializer.Serialize(new { success = true, detail });
}

/// <summary>A row claimed from <c>config.config_command</c>.</summary>
public sealed record ClaimedCommand(long CommandId, string CommandType, int? TargetServerId, string? ArgsJson, string? RequestedBy);

/// <summary>The terminal outcome written back on a command row.</summary>
public sealed record CommandOutcome(bool Success, string ResultStatus, string? ResultJson);

/// <summary>How a command is carried out — the four execution shapes plus the fail-fast fallback.</summary>
public enum CommandKind
{
    /// <summary>A parameterized write to the <c>config.*</c> tables (the bump trigger drives the reload).</summary>
    StoreWrite,

    /// <summary><c>test_connect</c>: deserialize args_json, probe the server, report the facts/error.</summary>
    Probe,

    /// <summary><c>snapshot_now</c>: run the running loop's collectors for a server now (via the host).</summary>
    Snapshot,

    /// <summary><c>analyze_now</c>: force an immediate analysis pass for a server now (via the host).</summary>
    Analyze,

    /// <summary><c>purge_now</c>: start the retention purge across the shared store now (fleet-wide, via the host); it runs in the background.</summary>
    Purge,

    /// <summary><c>fetch_plan</c>: read a plan from a server's LIVE plan cache by plan_handle or sql_handle (via the host).</summary>
    FetchPlan,

    /// <summary><c>execute_actual_plan</c>: RE-EXECUTE a stored query (resolved from the store by the identifier) to
    /// capture its ACTUAL plan with runtime stats (via the host). The one command that writes to a target.</summary>
    ExecuteActualPlan,

    /// <summary><c>undo_plan_change</c> (#5632, step 9): a person's undo of an agent's plan force or unforce. The service reads the server first, shows the
    /// statement without a confirm, and writes only with one. The Viewer cannot write to a monitored server, so it asks the service.</summary>
    UndoPlanChange,

    /// <summary><c>set_server_action</c> (#6269): a person turns one server's action switch on or off. Run in the service as the store owner,
    /// because no other role can write <c>config.config_server_actions</c>; the person is <c>requested_by</c>.</summary>
    SetServerAction,

    /// <summary>The people directory writes (#7107, <see cref="PersonDirectoryCommands.Types"/>): an administrator adds, renames, enables, disables or
    /// deletes a person, or adds or removes an identity or a grant. Run in the service as the store owner, because no other role can write the people tables;
    /// the administrator is <c>requested_by</c>.</summary>
    PersonDirectoryWrite,

    /// <summary>The Viewer's action proposal commands (#7109, <c>read_action_proposals</c>, <c>proposal_first_press</c>, <c>proposal_confirm</c>): the list, and the
    /// two presses of an approval on an administrator path. Run in the service as the store owner.</summary>
    ProposalCommand,

    /// <summary><c>fetch_active_queries</c>: read the LIVE running-request DMV snapshot from a server on demand (via
    /// the host, running the shared Active Queries collector's query) and return the rows in result_json. Read-only.</summary>
    FetchActiveQueries,

    /// <summary><c>fetch_alert_read_health</c> (#12805): this service's alert read counts for one server, as
    /// <c>get_collection_health</c> gives them, in result_json. Read-only.</summary>
    FetchAlertReadHealth,

    /// <summary><c>list_personal_tokens</c> (#12805): every personal MCP token, sealed to the requester.</summary>
    ListPersonalTokens,

    /// <summary><c>revoke_personal_token</c> (#12805): revokes one, and the MCP gate refuses it from then on.</summary>
    RevokePersonalToken,

    /// <summary><c>test_custom_alert_rule</c> (#12805): evaluate a saved or unsaved rule once, as the web's Test does, in result_json. Read-only.</summary>
    TestCustomAlertRule,

    /// <summary><c>fetch_store_host</c> (#12805): the monitoring store's host profile, as <c>get_store_host</c>
    /// gives it, in result_json. Read-only; takes no server.</summary>
    FetchStoreHost,

    /// <summary><c>fetch_daily_health_report</c> (#12805): the Daily Health Report for the latest finished day, as
    /// <c>get_daily_health_report</c> gives it, in result_json. Sends nothing.</summary>
    FetchDailyHealthReport,

    /// <summary><c>test_hypothetical_index</c>: plan one stored statement twice on a PostgreSQL target — with and
    /// without a candidate index the planner can see but nothing builds — and report whether it would be used
    /// (#2612). Nothing is executed, nothing is written, and the experiment is undone before the call returns.</summary>
    TestHypotheticalIndex,

    /// <summary><c>test_hypothetical_indexes</c> (#12277 part B): the batch form of <see cref="TestHypotheticalIndex"/>, up to ten candidates on one sign-in.</summary>
    TestHypotheticalIndexes,

    /// <summary>Bad arguments or an unknown command_type — report failed without touching the store.</summary>
    Fail,
}

/// <summary>The arguments of <c>test_custom_alert_rule</c> (#12805): the body <c>/api/alerts/test</c> takes, <c>{rule_id}</c> or <c>{definition}</c>.</summary>
internal static class TestCustomAlertRuleArgs
{
    internal static bool TryParse(string? json, out long? ruleId, out string? definitionJson)
    {
        ruleId = null;
        definitionJson = null;
        if (string.IsNullOrWhiteSpace(json))
        {
            return false;
        }

        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(json) is not System.Text.Json.Nodes.JsonObject obj)
            {
                return false;
            }

            ruleId = obj["rule_id"] is System.Text.Json.Nodes.JsonValue value && value.TryGetValue<long>(out var id) ? id : null;
            definitionJson = obj["definition"]?.ToJsonString();
            return ruleId is not null || definitionJson is not null;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}

/// <summary>The arguments of <c>set_server_action</c> (#6269): <c>{action, enabled}</c>. Both are required and <c>enabled</c> must be a JSON boolean.
/// The action name is checked against the fixed list, and the server's engine, when the command runs.</summary>
internal sealed record SetServerActionArgs(string Action, bool Enabled)
{
    internal static bool TryParse(string? json, out SetServerActionArgs args)
    {
        args = new SetServerActionArgs(string.Empty, false);
        if (string.IsNullOrWhiteSpace(json))
        {
            return false;
        }

        try
        {
            using var document = JsonDocument.Parse(json);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object
                || !root.TryGetProperty("action", out var action) || action.ValueKind != JsonValueKind.String
                || !root.TryGetProperty("enabled", out var enabled) || enabled.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
            {
                return false;
            }

            args = new SetServerActionArgs(action.GetString() ?? string.Empty, enabled.ValueKind == JsonValueKind.True);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}

/// <summary>The arguments of <c>undo_plan_change</c> (#5632, step 9): <c>{called_id, confirm, statement}</c>. <c>statement</c> is the text the person was
/// shown; a write runs only when the statement it would run now is that text.</summary>
internal sealed record UndoPlanChangeArgs(long CalledId, bool Confirm, string? Statement)
{
    internal static bool TryParse(string? json, out UndoPlanChangeArgs args)
    {
        args = new UndoPlanChangeArgs(0, false, null);
        if (string.IsNullOrWhiteSpace(json))
        {
            return false;
        }

        try
        {
            using var document = JsonDocument.Parse(json);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object || !root.TryGetProperty("called_id", out var id) || id.ValueKind != JsonValueKind.Number || !id.TryGetInt64(out var calledId) || calledId <= 0)
            {
                return false;
            }

            var confirm = root.TryGetProperty("confirm", out var flag) && flag.ValueKind == JsonValueKind.True;
            var statement = root.TryGetProperty("statement", out var text) && text.ValueKind == JsonValueKind.String ? text.GetString() : null;
            args = new UndoPlanChangeArgs(calledId, confirm, statement);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>The same rule the journal's person actor holds a login to.</summary>
    internal static bool LoginIsValid(string? login)
    {
        if (login is null)
        {
            return false;
        }

        try
        {
            _ = AgentChangeUndo.PersonActor(login);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }
}

/// <summary>The resolved (pure) plan for one command — see <see cref="DarlingCommandExecutor.ResolvePlan"/>.</summary>
public sealed record CommandPlan(CommandKind Kind, string? Sql, object?[]? Parameters, string SuccessStatus, string? FailReason)
{
    /// <summary>A store write's own command timeout in seconds; null is the command plane's.</summary>
    public int? TimeoutSeconds { get; init; }
}

/// <summary>
/// The worker's callback surface for the imperative commands that need the live collection loop
/// (<c>snapshot_now</c>, <c>analyze_now</c>). An interface so dispatch is testable with a fake host.
/// </summary>
public interface IDarlingCommandHost
{
    /// <summary>
    /// <c>snapshot_now</c>: run collectors for a server now. <paramref name="collectors"/> null or empty = every ENABLED
    /// collector (run all); a list = only those, each run even when disabled (run one, #5941).
    /// </summary>
    Task<CommandOutcome> SnapshotNowAsync(int serverId, IReadOnlyList<string>? collectors, CancellationToken cancellationToken);

    Task<CommandOutcome> AnalyzeNowAsync(int serverId, CancellationToken cancellationToken);

    /// <summary>
    /// <c>purge_now</c>: starts the retention purge over the shared store and answers at once (#4825). It runs in the
    /// background, paced like the daily purge. The reply says <c>started</c>, or <c>alreadyRunning</c> when another purge
    /// holds the slot. Fleet-wide, so no target server. <paramref name="customRetentionDays"/> purges every collector to that horizon.
    /// </summary>
    Task<CommandOutcome> PurgeNowAsync(int? customRetentionDays, CancellationToken cancellationToken);

    /// <summary>
    /// <c>fetch_plan</c>: reads an execution plan from the target's live plan cache (by plan_handle or sql_handle +
    /// offsets, see <see cref="PlanFetchRequest"/>) and returns the plan XML, or a "not in cache" / "not connected" outcome.
    /// </summary>
    Task<CommandOutcome> FetchPlanAsync(int serverId, PlanFetchRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// <c>execute_actual_plan</c>: re-executes a stored query against the target (SET STATISTICS XML) to capture its
    /// actual plan. The request is an identifier only (<see cref="ActualPlanRequest"/>): the host resolves the query text
    /// from the service's own store, so no SQL text rides the command plane. Unlike the other worker-delegated commands
    /// this writes to the target (it re-applies any INSERT/UPDATE/DELETE/MERGE), so the viewer gates it behind consent.
    /// </summary>
    Task<CommandOutcome> ExecuteActualPlanAsync(int serverId, ActualPlanRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// Plans one stored PostgreSQL statement with and without a candidate index (#2612). Consent-class like
    /// <see cref="ExecuteActualPlanAsync"/>, but nothing is executed or written and the session is cleaned before returning.
    /// </summary>
    Task<CommandOutcome> TestHypotheticalIndexAsync(int serverId, HypotheticalIndexRequest request, CancellationToken cancellationToken);

    /// <summary>The batch form of <see cref="TestHypotheticalIndexAsync"/> (#12277 part B). A host that does not implement it refuses, so a host written before it needs no change.</summary>
    Task<CommandOutcome> TestHypotheticalIndexesAsync(int serverId, HypotheticalIndexBatchRequest request, CancellationToken cancellationToken)
        => Task.FromResult(new CommandOutcome(false, "not supported", "{\"success\":false,\"error\":\"test_hypothetical_indexes is not supported by this host\"}"));

    /// <summary>
    /// <c>fetch_active_queries</c>: reads the live running-request DMV snapshot from the target on demand, for the
    /// viewer's Current Active Queries tab. Read-only, so unlike <see cref="ExecuteActualPlanAsync"/> it is not consent-class.
    /// </summary>
    Task<CommandOutcome> FetchActiveQueriesLiveAsync(int serverId, CancellationToken cancellationToken);
}
