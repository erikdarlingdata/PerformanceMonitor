/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The service side of the store&lt;-&gt;service COMMAND plane (Stage 2): the Viewer (Stage 3) enqueues rows
/// into <c>config.config_command</c>; this executor CLAIMS one at a time, EXECUTES it, and REPORTS the
/// terminal outcome back on the same row so the Viewer can poll for the result (esp. <c>test_connect</c>'s
/// probe facts). Mirrors <see cref="StoreConfigProvider"/>'s style: pure, testable dispatch
/// (<see cref="ResolvePlan"/>) separated from the store I/O, failure-isolated (a bad command is reported
/// <c>failed</c>, never thrown out of the poller).
///
/// <para>The claim is safe against multiple service instances: <see cref="ClaimCommandSql"/> selects the
/// oldest <c>pending</c> row <c>FOR UPDATE SKIP LOCKED</c>, so two services polling the same store each
/// grab a DIFFERENT row (or none) instead of racing the same one. The desired-state commands
/// (pause/resume/enable/disable/reload) only WRITE the <c>config.*</c> tables — the bump trigger fires the
/// <c>config_version</c> reload beacon and the worker's existing reconcile applies them; the executor never
/// mutates the live collection loop's state directly. The imperative commands that DO need the running loop
/// (<c>snapshot_now</c>/<c>analyze_now</c>) are delegated to the worker through
/// <see cref="IDarlingCommandHost"/>.</para>
/// </summary>
public sealed class DarlingCommandExecutor
{
    /// <summary>
    /// The atomic claim (the correctness-critical piece): mark the OLDEST <c>pending</c> row
    /// <c>in_progress</c> and RETURN it, guarded by <c>FOR UPDATE SKIP LOCKED</c> in the sub-select so
    /// concurrent service instances never claim the same row. Public const so a test can pin the shape.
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
    /// How long a <c>pending</c> command stays runnable (#6247). A command nobody claimed within this many
    /// minutes of its <c>created_at</c> is failed, never run: the service may have been stopped when it was
    /// queued, and a pause, purge or undo that fires days later acts on a request the person gave up on. Age
    /// is measured on the STORE's clock (<c>now() AT TIME ZONE 'UTC'</c> against <c>created_at</c>, which the
    /// store also stamped), never the service host's clock. Applies to every <c>config_command</c> row, so a
    /// command queued by the Viewer, the web or MCP gets the same lifetime. A hardcoded default, not a setting.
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
    /// Writes the terminal outcome back on the claimed row (succeeded/failed + result_status/json). Internal
    /// so the round-trip test can pin + exercise it; $1 command_id, $2 status, $3 result_status, $4 result_json.
    ///
    /// <para><b>Secret retention (#1262 Low follow-up):</b> nulls <c>args_json</c> as the row reaches a
    /// terminal state — a <c>test_connect</c> command's <c>args_json</c> carries an inline credential blob,
    /// and there is no reason to retain it once the probe has run. The claim already captured args_json into
    /// the in-memory <see cref="ClaimedCommand"/> before execution, and the Viewer's terminal-result poll
    /// reads <c>result_status</c>/<c>result_json</c> (never args), so scrubbing it here is transparent. The
    /// stale-command reaper scrubs it the same way (<see cref="ReclaimStaleCommandsSql"/>) for a row that
    /// never reported. result_json holds only probe facts / an error string, never a secret, so it stays.</para>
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
    /// The stale-command reaper (#1262 Stage 2 robustness follow-up): reclaims a command abandoned
    /// <c>in_progress</c> because the claiming service crashed or restarted between the claim and the report.
    /// Without this the row stays <c>in_progress</c> forever and a Viewer polling it for a terminal result
    /// waits indefinitely. A row whose <c>claimed_at</c> is older than the stale timeout ($1, a PG interval)
    /// is marked terminal <c>failed</c> with a clear <c>result_status</c> so the poll completes, and its
    /// <c>args_json</c> is nulled at the same time (the same terminal secret scrub the report path does).
    /// Public const so a test can pin the shape.
    ///
    /// <para><b>Why fail-terminal, not re-queue to <c>pending</c>:</b> re-running a reclaimed command is the
    /// UNSAFE choice — the imperative commands are not all idempotent (a half-run <c>snapshot_now</c> already
    /// wrote its collector rows, so a re-run double-writes them and races the shared delta baselines), and a
    /// command that CRASHED the service would crash it again on every reclaim (a poison-message loop that
    /// never drains). Marking it <c>failed</c> always unblocks the Viewer (the actual bug) and leaves the
    /// idempotent commands (pause/resume/test_connect/toggles) for an operator to re-issue by hand. The
    /// <see cref="StaleCommandTimeout"/> is wide enough that a merely-slow live command is never reaped.</para>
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
    /// The stale-command reaper timeout: an <c>in_progress</c> command whose <c>claimed_at</c> is older than
    /// this is reclaimed as <c>failed</c>. Five minutes is a wide margin over the slowest command — a
    /// <c>test_connect</c> is bounded by the SQL connect timeout (~15-30s) and <c>analyze_now</c> self-caps
    /// at 120s — so the reaper can never catch a command that is merely slow, only one genuinely abandoned.
    /// (<c>purge_now</c> used to be the exception, holding its claim for the whole purge, minutes on a large
    /// backlog. Since #4825 it starts the purge in the background and answers at once, so it holds no claim for
    /// longer than any other command.)
    /// A hardcoded default (not a config knob) per the "defaults over speculative config" rule.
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

    /// <param name="dataDetail">#7109: the <c>mcp.dataDetail</c> level the proposal commands' statement text follows (full unless told).</param>
    /// <param name="webBaseUrl">#7109: the web dashboard's public base URL (empty for no links), read per proposal command.</param>
    public DarlingCommandExecutor(NpgsqlDataSource postgres, IDarlingCommandHost host, string serviceInstance, ILogger? logger = null,
        PerformanceMonitor.Common.McpDataDetail dataDetail = PerformanceMonitor.Common.McpDataDetail.Full, Func<string>? webBaseUrl = null)
    {
        _dataDetail = dataDetail;
        _webBaseUrl = webBaseUrl;
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _host = host ?? throw new ArgumentNullException(nameof(host));
        _serviceInstance = serviceInstance ?? throw new ArgumentNullException(nameof(serviceInstance));
        _logger = logger;
    }

    /// <summary>
    /// Claims and executes at most one pending command, reporting its outcome. Returns true if a command was
    /// claimed (so the caller can drain a backlog by looping until it returns false). Store-unreachable and
    /// any per-command failure are swallowed (logged) — the poller must never die for one bad tick.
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
    /// Runs one stale-command reaper sweep (<see cref="ReclaimStaleCommandsSql"/>) and returns the number of
    /// commands reclaimed. Failure-isolated like the rest of the poller — a store blip logs and returns 0
    /// rather than killing the command loop. Cheap enough to run every tick: the WHERE is served by the
    /// status index and matches nothing in the normal case (commands are claimed and reported within
    /// seconds), and an UPDATE that changes no rows writes no WAL.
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
    /// Atomically claims the oldest pending command that is still inside its <see cref="CommandLifetime"/> (or null
    /// when the queue is empty). The same statement fails every older pending row (#6247), so an expired command
    /// is never claimed and the next fresh one is.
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

            default:
                return new CommandOutcome(false, "unknown command_type", ErrorJson("unknown command_type"));
        }
    }

    /// <summary>
    /// PURE dispatch: maps a claimed command to a plan without touching the store, so every branch — incl.
    /// the argument-validation failures and the unknown-type fallback — is unit-testable. Store-write
    /// commands carry their parameterized SQL (the toggled boolean is a compile-time literal, never user
    /// input; every value is a bound parameter); the imperative/probe commands carry only a kind.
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
                /* Worker-delegated (needs the target's LIVE runtime connection to RE-EXECUTE the query) and the
                   store (to resolve the query text/plan from the identifier). Requires a target server AND
                   args_json carrying the stored-row key. This is the one command that WRITES to a target (it
                   re-applies a modifying query's changes), so it rides the same read-write-seat-only enqueue as
                   every other command — a read-only viewer cannot reach it. */
                if (command.TargetServerId is null)
                {
                    return Fail("execute_actual_plan requires target_server_id");
                }

                return ActualPlanRequest.TryParse(command.ArgsJson, out _)
                    ? new CommandPlan(CommandKind.ExecuteActualPlan, null, null, "actual plan captured", null)
                    : Fail("execute_actual_plan requires args_json with a query_hash");

            case "test_hypothetical_index":
                /* Worker-delegated (needs the target's LIVE connection to plan against its statistics) and the
                   store (to resolve the statement text from the queryid). #2612: the ONE PostgreSQL command
                   that makes the product act rather than read, so it rides the same read-write-seat-only
                   enqueue as execute_actual_plan — but it is a lesser class than that one, and the message
                   says so rather than leaving the reader to infer it: EXPLAIN without ANALYZE does not run
                   the statement, a hypothetical index is never written anywhere, and both are undone before
                   the call returns. */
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

            default:
                return Fail("unknown command_type");
        }
    }

    /// <summary>
    /// enable/disable_collector -> upsert <c>config_collector_schedules.enabled</c> for the collector named in
    /// args_json, scoped to <c>target_server_id</c> (else args_json.server_id, else fleet-wide when both are
    /// absent). Touches ONLY the enabled column (ON CONFLICT DO UPDATE), so an existing frequency/retention
    /// override is preserved. The two ON CONFLICT arbiters match V17's partial unique indexes (a PK cannot
    /// span the nullable server_id).
    ///
    /// <para>#3752: this is also the plan the <c>--enable-collector</c> / <c>--disable-collector</c> CLI verbs
    /// execute. They build the same <see cref="ClaimedCommand"/> a queued command row would have carried, ask
    /// <see cref="ResolvePlan"/> for the plan, and run it through <see cref="ExecuteStoreWriteAsync(NpgsqlDataSource, CommandPlan, CancellationToken)"/>
    /// — so the verbs own no SQL of their own and the validation ("unknown collector") is this method's, not a
    /// second copy that could learn a different answer.</para>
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
    /// set_collector_run_at -> set or clear the time of day a once-a-day collector runs (a row of
    /// <c>config.config_collector_run_times</c>, #4938) for the collector named in args_json.collector_name, scoped the way
    /// <see cref="ResolveCollectorToggle"/> scopes it: <c>target_server_id</c>, else args_json.server_id, else the fleet-wide row.
    /// args_json.run_at is a 24-hour <c>HH:MM</c> (the monitored server's own clock), <c>none</c> or <c>default</c>, in any letter case.
    ///
    /// <para>The run time has a table of its own, because the viewer's schedule Save deletes a scope's rows in
    /// <c>config_collector_schedules</c> and inserts them again with a fixed column list, which would clear a run time kept on
    /// those rows. So the plan never touches the schedule rows: a frequency, retention, databases or enabled value already on
    /// one is neither read nor written, and a time set on a collector that has no schedule row creates none, so it cannot switch
    /// a collector on or off (a collector that ships OFF stays off).</para>
    ///
    /// <para>A time, or <c>none</c> on a server, is one plain INSERT ... ON CONFLICT DO UPDATE of the scope's row; the table's
    /// own statement-level trigger bumps <c>config_version</c>, so a running service reloads. <c>none</c> on a server writes -1,
    /// which the service reads as "no fixed time on this server" and which stops the fleet's time for that server only.
    /// On the fleet it deletes the fleet row, because the fleet has no time to stop (the table's CHECK refuses -1 there).
    /// <c>default</c> deletes the scope's row so the next level applies again. A delete of a row that is not there changes
    /// nothing.</para>
    ///
    /// <para>The interval rule (a time works only on a collector that runs once a day or less often) is not applied here, because
    /// this plan is pure and cannot see the rows that decide a collector's interval. The CLI verb judges it against the store
    /// before it executes this plan, and the service ignores a time on a collector that runs more often than daily.</para>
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
    /// set_collector_frequency / set_collector_retention (#6227) -> set or clear ONE column of the collector's
    /// <c>config_collector_schedules</c> row, scoped the way <see cref="ResolveCollectorToggle"/> scopes it: <c>target_server_id</c>,
    /// else args_json.server_id, else the fleet-wide row. args_json carries <c>collector_name</c> and the value: a whole number
    /// (<c>frequency_minutes</c> or <c>retention_days</c>) or the word <c>default</c> (also <c>none</c>) to clear it, so the
    /// collector falls back to the next level (the fleet row for a server, else the code default).
    ///
    /// <para>The name goes through the catalog like the other collector commands, and the value through
    /// <see cref="CollectorScheduleBounds"/>, the bounds the Viewer's schedule editor enforces: nothing about either is
    /// re-decided here. The statements are <see cref="CollectorScheduleSql"/>'s, and write ONE column: the enabled flag, the other
    /// column and the database scope on an existing row are kept. A row this creates stores a NULL enabled state (V206, "inherit"), so setting a frequency never switches a
    /// collector on or off and a later fleet-wide enable or disable still reaches it. Clearing a column on a row that is not there
    /// writes nothing.</para>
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
    /// set_collector_databases (#6396) -> set or clear the per-collector database scope (the V125 <c>databases</c> allow-list, the
    /// schedule editor's Databases column) on ONE collector's row, scoped like <see cref="ResolveCollectorColumn"/>. args_json carries
    /// <c>collector_name</c> and <c>databases</c>: a JSON array of names, or a comma-separated string, either read by
    /// <see cref="CollectorDatabaseScope.Parse"/> (the Viewer's own parse), or the word <c>default</c> to clear the column to NULL. At the
    /// fleet scope an empty list is NULL as well (the Viewer writes a blank fleet box as NULL: there is no lower level to opt out of);
    /// on a server an empty list is the explicit "no scope" that stops the fall-through to the fleet row. Every other column of the row is kept.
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
                hasMsdbAccess = probe.HasMsdbAccess,
                engine = probe.Engine.ToString(),
                postgresMajorVersion = probe.PostgresMajorVersion,
                postgresVersionNum = probe.PostgresVersionNum,
                isAurora = probe.IsAurora,
                isAzurePostgres = probe.IsAzurePostgres,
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
    /// Runs one <see cref="CommandKind.StoreWrite"/> plan against the store: the plan's parameterized SQL with its
    /// bound parameters, on the command plane's deadline. Static and internal (#3752) so the CLI's collector
    /// toggle verbs execute the SAME plan object <see cref="ResolvePlan"/> hands the running service, against a
    /// data source the verb opened itself — no executor instance, no <see cref="IDarlingCommandHost"/>, and no
    /// second SQL statement anywhere that writes <c>config_collector_schedules</c>. The instance overload above
    /// is unchanged in behavior; it only forwards its own data source here. Returns the number of rows the statement
    /// wrote, so a caller that wrote by id can tell a row that is gone from a row it changed (#9693).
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
    /// PURE over the one store read it is given: null when a <c>test_connect</c> may go on to resolve its credential,
    /// otherwise the sentence to answer with, before anything is resolved. A password typed as itself is not asked
    /// about. A reference (<see cref="DarlingSecretSource.IsReference"/>, the resolver's own question) is let through only
    /// when a stored server holds that exact text AND matches the test on every connection setting the edit core
    /// compares (<see cref="ServerConnectionIdentity.Differ"/>:
    /// host and instance, port, engine, database, read-only intent, auth, username, encrypt mode, certificate trust,
    /// multi-subnet failover), so the stored password is never used anywhere else or with other trust settings. The plain
    /// <c>password</c> slot never carries a reference from a command; no stored server has one.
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
    /// #8798: the databases the connection test checks for the column_stats SELECT grant, resolved the way the runner resolves the collector (the
    /// stored schedule rows and <see cref="StoreConfigProvider.ResolveDatabaseScope"/>): the explicit list when column_stats is enabled for the
    /// server, otherwise null. An empty scope means "every database" for collection, but the test never checks every database, so it is null too.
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

    /// <summary><c>test_hypothetical_index</c>: plan one stored statement twice on a PostgreSQL target — with and
    /// without a candidate index the planner can see but nothing builds — and report whether it would be used
    /// (#2612). Nothing is executed, nothing is written, and the experiment is undone before the call returns.</summary>
    TestHypotheticalIndex,

    /// <summary><c>test_hypothetical_indexes</c> (#12277 part B): the batch form of <see cref="TestHypotheticalIndex"/>, up to ten candidates on one sign-in.</summary>
    TestHypotheticalIndexes,

    /// <summary>Bad arguments or an unknown command_type — report failed without touching the store.</summary>
    Fail,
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
/// The worker's callback surface for the two imperative commands that need the LIVE collection loop:
/// <c>snapshot_now</c> (run a server's collectors now) and <c>analyze_now</c> (force an analysis pass now).
/// Kept an interface so the executor's dispatch is testable with a fake host, and so the executor never
/// reaches into the worker's mutable loop state directly.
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
    /// <c>purge_now</c>: start the retention purge over the shared store now (the daily
    /// <see cref="DarlingRetention.PurgeAsync"/> on demand) and answer at once (#4825). The purge runs in the
    /// background, paced like the daily one, and reports to the collection log; the reply says <c>started</c>, or
    /// <c>alreadyRunning</c> when the daily purge or an earlier <c>purge_now</c> still holds the slot. Fleet-wide
    /// over shared tables, so no target server; <paramref name="customRetentionDays"/> (from args_json) purges
    /// every collector to that horizon when set, else the configured fleet horizons apply.
    /// </summary>
    Task<CommandOutcome> PurgeNowAsync(int? customRetentionDays, CancellationToken cancellationToken);

    /// <summary>
    /// <c>fetch_plan</c>: read an execution plan from the target server's LIVE plan cache (by plan_handle or by
    /// sql_handle + offsets — see <see cref="PlanFetchRequest"/>) on the server's runtime connection, and return
    /// the plan XML (or a "not in cache" / "not connected" outcome). Read-only, like the other worker-delegated
    /// commands but reaching the target SQL Server rather than the store.
    /// </summary>
    Task<CommandOutcome> FetchPlanAsync(int serverId, PlanFetchRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// <c>execute_actual_plan</c>: RE-EXECUTE a stored query against the target server (SET STATISTICS XML) to
    /// capture its ACTUAL plan with runtime stats, and return the plan XML. The request is an IDENTIFIER ONLY
    /// (<see cref="ActualPlanRequest"/>, the stored-row key) — the host resolves the query text + database +
    /// estimated plan XML from the SERVICE'S OWN store (never from the payload, so no SQL text can ride the
    /// command plane) and re-executes as the server's stored monitoring credential. Unlike every other
    /// worker-delegated command this WRITES to the target (it re-applies any INSERT/UPDATE/DELETE/MERGE), so
    /// the viewer gates it behind informed consent; the permission-denied / timeout cases return a legible
    /// outcome rather than a raw SQL error.
    /// </summary>
    Task<CommandOutcome> ExecuteActualPlanAsync(int serverId, ActualPlanRequest request, CancellationToken cancellationToken);

    /// <summary>
    /// Plans one stored PostgreSQL statement with and without a candidate index (#2612).
    ///
    /// <para>Consent-class like <see cref="ExecuteActualPlanAsync"/> in that it makes the product ACT on a
    /// monitored server, and unlike it in what that costs: no statement is executed, nothing is written,
    /// the candidate exists only inside one session, and the session is cleaned before this returns.</para>
    /// </summary>
    Task<CommandOutcome> TestHypotheticalIndexAsync(int serverId, HypotheticalIndexRequest request, CancellationToken cancellationToken);

    /// <summary>The batch form of <see cref="TestHypotheticalIndexAsync"/> (#12277 part B). A host that does not implement it refuses, so a host written before it needs no change.</summary>
    Task<CommandOutcome> TestHypotheticalIndexesAsync(int serverId, HypotheticalIndexBatchRequest request, CancellationToken cancellationToken)
        => Task.FromResult(new CommandOutcome(false, "not supported", "{\"success\":false,\"error\":\"test_hypothetical_indexes is not supported by this host\"}"));

    /// <summary>
    /// <c>fetch_active_queries</c>: read the LIVE running-request DMV snapshot from the target server on demand
    /// (the shared Active Queries collector's query, run on the server's runtime connection) and return the rows
    /// in <c>result_json</c> — the on-demand, live counterpart of the collector's stored hourly snapshot, for the
    /// viewer's Current Active Queries tab. Read-only (<c>sys.dm_exec_requests</c>/<c>sessions</c> + the sql_text /
    /// query_plan DMFs), so — unlike <see cref="ExecuteActualPlanAsync"/> — it is NOT consent-class; it still
    /// reaches the target SQL Server like the other worker-delegated commands, and the not-connected / timeout /
    /// permission cases return a legible outcome rather than a raw SQL error.
    /// </summary>
    Task<CommandOutcome> FetchActiveQueriesLiveAsync(int serverId, CancellationToken cancellationToken);
}
