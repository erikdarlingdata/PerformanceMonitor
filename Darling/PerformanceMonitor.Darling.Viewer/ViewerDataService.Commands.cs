/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer half of the store-service command plane (<c>DarlingCommandExecutor</c> is the service half): the viewer
/// INSERTs a <c>pending</c> row into <c>config.config_command</c> and polls it until the service writes a terminal
/// <c>status</c> (<c>succeeded</c>/<c>failed</c>) plus <c>result_status</c>/<c>result_json</c>. The Add-server dialog drives
/// <c>test_connect</c> this way because the service holds the network path and credentials.
/// <para>SQL is public-const with bound <c>$N</c> parameters. The enqueue goes through <see cref="ExecuteWriteScalarAsync"/>,
/// so a read-only seat throws <see cref="ViewerReadOnlyException"/>. <c>args_json</c> is bound as <c>jsonb</c>.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>Enqueues a pending command and returns its generated id. $1 requested_by, $2 command_type,
    /// $3 target_server_id (nullable), $4 args_json (jsonb, nullable).</summary>
    public const string CommandEnqueueSql = @"
INSERT INTO config_command (requested_by, command_type, target_server_id, args_json, status, created_at)
VALUES ($1, $2, $3, $4, 'pending', (now() AT TIME ZONE 'UTC'))
RETURNING command_id";

    /// <summary>Reads a command's current status + terminal result for the poll loop. $1 command_id.</summary>
    public const string CommandPollSql =
        "SELECT status, result_status, result_json FROM config_command WHERE command_id = $1";

    /// <summary>
    /// Cancels the Viewer's own command when it stops waiting for it (#6247): fails the row only while it is still
    /// <c>pending</c>, so a row the service already claimed is left alone. Nulls <c>args_json</c> (a <c>test_connect</c> row
    /// carries a credential blob). $1 command_id, $2 the error text, stored as <c>result_status</c> and the <c>error</c> in
    /// <c>result_json</c>.
    /// </summary>
    public const string CommandCancelSql = @"
UPDATE config_command
SET status = 'failed',
    completed_at = now() AT TIME ZONE 'UTC',
    result_status = $2::text,
    result_json = jsonb_build_object('success', false, 'error', $2::text),
    args_json = NULL
WHERE command_id = $1
  AND status = 'pending'";

    /// <summary>The error text of a command the Viewer cancelled because it stopped waiting.</summary>
    public const string CommandCancelledErrorText = "cancelled: the Viewer stopped waiting";

    /// <summary>Deletes a command row by id. $1 command_id.</summary>
    public const string CommandDeleteSql = "DELETE FROM config_command WHERE command_id = $1";

    /// <summary>The two terminal command states (the poll stops when it sees either).</summary>
    public const string StatusSucceeded = "succeeded";
    public const string StatusFailed = "failed";

    /// <summary>Default overall wait for a command's terminal result: the service polls the queue on a ~5s
    /// tick and a <c>test_connect</c> carries a 15s SqlClient connect budget, so 45s comfortably covers a
    /// slow claim + a timing-out connection without hanging the dialog forever.</summary>
    public static readonly TimeSpan DefaultCommandTimeout = TimeSpan.FromSeconds(45);

    private static readonly TimeSpan s_commandPollInterval = TimeSpan.FromMilliseconds(400);

    private static readonly JsonSerializerOptions s_argsJsonOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>
    /// Enqueues a command and returns its <c>command_id</c>. A read-only seat throws
    /// <see cref="ViewerReadOnlyException"/> (it cannot command the service — correct).
    /// </summary>
    public async Task<long> EnqueueCommandAsync(
        string commandType,
        int? targetServerId,
        string? argsJson,
        string? requestedBy,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(commandType))
        {
            throw new ArgumentException("commandType is required.", nameof(commandType));
        }

        await using var command = _dataSource.CreateCommand(CommandEnqueueSql);
        command.CommandTimeout = ViewerCommandDeadlines.CommandPlaneSeconds;
        AddNullableText(command, requestedBy);                                              // $1
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = commandType });  // $2
        command.Parameters.Add(new NpgsqlParameter                                          // $3
        {
            NpgsqlDbType = NpgsqlDbType.Integer,
            Value = targetServerId.HasValue ? targetServerId.Value : DBNull.Value,
        });
        command.Parameters.Add(new NpgsqlParameter                                          // $4
        {
            NpgsqlDbType = NpgsqlDbType.Jsonb,
            Value = (object?)argsJson ?? DBNull.Value,
        });

        var result = await ExecuteWriteScalarAsync(command, cancellationToken);
        return Convert.ToInt64(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Reads a command row's current status + result (one poll). Returns null when the row is gone (never,
    /// under normal use — a command is never deleted before it terminates).
    /// </summary>
    public async Task<CommandResult?> ReadCommandResultAsync(long commandId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CommandPollSql);
        command.CommandTimeout = ViewerCommandDeadlines.CommandPlaneSeconds;
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = commandId });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new CommandResult(
            Status: reader.GetString(0),
            ResultStatus: reader.IsDBNull(1) ? null : reader.GetString(1),
            ResultJson: reader.IsDBNull(2) ? null : reader.GetFieldValue<string>(2));
    }

    /// <summary>
    /// Polls a command row every <see cref="s_commandPollInterval"/> until it reaches a terminal state or the timeout elapses.
    /// Every Viewer command waits through this, so it is the one place that stops waiting (#6247): on a timeout or caller
    /// cancel it cancels its own row (<see cref="CancelPendingCommandAsync"/>) so an abandoned command cannot run later.
    /// <para>Returns the terminal <see cref="CommandResult"/>. A timeout that cancelled the row is a <c>failed</c> result carrying
    /// <see cref="CommandCancelledErrorText"/>. Null means the service had already claimed the command, so it is running.</para>
    /// </summary>
    public async Task<CommandResult?> PollCommandResultAsync(
        long commandId,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        var deadline = Stopwatch.StartNew();
        var budget = timeout ?? DefaultCommandTimeout;

        try
        {
            while (deadline.Elapsed < budget)
            {
                var result = await ReadCommandResultAsync(commandId, cancellationToken);
                if (result is not null && IsTerminal(result.Status))
                {
                    return result;
                }

                await Task.Delay(s_commandPollInterval, cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            /* The caller stopped waiting (the dialog closed): the command is as unwanted as after a timeout. */
            await StopWaitingAsync(commandId);
            throw;
        }

        return await StopWaitingAsync(commandId);
    }

    /// <summary>
    /// Ends the wait for a command (#6247): cancels it if the service has not claimed it. Returns the cancelled result when
    /// this call cancelled it, the terminal result when the service just finished it, and null when the service is running it
    /// or the store cannot be reached. Best-effort: a store failure never replaces the caller's own outcome.
    /// </summary>
    private async Task<CommandResult?> StopWaitingAsync(long commandId)
    {
        try
        {
            if (await CancelPendingCommandAsync(commandId, CancellationToken.None))
            {
                return new CommandResult(StatusFailed, CommandCancelledErrorText,
                    JsonSerializer.Serialize(new { success = false, error = CommandCancelledErrorText }));
            }

            var current = await ReadCommandResultAsync(commandId, CancellationToken.None);
            return current is not null && IsTerminal(current.Status) ? current : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// Fails the command row only while it is still <c>pending</c> (<see cref="CommandCancelSql"/>). Returns true when this call
    /// cancelled it. One statement, so a claim and a cancel cannot both win.
    /// </summary>
    public async Task<bool> CancelPendingCommandAsync(long commandId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CommandCancelSql);
        command.CommandTimeout = ViewerCommandDeadlines.CommandPlaneSeconds;
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = commandId });                      // $1
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = CommandCancelledErrorText });    // $2
        return await ExecuteWriteAsync(command, cancellationToken) > 0;
    }

    /// <summary>Enqueue + poll in one call — the common "run a command and wait for its result" path.</summary>
    public async Task<CommandResult?> RunCommandAsync(
        string commandType,
        int? targetServerId,
        string? argsJson,
        string? requestedBy,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync(commandType, targetServerId, argsJson, requestedBy, cancellationToken);
        return await PollCommandResultAsync(commandId, timeout, cancellationToken);
    }

    /// <summary>
    /// Runs a <c>test_connect</c>: enqueues the inline server definition, polls for the probe result, then DELETEs the
    /// command row so its <c>args_json</c> DPAPI credential blob does not linger. On a poll timeout the wait cancels a row the
    /// service has not claimed, and a row the service is running is left in place (the service clears <c>args_json</c> when it
    /// reports) with a null result. A delete failure never masks the result.
    /// </summary>
    public async Task<CommandResult?> RunTestConnectAsync(
        string argsJson,
        string? requestedBy,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync("test_connect", targetServerId: null, argsJson, requestedBy, cancellationToken);
        var result = await PollCommandResultAsync(commandId, timeout, cancellationToken);

        if (result is not null)
        {
            try
            {
                await DeleteCommandAsync(commandId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The credential-bearing row couldn't be cleaned up now; the service-side purge is the
                   backstop. Never let cleanup hide the probe result the user is waiting on. */
            }
        }

        return result;
    }

    /// <summary>Deletes a command row (the viewer cleans up its own terminal test_connect command).</summary>
    public async Task DeleteCommandAsync(long commandId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CommandDeleteSql);
        command.CommandTimeout = ViewerCommandDeadlines.CommandPlaneSeconds;
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = commandId });
        await ExecuteWriteAsync(command, cancellationToken);
    }

    /// <summary>Whether a status string is one of the two terminal states.</summary>
    public static bool IsTerminal(string? status) =>
        status is StatusSucceeded or StatusFailed;

    /// <summary>
    /// Serializes a <c>test_connect</c> server definition into the <c>args_json</c> the service deserializes as its
    /// <c>MonitoredServer</c> (camelCase names match its <c>[JsonPropertyName]</c> contract). The password rides as the DPAPI
    /// <c>encryptedPassword</c> blob, which the service decrypts on its own host, so no plaintext credential lands in Postgres.
    /// </summary>
    public static string BuildTestConnectArgs(TestConnectServer server)
    {
        ArgumentNullException.ThrowIfNull(server);
        return JsonSerializer.Serialize(server, s_argsJsonOptions);
    }

    /// <summary>
    /// #6254: what a <c>test_connect</c> result says about the server's Query Store replica, or null when the server has none or
    /// the service is older than this field. A replica that would not open is a warning in that sentence and the test still
    /// succeeds, because collection reads the primary. Both Add-server dialogs append it to their one-line result.
    /// </summary>
    public static string? ProbeReplicaNote(JsonElement probeResult) =>
        probeResult.ValueKind == JsonValueKind.Object
        && probeResult.TryGetProperty("queryStoreReplicaNote", out var note)
        && note.ValueKind == JsonValueKind.String
        && !string.IsNullOrWhiteSpace(note.GetString())
            ? note.GetString()
            : null;

    /// <summary>
    /// #6472: what a <c>test_connect</c> result says about base grants the connecting login lacks, each with the statement that adds
    /// it, or null when none is missing (or the service is older than this field). A warning: the connection worked.
    /// </summary>
    public static string? ProbeMissingGrantsNote(JsonElement probeResult) =>
        probeResult.ValueKind == JsonValueKind.Object
        && probeResult.TryGetProperty("missingGrantsNote", out var note)
        && note.ValueKind == JsonValueKind.String
        && !string.IsNullOrWhiteSpace(note.GetString())
            ? note.GetString()
            : null;

    /// <summary>
    /// The engine-aware version label for a <c>test_connect</c> result payload (#3145), the one reader of the probe's version
    /// facts for both Add-server dialogs. Sits beside <see cref="BuildTestConnectArgs"/> because that builds the request and
    /// this reads the reply.
    /// <para>The payload carries <c>engine</c> (a <see cref="CollectorTargetEngine"/> name), <c>postgresMajorVersion</c> and
    /// <c>isAurora</c> beside the SQL Server <c>majorVersion</c>. A major of 0 is not a version.</para>
    /// <para>An absent or unparseable <c>engine</c> yields a null kind, which
    /// <see cref="MonitoredEngineVersion.DescribeEngineVersion"/> answers on the SQL Server arm, so an older service keeps its label.</para>
    /// <para><c>engineEdition</c> decides whether a SQL Server answer is an Azure platform: Azure SQL Database reports
    /// <c>majorVersion</c> 12, which the year table would label "SQL Server 2014". Edition 5 or 8 reads as "Azure SQL Database"
    /// or "Azure SQL Managed Instance". A missing, non-numeric or other edition keeps the year label.</para>
    /// </summary>
    public static string ProbeVersionLabel(JsonElement probeResult)
    {
        var sqlMajor = probeResult.TryGetProperty("majorVersion", out var mv) && mv.ValueKind == JsonValueKind.Number
            ? mv.GetInt32()
            : 0;

        var postgresMajor = probeResult.TryGetProperty("postgresMajorVersion", out var pg) && pg.ValueKind == JsonValueKind.Number
            ? pg.GetInt32()
            : 0;

        /* Null when the reply carries no usable edition, so an older service keeps today's label. */
        int? engineEdition = probeResult.TryGetProperty("engineEdition", out var ee)
            && ee.ValueKind == JsonValueKind.Number
            && ee.TryGetInt32(out var editionNumber)
                ? editionNumber
                : null;

        var isAurora = probeResult.TryGetProperty("isAurora", out var aurora) && aurora.ValueKind == JsonValueKind.True;

        var isAzurePostgres = probeResult.TryGetProperty("isAzurePostgres", out var azure) && azure.ValueKind == JsonValueKind.True;

        var engineKind =
            probeResult.TryGetProperty("engine", out var engineName)
            && engineName.ValueKind == JsonValueKind.String
            && Enum.TryParse<CollectorTargetEngine>(engineName.GetString(), ignoreCase: true, out var engine)
                ? MonitoredEngineKind.For(engine, isAurora, isAzurePostgres)
                : null;

        return MonitoredEngineVersion.DescribeEngineVersion(engineKind, sqlMajor, postgresMajor, engineEdition);
    }
}

/// <summary>A command row's polled status + terminal result (<c>result_json</c> is the service's probe facts
/// or error, as raw JSON text).</summary>
public sealed record CommandResult(string Status, string? ResultStatus, string? ResultJson);

/// <summary>
/// The inline server definition a <c>test_connect</c> command carries in <c>args_json</c>. Names and casing mirror the
/// service's <c>MonitoredServer</c> <c>[JsonPropertyName]</c> contract. The password is the DPAPI
/// <see cref="EncryptedPassword"/> blob, never plaintext.
/// </summary>
public sealed class TestConnectServer
{
    [JsonPropertyName("name")]
    public string Name { get; set; } = "";

    /// <summary>
    /// Which engine to probe: <c>"sqlserver"</c> (default) or <c>"postgres"</c>, the contract of <c>MonitoredServer.Engine</c>
    /// (#3244). Always emitted so the probe's reply answers in that engine's version vocabulary, since <c>17</c> is a real
    /// major in both engines and a guess would be silently believed.
    /// </summary>
    [JsonPropertyName("engine")]
    public string Engine { get; set; } = "sqlserver";

    /// <summary>
    /// TCP port for a PostgreSQL target on a non-default port, the contract of <c>MonitoredServer.Port</c>: <c>0</c> means the
    /// driver's default (5432), and a SQL Server target carries a non-default port in <see cref="Host"/> as <c>host,1433</c>
    /// (#3499). Omitted at the default, unlike <see cref="Engine"/>, because an absent port already means one thing to the
    /// deserializer.
    /// </summary>
    [JsonPropertyName("port")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public int Port { get; set; }

    [JsonPropertyName("host")]
    public string Host { get; set; } = "";

    [JsonPropertyName("database")]
    public string? Database { get; set; }

    [JsonPropertyName("auth")]
    public string Auth { get; set; } = ServerStoreCredential.Integrated;

    [JsonPropertyName("username")]
    public string? Username { get; set; }

    /// <summary>The sealed password (<see cref="ViewerPasswordSealer.Seal"/>), sealed for this request's connection settings; the service opens it on its host.</summary>
    [JsonPropertyName("encryptedPassword")]
    public string? EncryptedPassword { get; set; }

    [JsonPropertyName("readOnlyIntent")]
    public bool ReadOnlyIntent { get; set; }

    [JsonPropertyName("trustServerCertificate")]
    public bool TrustServerCertificate { get; set; }

    [JsonPropertyName("encryptMode")]
    public string EncryptMode { get; set; } = "Mandatory";

    [JsonPropertyName("multiSubnetFailover")]
    public bool MultiSubnetFailover { get; set; }

    /// <summary>The Query Store replica (#6254): a field of the connection settings the password is sealed for, so the service
    /// must see the same one to open it. Null when none.</summary>
    [JsonPropertyName("queryStoreReplica")]
    public string? QueryStoreReplica { get; set; }
}
