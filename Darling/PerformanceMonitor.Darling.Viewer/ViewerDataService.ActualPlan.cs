/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// "Get Actual Plan": <c>execute_actual_plan</c> RE-EXECUTES the stored query on the target (SET STATISTICS XML ON) via the
/// service, where <see cref="FetchLivePlanAsync"/> reads a cached plan.
/// <para>Security: args carry only the stored-row key and the digest of the confirmed text, never SQL text. The service resolves
/// the text from its own store (<c>ActualPlanRequest</c>). Read-only <c>viewer</c> seats throw
/// <see cref="ViewerReadOnlyException"/>. The command row is deleted once its result is read.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The command type the viewer enqueues for an actual-plan capture (must match the service executor's case).</summary>
    public const string CommandExecuteActualPlan = "execute_actual_plan";

    /// <summary>
    /// Builds the <c>args_json</c> for a <c>query_stats</c> actual-plan capture: the stored-row key (query_hash + database_name)
    /// plus the SHA-256 digest of the FULL query text the row holds, and NO query text. The service runs the latest stored text
    /// for the hash only when its digest equals this one (#5639), so the statement that runs is the one the prompt showed. Pure.
    /// </summary>
    public static string BuildActualPlanArgs(string queryHash, string? databaseName, string queryText)
        => JsonSerializer.Serialize(
            new ActualPlanArgs
            {
                QueryHash = queryHash,
                DatabaseName = NullIfBlank(databaseName),
                ConfirmedSha256 = QueryTextDigest.Compute(queryText),
            },
            s_planFetchArgsOptions);

    /// <summary>
    /// The text and estimated plan the service will run (<see cref="ActualPlanStoredQuery.QueryStatsResolveSql"/>, blank
    /// database = empty string). The confirm prompt shows THIS text and the request carries ITS digest, as a grid row can
    /// differ (#5639). Null when the store holds no text, a failed read throws. The plan falls back to the history lookup.
    /// </summary>
    public async Task<StoredActualPlanQuery?> ResolveQueryStatsActualPlanQueryAsync(
        int serverId, string? databaseName, string queryHash, CancellationToken cancellationToken = default)
    {
        var stored = await ReadStoredActualPlanQueryAsync(
            ActualPlanStoredQuery.QueryStatsResolveSql,
            [
                new NpgsqlParameter<int> { TypedValue = serverId },
                new NpgsqlParameter<string> { TypedValue = queryHash },
                new NpgsqlParameter<string> { TypedValue = NullIfBlank(databaseName) ?? "" },
            ],
            cancellationToken);
        return stored is null || stored.PlanXml is not null
            ? stored
            : stored with
            {
                PlanXml = await GetQueryStatsPlanXmlAsync(serverId, NullIfBlank(databaseName) ?? "", queryHash, cancellationToken: cancellationToken),
            };
    }

    /// <summary>
    /// The text and stored plan the service will run for a Query Store id (<see cref="ActualPlanStoredQuery.QueryStoreResolveSql"/>).
    /// Query Store can give an id to another statement, so a grid row's text can be of an earlier one (#14224). Null when the store
    /// holds no row of the stored statement, a failed read throws.
    /// </summary>
    public Task<StoredActualPlanQuery?> ResolveQueryStoreActualPlanQueryAsync(
        int serverId, string? databaseName, long queryId, CancellationToken cancellationToken = default)
        => ReadStoredActualPlanQueryAsync(
            ActualPlanStoredQuery.QueryStoreResolveSql,
            [
                new NpgsqlParameter<int> { TypedValue = serverId },
                new NpgsqlParameter<string> { TypedValue = NullIfBlank(databaseName) ?? "" },
                new NpgsqlParameter<long> { TypedValue = queryId },
            ],
            cancellationToken);

    /// <summary>Runs one <see cref="ActualPlanStoredQuery"/> lookup. Null when it finds no row or a blank text.</summary>
    private async Task<StoredActualPlanQuery?> ReadStoredActualPlanQueryAsync(
        string sql, NpgsqlParameter[] parameters, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.AddRange(parameters);
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var queryText = reader.IsDBNull(0) ? null : reader.GetString(0);
        return string.IsNullOrWhiteSpace(queryText)
            ? null
            : new StoredActualPlanQuery(
                queryText,
                PayloadDimensions.ResolveContent(
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3)));
    }

    /// <summary>
    /// The gate for a <c>query_stats</c> actual-plan request (#5639): true only for a row whose hash names a particular query (not
    /// empty, not all zeros). Otherwise false with the message to show, and no request is made.
    /// </summary>
    public static bool TryCheckActualPlanQueryHash(string? queryHash, out string refusal)
    {
        if (!QueryModificationDetector.IsUsableQueryHash(queryHash))
        {
            refusal = "This row has no usable query hash (it is empty or all zeros), so the stored text cannot be tied to "
                + "the statement you would confirm. Nothing was run.";
            return false;
        }

        refusal = "";
        return true;
    }

    /// <summary>
    /// Reads the text the service will run (through <paramref name="resolve"/>) and builds everything the prompt and request need
    /// from THAT text (#5639): the prompt text, the stored plan for the modification check, and the args carrying its digest.
    /// The grid row's text is never an input, so an older or sample text cannot make the digest disagree with the service. A read
    /// that finds nothing or fails returns a result with no args, so nothing is sent. Cancellation passes through.
    /// </summary>
    public static Task<ActualPlanPreparation> PrepareQueryStatsActualPlanAsync(
        Func<Task<StoredActualPlanQuery?>> resolve, string queryHash, string? databaseName)
        => PrepareActualPlanAsync(resolve, queryText => BuildActualPlanArgs(queryHash, databaseName, queryText));

    /// <summary><see cref="PrepareQueryStatsActualPlanAsync"/> for a Query Store id (#14224).</summary>
    public static Task<ActualPlanPreparation> PrepareQueryStoreActualPlanAsync(
        Func<Task<StoredActualPlanQuery?>> resolve, long queryId, string? databaseName)
        => PrepareActualPlanAsync(resolve, queryText => BuildActualPlanArgsForQueryStore(queryId, databaseName, queryText));

    private static async Task<ActualPlanPreparation> PrepareActualPlanAsync(
        Func<Task<StoredActualPlanQuery?>> resolve, Func<string, string> buildArgs)
    {
        ArgumentNullException.ThrowIfNull(resolve);
        StoredActualPlanQuery? stored;
        try
        {
            stored = await resolve();
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            return new ActualPlanPreparation(ActualPlanLookup.ReadFailed, "", null, "", ex.Message);
        }

        if (stored is null || string.IsNullOrWhiteSpace(stored.QueryText))
        {
            return new ActualPlanPreparation(ActualPlanLookup.NothingStored, "", null, "", null);
        }

        return new ActualPlanPreparation(
            ActualPlanLookup.Ready,
            stored.QueryText,
            stored.PlanXml,
            buildArgs(stored.QueryText),
            null);
    }

    /// <summary>
    /// Builds the <c>args_json</c> for a Query Store actual-plan capture: the stored-row key (query_id + database_name) plus the
    /// digest of the confirmed text, and NO query text. The service runs its stored text only when the digest matches (#14224). Pure.
    /// </summary>
    public static string BuildActualPlanArgsForQueryStore(long queryId, string? databaseName, string queryText)
        => JsonSerializer.Serialize(
            new ActualPlanArgs
            {
                QueryId = queryId,
                DatabaseName = NullIfBlank(databaseName),
                ConfirmedSha256 = QueryTextDigest.Compute(queryText),
            },
            s_planFetchArgsOptions);

    /// <summary>
    /// Builds the <c>args_json</c> for a Wait drill-down (query snapshot) actual-plan capture: the stored-row key
    /// (collection_time + session_id + request_id, plus database for the USE context) and the SHA-256 digest of the
    /// confirmed text, NO query text. The service refuses a stored text whose digest differs (#13498). Pure.
    /// </summary>
    public static string BuildActualPlanArgsForSnapshot(
        DateTime collectionTime, int sessionId, int requestId, string? databaseName, string queryText)
        => JsonSerializer.Serialize(
            new ActualPlanArgs
            {
                SnapshotCollectionTime = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified),
                SnapshotSessionId = sessionId,
                SnapshotRequestId = requestId,
                DatabaseName = NullIfBlank(databaseName),
                ConfirmedSha256 = QueryTextDigest.Compute(queryText),
            },
            s_planFetchArgsOptions);

    /// <summary>
    /// Enqueues an <c>execute_actual_plan</c> with <paramref name="argsJson"/> (from <see cref="BuildActualPlanArgs"/>), polls for
    /// its terminal result with the imperative 3-minute budget (re-execution can take a while), deletes the command row, and maps
    /// the outcome. A read-only seat throws <see cref="ViewerReadOnlyException"/> from the enqueue.
    /// </summary>
    public async Task<ActualPlanResult> ExecuteActualPlanAsync(
        int serverId, string argsJson, CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync(CommandExecuteActualPlan, serverId, argsJson, RequestedBy(), cancellationToken);
        var result = await PollCommandResultAsync(commandId, ImperativeCommandTimeout, cancellationToken);

        if (result is not null)
        {
            try
            {
                await DeleteCommandAsync(commandId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The plan-bearing row could not be cleaned up now; the service-side reaper is the backstop.
                   Never let cleanup hide the plan the user is waiting on. */
            }
        }

        return ParseActualPlanResult(result);
    }

    /// <summary>
    /// Maps a polled command result to an <see cref="ActualPlanResult"/> (pure): a null poll is <see cref="ActualPlanStatus.TimedOut"/>,
    /// a <c>succeeded</c> row yields the plan XML in <c>result_json</c> (<see cref="ActualPlanStatus.NoPlanCaptured"/> when null),
    /// a <c>failed</c> row is <see cref="ActualPlanStatus.Failed"/> with the service's error.
    /// </summary>
    public static ActualPlanResult ParseActualPlanResult(CommandResult? result)
    {
        if (result is null)
        {
            return new ActualPlanResult(ActualPlanStatus.TimedOut, null,
                "The service did not return the actual plan in time. The query may still be running. Try again.");
        }

        if (result.Status == StatusSucceeded)
        {
            var planXml = ReadStringField(result.ResultJson, "planXml");
            return string.IsNullOrEmpty(planXml)
                ? new ActualPlanResult(ActualPlanStatus.NoPlanCaptured, null,
                    "The query executed but no actual execution plan was captured.")
                : new ActualPlanResult(ActualPlanStatus.Captured, planXml, null);
        }

        var error = ReadStringField(result.ResultJson, "error");
        return new ActualPlanResult(ActualPlanStatus.Failed, null,
            !string.IsNullOrEmpty(error) ? error
            : !string.IsNullOrEmpty(result.ResultStatus) ? result.ResultStatus
            : "The service could not capture the actual plan.");
    }

    /// <summary>The wire shape of an <c>execute_actual_plan</c> <c>args_json</c> — the stored-row key only (one
    /// identifier kind per request; null fields are omitted). There is deliberately NO query-text field: the
    /// service resolves the text from its own store.</summary>
    private sealed class ActualPlanArgs
    {
        public string? QueryHash { get; set; }
        public long? QueryId { get; set; }
        public DateTime? SnapshotCollectionTime { get; set; }
        public int? SnapshotSessionId { get; set; }
        public int? SnapshotRequestId { get; set; }
        public string? DatabaseName { get; set; }
        public string? ConfirmedSha256 { get; set; }
    }
}

/// <summary>The terminal state of an actual-plan capture — the viewer's handler switches on it.</summary>
public enum ActualPlanStatus
{
    /// <summary>The query was re-executed and its actual plan XML captured.</summary>
    Captured,

    /// <summary>The query ran but SQL Server returned no plan (e.g. a statement that produced none).</summary>
    NoPlanCaptured,

    /// <summary>The service reported a failure (permission denied, SQL error, not connected).</summary>
    Failed,

    /// <summary>The service did not report a terminal result within the poll budget (still running).</summary>
    TimedOut,
}

/// <summary>The query text the service will run for a <c>query_stats</c> or Query Store actual-plan request, with the stored
/// estimated plan read beside it (#5639).</summary>
public sealed record StoredActualPlanQuery(string QueryText, string? PlanXml);

/// <summary>What reading the stored text for a <c>query_stats</c> or Query Store actual-plan request found.</summary>
public enum ActualPlanLookup
{
    /// <summary>The store holds the text; the prompt and the request are built from it.</summary>
    Ready,

    /// <summary>The store holds no text for the hash or query id and database; nothing is prompted or sent.</summary>
    NothingStored,

    /// <summary>The read failed; nothing is prompted or sent.</summary>
    ReadFailed,
}

/// <summary>The prompt text, stored plan and request args for a <c>query_stats</c> or Query Store actual-plan request, all built
/// from the text the service will run. <see cref="ArgsJson"/> is empty unless <see cref="Lookup"/> is
/// <see cref="ActualPlanLookup.Ready"/>; <see cref="Error"/> carries a failed read's message.</summary>
public sealed record ActualPlanPreparation(
    ActualPlanLookup Lookup, string QueryText, string? PlanXml, string ArgsJson, string? Error);

/// <summary>An actual-plan capture's outcome: the plan XML on success, else a message to surface.</summary>
public sealed record ActualPlanResult(ActualPlanStatus Status, string? PlanXml, string? Message);

/// <summary>A captured actual plan with the statement text that ran. A query_stats request carries the stored
/// statement it resolved (the text the prompt showed and the service ran), which can differ from the text a
/// grid row held; the plan host shows and copies THIS text (#5639).</summary>
public sealed record ActualPlanCapture(string PlanXml, string? QueryText)
{
    /// <summary>The capture for a finished request, or null when the request produced no plan.
    /// <paramref name="textThatRan"/> is the flow's resolved text, not the grid row's.</summary>
    public static ActualPlanCapture? FromResult(ActualPlanResult result, string? textThatRan)
    {
        ArgumentNullException.ThrowIfNull(result);
        return result.Status == ActualPlanStatus.Captured && result.PlanXml != null
            ? new ActualPlanCapture(result.PlanXml, textThatRan)
            : null;
    }
}
