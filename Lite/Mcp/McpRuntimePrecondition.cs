/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The store half of the #2546 runtime-precondition answer, Lite's side: reads what collection recorded about a collector's most
/// recent run, or the target's Query Store configuration, and returns the <c>precondition</c> envelope when it names a precondition
/// somebody can satisfy. The decision and the words come from <see cref="CollectorRuntimePrecondition"/>, so this file and its Darling
/// twin (<c>DarlingRuntimePrecondition</c>) hold no vocabulary of their own.
///
/// <para>Called after the capability answer and only on the miss path. A permanent engine gap wins (#2511), and a server whose recorded
/// state disagrees with its rows still gets its data.</para>
///
/// <para>A store read that fails answers null: this runs after a miss, and a read error would replace one honest miss with a worse one.</para>
///
/// <para>The <c>PERMISSIONS</c> half works as on Darling: <c>RunCollectorAsync</c> classifies a denial through the shared
/// <see cref="SqlServerPermissionErrors"/> predicate. The <c>SESSION_MISSING</c> half is silent on Lite because Lite has no such status,
/// so an absent capture session other than a denial records as ERROR. The branch stays wired so it answers once Lite classifies it.</para>
/// </summary>
internal static class McpRuntimePrecondition
{
    /// <summary>
    /// The <c>precondition</c> envelope when the collector recorded one on its most recent run, else <c>null</c> and the caller falls
    /// through to its own <c>empty</c> or <c>unavailable</c> miss.
    /// </summary>
    public static async Task<string?> StatusAsync(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string collectorName)
    {
        string? status;
        string? errorMessage;
        DateTime? observedUtc;

        try
        {
            (status, errorMessage, observedUtc) =
                await dataService.GetLatestCollectorOutcomeAsync(serverId, collectorName);
        }
        catch (Exception)
        {
            return null;
        }

        var message = CollectorRuntimePrecondition.CollectionOutcomeMessage(
            serverName, collectorName, status, errorMessage, observedUtc);

        return message is null ? null : McpHelpers.Status(CollectorRuntimePrecondition.StatusWord, message, CollectorRuntimePrecondition.StructuredReason(collectorName, status));
    }

    /// <summary>
    /// #10250: <paramref name="answer"/>, when it is the read's own <c>empty</c> envelope and the collector has no logged run for this
    /// server, as <c>unavailable</c> (nothing was collected, so not an all-clear). Asked after the engine gate, the named skip and the
    /// offline wrapper. Any other answer, and a failed probe, leave it unchanged. Darling's twin is <c>DarlingRuntimePrecondition.NeverRanAsync</c>.
    /// </summary>
    public static async Task<string> NeverRanAsync(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string collectorName,
        string answer,
        string? unavailableMessage = null)
    {
        if (!McpHelpers.IsEmptyEnvelope(answer))
        {
            return answer;
        }

        bool ran;
        try
        {
            ran = await dataService.HasCollectorRunAsync(serverId, collectorName);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return answer;
        }

        return ran ? answer : McpHelpers.NeverRanUnavailable(answer, serverName, collectorName, unavailableMessage);
    }

    /// <summary>
    /// #11044: the <c>empty</c> answer of a read with nothing stored, as <c>unavailable</c> when the collector has logged runs and none
    /// succeeded. Asked after <see cref="NeverRanAsync"/>. Any answer that is not <c>empty</c>, and a failed probe, leave it unchanged.
    /// Darling's twin is <c>DarlingRuntimePrecondition.NoRunSucceededAsync</c>.
    /// </summary>
    public static async Task<string> NoRunSucceededAsync(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string collectorName,
        string answer)
    {
        if (!McpHelpers.IsEmptyEnvelope(answer))
        {
            return answer;
        }

        bool succeeded;
        try
        {
            succeeded = await dataService.HasCollectorSucceededAsync(serverId, collectorName);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return answer;
        }

        return succeeded
            ? answer
            : McpHelpers.NeverRanUnavailable(answer, serverName, collectorName,
                $"Every {collectorName} run in the retained collection log for {serverName} failed (timed out or errored), so nothing has been read from the server and this is NOT an all-clear. "
                + "get_collection_log names the failures. Check that the collector can complete against this server before concluding nothing changed.");
    }

    /// <summary>
    /// #6453: the sentence for a read that found no stored rows while the collector serving it is healthy (its newest run is
    /// <c>SUCCESS</c> with no note), or null so the caller keeps its own <c>unavailable</c> text. The caller answers with <c>empty</c>.
    /// Both products build it in <see cref="CollectorRuntimePrecondition.HealthyEmptyMessage"/>. Call it after <see cref="StatusAsync"/> and the engine gate.
    /// </summary>
    public static async Task<string?> HealthyEmptyMessageAsync(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string collectorName,
        string what)
    {
        string? status;
        string? errorMessage;
        DateTime? observedUtc;

        try
        {
            (status, errorMessage, observedUtc) =
                await dataService.GetLatestCollectorOutcomeAsync(serverId, collectorName);
        }
        catch (Exception)
        {
            return null;
        }

        return CollectorRuntimePrecondition.HealthyEmptyMessage(serverName, collectorName, what, status, errorMessage, observedUtc);
    }

    /// <summary>
    /// The <c>precondition</c> envelope when the collector serving this read is not invoked against this server while the server is
    /// collecting normally (its <c>AppliesTo</c> gate is off), else <c>null</c>. Darling's twin (#2559). A collector that has never run
    /// and is not due yet gets the <c>unavailable</c> envelope instead (<see cref="CollectorRuntimePrecondition.GatedOffStatusWord"/>).
    ///
    /// <para>Call this after <see cref="StatusAsync"/>, never instead of it: a denial recorded by the monitored server beats an
    /// inference drawn from an absence.</para>
    /// </summary>
    /// <param name="gateCandidates">Operator-facing text naming what could switch this collector off. The deciding facts are not
    /// persisted, so the caller supplies the candidates.</param>
    public static async Task<string?> GatedOffStatusAsync(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string collectorName,
        string gateCandidates)
    {
        DateTime? collectorLastRunUtc;
        DateTime? serverLastCollectedUtc;
        DateTime? serverFirstCollectedUtc;

        try
        {
            (collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc) =
                await dataService.GetCollectorLastRunAsync(serverId, collectorName);
        }
        catch (Exception)
        {
            return null;
        }

        var message = CollectorRuntimePrecondition.GatedOffMessage(
            serverName, collectorName, gateCandidates, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc);

        return message is null ? null : McpHelpers.Status(
            CollectorRuntimePrecondition.GatedOffStatusWord(collectorName, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc),
            message);
    }

    /// <summary>
    /// #6181: Lite's twin of Darling's <c>QueryStoreFirstIntervalMessageAsync</c>. The message for a Query Store read that found no
    /// sample ever stored, when the latest health snapshot says Query Store is on and the query_store collector's latest run succeeded
    /// (<see cref="CollectorRuntimePrecondition.QueryStoreFirstIntervalMessage"/>). Null otherwise, and when a read fails.
    /// </summary>
    public static async Task<string?> QueryStoreFirstIntervalMessageAsync(
        LocalDataService dataService, int serverId, string serverName, string? databaseName)
    {
        try
        {
            var (states, observedUtc) = await dataService.GetQueryStoreStatesAsync(
                serverId, string.IsNullOrEmpty(databaseName) ? null : new[] { databaseName });
            var (status, _, _) = await dataService.GetLatestCollectorOutcomeAsync(serverId, "query_store");
            return CollectorRuntimePrecondition.QueryStoreFirstIntervalMessage(serverName, states, status, observedUtc);
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// #6074: the sentence a Query Store read that found nothing appends when a database it covers is not READ_WRITE
    /// (<see cref="CollectorRuntimePrecondition.QueryStoreNotWritingHint"/>), from the <c>v_query_store_health</c> row that
    /// <c>get_query_store_health</c> reads. Null when every database in scope is collecting, there is no health row, or the read fails.
    /// </summary>
    public static async Task<string?> QueryStoreNotWritingHintAsync(LocalDataService dataService, int serverId, string? databaseName)
    {
        try
        {
            var (states, observedUtc) = await dataService.GetQueryStoreStatesAsync(
                serverId, string.IsNullOrEmpty(databaseName) ? null : new[] { databaseName });
            return CollectorRuntimePrecondition.QueryStoreNotWritingHint(states, observedUtc);
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>The payload member that carries <see cref="QueryStoreErrorNoteAsync"/>'s sentence on an answer with rows (#7675).</summary>
    public const string QueryStoreErrorNoteKey = "query_store_error_note";

    /// <summary>
    /// #7675: the sentence for an answer with rows when a database those rows come from has a Query Store in the ERROR state
    /// (<see cref="CollectorRuntimePrecondition.QueryStoreErrorNote"/>). Null when none is, when there is no health row, and when the read
    /// fails, because a diagnostic must not turn rows already in hand into an error.
    /// </summary>
    public static async Task<string?> QueryStoreErrorNoteAsync(
        LocalDataService dataService, int serverId, string? databaseName, IEnumerable<string> rowDatabases)
    {
        try
        {
            var (states, observedUtc) = await dataService.GetQueryStoreStatesAsync(
                serverId, string.IsNullOrEmpty(databaseName) ? null : new[] { databaseName });
            return CollectorRuntimePrecondition.QueryStoreErrorNote(states, observedUtc, rowDatabases);
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// <paramref name="answer"/> with <see cref="QueryStoreNotWritingHintAsync"/>'s sentence appended to its message when the
    /// answer is an empty or unavailable status (#6074). Other statuses already say their own cause.
    /// </summary>
    public static async Task<string> WithQueryStoreNotWritingHintAsync(
        string answer, LocalDataService dataService, int serverId, string serverName, string? databaseName,
        IEnumerable<string>? rowDatabases = null)
    {
        if (!McpHelpers.IsEmptyOrUnavailableStatus(answer))
        {
            /* #7675: an answer WITH rows (rowDatabases names the databases they come from) says so when one of those stores is in the
               ERROR state: its rows are old and nothing says so. A JSON object only; the empty and unavailable answers keep their hint. */
            if (rowDatabases is not null
                && await QueryStoreErrorNoteAsync(dataService, serverId, databaseName, rowDatabases) is { } errorNote
                && System.Text.Json.Nodes.JsonNode.Parse(answer) is System.Text.Json.Nodes.JsonObject payload)
            {
                payload[QueryStoreErrorNoteKey] = errorNote;
                return payload.ToJsonString(McpHelpers.JsonOptions);
            }

            return answer;
        }

        /* #6554: on a readable secondary READ_ONLY is the normal state, so say it is not collected instead of hinting at a fault. */
        if (await QueryStoreReadableSecondaryStatusAsync(dataService, serverId, serverName) is { } notCollected)
        {
            return notCollected;
        }

        return McpHelpers.AppendToMessage(answer, await QueryStoreNotWritingHintAsync(dataService, serverId, databaseName));
    }

    /// <summary>
    /// The <c>precondition</c> envelope when the recorded Query Store configuration says the databases the read covered are not
    /// recording runtime statistics, else <c>null</c> (no snapshot yet, or one database in scope is READ_WRITE).
    /// </summary>
    public static async Task<string?> QueryStoreStatusAsync(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string? databaseName)
    {
        List<CollectorRuntimePrecondition.QueryStoreDatabaseState> states;
        DateTime? observedUtc;

        try
        {
            (states, observedUtc) = await dataService.GetQueryStoreStatesAsync(
                serverId,
                string.IsNullOrEmpty(databaseName) ? null : new[] { databaseName });
        }
        catch (Exception)
        {
            return null;
        }

        var message = CollectorRuntimePrecondition.QueryStoreDisabledMessage(serverName, states, observedUtc);
        return message is null ? null : McpHelpers.Status(CollectorRuntimePrecondition.QueryStoreDisabledStatusWord(states), message);
    }

    /// <summary>
    /// #6554: the <c>not_collected</c> envelope for a Query Store read on a readable secondary, or <c>null</c> when the stored
    /// evidence does not say the server is one or the read fails (this runs on a path that already found nothing).
    /// </summary>
    public static async Task<string?> QueryStoreReadableSecondaryStatusAsync(
        LocalDataService dataService, int serverId, string serverName)
    {
        var message = await QueryStoreReadableSecondaryMessageAsync(dataService, serverId, serverName);
        return message is null ? null : McpHelpers.Status(CollectorRuntimePrecondition.NotCollectedStatusWord, message);
    }

    /// <summary>The one-line reason a Query Store read on this server is empty because it is a readable secondary, or null when it
    /// is not or the read fails. The wording of the <c>not_collected</c> answer above and of the note a data answer carries.</summary>
    public static async Task<string?> QueryStoreReadableSecondaryMessageAsync(
        LocalDataService dataService, int serverId, string serverName)
    {
        try
        {
            var (role, healthDatabases, healthSecondary) = await dataService.GetReadableSecondaryFactsAsync(serverId);
            return CollectorRuntimePrecondition.QueryStoreReadableSecondaryMessage(
                serverName, role, healthDatabases, healthSecondary, replicaConfigured: false,
                "Lite collects Query Store only from a server that is not a readable secondary. " +
                "Add the primary to Lite to read its Query Store.");
        }
        catch (Exception)
        {
            return null;
        }
    }
}
