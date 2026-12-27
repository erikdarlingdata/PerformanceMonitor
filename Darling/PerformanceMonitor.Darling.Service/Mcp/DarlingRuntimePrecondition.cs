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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The store half of the runtime-precondition answer (#2546): reads what collection recorded and returns the
/// <c>precondition</c> envelope. The decision and words come from <see cref="CollectorRuntimePrecondition"/>, shared with
/// Lite's <c>McpRuntimePrecondition</c>. The MCP surface never touches a monitored server.
/// <para>Call after the capability answer and only on the miss path: a permanent engine gap wins (#2511), and a server with
/// rows still gets its data. A failed registry or log read answers null, so it never replaces an honest miss with an error.</para>
/// </summary>
internal static class DarlingRuntimePrecondition
{
    /// <summary>
    /// A collector's last run beside the server's last and first collection, in one round trip so all describe one instant.
    /// First collection is <c>ORDER BY collection_time ASC LIMIT 1</c>, not <c>MIN</c>, so the ordered read can stop in the
    /// oldest chunk. A failed or timed-out read makes no claim.
    /// <para>The collector half reads the latest <c>collection_time</c>, not row presence (see
    /// <see cref="CollectorRuntimePrecondition.GatedOffMessage"/>). Never order by <c>log_id</c>: <c>collection_log</c> has no
    /// index on it. $1 server_id, $2 collector.</para>
    /// </summary>
    public const string CollectorLastRunSql = $@"
SELECT (
           SELECT collection_time
           FROM collection_log
           WHERE server_id = $1
           AND   collector_name = $2
           ORDER BY collection_time DESC
           LIMIT 1
       ) AS collector_last_run,
       (
           SELECT MAX(collection_time)
           FROM collection_log
           WHERE server_id = $1
           AND   {CollectionCycleRow.NotCycleRowSql}
       ) AS server_last_collected,
       (
           SELECT collection_time
           FROM collection_log
           WHERE server_id = $1
           AND   {CollectionCycleRow.NotCycleRowSql}
           ORDER BY collection_time ASC
           LIMIT 1
       ) AS server_first_collected";

    /// <summary>
    /// A collector's most recent run for one server, <c>collection_time DESC</c> first (#4974) so
    /// <c>idx_collection_log_watermark</c> serves it. A <c>log_id</c>-first order has no index. After the wall clock steps back
    /// this can return a pre-step run. <c>log_id DESC</c> only breaks ties, as a sort within each chunk.
    /// <para><see cref="DarlingSelfAlertEvaluator.MissingCaptureSessionsSql"/> omits the tiebreak: its index cannot serve a
    /// second key, so it would sort the whole chunk. $1 server_id, $2 collector.</para>
    /// </summary>
    public const string LatestCollectorOutcomeSql = CollectorOutcomeStatements.LatestCollectorOutcomeSql;

    /// <summary>
    /// The latest per-database Query Store configuration snapshot, optionally narrowed to one database. Reads <c>v_query_store_health</c>, the relation
    /// <c>get_query_store_health</c> answers from, so this never claims a state that tool would not confirm. $1 server_id, $2 database name or NULL for every database.
    /// <para>The filter is part of the evidence: a caller who asked <c>get_query_store_top</c> for one database needs that database's Query Store state,
    /// and a server-wide answer would hide an off database behind a healthy sibling. $3 is how many minutes before the server's newest capture a
    /// database's own newest may lie (#13645): a database that was offline then is not in the newest. Zero reads the newest capture alone.</para>
    /// </summary>
    public const string LatestQueryStoreStatesSql = @"
SELECT DISTINCT ON (lower(database_name), database_name)
    database_name, actual_state, capture_time, interval_length_minutes, readonly_reason::integer
FROM v_query_store_health
WHERE server_id = $1
AND   capture_time >= (SELECT MAX(capture_time) FROM v_query_store_health WHERE server_id = $1) - make_interval(mins => $3)
AND   ($2::text[] IS NULL OR database_name = ANY($2))
ORDER BY lower(database_name), database_name, capture_time DESC";

    /// <summary><see cref="LatestQueryStoreStatesSql"/> as of the end of a range that ends in the past (#13447). $4 is that end.</summary>
    public const string QueryStoreStatesAsOfSql = @"
SELECT DISTINCT ON (lower(database_name), database_name)
    database_name, actual_state, capture_time, interval_length_minutes, readonly_reason::integer
FROM v_query_store_health
WHERE server_id = $1
AND   capture_time <= $4
AND   capture_time >= (SELECT MAX(capture_time) FROM v_query_store_health WHERE server_id = $1 AND capture_time <= $4) - make_interval(mins => $3)
AND   ($2::text[] IS NULL OR database_name = ANY($2))
ORDER BY lower(database_name), database_name, capture_time DESC";

    /// <summary>
    /// The <c>precondition</c> envelope when the collector serving this read recorded one on its most recent run, else <c>null</c>
    /// and the caller falls through to its own <c>empty</c>/<c>unavailable</c> miss.
    /// </summary>
    public static Task<string?> StatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        CancellationToken cancellationToken = default) =>
        StatusAsync(postgres, serverId, serverName, collectorName, null, cancellationToken);

    /// <summary>
    /// <see cref="StatusAsync(NpgsqlDataSource, int, string, string, CancellationToken)"/> for a read over <paramref name="range"/>. When it ends in
    /// the past, only its own newest run counts, and a range with no run gets null (#13447). Every read that takes <c>as_of</c> passes its range.
    /// </summary>
    public static async Task<string?> StatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        (DateTime StartUtc, DateTime EndUtc)? range,
        CancellationToken cancellationToken = default)
    {
        var (message, status) = await ReadMessageAsync(postgres, serverId, serverName, collectorName, range, cancellationToken);
        if (message is null)
        {
            return null;
        }

        /* #13524: the page words a structured reason itself and would leave out the time no run can read any more, so that answer has none. */
        return range is { } asked && await CollectorWatchReader.PartReadNoteAsync(postgres, serverId, collectorName, asked.StartUtc, asked.EndUtc, cancellationToken: cancellationToken) is { } lost
            ? McpHelpers.Status(CollectorRuntimePrecondition.StatusWord, $"{lost} {message}")
            : McpHelpers.Status(CollectorRuntimePrecondition.StatusWord, message, CollectorRuntimePrecondition.StructuredReason(collectorName, status, message, WatchedRange.IsPast(range)));
    }

    /// <summary>
    /// #12273: the message of <see cref="StatusAsync(NpgsqlDataSource, int, string, string, CancellationToken)"/> without its envelope, for a composite answer that carries its own status word per
    /// part. Null when the collector recorded no precondition on its most recent run, or the read failed.
    /// </summary>
    public static Task<string?> MessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, CancellationToken cancellationToken = default) =>
        MessageAsync(postgres, serverId, serverName, collectorName, null, cancellationToken);

    /// <summary>The same over a range, see <see cref="StatusAsync(NpgsqlDataSource, int, string, string, ValueTuple{DateTime, DateTime}?, CancellationToken)"/>.</summary>
    public static async Task<string?> MessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, (DateTime StartUtc, DateTime EndUtc)? range,
        CancellationToken cancellationToken = default) =>
        (await ReadMessageAsync(postgres, serverId, serverName, collectorName, range, cancellationToken)).Message;

    private static async Task<(string? Message, string? Status)> ReadMessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, (DateTime StartUtc, DateTime EndUtc)? range,
        CancellationToken cancellationToken)
    {
        string? status;
        string? errorMessage;
        DateTime? observedUtc;

        try
        {
            (status, errorMessage, observedUtc) =
                await ReadOutcomeForAsync(postgres, serverId, collectorName, range, cancellationToken);
        }
        catch (Exception)
        {
            return (null, null);
        }

        var isCloudSql = CollectorRuntimePrecondition.IsNamedSkip(status)
            && CollectorRuntimePrecondition.MsdbGrantsByCollector.ContainsKey(collectorName)
            && await IsCloudSqlAsync(postgres, serverId, cancellationToken);
        return (CollectorRuntimePrecondition.CollectionOutcomeMessage(serverName, collectorName, status, errorMessage, observedUtc, isCloudSql, WatchedRange.IsPast(range)), status);
    }

    /// <summary>Whether the last connect found the server to be Google Cloud SQL (<c>servers.is_cloud_sql</c>, #13192). NULL and a failed read are false: no claim.</summary>
    internal static async Task<bool> IsCloudSqlAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand("SELECT is_cloud_sql FROM servers WHERE server_id = $1");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>
    /// #8982: the status of <paramref name="collectorName"/>'s newest <c>collection_log</c> run on this server, or null when it has none or the read fails.
    /// For a caller that must tell one named skip from another, which <see cref="StatusAsync(NpgsqlDataSource, int, string, string, CancellationToken)"/>'s composed answer does not expose.
    /// </summary>
    public static Task<string?> LatestStatusAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken = default) =>
        LatestStatusAsync(postgres, serverId, collectorName, null, cancellationToken);

    /// <summary>The same over a range: the newest run inside it when it ends in the past, else the newest run of all (#13447).</summary>
    public static async Task<string?> LatestStatusAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, (DateTime StartUtc, DateTime EndUtc)? range, CancellationToken cancellationToken = default)
    {
        try
        {
            var (status, _, _) = await ReadOutcomeForAsync(postgres, serverId, collectorName, range, cancellationToken);
            return status;
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>#13018: the status of a collector's newest run inside a range, so a past range is not answered by today's run.
    /// $1 server_id, $2 collector, $3/$4 range.</summary>
    public const string LatestStatusInWindowSql = """
        SELECT status
        FROM collect.collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   collection_time > $3
        AND   collection_time <= $4
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary><see cref="LatestStatusAsync(NpgsqlDataSource, int, string, CancellationToken)"/> for the runs in (<paramref name="windowStartUtc"/>, <paramref name="windowEndUtc"/>].</summary>
    public static async Task<string?> LatestStatusInWindowAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime windowStartUtc, DateTime windowEndUtc, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = postgres.CreateCommand(LatestStatusInWindowSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            DarlingMcpReadParameters.AddText(command, collectorName);
            DarlingMcpReadParameters.AddTimestamp(command, windowStartUtc);
            DarlingMcpReadParameters.AddTimestamp(command, windowEndUtc);
            return await command.ExecuteScalarAsync(cancellationToken) as string;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// #10204: the answer of a read that found nothing from a PostgreSQL target's own collector (one that runs on every PostgreSQL engine, so there is no
    /// engine gate to ask): the <c>precondition</c> envelope when the newest run recorded a named skip, else <c>unavailable</c> with
    /// <paramref name="unavailableMessage"/>. Nothing found there is never an all-clear.
    /// </summary>
    public static async Task<string> StatusOrUnavailableAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        string unavailableMessage,
        CancellationToken cancellationToken = default) =>
        await StatusAsync(postgres, serverId, serverName, collectorName, cancellationToken)
            ?? McpHelpers.Status("unavailable", unavailableMessage);

    /// <summary>
    /// #10250: <paramref name="answer"/>, when it is the read's own <c>empty</c> envelope and the collector has no logged run at all for this server,
    /// as the <c>unavailable</c> answer (nothing was collected, so it is not an all-clear). Asked after the engine gate, the named skip and the offline wrapper,
    /// so each keeps its own answer. Any other answer comes back unchanged, and so does <c>empty</c> when the probe fails. Lite's twin is <c>McpRuntimePrecondition.NeverRanAsync</c>.
    /// </summary>
    public static Task<string> NeverRanAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        string answer,
        CancellationToken cancellationToken = default) =>
        NeverRanAsync(postgres, serverId, serverName, collectorName, answer, null, cancellationToken);

    /// <summary>
    /// <see cref="NeverRanAsync(NpgsqlDataSource, int, string, string, string, CancellationToken)"/> for a read whose own empty sentence says more than the
    /// generic never-ran one (get_pvs_stats, #7699): <paramref name="unavailableMessage"/> is the sentence the <c>unavailable</c> answer carries.
    /// Lite's twin takes the same text as the optional last argument of <c>McpRuntimePrecondition.NeverRanAsync</c>.
    /// </summary>
    public static async Task<string> NeverRanAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        string answer,
        string? unavailableMessage,
        CancellationToken cancellationToken = default)
    {
        if (!McpHelpers.IsEmptyEnvelope(answer))
        {
            return answer;
        }

        bool ran;
        try
        {
            ran = await DarlingDataReader.CollectorEverRanAsync(postgres, serverId, collectorName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return answer;
        }

        return ran ? answer : McpHelpers.NeverRanUnavailable(answer, serverName, collectorName, unavailableMessage);
    }

    /// <summary>
    /// #11044: the <c>empty</c> answer of a read with nothing stored, turned <c>unavailable</c> when the collector has logged runs and none succeeded
    /// (every run timed out or failed), so nothing was ever read from the server. Call it after
    /// <see cref="NeverRanAsync(NpgsqlDataSource, int, string, string, string, CancellationToken)"/>. Any answer that is not <c>empty</c> (an offline server's among them)
    /// comes back unchanged, and so does <c>empty</c> when the probe fails.
    /// </summary>
    public static async Task<string> NoRunSucceededAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        string answer,
        CancellationToken cancellationToken = default)
    {
        if (!McpHelpers.IsEmptyEnvelope(answer))
        {
            return answer;
        }

        bool succeeded;
        try
        {
            succeeded = await DarlingDataReader.CollectorEverSucceededAsync(postgres, serverId, collectorName, cancellationToken);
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
    /// #6453: the sentence for a read with no rows while its collector's newest run is <c>SUCCESS</c> with no note, so the
    /// server answered and had nothing, and the caller answers <c>empty</c>. Null otherwise or when the log read fails.
    /// Call after <see cref="StatusAsync(NpgsqlDataSource, int, string, string, CancellationToken)"/> and the engine gate, which are stronger answers.
    /// </summary>
    public static async Task<string?> HealthyEmptyMessageAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        string what,
        (DateTime StartUtc, DateTime EndUtc)? range = null,
        CancellationToken cancellationToken = default) =>
        (await HealthyEmptyAsync(postgres, serverId, serverName, collectorName, what, range, cancellationToken))?.Message;

    /// <summary><see cref="HealthyEmptyMessageAsync"/> with the range's <c>window_state</c>, for a caller that answers with the envelope (#12948).</summary>
    public static async Task<HealthyEmpty?> HealthyEmptyAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        string what,
        (DateTime StartUtc, DateTime EndUtc)? range = null,
        CancellationToken cancellationToken = default)
    {
        string? status;
        string? errorMessage;
        DateTime? observedUtc;
        var quoteRun = true;

        try
        {
            (status, errorMessage, observedUtc) =
                await ReadOutcomeForAsync(postgres, serverId, collectorName, range, cancellationToken);
            /* #13447: no run in the range answers (there is none, or its refusal was outweighed), so the newest run of all says whether
               the collector is healthy. For a past range its time is not quoted. */
            if (status is null && range is not null)
            {
                quoteRun = !WatchedRange.IsPast(range);
                (status, errorMessage, observedUtc) = await ReadLatestOutcomeAsync(postgres, serverId, collectorName, cancellationToken);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }

        var message = CollectorRuntimePrecondition.HealthyEmptyMessage(serverName, collectorName, what, status, errorMessage, observedUtc, quoteRun: quoteRun);
        if (message is null || range is not { } asked)
        {
            return message is null ? null : new HealthyEmpty(message, null);
        }

        /* #12948: one clean run says nothing for the part of the range nobody watched. */
        var watched = await CollectorWatchReader.JudgeAsync(
            postgres, serverId, null, collectorName, asked.StartUtc, asked.EndUtc, cancellationToken: cancellationToken);
        return new HealthyEmpty(
            CollectorRuntimePrecondition.HealthyEmptyMessage(serverName, collectorName, what, status, errorMessage, observedUtc, watched, quoteRun)!,
            watched.IsAllClear ? null : watched.State);
    }

    /// <summary>
    /// #12137: the newest clean run (<c>SUCCESS</c>, no note) of one collector inside a window, to tell "found nothing" from
    /// "did not run" for a collector that stores rows only for findings. Bounded both sides so an <c>as_of</c> replay is not
    /// answered by a later run. $1 server_id, $2 collector, $3/$4 window.
    /// </summary>
    public const string CleanRunInWindowSql = CollectorOutcomeStatements.CleanRunInWindowSql;

    /// <summary>
    /// When <paramref name="collectorName"/> last completed a clean run for this server in (<paramref name="windowStartUtc"/>, <paramref name="windowEndUtc"/>], or null when it
    /// has none there or the read fails (no claim either way: the caller keeps its not-proven answer).
    /// </summary>
    public static async Task<DateTime?> CleanRunInWindowAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string collectorName,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = postgres.CreateCommand(CleanRunInWindowSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            DarlingMcpReadParameters.AddText(command, collectorName);
            DarlingMcpReadParameters.AddTimestamp(command, windowStartUtc);
            DarlingMcpReadParameters.AddTimestamp(command, windowEndUtc);
            return await command.ExecuteScalarAsync(cancellationToken) is DateTime at ? DateTime.SpecifyKind(at, DateTimeKind.Utc) : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>How long before now a window can end and still be judged by the current Excluded Databases list.</summary>
    private static readonly TimeSpan ExcludedListIsCurrentFor = TimeSpan.FromHours(1);

    /// <summary>The databases that a collector's schedule limits it to on one server, resolved as <see cref="StoreConfigProvider.ResolveDatabaseScope"/> does. Empty means every database.</summary>
    private static async Task<IReadOnlyList<string>> ReadDatabaseScopeAsync(NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(@"
SELECT COALESCE(
    (SELECT databases FROM config.config_collector_schedules WHERE collector_name = $2 AND server_id = $1),
    (SELECT databases FROM config.config_collector_schedules WHERE collector_name = $2 AND server_id IS NULL))");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, collectorName);
        return await command.ExecuteScalarAsync(cancellationToken) is string[] names
            ? names.Where(n => !string.IsNullOrWhiteSpace(n)).Select(n => n.Trim()).ToList()
            : Array.Empty<string>();
    }

    private static async Task<bool> DatabaseNotReadInWindowAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, DateTime windowStartUtc, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(DarlingPgExtensionAvailabilityReader.DatabaseNotReadInWindowSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, databaseName);
        DarlingMcpReadParameters.AddTimestamp(command, windowStartUtc);
        DarlingMcpReadParameters.AddTimestamp(command, windowEndUtc);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// The <c>not_collected</c> envelope for a named PostgreSQL database that no run looks at (#13451), because the server's Excluded
    /// Databases list names it, its newest database list at the window's end does not, or the schedule of <paramref name="collectorName"/> names other databases. An excluded database is <c>unavailable</c> for a past
    /// window, and so is one that <see cref="DarlingPgExtensionAvailabilityReader.DatabaseNotReadInWindowSql"/> finds unread in the window (#13617). Null for no name, a collected
    /// database or a server with no list yet.
    /// A server-wide clean run proves nothing for such a database, so call it before <see cref="CleanRunInWindowAsync"/>.
    /// </summary>
    public static async Task<string?> DatabaseNotCollectedAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, string? databaseName, DateTime windowStartUtc, DateTime windowEndUtc, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(databaseName))
        {
            return null;
        }

        var excluded = await DarlingDatabaseProtectionReader.ReadExcludedAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);
        /* PostgreSQL compares a plain entry byte for byte, as the collector does; only a wildcard entry uses the shared matcher. */
        if (excluded.Any(e => DatabaseNamePattern.IsPattern(e) ? DatabaseNamePattern.Matches(e, databaseName) : string.Equals(e, databaseName, StringComparison.Ordinal)))
        {
            /* #13617: the store keeps only the current list, so it cannot say whether a past window's runs looked at this database. */
            if (windowEndUtc < DateTime.UtcNow - ExcludedListIsCurrentFor)
            {
                return McpHelpers.Status(
                    "unavailable",
                    $"Database '{databaseName}' is on the Excluded Databases list of {serverName} now, and the store does not keep when it was added. It may not have been collected in this window, so this is NOT an all-clear.");
            }

            return McpHelpers.Status(
                "not_collected",
                $"Database '{databaseName}' is on the Excluded Databases list of {serverName}, so nothing is collected from it and this is NOT an all-clear.");
        }

        var known = await DarlingMcpDatabaseNames.CandidatesAsync(
            postgres, serverId, databaseName, windowEndUtc, cancellationToken, TimeSpan.FromSeconds(McpCommandDeadlines.ReadSeconds));
        if (known is not null && !known.Names.Contains(databaseName, StringComparer.Ordinal))
        {
            return McpHelpers.Status(
                "not_collected",
                $"{serverName} has no database '{databaseName}' in its newest database list at the end of this window (names are case-sensitive), so nothing was collected from it and this is NOT an all-clear.");
        }

        var scope = await ReadDatabaseScopeAsync(postgres, serverId, collectorName, cancellationToken);
        if (scope.Count > 0 && !scope.Contains(databaseName, StringComparer.Ordinal))
        {
            /* As with the Excluded Databases list, only the current schedule is known. */
            return windowEndUtc < DateTime.UtcNow - ExcludedListIsCurrentFor
                ? McpHelpers.Status(
                    "unavailable",
                    $"The schedule of {collectorName} on {serverName} names the databases it reads now, and '{databaseName}' is not one of them. The store does not keep when that was set, so this is NOT an all-clear.")
                : McpHelpers.Status(
                    "not_collected",
                    $"The schedule of {collectorName} on {serverName} names the databases it reads, and '{databaseName}' is not one of them, so nothing is collected from it and this is NOT an all-clear.");
        }

        return await DatabaseNotReadInWindowAsync(postgres, serverId, databaseName, windowStartUtc, windowEndUtc, cancellationToken)
            ? McpHelpers.Status(
                "unavailable",
                $"Database '{databaseName}' of {serverName} was not read in this window, for example because it was excluded or could not be opened then. The daily extension check read other databases and not this one, so this is NOT an all-clear.")
            : null;
    }

    /// <summary>
    /// The <c>precondition</c> envelope when the collector's <c>AppliesTo</c> gate is off while the server collects normally,
    /// else <c>null</c>. A collector not yet due gets <c>unavailable</c> (<see cref="CollectorRuntimePrecondition.GatedOffStatusWord"/>).
    /// Call after <see cref="StatusAsync(NpgsqlDataSource, int, string, string, CancellationToken)"/>, never instead of it: a recorded denial is better evidence.
    /// </summary>
    /// <param name="gateCandidates">Operator-facing text naming what could switch this collector off. The
    /// deciding facts are not persisted, so the caller supplies the candidates.</param>
    public static async Task<string?> GatedOffStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string collectorName,
        string gateCandidates,
        CancellationToken cancellationToken = default)
    {
        DateTime? collectorLastRunUtc;
        DateTime? serverLastCollectedUtc;
        DateTime? serverFirstCollectedUtc;
        DateTime? serviceStartedUtc;

        try
        {
            (collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc) =
                await ReadCollectorLastRunAsync(postgres, serverId, collectorName, cancellationToken);
            serviceStartedUtc = collectorLastRunUtc is null
                ? await ReadServiceStartedAsync(postgres, cancellationToken)
                : null;
        }
        catch (Exception)
        {
            /* Same rule as the rest of this class: a diagnostic that throws must not turn an honest miss
               into a read error. */
            return null;
        }

        var message = CollectorRuntimePrecondition.GatedOffMessage(
            serverName, collectorName, gateCandidates, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc);

        return message is null ? null : McpHelpers.Status(
            CollectorRuntimePrecondition.GatedOffStatusWord(collectorName, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc),
            message);
    }

    /// <summary>
    /// The <c>precondition</c> envelope when this server's recorded Query Store configuration says the databases the read covered are not recording
    /// runtime statistics, else <c>null</c> (no snapshot yet, or at least one database in scope is READ_WRITE).
    /// </summary>
    public static Task<string?> QueryStoreStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        string? databaseName,
        CancellationToken cancellationToken = default) =>
        QueryStoreStatusAsync(postgres, serverId, serverName, DatabaseFilter.One(databaseName), cancellationToken);

    /// <summary>
    /// #5245: <see cref="QueryStoreStatusAsync(NpgsqlDataSource,int,string,string,CancellationToken)"/> over a set of databases. The answer is silent (<c>null</c>)
    /// when at least one database in scope is READ_WRITE (Query Store collects somewhere the read could have looked, so the emptiness has another cause),
    /// and the precondition envelope when every database in scope reports not collecting. <see cref="DatabaseFilter.All"/> reads every database's state.
    /// </summary>
    public static Task<string?> QueryStoreStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        DatabaseFilter databases,
        CancellationToken cancellationToken = default) =>
        QueryStoreStatusAsync(postgres, serverId, serverName, databases, null, cancellationToken);

    /// <summary>The same for a read up to <paramref name="endUtc"/>: a past end is answered by the configuration stored then, not by today's (#13447).</summary>
    public static async Task<string?> QueryStoreStatusAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverName,
        DatabaseFilter databases,
        DateTime? endUtc,
        CancellationToken cancellationToken = default)
    {
        List<CollectorRuntimePrecondition.QueryStoreDatabaseState> states;
        DateTime? observedUtc;

        try
        {
            (states, observedUtc) =
                await ReadQueryStoreStatesAsync(postgres, serverId, databases, endUtc, cancellationToken);
        }
        catch (Exception)
        {
            return null;
        }

        var past = endUtc is { } end && WatchedRange.EndsInThePast(end, DateTime.UtcNow);
        var message = CollectorRuntimePrecondition.QueryStoreDisabledMessage(
            serverName, states, observedUtc, past);
        return message is null ? null : McpHelpers.Status(
            CollectorRuntimePrecondition.QueryStoreDisabledStatusWord(states), message, past ? new { past_range = true } : null);
    }

    /// <summary>
    /// #6554: the <c>not_collected</c> envelope for a Query Store read on a readable secondary with <c>query_store_replica</c> off, or <c>null</c>
    /// (the caller keeps its own answer) when the evidence does not say so or the read fails. This runs on a path that already found nothing.
    /// </summary>
    public static async Task<string?> QueryStoreReadableSecondaryStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken = default)
    {
        var message = await QueryStoreReadableSecondaryMessageAsync(postgres, serverId, serverName, cancellationToken);
        return message is null ? null : McpHelpers.Status(CollectorRuntimePrecondition.NotCollectedStatusWord, message);
    }

    /// <summary>
    /// #6554: why a Query Store read is empty on a readable secondary with <c>query_store_replica</c> off, or <c>null</c>.
    /// The one source of the wording (#7376). It reaches the same judgment as the scheduler's gate and collection health
    /// (#8402), so the two never disagree about whether a server is a secondary.
    /// </summary>
    public static Task<string?> QueryStoreReadableSecondaryMessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken = default) =>
        DarlingGatedCollectorRows.QueryStoreSecondaryMessageAsync(postgres, serverId, serverName, cancellationToken);

    /// <summary>
    /// #6181: the message for a Query Store read that found no sample ever stored, when the latest health snapshot says Query Store is on and the
    /// query_store collector's latest run succeeded (see <see cref="CollectorRuntimePrecondition.QueryStoreFirstIntervalMessage"/>). Null otherwise
    /// (state unknown, off, read-only, in error, or a failed or missing collector run) and the caller keeps its "may be OFF" text. Also null when either read fails.
    /// </summary>
    public static async Task<string?> QueryStoreFirstIntervalMessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        try
        {
            var (states, observedUtc) = await ReadQueryStoreStatesAsync(postgres, serverId, databases, null, cancellationToken);
            var (status, _, _) = await ReadLatestOutcomeAsync(postgres, serverId, "query_store", cancellationToken);
            return CollectorRuntimePrecondition.QueryStoreFirstIntervalMessage(serverName, states, status, observedUtc);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// #6074: the sentence a Query Store read that found nothing appends when a database it covers is not READ_WRITE
    /// (see <see cref="CollectorRuntimePrecondition.QueryStoreNotWritingHint"/>), from the <c>v_query_store_health</c> row <c>get_query_store_health</c> answers from.
    /// Null when every database in scope is collecting, there is no health row, or the read fails: a diagnostic must not turn an empty answer into an error.
    /// </summary>
    public static async Task<string?> QueryStoreNotWritingHintAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        try
        {
            var (states, observedUtc) = await ReadQueryStoreStatesAsync(postgres, serverId, databases, null, cancellationToken);
            return CollectorRuntimePrecondition.QueryStoreNotWritingHint(states, observedUtc);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>The payload member that carries <see cref="QueryStoreErrorNoteAsync"/>'s sentence on an answer with rows (#7675).</summary>
    public const string QueryStoreErrorNoteKey = "query_store_error_note";

    /// <summary>
    /// #7675: the sentence for an answer with rows when a database those rows come from has a Query Store in the ERROR state
    /// (<see cref="CollectorRuntimePrecondition.QueryStoreErrorNote"/>). Null when none is, there is no health row, or the read fails:
    /// a diagnostic must not turn rows already in hand into an error.
    /// </summary>
    public static async Task<string?> QueryStoreErrorNoteAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, IEnumerable<string> rowDatabases, CancellationToken cancellationToken = default)
    {
        try
        {
            var (states, observedUtc) = await ReadQueryStoreStatesAsync(postgres, serverId, databases, null, cancellationToken);
            return CollectorRuntimePrecondition.QueryStoreErrorNote(states, observedUtc, rowDatabases);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// <paramref name="answer"/> with <see cref="QueryStoreNotWritingHintAsync"/>'s sentence appended to its message when the
    /// answer is an empty or unavailable status (#6074). Other statuses (a precondition, a not-collected answer, an error) already say their own cause.
    /// </summary>
    public static async Task<string> WithQueryStoreNotWritingHintAsync(
        string answer, NpgsqlDataSource postgres, int serverId, string serverName, DatabaseFilter databases,
        IEnumerable<string>? rowDatabases = null, CancellationToken cancellationToken = default)
    {
        if (!McpHelpers.IsEmptyOrUnavailableStatus(answer))
        {
            /* #7675: an answer WITH rows (rowDatabases names the databases they come from) says so when one of those stores is in the
               ERROR state: its rows are old and nothing says so. A JSON object only; the empty and unavailable answers keep their hint. */
            if (rowDatabases is not null
                && await QueryStoreErrorNoteAsync(postgres, serverId, databases, rowDatabases, cancellationToken) is { } errorNote
                && System.Text.Json.Nodes.JsonNode.Parse(answer) is System.Text.Json.Nodes.JsonObject payload)
            {
                payload[QueryStoreErrorNoteKey] = errorNote;
                return payload.ToJsonString(McpHelpers.JsonOptions);
            }

            return answer;
        }

        /* #6554: on a readable secondary READ_ONLY is the normal state, so say it is not collected instead of hinting at a fault. */
        if (await QueryStoreReadableSecondaryStatusAsync(postgres, serverId, serverName, cancellationToken) is { } notCollected)
        {
            return notCollected;
        }

        return McpHelpers.AppendToMessage(answer, await QueryStoreNotWritingHintAsync(postgres, serverId, databases, cancellationToken));
    }

    private static Task<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)> ReadLatestOutcomeAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken) =>
        ReadOutcomeForAsync(postgres, serverId, collectorName, null, cancellationToken);

    private static Task<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)> ReadOutcomeForAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, (DateTime StartUtc, DateTime EndUtc)? range, CancellationToken cancellationToken) =>
        CollectorOutcomeStatements.ReadOutcomeAsync(postgres, serverId, collectorName, range, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>
    /// #6932: when the newest collecting service process started, from the <c>config.service_version</c> row each service host writes at startup,
    /// or null when no host has recorded one. Read only for a collector with no run at all: a collector an upgrade adds waits one cadence after this
    /// instant for its first slot, and the server's first collection (long ago) cannot say so.
    /// </summary>
    private static async Task<DateTime?> ReadServiceStartedAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand("SELECT MAX(process_started_at) FROM config.service_version");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime started ? DateTime.SpecifyKind(started, DateTimeKind.Utc) : null;
    }

    private static async Task<(DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)>
        ReadCollectorLastRunAsync(
            NpgsqlDataSource postgres,
            int serverId,
            string collectorName,
            CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(CollectorLastRunSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, collectorName);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            /* No row is impossible for this shape (all three are scalar subqueries), but answering "the
               server has collected nothing" keeps the caller on its existing miss rather than asserting a
               gate from a read that told us nothing. */
            return (null, null, null);
        }

        return CollectorRuntimePrecondition.CollectorLastRunFrom(reader);
    }

    private static async Task<(List<CollectorRuntimePrecondition.QueryStoreDatabaseState> States, DateTime? ObservedUtc)>
        ReadQueryStoreStatesAsync(
            NpgsqlDataSource postgres,
            int serverId,
            DatabaseFilter databases,
            DateTime? endUtc,
            CancellationToken cancellationToken)
    {
        var pastEnd = endUtc is { } end && WatchedRange.EndsInThePast(end, DateTime.UtcNow) ? endUtc : null;
        var states = new List<CollectorRuntimePrecondition.QueryStoreDatabaseState>();
        var lookbackMinutes = databases.IsAll
            ? 0
            : CollectorRuntimePrecondition.QueryStoreStateLookbackMinutes(
                await CollectorWatchReader.EffectiveIntervalMinutesAsync(postgres, serverId, QueryStoreHealthCollector.Instance.Name, cancellationToken));

        await using var command = postgres.CreateCommand(pastEnd is null ? LatestQueryStoreStatesSql : QueryStoreStatesAsOfSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddInt(command, lookbackMinutes);
        if (pastEnd is { } bound)
        {
            DarlingMcpReadParameters.AddTimestamp(command, bound);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            states.Add(new CollectorRuntimePrecondition.QueryStoreDatabaseState(
                reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc)));
        }

        return CollectorRuntimePrecondition.NewestCapture(states);
    }
}
