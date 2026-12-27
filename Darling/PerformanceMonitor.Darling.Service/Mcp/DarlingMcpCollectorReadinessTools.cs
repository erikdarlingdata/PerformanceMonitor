/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #9417: the install check. <c>get_collection_health</c> lists only collectors that have logged, so this read keys to
/// <c>service.started_at</c>: per server and collector, the first good cycle since the start, errors and skips since, and those still due.
/// <para>Due excludes collectors disabled by the schedule, not collected on the server's engine (or Always On off, or a readable Query
/// Store secondary), and fixed time of day ones. A recent run before the start waits out its interval (see
/// <see cref="DarlingWorker.ComputeSeededNextDue"/>, <c>not yet due</c>). Never run or overdue is due from the start.</para>
/// <para>The first full cycle is when every collector due at the start had a good cycle on every enrolled server. Null ("not yet") until
/// then, and it never goes back: a later-due collector that keeps failing does not hold it.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpCollectorReadinessTools
{
    /// <summary>The waiting rows one answer lists. The counts at the top cover every waiting pair, listed or not.</summary>
    internal const int MaxWaitingRows = 200;

    /// <summary>The characters of a failure's text one waiting row carries (#9880). A longer text is cut at a word boundary and the row says so.</summary>
    internal const int RowErrorChars = 300;

    /// <summary>The characters of a failure's text one precondition group carries (#9880). The group carries the text once for every server it covers, so it affords the whole remedy of the setup steps the service writes.</summary>
    internal const int GroupErrorChars = 1000;

    /// <summary>The characters the failure read fetches, so the cut lands in code at a word boundary and never inside a word in SQL (#9880).</summary>
    internal const int ErrorReadChars = 4000;

    /// <summary>The newest runs of a waiting pair the failure read looks through for its newest failure (#9880).</summary>
    internal const int FailureLookbackRuns = 20;

    /// <summary>Example servers a precondition group names. The count says how many the group covers.</summary>
    internal const int ExampleServers = 5;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_collector_readiness"), Description(
        "Collector check after an install or restart: since THIS service process started, which due collectors have not had a good cycle yet. The store's own install safety is get_store_maintenance_readiness. One-line verdict first, then the waiting list, then done. "
        + "Omit server_name for every enabled server (waiting rows plus one done summary per server); give one server for every collector's first good cycle, errors and skips since the start. "
        + "Disabled collectors and ones not collected on the server's engine are not waiting. <<GUIDE>> "
        + "Reads the collection log since the service's own start instant (the started_at get_collection_health carries) and the collector schedules. "
        + "verdict says either that every due collector has a good cycle since the start, or how many have not and the longest wait. "
        + "waiting lists each (server, collector) due with no good cycle since the start: waiting_since is when it came due (the start, or later for a collector that ran just before the restart and waits out its interval), plus errors_since_start, skips_since_start and the newest error. "
        + "not_yet_due_count (collectors_not_yet_due per server in the fleet answer) counts collectors that ran just before the restart and are not due again yet, and fixed_time_count (collectors_fixed_time) counts collectors that run at a set time of day and have no good cycle since the start, and neither is waiting. "
        + "done lists the collectors with a good cycle since the start: first_good_at, errors_since_start and skips_since_start for one server, one summary row per server (counts of collectors, no error counts) for the fleet. "
        + "first_full_cycle is the first moment every collector that was due at the start had a good cycle on every enrolled server: status reached with at, or not yet with at null. "
        + "A good cycle is a SUCCESS run. An error is ERROR, PERMISSIONS, EXTENSION_MISSING, SESSION_MISSING or ABANDONED. A skip is any other status, such as SKIPPED or YIELDED. "
        + "A collector held by a setup step on the monitored server (a named skip: an extension not created or not preloaded, a grant refused, an Extended Events session not running) is not waiting on the service: precondition_count counts those, precondition_held lists one group per collector and status with the number of servers it holds and a few example servers, and waiting_count does not include them, so it reaches zero on a finished install. The newest failure is looked for among each waiting pair's newest 20 runs since the start: a pair whose newest 20 runs hold no failure stays waiting and its row has no last_error. "
        + "A group carries the newest server's text in last_error (text_server names that server) and distinct_texts, how many different texts the group's servers wrote: a remedy such as CREATE EXTENSION names the database its server connects to, so when distinct_texts is above 1 get_collection_log (server_name, collector_name) carries each server's own text. "
        + "The start is the process start, so a restart resets the read. waiting is cut at 200 rows, oldest wait first; waiting_count is the total. The reply is also held to the 32,768-byte response budget: budget_truncated = true says waiting rows were left off the end, and budget_note names the offset that reads on; precondition_held_truncated = true says precondition_held groups were left off its end and budget_note says how many; over_budget = true says the per-server summaries alone are over it and server_name reads one server. "
        + "A waiting row's last_error is cut at a word boundary when it is long, and last_error_cut says so: get_collection_log (server_name, collector_name) carries the whole text.")]
    public static Task<string> GetCollectorReadiness(
        NpgsqlDataSource postgres,
        [Description("Optional server name or display name. Omit for every enabled server.")] string? server_name = null,
        [Description("Waiting rows to skip before the page, in the answer's order (a page start). 0 or more, default 0; budget_note names the offset that reads on when budget_truncated is true.")] int offset = 0,
        CancellationToken cancellationToken = default) =>
        GetCollectorReadiness(postgres, server_name, AlertReadFailureCounter.Shared.CountingSince, DateTime.UtcNow, cancellationToken, offset);

    /// <summary>The read with the start instant and the clock passed in, so a test sets the start without restarting a process.</summary>
    internal static async Task<string> GetCollectorReadiness(
        NpgsqlDataSource postgres, string? server_name, DateTime startUtc, DateTime nowUtc, CancellationToken cancellationToken, int offset = 0,
        int budgetBytes = McpResponseBudget.DefaultBytes)
    {
        if (offset < 0)
        {
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0 or more.");
        }

        int? onlyServerId = null;
        if (!string.IsNullOrWhiteSpace(server_name))
        {
            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
            if (error is not null)
            {
                return error;
            }

            onlyServerId = resolved.ServerId;
        }

        try
        {
            var servers = await ReadServersAsync(postgres, cancellationToken);
            if (onlyServerId is int only)
            {
                servers = servers.Where(s => s.ServerId == only).ToList();
                if (servers.Count == 0)
                {
                    return McpHelpers.Status("empty", $"{server_name!.Trim()} is not enabled, so no collector is due on it.");
                }
            }

            if (servers.Count == 0)
            {
                return McpHelpers.Status("unavailable", "No enabled server is registered, so no collector is due.");
            }

            var gatedByServer = await FleetEngineGatedCollectors.ReadAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var alwaysOnOff = await FleetAlwaysOnOff.ReadAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var queryStoreSecondary = await DarlingGatedCollectorRows.QueryStoreSecondaryFleetMessagesAsync(postgres, servers, cancellationToken);
            var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId: null, cancellationToken, throwOnFailure: true);
            var runTimes = (await DarlingCliCommands.ReadCollectorRunTimeRowsAsync(postgres, null, cancellationToken))
                .Select(r => new RunTimeOverride(r.ServerId, r.CollectorName, r.RunAtMinute))
                .ToList();
            var schedules = StoreConfigProvider.MergeRunTimes(overrides, runTimes);

            /* The (server, collector) pairs a server is expected to run, and what keeps the rest out of the wait. */
            /* #12056: a stock-kind PostgreSQL server may be RDS or self-hosted and the registry cannot say which, so a collector that runs only on an
               RDS endpoint is due there once it has logged a run, which only an RDS endpoint does. Waiting on it before then would hold a
               self-hosted server's first full cycle for ever. */
            var endpointGated = await ReadLoggedEndpointGatedAsync(postgres, servers.Select(sv => sv.ServerId).ToArray(), startUtc - DarlingWorker.WatermarkFloorLookback, cancellationToken);
            var needsEndpointByKind = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
            HashSet<string> NeedsEndpoint(string? kind)
            {
                var key = kind ?? string.Empty;
                if (!needsEndpointByKind.TryGetValue(key, out var names))
                {
                    names = CollectorCatalog.All.Where(d => CollectorEngineCapability.NeedsAwsRdsEndpoint(d, kind)).Select(d => d.Name).ToHashSet(StringComparer.Ordinal);
                    needsEndpointByKind[key] = names;
                }

                return names;
            }

            var pairs = new List<Pair>();
            var notCollected = 0;
            var disabled = 0;
            foreach (var server in servers)
            {
                gatedByServer.TryGetValue(server.ServerId, out var gated);
                foreach (var definition in CollectorCatalog.All)
                {
                    var name = definition.Name;
                    if ((gated is not null && gated.Contains(name))
                        || (NeedsEndpoint(server.EngineKind).Contains(name) && !endpointGated.Contains((server.ServerId, name)))
                        || (DarlingGatedCollectorRows.IsAlwaysOnCollector(name) && alwaysOnOff.Contains(server.ServerId))
                        || (name == DarlingGatedCollectorRows.QueryStoreSecondaryCollector && queryStoreSecondary.ContainsKey(server.ServerId)))
                    {
                        notCollected++;
                        continue;
                    }

                    if (!CollectorScheduleDefaults.All.ContainsKey(name))
                    {
                        continue;
                    }

                    var schedule = StoreConfigProvider.ResolveSchedule(name, server.ServerId, schedules);
                    if (!schedule.Enabled)
                    {
                        disabled++;
                        continue;
                    }

                    pairs.Add(new Pair(
                        server.ServerId, name,
                        CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes),
                        schedule.RunAtMinute is not null));
                }
            }

            var firstGood = await ReadFirstGoodAsync(postgres, pairs, startUtc, nowUtc, cancellationToken);
            var before = await ReadLastRunBeforeStartAsync(postgres, pairs, startUtc, cancellationToken);

            return await ComposeAsync(
                servers, pairs, firstGood, before, startUtc, nowUtc, notCollected, disabled, onlyServerId is not null,
                detailPairs => ReadDetailAsync(postgres, detailPairs, startUtc, nowUtc, cancellationToken),
                failurePairs => ReadFailuresAsync(postgres, failurePairs, startUtc, nowUtc, cancellationToken),
                offset, budgetBytes);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_collector_readiness", ex);
        }
    }

    /// <summary>
    /// The (server, collector) pairs of the RDS-endpoint collectors that logged a run since <paramref name="fromUtc"/>, the evidence that
    /// the server is on an RDS endpoint (#12056). Keyed probes like <see cref="FirstGoodSql"/>: an <c>EXISTS</c> would
    /// hash-aggregate every row since the floor. The caller passes <see cref="DarlingWorker.WatermarkFloorLookback"/>'s
    /// floor. No row since it counts as not collected.
    /// </summary>
    internal static readonly string LoggedEndpointGatedSql = @"
SELECT s.server_id, n.collector_name
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN unnest($2::text[]) AS n(collector_name)
CROSS JOIN LATERAL (
    SELECT 1 AS one
    FROM collection_log x
    WHERE x.server_id = s.server_id
    AND   x.collector_name = n.collector_name
    AND   x.collection_time >= $3
    ORDER BY x.collection_time DESC
    LIMIT 1
) AS g";

    private static async Task<HashSet<(int ServerId, string Collector)>> ReadLoggedEndpointGatedAsync(
        NpgsqlDataSource postgres, int[] serverIds, DateTime fromUtc, CancellationToken cancellationToken)
    {
        var names = CollectorCatalog.All
            .Where(d => CollectorEngineCapability.NeedsAwsRdsEndpoint(d, MonitoredEngineKind.Postgres))
            .Select(d => d.Name)
            .ToArray();
        var logged = new HashSet<(int, string)>();
        if (names.Length == 0 || serverIds.Length == 0)
        {
            return logged;
        }

        await using var command = postgres.CreateCommand(LoggedEndpointGatedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = serverIds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = names });
        DarlingMcpReadParameters.AddTimestamp(command, fromUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            logged.Add((reader.GetInt32(0), reader.GetString(1)));
        }

        return logged;
    }

    internal sealed record Pair(int ServerId, string Collector, int IntervalMinutes, bool RunsAtFixedTime);

    internal sealed record Detail(long Errors, long Skips);

    /// <summary>The newest failed run of a pair since the start: its <c>collection_log</c> status, when it ran and its text (read to <see cref="ErrorReadChars"/>).</summary>
    internal sealed record Failure(string Status, DateTime At, string? Text);

    private static async Task<List<CollectorFleetLiveness.ServerFacts>> ReadServersAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var servers = new List<CollectorFleetLiveness.ServerFacts>();
        await using var command = postgres.CreateCommand(DarlingMcpDataTools.FleetServersSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            servers.Add(DarlingMcpDataTools.ReadServerFacts(reader));
        }

        return servers;
    }

    /// <summary>
    /// The first good cycle of each pair since the start, one keyed probe per pair on <c>idx_collection_log_watermark</c>, so the cost does not
    /// follow uptime (#9417). A good cycle is a SUCCESS that did not abandon its work. The abandoned-by-note rule is collection health's, made
    /// NULL-safe: a NULL <c>rows_collected</c> counts as not abandoned.
    /// </summary>
    internal static readonly string FirstGoodSql = $@"
SELECT p.server_id, p.collector_name, g.collection_time
FROM unnest($1::int[], $2::text[]) AS p(server_id, collector_name)
CROSS JOIN LATERAL (
    SELECT x.collection_time
    FROM collection_log x
    WHERE x.server_id = p.server_id
    AND   x.collector_name = p.collector_name
    AND   x.collection_time >= $3
    AND   x.collection_time <= $4
    AND   x.status = 'SUCCESS'
    AND   NOT COALESCE({EnumeratedCollectorDriver.AbandonedByNotePredicateSql}, false)
    ORDER BY x.collection_time
    LIMIT 1
) g";

    /// <summary>
    /// The errors and other non-success runs since the start, per pair. The caller names only the pairs it will show, so this never scans the
    /// fleet's rows since the start (#9417). An error is a failure status or a SUCCESS that abandoned its work.
    /// </summary>
    internal static readonly string DetailSql = $@"
SELECT p.server_id, p.collector_name, d.errors, d.skips
FROM unnest($1::int[], $2::text[]) AS p(server_id, collector_name)
CROSS JOIN LATERAL (
    SELECT COUNT(*) FILTER (WHERE status IN ({CollectorFleetLiveness.FailureStatusSqlList})
                            OR (status = 'SUCCESS' AND COALESCE({EnumeratedCollectorDriver.AbandonedByNotePredicateSql}, false))) AS errors,
           COUNT(*) FILTER (WHERE status IS NULL OR status NOT IN ('SUCCESS', {CollectorFleetLiveness.FailureStatusSqlList})) AS skips
    FROM collection_log x
    WHERE x.server_id = p.server_id
    AND   x.collector_name = p.collector_name
    AND   x.collection_time >= $3
    AND   x.collection_time <= $4
) d";

    /// <summary>
    /// The newest failed run of each waiting pair among its newest <see cref="FailureLookbackRuns"/> runs since the start (#9880). The
    /// status filter is outside the probe because <c>idx_collection_log_watermark</c> has no status. A setup-step skip
    /// is told apart by <see cref="CollectorRuntimePrecondition.IsNamedSkip"/>. A pair with no failure has no row. Text
    /// is read to <see cref="ErrorReadChars"/>.
    /// </summary>
    internal static readonly string FailureSql = $@"
SELECT p.server_id, p.collector_name, f.status, f.collection_time, left(f.error_message, {ErrorReadChars})
FROM unnest($1::int[], $2::text[]) AS p(server_id, collector_name)
CROSS JOIN LATERAL (
    SELECT r.status, r.collection_time, r.error_message
    FROM (
        SELECT x.status, x.collection_time, x.error_message
        FROM collection_log x
        WHERE x.server_id = p.server_id
        AND   x.collector_name = p.collector_name
        AND   x.collection_time >= $3
        AND   x.collection_time <= $4
        ORDER BY x.collection_time DESC
        LIMIT {FailureLookbackRuns}
    ) r
    WHERE r.status IN ({CollectorFleetLiveness.FailureStatusSqlList})
    ORDER BY r.collection_time DESC
    LIMIT 1
) f";

    internal static async Task<Dictionary<(int ServerId, string Collector), DateTime>> ReadFirstGoodAsync(
        NpgsqlDataSource postgres, List<Pair> pairs, DateTime startUtc, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var rows = new Dictionary<(int, string), DateTime>();
        if (pairs.Count == 0)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(FirstGoodSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddPairParameters(command, pairs);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, nowUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows[(reader.GetInt32(0), reader.GetString(1))] = reader.GetDateTime(2);
        }

        return rows;
    }

    internal static async Task<Dictionary<(int ServerId, string Collector), Detail>> ReadDetailAsync(
        NpgsqlDataSource postgres, List<Pair> pairs, DateTime startUtc, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var rows = new Dictionary<(int, string), Detail>();
        if (pairs.Count == 0)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(DetailSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddPairParameters(command, pairs);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, nowUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows[(reader.GetInt32(0), reader.GetString(1))] = new Detail(
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3));
        }

        return rows;
    }

    internal static async Task<Dictionary<(int ServerId, string Collector), Failure>> ReadFailuresAsync(
        NpgsqlDataSource postgres, List<Pair> pairs, DateTime startUtc, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var rows = new Dictionary<(int, string), Failure>();
        if (pairs.Count == 0)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(FailureSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddPairParameters(command, pairs);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, nowUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows[(reader.GetInt32(0), reader.GetString(1))] = new Failure(
                reader.GetString(2), reader.GetDateTime(3), reader.IsDBNull(4) ? null : reader.GetString(4));
        }

        return rows;
    }

    /// <summary>The separators dropped from the end of a cut text along with whitespace.</summary>
    private const string TrailingSeparators = ",;:-(";

    /// <summary>
    /// <paramref name="text"/> cut to at most <paramref name="max"/> characters at the last whitespace within the limit (#9880), dropping the
    /// trailing punctuation. With no whitespace in range it cuts at the limit on a whole text element. The caller's <c>*_cut</c> flag is the marker.
    /// </summary>
    internal static (string? Text, bool Cut) CutAtWord(string? text, int max)
    {
        if (text is null || text.Length <= max)
        {
            return (text, false);
        }

        var end = max;
        /* A space right after the limit means the text up to it already ends on a word. */
        if (!char.IsWhiteSpace(text[max]))
        {
            while (end > 0 && !char.IsWhiteSpace(text[end - 1]))
            {
                end--;
            }

            if (end == 0)
            {
                end = McpHelpers.TextElementCutLength(text, max);
            }
        }

        /* Whitespace and the separators trim together, so "run x - " ends "run x" and never "run x ". */
        var keptLength = end;
        while (keptLength > 0 && (char.IsWhiteSpace(text[keptLength - 1]) || TrailingSeparators.Contains(text[keptLength - 1])))
        {
            keptLength--;
        }

        var kept = text[..keptLength];
        return (kept.Length == 0 ? text[..McpHelpers.TextElementCutLength(text, max)] : kept, true);
    }

    private static void AddPairParameters(NpgsqlCommand command, List<Pair> pairs)
    {
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = pairs.Select(p => p.ServerId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.Collector).ToArray() });
    }

    /// <summary>
    /// The newest run of each pair before the start, by one keyed index seek per pair, no further back than
    /// <c>$4</c>. A pair with no run in that span has no entry.
    /// </summary>
    internal const string LastRunBeforeStartSql = @"
SELECT p.server_id, p.collector_name, l.collection_time
FROM unnest($1::int[], $2::text[]) AS p(server_id, collector_name)
CROSS JOIN LATERAL (
    SELECT x.collection_time
    FROM collection_log x
    WHERE x.server_id = p.server_id
    AND   x.collector_name = p.collector_name
    AND   x.collection_time < $3
    AND   x.collection_time >= $4
    ORDER BY x.collection_time DESC
    LIMIT 1
) l";

    /// <summary>The last run the worker seeds each pair's schedule with: two days back, then further for a pair whose interval needs it (#13428).</summary>
    internal static async Task<Dictionary<(int ServerId, string Collector), DateTime>> ReadLastRunBeforeStartAsync(
        NpgsqlDataSource postgres, List<Pair> pairs, DateTime startUtc, CancellationToken cancellationToken)
    {
        var rows = await ReadLastRunBeforeStartAsync(postgres, pairs, startUtc, DarlingWorker.WatermarkFloorLookback, cancellationToken);
        var older = pairs
            .Where(p => !rows.ContainsKey((p.ServerId, p.Collector))
                && CollectorRunTimeReads.LastRunLookbackFor(p.IntervalMinutes) > DarlingWorker.WatermarkFloorLookback)
            .ToList();
        if (older.Count == 0)
        {
            return rows;
        }

        var logged = await ReadLastRunBeforeStartAsync(
            postgres, older, startUtc, older.Max(p => CollectorRunTimeReads.LastRunLookbackFor(p.IntervalMinutes)), cancellationToken);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        foreach (var pair in older)
        {
            var key = (pair.ServerId, pair.Collector);
            var lookback = CollectorRunTimeReads.LastRunLookbackFor(pair.IntervalMinutes);
            DateTime? last = logged.TryGetValue(key, out var run)
                ? run
                : await CollectorRunTimeReads.ReadNewestCollectedRowAsync(
                    connection, pair.ServerId, pair.Collector, lookback, startUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (last is DateTime found && found >= startUtc - lookback)
            {
                rows[key] = found;
            }
        }

        return rows;
    }

    private static async Task<Dictionary<(int ServerId, string Collector), DateTime>> ReadLastRunBeforeStartAsync(
        NpgsqlDataSource postgres, List<Pair> pairs, DateTime startUtc, TimeSpan lookback, CancellationToken cancellationToken)
    {
        var rows = new Dictionary<(int, string), DateTime>();
        if (pairs.Count == 0)
        {
            return rows;
        }

        await using var command = postgres.CreateCommand(LastRunBeforeStartSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = pairs.Select(p => p.ServerId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.Collector).ToArray() });
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc - lookback);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows[(reader.GetInt32(0), reader.GetString(1))] = reader.GetDateTime(2);
        }

        return rows;
    }

    /// <summary>One pair's place in the wait, from what the log holds. Pure, so a test drives every state with a fixed clock.</summary>
    internal enum PairState
    {
        Done,
        Waiting,
        NotYetDue,
        FixedTime,
    }

    /// <summary>
    /// The state of one pair, and when it came due. A good cycle since the start is done. Otherwise the pair is due from the start when it never
    /// ran or was overdue at the start (<c>last run + interval</c> at or before the start), and from <c>last run + interval</c> when it ran
    /// recently: waiting once that has passed, not yet due before. A fixed-time collector is never counted as waiting.
    /// </summary>
    internal static (PairState State, DateTime? DueAt, bool DueAtStart) Classify(
        DateTime? firstGoodUtc, DateTime? lastRunBeforeStartUtc, int intervalMinutes, bool runsAtFixedTime, DateTime startUtc, DateTime nowUtc)
    {
        if (runsAtFixedTime)
        {
            return (firstGoodUtc is null ? PairState.FixedTime : PairState.Done, null, false);
        }

        var dueAt = lastRunBeforeStartUtc is DateTime last ? last.AddMinutes(intervalMinutes) : startUtc;
        var dueAtStart = dueAt <= startUtc;
        if (dueAtStart)
        {
            dueAt = startUtc;
        }

        if (firstGoodUtc is not null)
        {
            return (PairState.Done, dueAt, dueAtStart);
        }

        return (dueAt <= nowUtc ? PairState.Waiting : PairState.NotYetDue, dueAt, dueAtStart);
    }

    private static string Stamp(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Utc).ToString("o");

    private static string Name(CollectorFleetLiveness.ServerFacts s) => string.IsNullOrEmpty(s.DisplayName) ? s.ServerName : s.DisplayName;

    /// <summary>
    /// Builds the answer. <paramref name="readDetail"/> reads errors and skips for the pairs given, so the fleet answer's done rows carry
    /// no error counts (#9417). <paramref name="readFailures"/> reads each waiting pair's newest failure (#9880): a
    /// named skip (<see cref="CollectorRuntimePrecondition.IsNamedSkip"/>) is counted apart and listed once per
    /// distinct setup step with its servers. <paramref name="offset"/> starts the waiting page and
    /// <paramref name="budgetBytes"/> caps the reply.
    /// </summary>
    internal static async Task<string> ComposeAsync(
        List<CollectorFleetLiveness.ServerFacts> servers,
        List<Pair> pairs,
        Dictionary<(int ServerId, string Collector), DateTime> firstGood,
        Dictionary<(int ServerId, string Collector), DateTime> before,
        DateTime startUtc, DateTime nowUtc, int notCollected, int disabled, bool singleServer,
        Func<List<Pair>, Task<Dictionary<(int ServerId, string Collector), Detail>>> readDetail,
        Func<List<Pair>, Task<Dictionary<(int ServerId, string Collector), Failure>>> readFailures,
        int offset = 0, int budgetBytes = McpResponseBudget.DefaultBytes)
    {
        var byServer = servers.ToDictionary(s => s.ServerId);
        var waiting = new List<(CollectorFleetLiveness.ServerFacts Server, Pair Pair, DateTime DueAt, bool DueAtStart)>();
        var doneRows = new List<(CollectorFleetLiveness.ServerFacts Server, string Collector, DateTime FirstGood)>();
        var notYetDue = 0;
        var fixedTime = 0;
        var dueAtStartTotal = 0;
        var dueAtStartDone = 0;
        DateTime? lastFirstGood = null;
        var perServer = servers.ToDictionary(s => s.ServerId, _ => new ServerTally());

        foreach (var pair in pairs)
        {
            var server = byServer[pair.ServerId];
            DateTime? good = firstGood.TryGetValue((pair.ServerId, pair.Collector), out var g0) ? g0 : null;
            DateTime? last = before.TryGetValue((pair.ServerId, pair.Collector), out var ran) ? ran : null;
            var (state, dueAt, dueAtStart) = Classify(
                good, last, pair.IntervalMinutes, pair.RunsAtFixedTime, startUtc, nowUtc);
            var tally = perServer[pair.ServerId];
            if (dueAtStart)
            {
                dueAtStartTotal++;
                tally.DueAtStart++;
            }

            switch (state)
            {
                case PairState.Done:
                    doneRows.Add((server, pair.Collector, good!.Value));
                    tally.Done++;
                    if (dueAtStart)
                    {
                        dueAtStartDone++;
                        tally.DueAtStartDone++;
                        lastFirstGood = lastFirstGood is null || good > lastFirstGood ? good : lastFirstGood;
                        tally.LastDueAtStartGood = tally.LastDueAtStartGood is null || good > tally.LastDueAtStartGood ? good : tally.LastDueAtStartGood;
                    }

                    break;
                case PairState.Waiting:
                    waiting.Add((server, pair, dueAt!.Value, dueAtStart));
                    tally.Waiting++;
                    break;
                case PairState.NotYetDue:
                    notYetDue++;
                    tally.NotYetDue++;
                    break;
                default:
                    fixedTime++;
                    tally.FixedTime++;
                    break;
            }
        }

        /* A waiting pair whose newest failure is a named skip is held by a setup step on the monitored server (#9880). It leaves the wait and the
           first full cycle, which the service cannot finish for it, and is counted on its own. */
        var failures = await readFailures(waiting.Select(w => w.Pair).ToList());
        var heldRows = new List<(CollectorFleetLiveness.ServerFacts Server, Pair Pair, DateTime DueAt, Failure Failure)>();
        var stillWaiting = new List<(CollectorFleetLiveness.ServerFacts Server, Pair Pair, DateTime DueAt)>();
        foreach (var w in waiting)
        {
            if (failures.TryGetValue((w.Pair.ServerId, w.Pair.Collector), out var failure) && CollectorRuntimePrecondition.IsNamedSkip(failure.Status))
            {
                var tally = perServer[w.Pair.ServerId];
                tally.Waiting--;
                tally.Held++;
                if (w.DueAtStart)
                {
                    dueAtStartTotal--;
                    tally.DueAtStart--;
                }

                heldRows.Add((w.Server, w.Pair, w.DueAt, failure));
            }
            else
            {
                stillWaiting.Add((w.Server, w.Pair, w.DueAt));
            }
        }

        var ordered = stillWaiting
            .OrderBy(w => w.DueAt)
            .ThenBy(w => Name(w.Server), StringComparer.OrdinalIgnoreCase)
            .ThenBy(w => w.Pair.Collector, StringComparer.Ordinal)
            .ToList();
        var waitingServers = ordered.Select(w => w.Server.ServerId).Distinct().Count();

        /* The first full cycle is over the pairs that were due at the start and are not held by a setup step, so a collector that only came due later, done or waiting, cannot move it. Once every such pair has a good cycle it stays reached. */
        var reached = dueAtStartTotal > 0 && dueAtStartDone == dueAtStartTotal;
        string fullCycleStatus;
        if (reached)
        {
            fullCycleStatus = "reached";
        }
        else if (dueAtStartTotal == 0)
        {
            fullCycleStatus = "nothing due at the start";
        }
        else
        {
            fullCycleStatus = "not yet";
        }

        var held = heldRows.Count;
        var dueTotal = doneRows.Count + ordered.Count + held;
        var heldClause = held == 0
            ? ""
            : $"{held} more collector(s) on {heldRows.Select(h => h.Server.ServerId).Distinct().Count()} server(s) are held by a setup step on the monitored server, which the service cannot do (precondition_held names each step and the servers it holds)";

        /* The all-done verdict names each count as the reply's own fields do: not_yet_due_count as "not due yet" and fixed_time_count as the set-time collectors with no good cycle since the start (#9585). The waiting verdict names neither, and the two fields and the note carry them. */
        string verdict;
        if (ordered.Count == 0)
        {
            verdict = $"Every due collector {(held > 0 ? "that a setup step is not holding " : "")}has a good cycle since the service started at {Stamp(startUtc)}: {doneRows.Count} done on {servers.Count} server(s)"
                + (notYetDue > 0 ? $", {notYetDue} not due yet" : "")
                + (fixedTime > 0 ? $", {fixedTime} run at a set time and have no good cycle since the start" : "")
                + (held > 0 ? $", {heldClause}" : "")
                + (reached ? $". First full cycle at {Stamp(lastFirstGood!.Value)}." : ".");
        }
        else
        {
            var longest = ordered[0];
            verdict = $"{ordered.Count} of {dueTotal} due collector(s) on {waitingServers} server(s) have no good cycle since the service started at {Stamp(startUtc)}. "
                + $"Longest wait: {longest.Pair.Collector} on {Name(longest.Server)} since {Stamp(longest.DueAt)}. "
                + (held > 0 ? $"{char.ToUpperInvariant(heldClause[0])}{heldClause[1..]}. " : "")
                + (reached ? $"First full cycle at {Stamp(lastFirstGood!.Value)}." : "First full cycle: not yet.");
        }

        var start = Math.Min(offset, ordered.Count);
        var page = ordered.Skip(start).Take(MaxWaitingRows).ToList();
        var detail = await readDetail(singleServer ? pairs : page.Select(w => w.Pair).ToList());
        Detail? DetailOf(string collector, int serverId) => detail.TryGetValue((serverId, collector), out var d) ? d : null;

        var waitingRows = page.Select(w =>
        {
            var d = DetailOf(w.Pair.Collector, w.Pair.ServerId);
            failures.TryGetValue((w.Pair.ServerId, w.Pair.Collector), out var failure);
            var (text, cut) = CutAtWord(failure?.Text, RowErrorChars);
            return (object)new
            {
                server = Name(w.Server),
                collector = w.Pair.Collector,
                waiting_since = Stamp(w.DueAt),
                errors_since_start = d?.Errors ?? 0,
                skips_since_start = d?.Skips ?? 0,
                last_error = text,
                last_error_cut = cut,
                last_error_at = failure is null ? null : Stamp(failure.At),
            };
        }).ToList();

        /* One group per collector and status, never per text (#9880): a named skip's text carries the connected database ("run CREATE EXTENSION x in database 'name'"), and other texts may carry a server or an object name, so on a fleet whose servers connect to different databases a group per text is a group per server. The group carries the newest text with the server it came from, and distinct_texts says how many different texts the group's servers wrote. */
        var heldGroups = heldRows
            .GroupBy(h => (h.Pair.Collector, h.Failure.Status))
            .Select(g =>
            {
                var newest = g
                    .OrderByDescending(h => h.Failure.At)
                    .ThenBy(h => Name(h.Server), StringComparer.OrdinalIgnoreCase)
                    .First();
                var (text, cut) = CutAtWord(string.IsNullOrEmpty(newest.Failure.Text) ? null : newest.Failure.Text, GroupErrorChars);
                var names = g.Select(h => Name(h.Server)).Distinct(StringComparer.OrdinalIgnoreCase).OrderBy(n => n, StringComparer.OrdinalIgnoreCase).ToList();
                return new
                {
                    collector = g.Key.Collector,
                    status = g.Key.Status,
                    servers = names.Count,
                    example_servers = names.Take(ExampleServers).ToList(),
                    waiting_since = Stamp(g.Min(h => h.DueAt)),
                    last_error = text,
                    last_error_cut = cut,
                    last_error_at = Stamp(newest.Failure.At),
                    text_server = Name(newest.Server),
                    distinct_texts = g.Select(h => h.Failure.Text ?? "").Distinct(StringComparer.Ordinal).Count(),
                };
            })
            .OrderBy(g => g.collector, StringComparer.Ordinal)
            .ThenBy(g => g.status, StringComparer.Ordinal)
            .ToList();

        object done = singleServer
            ? doneRows
                .OrderBy(d => d.FirstGood)
                .ThenBy(d => d.Collector, StringComparer.Ordinal)
                .Select(d => (object)new
                {
                    collector = d.Collector,
                    first_good_at = Stamp(d.FirstGood),
                    errors_since_start = DetailOf(d.Collector, d.Server.ServerId)?.Errors ?? 0,
                    skips_since_start = DetailOf(d.Collector, d.Server.ServerId)?.Skips ?? 0,
                }).ToList()
            : servers
                .OrderBy(s => Name(s), StringComparer.OrdinalIgnoreCase)
                .Select(s =>
                {
                    var t = perServer[s.ServerId];
                    return (object)new
                    {
                        server = Name(s),
                        collectors_done = t.Done,
                        collectors_waiting = t.Waiting,
                        collectors_held_by_precondition = t.Held,
                        collectors_not_yet_due = t.NotYetDue,
                        collectors_fixed_time = t.FixedTime,
                        first_full_cycle_at = t.DueAtStart > 0 && t.DueAtStartDone == t.DueAtStart && t.LastDueAtStartGood is DateTime g ? Stamp(g) : null,
                    };
                }).ToList();

        /* n waiting rows and g precondition groups. The budget note names each cut it made: the waiting rows with the offset that reads on, and the groups left off the end. */
        string Reply(int n, int g, bool overBudget = false)
        {
            var shown = waitingRows.Take(n).ToList();
            var rowsAfter = start + n < ordered.Count;
            var budgetCut = n < waitingRows.Count;
            var groupsLeftOut = heldGroups.Count - g;
            var notes = new List<string>();
            if (overBudget)
            {
                notes.Add($"OVER BUDGET: {(g > 0 ? "the per-server summary and the precondition groups alone are" : "the per-server summary alone is")} over the {budgetBytes:#,0}-byte response budget at {n:#,0} waiting row(s), so no row can be left off to fit it. Ask one server at a time (server_name) for its collectors."
                    + (budgetCut ? $" {waitingRows.Count - n:#,0} waiting row(s) were left off: call again with offset = {start + n} for the next rows." : ""));
            }
            else if (budgetCut)
            {
                notes.Add(McpResponseBudget.PageCutNote(
                    ordered.Count - start, n, "oldest wait first", "waiting rows",
                    $"Call again with offset = {start + n} for the next rows. waiting_count counts every waiting pair, listed or not."));
            }

            if (groupsLeftOut > 0)
            {
                notes.Add($"{groupsLeftOut:#,0} of {heldGroups.Count:#,0} precondition_held group(s) were left off its end (collector, then status order) to fit the response budget. precondition_count counts every held collector, and one server at a time (server_name) lists the steps that server holds.");
            }

            return JsonSerializer.Serialize(new
            {
                status = "ok",
                verdict,
                service_started_at = Stamp(startUtc),
                start_source = "process_start",
                as_of = Stamp(nowUtc),
                servers_enrolled = servers.Count,
                first_full_cycle = new
                {
                    status = fullCycleStatus,
                    at = reached ? Stamp(lastFirstGood!.Value) : null,
                },
                due_collectors = dueTotal,
                done_count = doneRows.Count,
                waiting_count = ordered.Count,
                precondition_count = held,
                not_yet_due_count = notYetDue,
                fixed_time_count = fixedTime,
                not_collected_count = notCollected,
                disabled_count = disabled,
                truncated = rowsAfter,
                budget_truncated = budgetCut,
                precondition_held_truncated = groupsLeftOut > 0,
                over_budget = overBudget,
                budget_note = notes.Count == 0 ? null : string.Join(" ", notes),
                waiting = shown,
                precondition_held = heldGroups.Take(g).ToList(),
                done,
                note = "A collector counts as waiting only when it is enabled, collected on the server's engine, not on a fixed run time, and due: it never ran, was overdue at the start, or has reached the end of the interval it was waiting out, and no setup step on the monitored server is holding it. "
                    + "not_yet_due_count and fixed_time_count are collectors that are not waiting. "
                    + "precondition_count is the collectors whose newest failure since the start is a named skip (EXTENSION_MISSING, PERMISSIONS or SESSION_MISSING): a setup step on the monitored server, listed in precondition_held with the servers it holds, and not counted in waiting_count or in first_full_cycle. "
                    + "precondition_held has one group per collector and status. Its last_error is the newest server's text, text_server names that server, and distinct_texts counts the different texts the group's servers wrote: a remedy such as CREATE EXTENSION names the database its server connects to, so when distinct_texts is above 1 get_collection_log (server_name, collector_name) carries each server's own text. "
                    + "A last_error with last_error_cut = true was cut at a word boundary: get_collection_log (server_name, collector_name) carries the whole text.",
            }, McpHelpers.JsonOptions);
        }

        int Bytes(int n, int g) => System.Text.Encoding.UTF8.GetByteCount(Reply(n, g));

        /* The waiting rows are what the budget cuts first, oldest wait first, so the next page starts where this one ends. The precondition groups are the backstop: they are not paged, so they are cut only when the per-server summaries and the groups are over the budget with a single waiting row, from the end of their order. The reply is never below one row: when the summaries alone are over the budget the reply says so (over_budget) and names the per-server read. */
        var oneRow = Math.Min(1, waitingRows.Count);
        var groupFit = heldGroups.Count;
        if (Bytes(oneRow, groupFit) > budgetBytes)
        {
            var low = 0;
            var high = heldGroups.Count - 1;
            while (low < high)
            {
                var mid = (low + high + 1) / 2;
                if (Bytes(oneRow, mid) <= budgetBytes)
                {
                    low = mid;
                }
                else
                {
                    high = mid - 1;
                }
            }

            groupFit = low;
        }

        var fit = McpResponseBudget.RowsThatFit(waitingRows.Count, n => Bytes(n, groupFit), budgetBytes);
        var fitted = Reply(fit, groupFit);
        return System.Text.Encoding.UTF8.GetByteCount(fitted) > budgetBytes ? Reply(fit, groupFit, overBudget: true) : fitted;
    }

    private sealed class ServerTally
    {
        public int Done;
        public int Waiting;
        public int NotYetDue;
        public int FixedTime;
        public int Held;
        public int DueAtStart;
        public int DueAtStartDone;
        public DateTime? LastDueAtStartGood;
    }
}
