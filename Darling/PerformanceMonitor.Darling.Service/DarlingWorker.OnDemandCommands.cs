/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using ServerClock = PerformanceMonitor.Analysis.Baselines.ServerClock;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>
    /// The <c>fetch_plan</c> handler: reads a plan from the target's LIVE plan cache by sql_handle (deadlock or blocked-process
    /// processes) or plan_handle (query-grid rows), neither of which the store holds. Delegates to <see cref="PgPlanFetcher"/>
    /// (<see cref="PgPlanFetcher.FetchPlanXmlAsync(int, string?, string, CancellationToken)"/>, <see cref="PgPlanFetcher.FetchPlanBySqlHandleAsync"/>). Takes no collection
    /// gate: a DMV plan read writes nothing. A plan aged out of the cache, or a fetch error the fetcher swallows, is a clean "not in cache".
    /// </summary>
    private async Task<CommandOutcome> RunFetchPlanAsync(
        List<ServerLoopState> servers, PgPlanFetcher planFetcher, int serverId,
        PlanFetchRequest request, CancellationToken cancellationToken)
    {
        /* Lookup under the lock (the command loop reconciles the list concurrently); the fetcher re-resolves the
           serverId to the runtime connection string itself, so this only gates the precise not-monitored /
           not-connected outcomes. Held only for the microsecond lookup. */
        ServerLoopState? server;
        bool connected;
        string displayName;
        lock (_serversLock)
        {
            server = servers.Find(s => s.Config.ServerId == serverId);
            connected = server?.Runtime is not null;
            displayName = server?.Config.DisplayName ?? serverId.ToString(CultureInfo.InvariantCulture);
        }

        if (server is null)
        {
            return new CommandOutcome(false, "server not monitored", JsonError($"no monitored server with server_id {serverId}"));
        }

        if (!connected)
        {
            return new CommandOutcome(false, "server not connected",
                JsonError($"server '{displayName}' is not currently connected. The live plan cache can only be read from a connected server"));
        }

        /* #2443: both arms now take the SAME token. The by-sql_handle arm always had it; the
           by-plan_handle arm did not, so a cancelled fetch_plan command kept a session open on the
           monitored server for whichever key the caller happened to use. */
        var planXml = request.UsePlanHandle
            ? await planFetcher.FetchPlanXmlAsync(serverId, request.DatabaseName, request.PlanHandle!, cancellationToken)
            : await planFetcher.FetchPlanBySqlHandleAsync(
                serverId, request.DatabaseName, request.SqlHandle!,
                request.StatementStartOffset, request.StatementEndOffset, cancellationToken);

        if (string.IsNullOrEmpty(planXml))
        {
            _logger.LogInformation("[{Server}] fetch_plan: the requested plan is not in the cache", displayName);
            /* Succeeded (the fetch ran) but the plan is gone — the viewer shows a "not in cache" info, distinct
               from a failure. planXml is null so the viewer's parse hits the not-in-cache branch. */
            return new CommandOutcome(true, "not in cache",
                JsonSerializer.Serialize(new { success = true, planXml = (string?)null }));
        }

        _logger.LogInformation("[{Server}] fetch_plan returned a {Length}-char plan", displayName, planXml.Length);
        return PlanResultOutcome("plan fetched", planXml);
    }

    /// <summary>
    /// #5320 (Darling twin of Lite's <c>LivePlanDisplay.Filter</c>): turns a live plan read by <c>fetch_plan</c> and
    /// <c>execute_actual_plan</c> into <c>result_json</c>. The statement filter judges the plan whole BEFORE serializing, so the
    /// stored result never holds raw text. An unjudgeable plan returns the whole-plan marker, which the viewer shows as withheld.
    /// </summary>
    internal static CommandOutcome PlanResultOutcome(string resultStatus, string planXml)
    {
        /* A block body, not an expression body: the statement-column census reads method bodies, and it only sees a
           block (#5367 review round 2, N1). */
        return new(true, resultStatus,
            JsonSerializer.Serialize(new { success = true, planXml = SensitiveStatements.Xml(planXml) }));
    }

    /// <summary>The SQL command timeout (seconds) for the live active-queries DMV read. Kept under the viewer's
    /// <c>ActiveQueriesLiveTimeout</c> so it sees a real "timed out", and so a wedged read cannot pin the command loop
    /// past the stale-command reaper.</summary>
    public const int ActiveQueriesFetchTimeoutSeconds = 30;

    /// <summary>
    /// The server a hypothetical-index command runs against, or the refusal: not monitored, not connected, edited since it
    /// connected, or not PostgreSQL. Shared by <c>test_hypothetical_index</c> and <c>test_hypothetical_indexes</c> (#12277).
    /// </summary>
    private (MonitoredServer? Config, ServerRuntime? Runtime, string DisplayName, CommandOutcome? Refusal) ResolveHypotheticalIndexTarget(
        List<ServerLoopState> servers, int serverId)
    {
        ServerLoopState? server;
        ServerRuntime? runtime;
        MonitoredServer? config;
        string displayName;
        lock (_serversLock)
        {
            server = servers.Find(s => s.Config.ServerId == serverId);
            runtime = server?.Runtime;
            /* #6170: the definition is read with the runtime, in one hold of the lock: the login pair below must be the one the
               address in the runtime was made from, not a later edit's. */
            config = server?.Config;
            displayName = config?.DisplayName ?? serverId.ToString(CultureInfo.InvariantCulture);
        }

        if (server is null || config is null)
        {
            return (null, null, displayName, new CommandOutcome(false, "server not monitored", JsonError($"no monitored server with server_id {serverId}")));
        }

        if (runtime is null)
        {
            return (null, null, displayName, new CommandOutcome(false, "server not connected",
                JsonError($"server '{displayName}' is not currently connected. A hypothetical index has to be tested against the server's own statistics, so there is nothing to answer from while it is unreachable")));
        }

        if (!ServerDefinitionEquals(config, runtime.Config))
        {
            return (null, null, displayName, new CommandOutcome(false, "server definition changed",
                JsonError($"server '{displayName}' was edited and is reconnecting; try again once it has reconnected")));
        }

        if (runtime.Target.Engine != CollectorTargetEngine.PostgreSql)
        {
            return (null, null, displayName, new CommandOutcome(false, "not a PostgreSQL target",
                JsonError($"server '{displayName}' is not PostgreSQL. Hypothetical indexes come from the hypopg extension and the plan comparison needs EXPLAIN (GENERIC_PLAN); neither has a SQL Server equivalent, and the index candidate this answers about comes from a PostgreSQL-only collector.")));
        }

        return (config, runtime, displayName, null);
    }

    /// <summary>
    /// <c>test_hypothetical_index</c> (#2612): plans one stored statement with and without a candidate index. The text comes
    /// from <c>pg_statement_text</c> by the caller's queryid, never from the caller. PostgreSQL only: hypopg and
    /// <c>EXPLAIN (GENERIC_PLAN)</c> have no SQL Server equivalent.
    /// </summary>
    private async Task<CommandOutcome> RunTestHypotheticalIndexAsync(
        List<ServerLoopState> servers, int serverId, HypotheticalIndexRequest request, CancellationToken cancellationToken)
    {
        var (config, runtime, displayName, targetRefusal) = ResolveHypotheticalIndexTarget(servers, serverId);
        if (targetRefusal is not null || config is null || runtime is null)
        {
            return targetRefusal!;
        }

        if (!request.TryGetQueryId(out var queryId))
        {
            return new CommandOutcome(false, "invalid queryid", JsonError("queryid must be a signed 64-bit integer sent as a STRING"));
        }

        string? statementText;
        await using (var lookup = _postgres!.CreateCommand(
            "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2"))
        {
            lookup.CommandTimeout = ServiceCommandDeadlines.CommandPlaneSeconds;
            lookup.Parameters.AddWithValue(serverId);
            lookup.Parameters.AddWithValue(queryId);
            statementText = (await lookup.ExecuteScalarAsync(cancellationToken)) as string;
        }

        if (string.IsNullOrWhiteSpace(statementText))
        {
            return new CommandOutcome(false, "statement text not captured",
                JsonError($"no statement text is stored for queryid {queryId} on '{displayName}'. Text is refreshed on its own cadence and a major-version upgrade re-keys every queryid, so a statement first seen minutes ago genuinely has none yet. There is nothing to re-plan until it does."));
        }

        /* #12307: the candidate's table lives in the database the request names, and the check signs in to that one. Which databases the
           check can reach is the check login's own CONNECT grants, so no list of the server's databases is consulted (a collector that is off
           or stale would refuse the monitoring connection's own database). A name PostgreSQL cannot hold is refused here: a control character
           cannot be sent in the startup message, and the server cuts a longer name at 63 bytes, which would sign in to a different database. */
        var requestedDatabase = request.DatabaseName?.Trim();
        if (!string.IsNullOrEmpty(requestedDatabase)
            && (requestedDatabase.Any(char.IsControl) || System.Text.Encoding.UTF8.GetByteCount(requestedDatabase) > 63))
        {
            return new CommandOutcome(false, "invalid database name",
                JsonError("databaseName must be the name of a database: no control characters and at most 63 bytes. Leave it out to use the monitoring connection's database."));
        }

        return await RunHypotheticalIndexCheckAsync(config, runtime, displayName, request, statementText, null, cancellationToken);
    }

    /// <summary>
    /// The sign-in and plan comparison of <c>test_hypothetical_index</c> once the statement text is known: the check's own login
    /// and its connection (reopened once when the first open loses it, #10242). Separate from the text lookup so a test can drive
    /// the open without a store. <paramref name="openClock"/> measures the connect budget: null is the system clock.
    /// </summary>
    internal async Task<CommandOutcome> RunHypotheticalIndexCheckAsync(
        MonitoredServer config, ServerRuntime runtime, string displayName, HypotheticalIndexRequest request, string statementText,
        TimeProvider? openClock, CancellationToken cancellationToken)
    {
        /* #6170: the check runs under its own login, never the monitoring login. Planning can evaluate a function a database role created
           when its arguments are constants, and the monitoring login usually holds pg_monitor or pg_read_all_stats. With no login set up
           the check is refused with what to set up, and nothing is sent to the monitored server. */
        var (hypotheticalIndexConnectionString, loginRefusal) = Targets.HypotheticalIndexLogin.Resolve(
            config, runtime.ConnectionString, request.DatabaseName);
        if (hypotheticalIndexConnectionString is null)
        {
            return new CommandOutcome(false, "hypothetical-index login not set up", JsonError(loginRefusal ?? "no login"));
        }

        var serverSearchPath = new Targets.HypotheticalIndexServerSearchPath(hypotheticalIndexConnectionString);
        try
        {
            /* #6143: pinned like every other monitoring connection. The experiment sets the database's own
               search_path only around the EXPLAIN and the hypothetical index it plans against. */
            await using var connection = PostgresTargetProvider.CreatePinnedConnection(hypotheticalIndexConnectionString);
            /* #10242: a sign-in that is reset loses the server's answer, so an open that fails with a transport error is opened once more. The
               connection comes from a data source, whose physical-connection initializer is part of it, so its connection string is not replaced
               for the second open and the second open keeps the connection's own connect timeout. */
            await PostgresConnectionOpen.OpenAsync(connection, _logger, openClock, cancellationToken);

            var result = await Targets.HypotheticalIndexExperiment.RunAsync(
                connection, statementText, request.BuildCreateIndexStatement(),
                runtime.Target.PostgresMajorVersion, serverSearchPath, cancellationToken);

            _logger.LogInformation(
                "[{Server}] test_hypothetical_index on {Schema}.{Table}: planner would {Verdict} it ({Before:N2} -> {After:N2})",
                displayName, request.SchemaName, request.TableName,
                result.PlannerWouldUseIt ? "USE" : "NOT use", result.CostBefore, result.CostAfter);

            return new CommandOutcome(true, "hypothetical index tested", JsonSerializer.Serialize(new
            {
                server = displayName,
                queryid = request.QueryId,
                candidate = request.BuildCreateIndexStatement(),
                planner_would_use_it = result.PlannerWouldUseIt,
                estimated_cost_before = result.CostBefore,
                estimated_cost_after = result.CostAfter,
                hypothetical_index_name = result.HypotheticalIndexName,
                explanation = result.Explanation + serverSearchPath.Note,
                plan_before = result.PlanBeforeJson,
                plan_after = result.PlanAfterJson,
            }));
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (NpgsqlException ex) when (PostgresConnectionOpen.IsSignInRuleRefusal(ex))
        {
            /* #6170: the server asked for a sign-in the check does not accept (clear text, MD5, none, or SCRAM without channel binding). Refused
               before the password was sent, with what to change. */
            return new CommandOutcome(false, "hypothetical-index sign-in refused",
                JsonError($"the hypothetical-index connection to '{displayName}' did not sign in: "
                    + $"{CustomAlertEvaluator.SanitizeDisplayText(ex.Message, HypotheticalIndexErrorMaxLength).TrimEnd('.')}. "
                    + Targets.HypotheticalIndexLogin.SignInRule));
        }
        catch (PostgresException ex)
        {
            /* Reported rather than thrown, and the SQLSTATE travels: 42P01 here means the table named in the
               candidate does not exist, which is a caller mistake, and 42501 means the login cannot plan
               against it — two different conversations that a bare failure would merge. The server's text goes to the
               Viewer, so it is cleaned and capped like the pooler text is (#6165). */
            return new CommandOutcome(false, "experiment failed",
                JsonError($"planning on '{displayName}' failed: {CustomAlertEvaluator.SanitizeDisplayText(ex.MessageText, HypotheticalIndexErrorMaxLength)} (SQLSTATE {ex.SqlState}){(serverSearchPath.Unread ? "." : string.Empty)}{serverSearchPath.Note}"));
        }
        catch (Exception ex)
        {
            return new CommandOutcome(false, "experiment failed",
                JsonError($"planning on '{displayName}' failed: {CustomAlertEvaluator.SanitizeDisplayText(ex.Message, HypotheticalIndexErrorMaxLength)}"));
        }
    }

    /// <summary>The longest server or driver text the hypothetical-index result carries to the Viewer (#6170).</summary>
    private const int HypotheticalIndexErrorMaxLength = 300;

    /// <summary>
    /// <c>test_hypothetical_indexes</c> (#12277 part B): the batch form of <c>test_hypothetical_index</c>, up to
    /// <see cref="HypotheticalIndexBatchRequest.MaxCandidates"/> candidates with their queryids. Statement text comes from
    /// <c>collect.pg_statement_text</c>, never the caller, and the candidates run on one sign-in
    /// (<see cref="Targets.HypotheticalIndexBatch"/>). Same seat and login as the single check, refused the same way without
    /// one. No MCP tool: the check stays in the Viewer.
    /// </summary>
    internal async Task<CommandOutcome> RunTestHypotheticalIndexesAsync(
        List<ServerLoopState> servers, int serverId, HypotheticalIndexBatchRequest request, CancellationToken cancellationToken)
    {
        var (config, runtime, displayName, targetRefusal) = ResolveHypotheticalIndexTarget(servers, serverId);
        if (targetRefusal is not null || config is null || runtime is null)
        {
            return targetRefusal!;
        }

        if (request.Refusal is { } requestRefusal)
        {
            return new CommandOutcome(false, "invalid candidates", JsonError(requestRefusal));
        }

        var requestedDatabase = request.DatabaseName?.Trim();
        if (!string.IsNullOrEmpty(requestedDatabase)
            && (requestedDatabase.Any(char.IsControl) || System.Text.Encoding.UTF8.GetByteCount(requestedDatabase) > 63))
        {
            return new CommandOutcome(false, "invalid database name",
                JsonError("databaseName must be the name of a database: no control characters and at most 63 bytes. Leave it out to use the monitoring connection's database."));
        }

        var queryIds = new List<long>();
        foreach (var queryId in request.Candidates!.SelectMany(c => c.QueryIds!))
        {
            if (long.TryParse(queryId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
            {
                queryIds.Add(parsed);
            }
        }

        var texts = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var lookup = _postgres!.CreateCommand(
            "SELECT queryid, query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = ANY($2)"))
        {
            lookup.CommandTimeout = ServiceCommandDeadlines.CommandPlaneSeconds;
            lookup.Parameters.AddWithValue(serverId);
            lookup.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Bigint, queryIds.Distinct().ToArray());
            await using var reader = await lookup.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!reader.IsDBNull(1))
                {
                    texts[reader.GetInt64(0).ToString(CultureInfo.InvariantCulture)] = reader.GetString(1);
                }
            }
        }

        var inputs = new List<Targets.HypotheticalIndexBatch.CandidateInput>();
        var tables = new List<(string Schema, string Table)?>();
        foreach (var candidate in request.Candidates!)
        {
            var composed = HypotheticalIndexBatchRequest.TryComposeStatement(
                candidate.CreateStatement, out var statement, out var schema, out var table, out var problem);
            inputs.Add(new Targets.HypotheticalIndexBatch.CandidateInput(
                candidate.CreateStatement ?? string.Empty,
                composed ? statement : null,
                composed ? null : problem,
                candidate.QueryIds!.Select(q =>
                    new Targets.HypotheticalIndexBatch.StatementInput(
                        q, long.TryParse(q, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id)
                            ? texts.GetValueOrDefault(id.ToString(CultureInfo.InvariantCulture)) : null)).ToList()));
            tables.Add(composed ? (schema!, table!) : null);
        }

        var writeCosts = await ReadWriteCostNotesAsync(
            serverId, string.IsNullOrEmpty(requestedDatabase) ? new NpgsqlConnectionStringBuilder(runtime.ConnectionString).Database ?? string.Empty : requestedDatabase,
            tables, cancellationToken);
        return await RunHypotheticalIndexBatchCheckAsync(
            config, runtime, displayName, requestedDatabase, inputs, writeCosts, null, cancellationToken);
    }

    /// <summary>The window the write cost note counts the table's changes over.</summary>
    private const int WriteCostWindowDays = 7;

    /// <summary>
    /// The write cost note of each candidate's table (#12277 part B): inserts, updates and deletes over
    /// <see cref="WriteCostWindowDays"/> days from the stored <c>pg_table_bloat_stats</c> counters. Null with a reason where the
    /// store has none: the counters fill on one capture in fifteen, and a database the request did not name has no rows. Store reads only.
    /// </summary>
    internal async Task<List<object?>> ReadWriteCostNotesAsync(
        int serverId, string databaseName, IReadOnlyList<(string Schema, string Table)?> tables, CancellationToken cancellationToken)
    {
        var notes = new List<object?>();
        var end = DateTime.UtcNow;
        var start = end.AddDays(-WriteCostWindowDays);
        foreach (var table in tables)
        {
            if (table is null)
            {
                notes.Add(null);
                continue;
            }

            long?[] sums = new long?[4];
            await using var command = _postgres!.CreateCommand(PerformanceMonitor.Darling.Storage.DarlingPgTableBloatReader.PgTableCountersSql);
            command.CommandTimeout = ServiceCommandDeadlines.CommandPlaneSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new[] { databaseName });
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new[] { table.Value.Schema });
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, new[] { table.Value.Table });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                /* By the SQL's own aliases, not by position (#12330): PgTableCountersSql is shared with the table pages, and a column added to it
                   would shift every ordinal here without a failure. NULL when no step between two samples counted. */
                var counters = new[] { "n_tup_ins", "n_tup_upd", "n_tup_del", "n_tup_hot_upd" };
                for (var i = 0; i < counters.Length; i++)
                {
                    var ordinal = reader.GetOrdinal(counters[i]);
                    sums[i] = reader.IsDBNull(ordinal) ? null : reader.GetInt64(ordinal);
                }
            }

            if (sums[0] is null || sums[1] is null || sums[2] is null)
            {
                notes.Add(new
                {
                    window_days = WriteCostWindowDays,
                    inserts = (long?)null,
                    updates = (long?)null,
                    deletes = (long?)null,
                    hot_updates = (long?)null,
                    note = (string?)null,
                    reason = "The store holds no table write counters for this table in the window (the table is not in the stored table samples, or no two samples in a row from one server node carried the counters).",
                });
                continue;
            }

            var changes = sums[0]!.Value + sums[1]!.Value + sums[2]!.Value;
            notes.Add(new
            {
                window_days = WriteCostWindowDays,
                inserts = sums[0],
                updates = sums[1],
                deletes = sums[2],
                hot_updates = sums[3],
                note = (string?)($"The table took {sums[0]:N0} inserts, {sums[1]:N0} updates and {sums[2]:N0} deletes over the last {WriteCostWindowDays} days of stored samples ({changes:N0} changes). "
                    + "A new index is maintained by every insert and delete, and by every update that changes an indexed column or is not a HOT update."),
                reason = (string?)null,
            });
        }

        return notes;
    }

    /// <summary>
    /// The sign-in and batch of <c>test_hypothetical_indexes</c> once the statement text is known: the check's own login, one
    /// connection (reopened once when the first open loses it, #10242), and the checks. Separate from the store lookups so a test
    /// can drive it without a store. <paramref name="writeCosts"/> holds one entry per candidate, null where none.
    /// </summary>
    internal async Task<CommandOutcome> RunHypotheticalIndexBatchCheckAsync(
        MonitoredServer config, ServerRuntime runtime, string displayName, string? databaseName,
        IReadOnlyList<Targets.HypotheticalIndexBatch.CandidateInput> candidates, IReadOnlyList<object?> writeCosts,
        TimeProvider? openClock, CancellationToken cancellationToken)
    {
        var (connectionString, loginRefusal) = Targets.HypotheticalIndexLogin.Resolve(config, runtime.ConnectionString, databaseName);
        if (connectionString is null)
        {
            return new CommandOutcome(false, "hypothetical-index login not set up", JsonError(loginRefusal ?? "no login"));
        }

        var serverSearchPath = new Targets.HypotheticalIndexServerSearchPath(connectionString);
        try
        {
            await using var connection = PostgresTargetProvider.CreatePinnedConnection(connectionString);
            await PostgresConnectionOpen.OpenAsync(connection, _logger, openClock, cancellationToken);

            var results = await Targets.HypotheticalIndexBatch.RunAsync(
                connection, candidates, runtime.Target.PostgresMajorVersion, serverSearchPath: serverSearchPath, cancellationToken: cancellationToken);

            _logger.LogInformation(
                "[{Server}] test_hypothetical_indexes: {Checked} checked, {NotUsed} not used, {Other} other of {Count}",
                displayName,
                results.Count(r => r.Status == Targets.HypotheticalIndexBatch.Checked),
                results.Count(r => r.Status == Targets.HypotheticalIndexBatch.NotUsed),
                results.Count(r => r.Status is not (Targets.HypotheticalIndexBatch.Checked or Targets.HypotheticalIndexBatch.NotUsed)),
                results.Count);

            return new CommandOutcome(true, "hypothetical indexes tested", JsonSerializer.Serialize(new
            {
                server = displayName,
                database = databaseName,
                candidates = results.Select((r, i) => new
                {
                    create_statement = r.CreateStatement,
                    status = r.Status,
                    reason = serverSearchPath.Unread && r.Status is not (Targets.HypotheticalIndexBatch.Refused or Targets.HypotheticalIndexBatch.OverBudget)
                        ? (r.Reason + serverSearchPath.Note).TrimStart()
                        : r.Reason,
                    cost_before = r.CostBefore,
                    cost_after = r.CostAfter,
                    saving_pct = r.SavingPct,
                    hypothetical_index_name = r.HypotheticalIndexName,
                    write_cost = i < writeCosts.Count ? writeCosts[i] : null,
                    statements = r.Statements.Select(l => new
                    {
                        queryid = l.QueryId,
                        status = l.Status,
                        cost_before = l.CostBefore,
                        cost_after = l.CostAfter,
                        uses_index = l.UsesIndex,
                        reason = l.Reason,
                    }),
                }),
            }));
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (NpgsqlException ex) when (PostgresConnectionOpen.IsSignInRuleRefusal(ex))
        {
            return new CommandOutcome(false, "hypothetical-index sign-in refused",
                JsonError($"the hypothetical-index connection to '{displayName}' did not sign in: "
                    + $"{CustomAlertEvaluator.SanitizeDisplayText(ex.Message, HypotheticalIndexErrorMaxLength).TrimEnd('.')}. "
                    + Targets.HypotheticalIndexLogin.SignInRule));
        }
        catch (PostgresException ex)
        {
            return new CommandOutcome(false, "experiment failed",
                JsonError($"planning on '{displayName}' failed: {CustomAlertEvaluator.SanitizeDisplayText(ex.MessageText, HypotheticalIndexErrorMaxLength)} (SQLSTATE {ex.SqlState})"));
        }
        catch (Exception ex)
        {
            return new CommandOutcome(false, "experiment failed",
                JsonError($"planning on '{displayName}' failed: {CustomAlertEvaluator.SanitizeDisplayText(ex.Message, HypotheticalIndexErrorMaxLength)}"));
        }
    }

    /// <summary>
    /// The <c>fetch_active_queries</c> handler: reads the LIVE running-request snapshot from one monitored server, the on-demand
    /// counterpart of the stored hourly one. Query and shredding come from <see cref="QuerySnapshotsCollector"/> (via
    /// <see cref="DarlingCollectorRunner.FetchRowsAsync"/>), so the columns match. Read-only, so unlike
    /// <see cref="RunExecuteActualPlanAsync"/> it takes no consent and no collection gate. A timeout, permission gap or SQL error
    /// is reported as an outcome, not an exception.
    /// </summary>
    private async Task<CommandOutcome> RunFetchActiveQueriesLiveAsync(
        List<ServerLoopState> servers, DarlingCollectorRunner runner, int serverId, CancellationToken cancellationToken)
    {
        /* Resolve the runtime under the lock (the command loop reconciles the list concurrently); ServerRuntime is
           immutable, so capturing the reference and using it after the lock is safe. Held only for the lookup. */
        ServerLoopState? server;
        ServerRuntime? runtime;
        string displayName;
        lock (_serversLock)
        {
            server = servers.Find(s => s.Config.ServerId == serverId);
            runtime = server?.Runtime;
            displayName = server?.Config.DisplayName ?? serverId.ToString(CultureInfo.InvariantCulture);
        }

        if (server is null)
        {
            return new CommandOutcome(false, "server not monitored", JsonError($"no monitored server with server_id {serverId}"));
        }

        if (runtime is null)
        {
            return new CommandOutcome(false, "server not connected",
                JsonError($"server '{displayName}' is not currently connected. The live active queries can only be read from a connected server"));
        }

        try
        {
            var (rows, note) = await runner.FetchActiveQueriesAsync(
                runtime, TimeSpan.FromSeconds(ActiveQueriesFetchTimeoutSeconds), cancellationToken);
            _logger.LogInformation("[{Server}] fetch_active_queries returned {Count} running request(s)", displayName, rows.Count);
            return new CommandOutcome(true, "active queries fetched", ActiveQueriesLivePayload.Serialize(rows, DateTime.UtcNow, note));
        }
        catch (OperationCanceledException)
        {
            /* Service shutdown mid-read — let the poller's catch stop the loop cleanly. */
            throw;
        }
        catch (Exception ex) when (ex is TimeoutException or SqlException { Number: -2 })
        {
            return new CommandOutcome(false, "timed out",
                JsonError($"reading the live active queries on '{displayName}' did not finish within the {ActiveQueriesFetchTimeoutSeconds}s budget and was cancelled"));
        }
        catch (SqlException ex) when (IsPermissionError(ex))
        {
            return new CommandOutcome(false, "permission denied",
                JsonError($"the monitoring login for '{displayName}' lacks permission to read the active-query DMVs (VIEW SERVER STATE is required). (SQL error {ex.Number}: {ex.Message})"));
        }
        catch (SqlException ex)
        {
            return new CommandOutcome(false, "sql error",
                JsonError($"reading the live active queries on '{displayName}' failed (SQL error {ex.Number}): {ex.Message}"));
        }
        catch (Exception ex)
        {
            return new CommandOutcome(false, "error",
                JsonError($"reading the live active queries on '{displayName}' failed: {ex.Message}"));
        }
    }
}
