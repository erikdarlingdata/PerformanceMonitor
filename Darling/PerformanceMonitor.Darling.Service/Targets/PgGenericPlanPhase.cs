/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// #12361: the estimated-plan phase of <c>pg_plan_capture</c>. After the log phase (whatever it returned), the top statements by execution time
/// that have no stored plan of either source get an <c>EXPLAIN (GENERIC_PLAN, FORMAT JSON)</c> plan, run in the statement's own database under
/// the hypothetical-index login, and the plan is stored in <c>collect.pg_plan_capture</c> with <c>plan_source = 'generic'</c> and no duration.
///
/// <para>It is a phase of the collector rather than a collector of its own because the table is the collector's, and every catalog collector owns
/// its table. It never throws for a statement: a failure is counted and the phase goes on.</para>
/// </summary>
internal static class PgGenericPlanPhase
{
    /// <summary>EXPLAIN (GENERIC_PLAN) exists from PostgreSQL 16.</summary>
    public const int MinimumPostgresMajor = HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan;

    /// <summary>How often a server gets a generic plan pass: the newest generic row must be older than this.</summary>
    public static readonly TimeSpan Interval = TimeSpan.FromMinutes(60);

    /// <summary>The most statements a pass plans.</summary>
    public const int TopStatements = 20;

    /// <summary>The window the selection reads statement stats over, and the window a stored plan of either source keeps a statement out of it.</summary>
    public static readonly TimeSpan SelectionWindow = TimeSpan.FromHours(24);

    /// <summary>The whole pass's time budget. No new statement starts once it is spent.</summary>
    public static readonly TimeSpan Budget = TimeSpan.FromSeconds(60);

    /// <summary>The planner time one statement gets.</summary>
    public const string StatementTimeout = "2s";

    /// <summary>How long one statement waits for a lock the planner needs.</summary>
    public const string LockTimeout = "500ms";

    /// <summary>The server's own default, used when no <c>track_activity_query_size</c> was collected.</summary>
    public const int DefaultTrackActivityQuerySize = 1024;

    /// <summary>The counts of one pass, as the run's note reports them.</summary>
    public readonly record struct Outcome(
        int Planned, int Failed, int NoText, int Truncated, int NotExplainable, int MultipleStatements, int NoLogin, int OutOfBudget)
    {
        public int Skipped => NoText + Truncated + NotExplainable + MultipleStatements + NoLogin + OutOfBudget;

        /// <summary>The sentence appended to the run's note.</summary>
        public string Note()
        {
            var text = string.Create(CultureInfo.InvariantCulture,
                $"Estimated plans: {Planned} planned, {Failed} failed, {Skipped} skipped");
            var reasons = new List<string>();
            AddReason(reasons, "no stored text", NoText);
            AddReason(reasons, "text cut short", Truncated);
            AddReason(reasons, "not a statement EXPLAIN takes", NotExplainable);
            AddReason(reasons, "more than one statement", MultipleStatements);
            AddReason(reasons, "no hypothetical-index login", NoLogin);
            AddReason(reasons, "out of time", OutOfBudget);
            return reasons.Count == 0 ? text : text + " (" + string.Join(", ", reasons) + ")";
        }

        private static void AddReason(List<string> reasons, string label, int count)
        {
            if (count > 0)
            {
                reasons.Add(string.Create(CultureInfo.InvariantCulture, $"{count} {label}"));
            }
        }
    }

    private readonly record struct Candidate(long QueryId, string? DatabaseName, string? Text);

    /* The top 20 by execution time over the window that no capture of either source covers. delta_total_exec_time_ms is the per-sample
       increase, so its sum is the time the statement ran in the window. The database is the one the statement spent most time in. */
    internal const string SelectionSql = """
        WITH top AS (
            SELECT s.queryid,
                   (array_agg(s.database_name ORDER BY s.delta_total_exec_time_ms DESC NULLS LAST))[1] AS database_name,
                   sum(s.delta_total_exec_time_ms) AS total_ms
            FROM collect.pg_statement_stats s
            WHERE s.server_id = $1
            AND   s.collection_time > $2
            AND   s.queryid IS NOT NULL
            AND   s.delta_total_exec_time_ms IS NOT NULL
            GROUP BY s.queryid
        )
        SELECT t.queryid, t.database_name, x.query_text
        FROM top t
        LEFT JOIN collect.pg_statement_text x ON x.server_id = $1 AND x.queryid = t.queryid
        WHERE NOT EXISTS (
            SELECT 1
            FROM collect.pg_plan_capture c
            WHERE c.server_id = $1
            AND   c.query_id = t.queryid
            AND   c.collection_time > $2)
        ORDER BY t.total_ms DESC, t.queryid
        LIMIT $3
        """;

    internal const string NewestGenericSql =
        "SELECT max(collection_time) FROM collect.pg_plan_capture WHERE server_id = $1 AND plan_source = 'generic'";

    internal const string QuerySizeSql = """
        SELECT setting FROM collect.pg_server_config
        WHERE server_id = $1 AND name = 'track_activity_query_size'
        ORDER BY collection_time DESC LIMIT 1
        """;

    /// <summary>The naive UTC time of the newest stored generic plan for the server, or null when it has none.</summary>
    internal static async Task<DateTime?> NewestGenericAsync(NpgsqlDataSource store, int serverId, CancellationToken cancellationToken)
    {
        await using var command = store.CreateCommand(NewestGenericSql);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime time ? DateTime.SpecifyKind(time, DateTimeKind.Utc) : null;
    }

    /// <summary>
    /// One pass. Null when the pass is not due or not offered (below PostgreSQL 16, or a generic plan stored inside <see cref="Interval"/>), so
    /// the run's note says nothing; otherwise the counts. <paramref name="resolveLogin"/> maps a database name to the login's connection string or
    /// a refusal. <paramref name="write"/> stores the rows with <c>plan_source = 'generic'</c>.
    /// </summary>
    internal static async Task<Outcome?> RunAsync(
        NpgsqlDataSource store,
        int serverId,
        int postgresMajorVersion,
        Func<string?, (string? ConnectionString, string? Refusal)> resolveLogin,
        Func<IReadOnlyList<PgPlanCaptureCollector.Row>, CancellationToken, Task<int>> write,
        ILogger? logger,
        DateTime nowUtc,
        TimeSpan budget,
        CancellationToken cancellationToken)
    {
        if (postgresMajorVersion < MinimumPostgresMajor)
        {
            return null;
        }

        var newest = await NewestGenericAsync(store, serverId, cancellationToken);
        if (newest is { } last && nowUtc - last < Interval)
        {
            return null;
        }

        var clock = Stopwatch.StartNew();
        var querySize = await ReadQuerySizeAsync(store, serverId, cancellationToken);
        var candidates = await SelectAsync(store, serverId, nowUtc, cancellationToken);

        int planned = 0, failed = 0, noText = 0, truncated = 0, notExplainable = 0, multiple = 0, noLogin = 0, outOfBudget = 0;
        var byDatabase = new List<(string? Database, List<Candidate> Items)>();
        foreach (var candidate in candidates)
        {
            if (string.IsNullOrWhiteSpace(candidate.Text))
            {
                noText++;
                continue;
            }

            switch (PgGenericPlanGate.Classify(candidate.Text, querySize))
            {
                case PgGenericPlanVerdict.Truncated:
                    truncated++;
                    continue;
                case PgGenericPlanVerdict.NotExplainable:
                    notExplainable++;
                    continue;
                case PgGenericPlanVerdict.MultipleStatements:
                    multiple++;
                    continue;
            }

            var group = byDatabase.FindIndex(g => string.Equals(g.Database, candidate.DatabaseName, StringComparison.Ordinal));
            if (group < 0)
            {
                byDatabase.Add((candidate.DatabaseName, new List<Candidate>()));
                group = byDatabase.Count - 1;
            }

            byDatabase[group].Items.Add(candidate);
        }

        var rows = new List<PgPlanCaptureCollector.Row>();
        foreach (var (database, items) in byDatabase)
        {
            var (connectionString, refusal) = resolveLogin(database);
            if (connectionString is null)
            {
                noLogin += items.Count;
                logger?.LogDebug("Estimated plans: no sign-in for database {Database}: {Refusal}", database, refusal);
                continue;
            }

            NpgsqlConnection? connection = null;
            try
            {
                connection = PostgresTargetProvider.CreatePinnedConnection(connectionString);
                await PostgresConnectionOpen.OpenAsync(connection, logger, null, cancellationToken);

                foreach (var item in items)
                {
                    if (clock.Elapsed >= budget)
                    {
                        outOfBudget++;
                        continue;
                    }

                    try
                    {
                        var json = await ExplainAsync(connection, item.Text!, cancellationToken);
                        var row = json is null ? null : ToRow(item.QueryId, json);
                        if (row is { } stored)
                        {
                            rows.Add(stored);
                            planned++;
                        }
                        else
                        {
                            failed++;
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                    {
                        failed++;
                        logger?.LogDebug(ex, "Estimated plan for query {QueryId} failed", item.QueryId);
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                /* The sign-in or the open failed: every statement of this database is a failure, and the next database is tried. */
                failed += items.Count;
                logger?.LogDebug(ex, "Estimated plans: the connection to database {Database} failed", database);
            }
            finally
            {
                if (connection is not null)
                {
                    await connection.DisposeAsync();
                }
            }
        }

        if (rows.Count > 0)
        {
            try
            {
                await write(rows, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                /* A failed store write leaves nothing stored: the rows planned are failures, not plans. */
                failed += planned;
                planned = 0;
                logger?.LogWarning(ex, "Estimated plans: storing {Count} plan(s) failed", rows.Count);
            }
        }

        return new Outcome(planned, failed, noText, truncated, notExplainable, multiple, noLogin, outOfBudget);
    }

    private static async Task<int> ReadQuerySizeAsync(NpgsqlDataSource store, int serverId, CancellationToken cancellationToken)
    {
        await using var command = store.CreateCommand(QuerySizeSql);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is string text && int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var size) && size > 0
            ? size
            : DefaultTrackActivityQuerySize;
    }

    private static async Task<List<Candidate>> SelectAsync(NpgsqlDataSource store, int serverId, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var found = new List<Candidate>();
        await using var command = store.CreateCommand(SelectionSql);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind: the columns are naive UTC timestamps, and a Utc kind would be compared at the store session's TimeZone. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - SelectionWindow, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(TopStatements);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            found.Add(new Candidate(
                reader.GetInt64(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2)));
        }

        return found;
    }

    /// <summary>The plan as the planner gives it, in a read-only transaction that is always rolled back, or null when the command returned nothing.</summary>
    private static async Task<string?> ExplainAsync(NpgsqlConnection connection, string text, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "SET TRANSACTION READ ONLY", cancellationToken);
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, $"SET LOCAL statement_timeout = '{StatementTimeout}'", cancellationToken);
            await HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, $"SET LOCAL lock_timeout = '{LockTimeout}'", cancellationToken);

            /* The experiment's own EXPLAIN (HypotheticalIndexExperiment.ExplainAsync): the stored text carries $1 placeholders, which a command sent
               through Npgsql's extended protocol would refuse, so the text travels as a GUC value into a DO block that runs EXPLAIN (GENERIC_PLAN,
               FORMAT JSON) through EXECUTE under the search_path the database gives this login (#6143). The command never carries ANALYZE (PgGenericPlanGate.ExplainCommand has the same shape). */
            var (_, applicationSearchPath) = await HypotheticalIndexExperiment.ReadExperimentNamesAsync(connection, transaction, cancellationToken);
            await HypotheticalIndexExperiment.ScalarTextAsync(connection, transaction,
                "SELECT pg_catalog.set_config('pm.search_path', $1, true)", applicationSearchPath, cancellationToken);
            return await HypotheticalIndexExperiment.ExplainAsync(connection, transaction, text, cancellationToken);
        }
        finally
        {
            try
            {
                await transaction.RollbackAsync(CancellationToken.None);
            }
            catch (Exception)
            {
                /* The transaction is already gone after a failed statement, which is what the rollback wanted. */
            }
        }
    }

    /// <summary>
    /// The stored row for an EXPLAIN result. The query id and the plan hash come from <see cref="PgPlanLogParser.FromBlock"/>, the parser the
    /// auto_explain path uses, so a shape hashes the same from either source. EXPLAIN gives a one-element array, auto_explain the object.
    /// </summary>
    internal static PgPlanCaptureCollector.Row? ToRow(long queryId, string explainJson)
    {
        JsonNode? parsed;
        try
        {
            parsed = JsonNode.Parse(explainJson);
        }
        catch (System.Text.Json.JsonException)
        {
            return null;
        }

        if (parsed is not JsonArray { Count: > 0 } array || array[0] is not JsonObject root)
        {
            return null;
        }

        var plan = PgPlanLogParser.FromBlock(queryId, 0, root.ToJsonString());
        return plan is { } p
            ? new PgPlanCaptureCollector.Row(p.QueryId, p.PlanHash, 0, p.NodeCount, p.TopNodeType, p.PlanJson, Estimated: true)
            : null;
    }

    /// <summary>The store write: the collector's own COPY with <c>plan_source = 'generic'</c> named after the payload.</summary>
    internal static Func<IReadOnlyList<PgPlanCaptureCollector.Row>, CancellationToken, Task<int>> StoreWriter(
        NpgsqlDataSource store, ILogger? logger, int serverId, string storageName) =>
        (rows, cancellationToken) => RdsCopyWriter.WriteAsync(
            PgPlanCaptureCollector.Instance,
            store,
            logger,
            serverId,
            storageName,
            rows,
            "estimated plan(s)",
            "EXPLAIN (GENERIC_PLAN)",
            cancellationToken,
            trailingTextColumn: "plan_source",
            trailingText: _ => PgPlanCaptureSource.Generic);
}
