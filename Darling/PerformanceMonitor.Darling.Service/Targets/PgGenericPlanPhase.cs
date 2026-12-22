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
using System.Globalization;
using System.Text.Json;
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

    /// <summary>
    /// How often a server gets a generic plan pass: the newest generic row must be older than this. Five minutes under the collector's 60 minute
    /// schedule, because the row is stamped when the pass stores it and the next run starts a little before a whole hour later, so a limit of 60
    /// would skip every second run (#12364).
    /// </summary>
    public static readonly TimeSpan Interval = TimeSpan.FromMinutes(55);

    /// <summary>The most plans a pass stores.</summary>
    public const int TopStatements = 20;

    /// <summary>
    /// How many statements the selection ranks by execution time. A pass walks them in order and stops once <see cref="TopStatements"/> plans are
    /// stored, so statements the phase can never plan (no text, not a SELECT, more than one statement) do not hold the top slots forever (#12364).
    /// </summary>
    public const int SelectionDepth = 100;

    /// <summary>How long a statement whose planning failed is left alone. The memory is in process, so a restart clears it.</summary>
    public static readonly TimeSpan FailureMemory = TimeSpan.FromHours(24);

    /* The queryids whose planning failed, per server, with the time of the failure (#12364). A statement that fails today (a function the login
       cannot run, a planner timeout) fails again on the next pass, and would take one of the 20 plans each time. */
    private static readonly ConcurrentDictionary<int, ConcurrentDictionary<long, DateTime>> FailedPlanning = new();

    /// <summary>Clears the failure memory of one server.</summary>
    internal static void ForgetFailures(int serverId) => FailedPlanning.TryRemove(serverId, out _);

    /// <summary>The window the selection reads statement stats over, and the window a stored plan of either source keeps a statement out of it.</summary>
    public static readonly TimeSpan SelectionWindow = TimeSpan.FromHours(24);

    /// <summary>The whole pass's time budget. It is checked before each connection opens and before each statement, and no command runs past it.</summary>
    public static readonly TimeSpan Budget = TimeSpan.FromSeconds(25);

    /// <summary>The planner time one statement gets.</summary>
    public const string StatementTimeout = "2s";

    /// <summary>How long one statement waits for a lock the planner needs.</summary>
    public const string LockTimeout = "500ms";

    /// <summary>
    /// How often the server checks that this client is still there while a statement runs (PostgreSQL 14 and later, and the phase is 16 and later).
    /// A pass the service gave up on stops its planning on the server within this, instead of finishing the planner call nobody waits for.
    /// </summary>
    public const string ClientConnectionCheckInterval = "1s";

    /// <summary>The longest one command waits on the client side: the planner's <see cref="StatementTimeout"/> plus a second for the round trip.</summary>
    public static readonly TimeSpan CommandDeadline = TimeSpan.FromSeconds(3);

    /// <summary>The counts of one pass, as the run's note reports them.</summary>
    public readonly record struct Outcome(
        int Planned, int Failed, int NoText, int NotSelect, int MultipleStatements, int NoLogin, int OutOfBudget, int FailedEarlier = 0)
    {
        public int Skipped => NoText + NotSelect + MultipleStatements + NoLogin + OutOfBudget + FailedEarlier;

        /// <summary>The sentence appended to the run's note.</summary>
        public string Note()
        {
            var text = string.Create(CultureInfo.InvariantCulture,
                $"Estimated plans: {Planned} planned, {Failed} failed, {Skipped} skipped");
            var reasons = new List<string>();
            AddReason(reasons, "no stored text", NoText);
            AddReason(reasons, "not a SELECT", NotSelect);
            AddReason(reasons, "more than one statement", MultipleStatements);
            AddReason(reasons, "no hypothetical-index login", NoLogin);
            AddReason(reasons, "out of time", OutOfBudget);
            AddReason(reasons, "failed earlier", FailedEarlier);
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

    /* The top 100 by execution time over the window that no capture of either source covers (the pass plans the first 20 of them it can).
       delta_total_exec_time_ms is the per-sample increase, so its sum is the time the statement ran in the window. The database is the one the
       statement spent most time in. The ranking and the LIMIT run first, in the picked CTE, and the text table is joined to those rows only
       (#12361: joining it before the LIMIT looked up the text of every statement in the window). */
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
        ),
        picked AS (
            SELECT t.queryid, t.database_name, t.total_ms
            FROM top t
            WHERE NOT EXISTS (
                SELECT 1
                FROM collect.pg_plan_capture c
                WHERE c.server_id = $1
                AND   c.query_id = t.queryid
                AND   c.collection_time > $2)
            ORDER BY t.total_ms DESC, t.queryid
            LIMIT $3
        )
        SELECT p.queryid, p.database_name, x.query_text
        FROM picked p
        LEFT JOIN collect.pg_statement_text x ON x.server_id = $1 AND x.queryid = p.queryid
        ORDER BY p.total_ms DESC, p.queryid
        """;

    internal const string NewestGenericSql =
        "SELECT max(collection_time) FROM collect.pg_plan_capture WHERE server_id = $1 AND plan_source = 'generic'";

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
    /// One pass. Null when the pass is not due or not offered (the server's estimated_plans switch is off, no login is set up, below PostgreSQL 16, or a generic plan stored inside <see cref="Interval"/>), so
    /// the run's note says nothing; otherwise the counts. <paramref name="resolveLogin"/> maps a database name to the login's connection string or
    /// a refusal. <paramref name="write"/> stores the rows with <c>plan_source = 'generic'</c>.
    /// </summary>
    internal static async Task<Outcome?> RunAsync(
        NpgsqlDataSource store,
        int serverId,
        Func<CancellationToken, Task<bool>> isEnabled,
        bool loginConfigured,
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

        /* Off until the server's operator turns on its estimated_plans switch (planning runs functions the database's users wrote), and nothing to plan
           with when no hypothetical-index login is set up. Both are checked before the first store read, so a server that is off or has no login costs
           one indexed read of the switch at most, not the 20-statement selection (#12361). */
        if (!loginConfigured || !await isEnabled(cancellationToken))
        {
            return null;
        }

        var newest = await NewestGenericAsync(store, serverId, cancellationToken);
        if (newest is { } last && nowUtc - last < Interval)
        {
            return null;
        }

        var clock = Stopwatch.StartNew();
        var deadline = new PassDeadline(clock, budget);
        var candidates = await SelectAsync(store, serverId, nowUtc, cancellationToken);

        int planned = 0, failed = 0, noText = 0, notSelect = 0, multiple = 0, noLogin = 0, outOfBudget = 0, failedEarlier = 0;
        var failures = FailedPlanning.GetOrAdd(serverId, _ => new ConcurrentDictionary<long, DateTime>());
        foreach (var (queryId, failedAt) in failures)
        {
            if (nowUtc - failedAt >= FailureMemory)
            {
                failures.TryRemove(queryId, out _);
            }
        }

        var rows = new List<PgPlanCaptureCollector.Row>();
        var next = 0;
        await using var connections = new PassConnections();

        /* Walk the ranked statements in order, a round at a time: each round gates enough of them to fill the plans still missing, and plans them.
           A statement that fails planning is remembered and passed over, so the rounds end when 20 plans are stored, the budget is spent, or the
           ranked statements run out (#12364). */
        while (planned < TopStatements && next < candidates.Count)
        {
            var wanted = TopStatements - planned;
            var gated = 0;
            var byDatabase = new List<(string? Database, List<Candidate> Items)>();
            while (next < candidates.Count && gated < wanted)
            {
                var candidate = candidates[next++];
                if (string.IsNullOrWhiteSpace(candidate.Text))
                {
                    noText++;
                    continue;
                }

                if (failures.ContainsKey(candidate.QueryId))
                {
                    failedEarlier++;
                    continue;
                }

                /* The sink's own two checks, in the sink's order (HypotheticalIndexExperiment.RunAsync): the login holds SELECT and no write
                   grant, and the text goes into a server-side EXECUTE, so only one SELECT or WITH statement is sent (#12364). The text is
                   pg_stat_statements' full text (it keeps the whole text, not track_activity_query_size's cut). */
                if (!HypotheticalIndexExperiment.IsSingleStatement(candidate.Text))
                {
                    multiple++;
                    continue;
                }

                if (!HypotheticalIndexExperiment.IsSelectStatement(candidate.Text))
                {
                    notSelect++;
                    continue;
                }

                var group = byDatabase.FindIndex(g => string.Equals(g.Database, candidate.DatabaseName, StringComparison.Ordinal));
                if (group < 0)
                {
                    byDatabase.Add((candidate.DatabaseName, new List<Candidate>()));
                    group = byDatabase.Count - 1;
                }

                byDatabase[group].Items.Add(candidate);
                gated++;
            }

            if (gated == 0)
            {
                break;
            }

            foreach (var (database, items) in byDatabase)
            {
                if (deadline.Spent)
                {
                    outOfBudget += items.Count;
                    continue;
                }

                /* One open connection at a time (#12378): a later round for the same database reuses the one an earlier round opened, so a pass whose
                   first round fails most statements does not reopen for each one or two it gates in the rounds after. A round for another database
                   closes the held connection before it opens its own, so a login with a CONNECTION LIMIT is never asked for a second session. */
                var connection = connections.Find(database);
                if (connection is null)
                {
                    await connections.ReleaseAsync();
                    var (connectionString, refusal) = resolveLogin(database);
                    if (connectionString is null)
                    {
                        noLogin += items.Count;
                        logger?.LogDebug("Estimated plans: no sign-in for database {Database}: {Refusal}", database, refusal);
                        continue;
                    }

                    try
                    {
                        connection = PostgresTargetProvider.CreatePinnedConnection(connectionString);
                        /* The open waits at most what is left of the budget. */
                        using (var openLimit = deadline.LinkedToken(limitToCommand: false, cancellationToken))
                        {
                            await PostgresConnectionOpen.OpenAsync(connection, logger, null, openLimit.Token);
                        }

                        connections.Add(database, connection);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                    {
                        /* The sign-in or the open failed: every statement of this database is a failure, and the next database is tried. */
                        failed += items.Count;
                        logger?.LogDebug(ex, "Estimated plans: the connection to database {Database} failed", database);
                        if (connection is not null)
                        {
                            await connection.DisposeAsync();
                        }

                        continue;
                    }
                }

                /* A round that ends with a broken or cancelled connection drops it, and the next round for the database opens a new one. A statement
                   the planner refused (a PostgresException) leaves the connection usable: its transaction is rolled back. A connection that
                   broke ends the round. Only the statement that was being planned is remembered as failed: planning it can be what ended the
                   connection, and a statement that crashes its backend must not be sent on every pass. The rest are tried on the next pass. */
                var unusable = false;
                for (var index = 0; index < items.Count; index++)
                {
                    var item = items[index];
                    if (deadline.Spent)
                    {
                        outOfBudget++;
                        continue;
                    }

                    try
                    {
                        var json = await ExplainAsync(connection, item.Text!, deadline, cancellationToken);
                        var row = json is null ? null : ToRow(item.QueryId, json);
                        if (row is { } stored)
                        {
                            rows.Add(stored);
                            planned++;
                        }
                        else
                        {
                            failed++;
                            failures[item.QueryId] = nowUtc;
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                    {
                        failed++;
                        unusable |= ex is not PostgresException;
                        /* A statement the pass's own deadline cut off did not fail on its own account: it is tried again next pass. */
                        if (!(ex is OperationCanceledException && deadline.Spent))
                        {
                            failures[item.QueryId] = nowUtc;
                        }

                        logger?.LogDebug(ex, "Estimated plan for query {QueryId} failed", item.QueryId);
                    }

                    if (connection.State != System.Data.ConnectionState.Open)
                    {
                        unusable = true;
                        if (!deadline.Spent)
                        {
                            failed += items.Count - index - 1;
                            break;
                        }
                    }
                }

                if (unusable)
                {
                    await connections.ReleaseAsync();
                }
            }

            if (deadline.Spent)
            {
                break;
            }
        }

        /* The connection closes before the store write, not after it (#12378). */
        await connections.DisposeAsync();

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

        return new Outcome(planned, failed, noText, notSelect, multiple, noLogin, outOfBudget, failedEarlier);
    }

    private static async Task<List<Candidate>> SelectAsync(NpgsqlDataSource store, int serverId, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var found = new List<Candidate>();
        await using var command = store.CreateCommand(SelectionSql);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind: the columns are naive UTC timestamps, and a Utc kind would be compared at the store session's TimeZone. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - SelectionWindow, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(SelectionDepth);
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

    /// <summary>
    /// The pass's one open connection (#12378). The login's connections are not pooled, and a login can carry a CONNECTION LIMIT, so the pass holds
    /// at most one physical session at a time: a round for the same database reuses it, and a round for another database disposes it before the
    /// next one opens. Disposing it closes the connection, and it is safe to dispose twice: the pass disposes it before the store write, and the
    /// <c>await using</c> disposes it again on the way out when an exception left earlier.
    /// </summary>
    private sealed class PassConnections : IAsyncDisposable
    {
        private (string? Database, NpgsqlConnection Connection)? _open;

        /// <summary>The held connection when it belongs to <paramref name="database"/>, otherwise null.</summary>
        public NpgsqlConnection? Find(string? database)
            => _open is { } held && string.Equals(held.Database, database, StringComparison.Ordinal) ? held.Connection : null;

        public void Add(string? database, NpgsqlConnection connection) => _open = (database, connection);

        public async Task ReleaseAsync()
        {
            if (_open is { } held)
            {
                _open = null;
                await held.Connection.DisposeAsync();
            }
        }

        public ValueTask DisposeAsync() => new(ReleaseAsync());
    }

    /// <summary>
    /// The pass's clock against its budget (#12364). <see cref="RunAsync"/> gives every command a client side limit of
    /// <see cref="CommandDeadline"/> or what is left of the budget, whichever is less, so a command never runs past the pass.
    /// </summary>
    private sealed class PassDeadline(Stopwatch clock, TimeSpan budget)
    {
        public bool Spent => clock.Elapsed >= budget;

        public async Task<T> RunAsync<T>(Func<CancellationToken, Task<T>> command, CancellationToken cancellationToken)
        {
            using var linked = LinkedToken(true, cancellationToken);
            return await command(linked.Token);
        }

        public async Task RunAsync(Func<CancellationToken, Task> command, CancellationToken cancellationToken)
        {
            using var linked = LinkedToken(true, cancellationToken);
            await command(linked.Token);
        }

        public CancellationTokenSource LinkedToken(bool limitToCommand, CancellationToken cancellationToken)
        {
            var remaining = budget - clock.Elapsed;
            var limit = limitToCommand && CommandDeadline < remaining ? CommandDeadline : remaining;
            var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            linked.CancelAfter(limit > TimeSpan.Zero ? limit : TimeSpan.Zero);
            return linked;
        }
    }

    /// <summary>The plan as the planner gives it, in a read-only transaction that is always rolled back, or null when the command returned nothing.</summary>
    private static async Task<string?> ExplainAsync(NpgsqlConnection connection, string text, PassDeadline deadline, CancellationToken cancellationToken)
    {
        await using var transaction = await deadline.RunAsync(token => connection.BeginTransactionAsync(token).AsTask(), cancellationToken);
        try
        {
            await deadline.RunAsync(token => HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, "SET TRANSACTION READ ONLY", token), cancellationToken);
            await deadline.RunAsync(token => HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, $"SET LOCAL statement_timeout = '{StatementTimeout}'", token), cancellationToken);
            await deadline.RunAsync(token => HypotheticalIndexExperiment.ExecuteAsync(connection, transaction, $"SET LOCAL lock_timeout = '{LockTimeout}'", token), cancellationToken);

            /* PostgreSQL 14 and later: the server stops a planner call whose client is gone. A platform that cannot report a closed socket refuses a
               value other than 0 (22023), and that must not cost the plan, so the refusal is caught inside the block and the setting is left at 0. */
            await deadline.RunAsync(token => HypotheticalIndexExperiment.ExecuteAsync(connection, transaction,
                "DO $pm$ BEGIN SET LOCAL client_connection_check_interval = '" + ClientConnectionCheckInterval + "'; "
                + "EXCEPTION WHEN invalid_parameter_value THEN NULL; END $pm$", token), cancellationToken);

            /* The experiment's own EXPLAIN (HypotheticalIndexExperiment.ExplainAsync): the stored text carries $1 placeholders, which a command sent
               through Npgsql's extended protocol would refuse, so the text travels as a GUC value into a DO block that runs EXPLAIN (GENERIC_PLAN,
               FORMAT JSON) through EXECUTE under the search_path the database gives this login (#6143). The command never carries ANALYZE. */
            var (_, applicationSearchPath) = await deadline.RunAsync(
                token => HypotheticalIndexExperiment.ReadExperimentNamesAsync(connection, transaction, token), cancellationToken);
            await deadline.RunAsync(token => HypotheticalIndexExperiment.ScalarTextAsync(connection, transaction,
                "SELECT pg_catalog.set_config('pm.search_path', $1, true)", applicationSearchPath, token), cancellationToken);
            return await deadline.RunAsync(token => HypotheticalIndexExperiment.ExplainAsync(connection, transaction, text, token), cancellationToken);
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
            parsed = JsonNode.Parse(explainJson, documentOptions: new JsonDocumentOptions { MaxDepth = PgPlanLogParser.MaxJsonDepth });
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
