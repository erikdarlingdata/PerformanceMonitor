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
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingCollectorRunner
{
    /// <summary>
    /// The choice this install has made for each deadlock and blocked-process session in each Azure SQL Database it monitors
    /// (#4961): the shared session, or its own. In memory only: a restart starts at the shared session and the first ensure sets it again.
    /// </summary>
    internal AlwaysOnXeChoices AlwaysOnChoices { get; } = new();

    /// <summary>This install's own session of the capture, or null when the runner has no install id to make it from.</summary>
    internal string? AlwaysOnOwnSessionName(AlwaysOnXeSessionKind kind) =>
        AlwaysOnXeSessions.TryOwnNameFor(LongQueryCompletionsCollector.DarlingProduct, InstallId, kind);

    /// <summary>
    /// The session a read of the capture names in one Azure SQL Database: this install's own when the ensure fell back to it
    /// there, else the shared name.
    /// </summary>
    internal string AlwaysOnReadSessionName(ServerRuntime server, string databaseName, AlwaysOnXeSessionKind kind) =>
        AlwaysOnChoices.NameFor(DarlingAlwaysOnXeSessions.ServerKey(server), databaseName, kind, AlwaysOnOwnSessionName(kind));

    /// <summary>
    /// Replaces the connection to one Azure SQL Database for the always-on sessions' ensure: the server and the database. The
    /// ensure's decisions then run against what it returns, in place of a server. Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, CancellationToken, Task<IAlwaysOnXeDatabase>>? AlwaysOnXeDatabaseForTests { get; set; }

    /// <summary>
    /// Test hook (#4961), below <see cref="AlwaysOnXeDatabaseForTests"/>, which wins when both are set: replaces each connection the
    /// always-on ensure would open to one Azure SQL Database, given the server, database and connection string. Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, string, CancellationToken, Task<IAlwaysOnXeDatabase>>? AlwaysOnXeConnectionForTests { get; set; }

    /// <summary>
    /// Replaces the whole always-on ensure of one server, which otherwise opens a connection to it: a test counts the calls.
    /// Null in production.
    /// </summary>
    internal Func<ServerRuntime, CancellationToken, Task>? XeEnsureOverrideForTests { get; set; }

    /// <summary>Which servers refused the blocked process threshold bootstrap in this process, so a server that refuses it is asked and logged once (#9743).</summary>
    internal BlockedProcessThresholdBootstrap BlockedProcessThresholdBootstrap { get; } = new();

    /// <summary>Replaces the engine target provider resolved for a run. Null in production.</summary>
    internal Func<CollectorTargetInfo, ITargetProvider>? TargetProviderOverrideForTests { get; set; }

    /// <summary>Replaces the Azure per-database list. Null in production.</summary>
    internal Func<ServerRuntime, CancellationToken, Task<List<string>>>? AzureDatabaseListOverrideForTests { get; set; }

    /// <summary>
    /// Replaces the database list the long-query trace reads on Azure SQL Database. Called with <c>allDatabases</c> true
    /// for every online database, false for the monitored ones narrowed by the given database scope. Null in production.
    /// </summary>
    internal Func<ServerRuntime, bool, IReadOnlyList<string>?, CancellationToken, Task<List<string>>>? LongQueryTraceListOverrideForTests { get; set; }

    /// <summary>
    /// Replaces the long-query trace's work in one Azure SQL Database database: called with <c>create</c> true to create
    /// the session there, false to drop it. Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, bool, string, CancellationToken, Task>? LongQueryTraceDatabaseOverrideForTests { get; set; }

    /// <summary>
    /// Replaces where the one-time legacy drop keeps its record (<see cref="ILegacyLongQueryRecords"/>), so a test that never
    /// opens the store has one. Set before the first reconcile. Null in production.
    /// </summary>
    internal ILegacyLongQueryRecords? LegacyLongQueryRecordsForTests { get; set; }

    /// <summary>#8146: when this install's own long-query session may be recreated: once per server, database and setting value for the life of the process, and again an hour after a failed attempt.</summary>
    internal LongQuerySessionRecreateThrottle LongQuerySessionRecreateThrottle { get; } = new();

    /// <summary>
    /// #8146: replaces the clock the long-query recreate's throttle and the read-only-intent start's grace window
    /// (<see cref="LongQueryStartRefusalWithinGrace"/>) read. Null in production.
    /// </summary>
    internal Func<DateTime>? LongQueryUtcNowForTests { get; set; }

    internal DateTime LongQueryUtcNow() => LongQueryUtcNowForTests?.Invoke() ?? DateTime.UtcNow;

    /* #8146: per server and database, when a replica first refused the start of this install's long-query session because it
       did not show the definition the primary holds. Kept until a start succeeds or the replica shows the definition. In
       memory: the reconcile's latch is too, and a restart begins a fresh window. */
    private readonly ConcurrentDictionary<(int ServerId, string Database), DateTime> _longQueryStartRefusedSince = new();

    /// <summary>
    /// #8146: records a start the replica refused for a definition it does not show yet, and answers whether that is still the
    /// replica's lag: true while the first such refusal is at most <see cref="LongQueryTraceDatabases.RetryInterval"/> old. Past
    /// it the refusal is a fault like any other.
    /// </summary>
    internal bool LongQueryStartRefusalWithinGrace(int serverId, string databaseName, DateTime utcNow)
    {
        var first = _longQueryStartRefusedSince.GetOrAdd((serverId, databaseName.ToUpperInvariant()), utcNow);
        return utcNow - first <= LongQueryTraceDatabases.RetryInterval;
    }

    /// <summary>#8146: ends the grace window: the start succeeded, or the replica shows the definition.</summary>
    internal void ClearLongQueryStartRefusal(int serverId, string databaseName) =>
        _longQueryStartRefusedSince.TryRemove((serverId, databaseName.ToUpperInvariant()), out _);

    /* #8146: the servers whose own long-query session a recreate left stopped (a start the replica refused) or possibly
       missing (a failed attempt). The recreate runs in a collector run, outside the worker's reconcile latch, so this is how
       it tells the worker that the create pass is due on the next sweep and not only on the hour. */
    private readonly ConcurrentDictionary<int, byte> _longQueryCreatePassDue = new();

    /// <summary>#8146: asks the worker's next long-query reconcile for this server to run at least the create pass.</summary>
    internal void RequestLongQueryCreatePass(int serverId) => _longQueryCreatePassDue[serverId] = 0;

    /// <summary>#8146: true once per <see cref="RequestLongQueryCreatePass"/>: reading the request clears it.</summary>
    internal bool TakeLongQueryCreatePassRequest(int serverId) => _longQueryCreatePassDue.TryRemove(serverId, out _);

    private DarlingLegacyLongQuerySession? _legacyLongQuery;

    /// <summary>
    /// The one-time drop of the long-query session older versions shared between installs, and what it remembers of its
    /// record for each registration (#4961). Built on first use, over the store.
    /// </summary>
    internal DarlingLegacyLongQuerySession LegacyLongQuery =>
        LazyInitializer.EnsureInitialized(ref _legacyLongQuery, () => new DarlingLegacyLongQuerySession(LegacyLongQueryRecordsForTests ?? new StoreLegacyLongQueryRecords(_postgres)))!;

    /// <summary>
    /// Replaces the question the create path asks in the same batch as its existence check: whether the legacy session is in
    /// the database (the empty name is the server). Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, CancellationToken, Task<bool>>? LegacyLongQueryPresentForTests { get; set; }

    /// <summary>
    /// Test hook (#4961), below <see cref="LongQueryTraceDatabaseOverrideForTests"/>, which wins when both are set: replaces one
    /// open-and-act step of the long-query trace's create. Called with the server, the database (empty for the server's own
    /// session), the connection string, the step and the session name. The step's work is not done. Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, string, LongQueryTraceStep, string, CancellationToken, Task>? LongQueryTraceStepOverrideForTests { get; set; }

    /// <summary>
    /// Test hook (#4961) for what the read-only-intent ensure's <see cref="LongQueryTraceStep.Check"/> reads on the replica, with
    /// <see cref="LongQueryTraceStepOverrideForTests"/> set. Unset, the stand-in finds no visible or running definition. Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, LongQueryTraceReplicaState>? LongQueryTraceReplicaStateForTests { get; set; }

    /// <summary>
    /// Replaces the connection a removal opens to drop the schema-changes session (#7643): called with the server, the database
    /// (the empty name for the server's own scope) and the session name. Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, string, CancellationToken, Task>? SchemaSessionDropForTests { get; set; }

    /// <summary>
    /// Replaces the connection a removal opens to drop this install's own client-timeout session on a server-scoped server (#9895):
    /// called with the connection string it would open and the session name, it returns whether the session was there. Null in production.
    /// </summary>
    internal Func<string, string, CancellationToken, Task<bool>>? AttentionSessionDropForTests { get; set; }

    /// <summary>
    /// Replaces the connection that asks an edited entry's new address for its instance name (#14257): called with the connection
    /// string it would open. Null in production.
    /// </summary>
    internal Func<string, CancellationToken, Task<string?>>? InstanceNameForTests { get; set; }

    /// <summary>A test replaces the connection that drops an agent activity session (#14086), opened with the final connection string. Null in production.</summary>
    internal Func<string, CancellationToken, Task<IAgentActivityDropConnection>>? AgentActivityDropConnectionForTests { get; set; }

    /// <summary>
    /// #8146 test hook, with <see cref="LongQueryTraceStepOverrideForTests"/> set: answers whether the primary already holds the
    /// definition when its replica shows none. True means the ensure sends no <see cref="LongQueryTraceStep.CreateDefinition"/>.
    /// Unset, the primary holds none. Null in production.
    /// </summary>
    internal Func<ServerRuntime, string, bool>? LongQueryTraceDefinitionOnPrimaryForTests { get; set; }

    /// <summary>
    /// The databases the long-query trace works in on Azure SQL Database. With <paramref name="allDatabases"/>, every online
    /// database with no exclusions and no scope, otherwise the monitored ones narrowed by <paramref name="databaseScope"/>. A
    /// registration that names a database gets that database either way.
    /// </summary>
    internal async Task<List<string>> ListLongQueryTraceDatabasesAsync(ServerRuntime server, bool allDatabases, IReadOnlyList<string>? databaseScope, CancellationToken cancellationToken) =>
        LongQueryTraceListOverrideForTests is { } listOverride
            ? await listOverride(server, allDatabases, allDatabases ? null : databaseScope, cancellationToken)
            : allDatabases
                ? await GetAzureDatabaseListAsync(server, databaseScope: null, applyExclusions: false, cancellationToken)
                : await GetAzureDatabaseListAsync(server, databaseScope, cancellationToken);

    /// <summary>Called with the database name just before its batch is written, inside the loop's try. Null in production.</summary>
    internal Action<string>? PerDatabaseWriteFaultForTests { get; set; }

    /// <summary>#7419: a shorter item budget for the server-scoped path, so a test can let the budget fire in a target phase.</summary>
    internal TimeSpan? ItemBudgetOverrideForTests { get; set; }

    /// <summary>
    /// The databases one Azure SQL DB registration's sweep covers. A registration naming a database sweeps only it and never
    /// touches <c>master</c> (#2220). One naming none, or <c>master</c>, enumerates master first with the exclusion filter.
    /// </summary>
    internal Task<List<string>> GetAzureDatabaseListAsync(ServerRuntime server, IReadOnlyList<string>? databaseScope, CancellationToken cancellationToken) =>
        GetAzureDatabaseListAsync(server, databaseScope, applyExclusions: true, cancellationToken);

    /// <summary>
    /// <see cref="GetAzureDatabaseListAsync(ServerRuntime, IReadOnlyList{string}, CancellationToken)"/>, with a choice about the
    /// server's excluded databases. The long-query trace's drop passes <paramref name="applyExclusions"/> false: a session created
    /// before a database was excluded must still be dropped there.
    /// </summary>
    internal async Task<List<string>> GetAzureDatabaseListAsync(ServerRuntime server, IReadOnlyList<string>? databaseScope, bool applyExclusions, CancellationToken cancellationToken)
    {
        var targetDb = new SqlConnectionStringBuilder(server.ConnectionString).InitialCatalog;

        /* #2220: a registration that NAMES a database is a registration OF that database, so its sweep
           covers exactly that one and never touches master. Before this, EVERY database-scoped collector
           enumerated master and swept every online database on the logical server, storing all of it under
           the one server_id of whichever registration ran the sweep — N registrations of N databases on one
           server meant N² collection with every registration's history contaminated by its siblings'.

           This also subsumes the #857 case it looks like it bypasses, and improves on it: a login granted
           access to one user database but not to master HAS a named database, so it now returns here without
           probing master at all, rather than probing, failing, forming a verdict and falling back. Master is
           reached only by a registration that names no database — the logical-server registration, which has
           nothing else to enumerate from. */
        /* #3477: the database scope deliberately does NOT filter this named-database return, for the
           parity reason that governs the whole feature — ExcludedDatabases has never filtered it
           either. A registration that names a database IS that database; the way to stop collecting
           it is the collector's enabled flag for that server, not a scope that would have to be
           matched client-side with a comparer the engine never sees. */
        var ownDatabase = AzureSweepScope.OwnDatabaseOrEmpty(targetDb);
        if (ownDatabase.Count > 0)
        {
            return ownDatabase;
        }

        /* NO throttle check here, and that is deliberate rather than an omission — restoring what the
           `hasFallback &&` guard used to achieve. This branch is reached ONLY when the registration names no
           database, so there is nothing to fall back TO: honouring the throttle would return
           FallbackDatabaseList, which throws immediately without probing, and would keep throwing for the
           whole recheck interval while never attempting the one thing that could recover. Probing master
           every cycle is the cheaper failure. (Review caught me reintroducing exactly this: I read
           `hasFallback &&` as a redundant condition when it was there to DISABLE the throttle.)

           The per-server throttle that used to sit here was retired in #11372 because nothing read its verdict: its
           whole purpose was to stop re-probing master for a registration that HAS a fallback, and such a
           registration no longer probes master at all. */

        /* The query and the hop to master both come from the provider, so the enumeration set is defined
           in exactly one place per engine. What stays here is the failure policy below, which is the
           part that is genuinely Azure-specific. */
        var (masterConnectionString, enumerationQuery) = AzureDatabaseListPlan(server, databaseScope, applyExclusions);

        var databases = new List<string>();
        try
        {
            using var connection = new SqlConnection(masterConnectionString);
            await connection.OpenAsync(cancellationToken);
            /* Azure master enumeration is SQL-Server-only, but it goes through the same parameter
               mapping as every other command so a type cannot be mapped two ways. */
            using var command = CreateCollectorCommand(enumerationQuery, connection, CommandTimeoutSeconds);
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                databases.Add(reader.GetString(0));
            }

            return databases;
        }
        catch (SqlException ex) when (ShouldFallBackToSingleDatabaseError(ex.Number))
        {
            return FallbackDatabaseList(
                server, targetDb, reason: $"master DB inaccessible (SQL error {ex.Number})",
                errorNumber: ex.Number, serverMessage: ex.Message);
        }
    }

    /// <summary>
    /// The master hop and the enumeration query behind <see cref="GetAzureDatabaseListAsync(ServerRuntime, IReadOnlyList{string}, bool, CancellationToken)"/>.
    /// The excluded databases are in the query only when <paramref name="applyExclusions"/> is true. A member of its own so a
    /// test reads the query.
    /// </summary>
    internal static (string ConnectionString, CollectorQuery Query) AzureDatabaseListPlan(
        ServerRuntime server, IReadOnlyList<string>? databaseScope, bool applyExclusions) =>
        SqlServerTargetProvider.Instance.BuildDatabaseListPlan(
            server.ConnectionString, applyExclusions ? server.Config.ExcludedDatabases : null, databaseScope);

    /// <summary>
    /// The fallback list when master cannot be enumerated: the connection's own catalog. With none it throws, because an
    /// empty list reports success with zero rows (#1506).
    /// </summary>
    /// <param name="quiet">Set on the throttled path, which runs every cycle, so only the first verdict logs at Information.</param>
    internal List<string> FallbackDatabaseList(
        ServerRuntime server, string? targetDb, string reason, bool quiet = false,
        int? errorNumber = null, string? serverMessage = null)
    {
        var fallback = SingleDbOrEmpty(targetDb);

        if (fallback.Count == 0)
        {
            /* #5498: the firewall comes first. #5647: 40615 means the server's firewall did not allow the
               client's IP address, which a missing database setting never causes, so the message leads with the
               firewall and then offers the set-a-database fix for a client allowed only by a database-level rule
               in a user database. Text only: the fallback itself is unchanged. */
            throw new InvalidOperationException(AzureMasterFallbackMessage.Build(
                reason, errorNumber, serverMessage, server.Config.DisplayName, "database"));
        }

        if (quiet)
        {
            _logger?.LogDebug("[{Server}] {Reason} — collecting from '{Database}' only.",
                server.Config.DisplayName, reason, targetDb);
        }
        else
        {
            _logger?.LogInformation("[{Server}] {Reason} — collecting from '{Database}' only.",
                server.Config.DisplayName, reason, targetDb);
        }

        return fallback;
    }

    internal async Task<SqlConnection> OpenAzureDatabaseConnectionAsync(ServerRuntime server, string databaseName, CancellationToken cancellationToken)
        => (SqlConnection)await OpenDatabaseConnectionAsync(
            SqlServerTargetProvider.Instance, server, databaseName, cancellationToken);

    /// <summary>
    /// The second half of a deferred query_stats text read (#7419): fetches only texts the host has not committed.
    /// <para>A failed or vanished text, or one the statement filter could not judge, is not cached, so the next run retries. The
    /// row's <c>query_text_digest</c> is NULL, never an empty string. The key is the plan, not the query hash, because
    /// statements differing only in a literal share a hash.</para>
    /// </summary>
    private async Task<List<QueryStatsPlanKey>> FetchDeferredQueryStatsTextAsync(
        ITargetProvider provider,
        DbConnection targetConnection,
        ServerRuntime server,
        CollectorContext context,
        List<QueryStatsCollector.Row> rows,
        CancellationToken cancellationToken)
    {
        var cache = _queryStatsTextCaches.GetOrAdd(server.ServerId, static _ => new PlanDigestCache<QueryStatsPlanKey>());
        var pending = new List<QueryStatsPlanKey>();
        var now = DateTime.UtcNow;

        cache.Prune(now - QueryStatsPlanCacheMaxAge);

        var misses = PartitionDeferredQueryStatsText(server.ServerId, rows, cache, now);

        var textsRead = 0;
        var fetchWatch = Stopwatch.StartNew();
        if (misses.Count == 0)
        {
            fetchWatch.Stop();
            StampTextFetch(context, 0, 0);
            return pending;
        }

        try
        {
            for (var offset = 0; offset < misses.Count; offset += QueryStatsCollector.MaxPlanFetchKeys)
            {
                var chunk = misses.GetRange(offset, Math.Min(QueryStatsCollector.MaxPlanFetchKeys, misses.Count - offset));
                var query = QueryStatsCollector.BuildTextFetchQuery(context, chunk.ConvertAll(m => m.Key.ToFetchKey()));

                Dictionary<int, string?> fetched;
                var unjudged = new HashSet<int>();
                using (var command = CreateCollectorCommand(provider, query, targetConnection, CommandTimeoutSeconds))
                using (var textReader = await command.ExecuteReaderAsync(cancellationToken))
                {
                    /* #4348: the digest below is taken from the FILTERED text, the same string the writer stores. */
                    fetched = await QueryStatsCollector.ReadTextFetchAsync(textReader, context.BeginStatementScrub(), cancellationToken, unjudged);
                }

                textsRead += ApplyFetchedQueryStatsText(chunk, fetched, unjudged, cache, now, pending);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException
                                   && !cancellationToken.IsCancellationRequested)
        {
            _logger?.LogWarning(
                ex,
                "{Collector} on '{Server}': the text fetch failed, so this run's rows ship without text for the statements not yet stored; they are read again next cycle (#7419).",
                QueryStatsCollector.Instance.Name, server.Config.DisplayName);
        }
        finally
        {
            fetchWatch.Stop();
            StampTextFetch(context, textsRead, fetchWatch.ElapsedMilliseconds);
        }

        return pending;
    }

    /// <summary>
    /// Gives each fetched text to its row (#7419). An empty text (plan left the cache) stays null and uncached. A text the
    /// statement filter could not judge stores the marker and is judged again next run. Every other text is cached as pending
    /// and joins <paramref name="pending"/> for the confirm after the commit.
    /// </summary>
    internal static int ApplyFetchedQueryStatsText(
        IReadOnlyList<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)> chunk,
        IReadOnlyDictionary<int, string?> fetched,
        ISet<int> unjudged,
        PlanDigestCache<QueryStatsPlanKey> cache,
        DateTime now,
        List<QueryStatsPlanKey> pending)
    {
        var applied = 0;
        foreach (var (ord, text) in fetched)
        {
            var (key, row) = chunk[ord];
            if (string.IsNullOrEmpty(text))
            {
                continue;
            }

            row.QueryText = text;
            applied++;
            if (unjudged.Contains(ord))
            {
                continue;
            }

            cache.AddPending(
                key,
                Convert.ToHexString(PayloadDimensions.Digest(PgCollectorRowWriter.StorableText(text))),
                text.Length,
                now);
            pending.Add(key);
        }

        return applied;
    }

    /// <summary>
    /// The hit-or-miss split of <see cref="FetchDeferredQueryStatsTextAsync"/>, a member of its own so it is testable without a
    /// target. A row with a cached digest takes it and is not a miss (its <c>QueryText</c> is cleared), a row with no usable plan
    /// handle is skipped, and every other row is a miss, in input order.
    /// </summary>
    internal static List<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)> PartitionDeferredQueryStatsText(
        int serverId,
        IEnumerable<QueryStatsCollector.Row> rows,
        PlanDigestCache<QueryStatsPlanKey> cache,
        DateTime now)
    {
        var misses = new List<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)>();
        foreach (var row in rows)
        {
            if (QueryStatsPlanKey.TryCreate(serverId, row) is not { } key)
            {
                continue;
            }

            if (cache.TryGet(key, now, out var hit) && hit.Digest is not null)
            {
                row.KnownTextDigest = hit.Digest;
                row.QueryText = null;
            }
            else
            {
                misses.Add((key, row));
            }
        }

        return misses;
    }

    /// <summary>#7419: records one deferred text read on the context, beside the plan fetch's stamp. The text fetch is inside <c>sql:</c>, not drain.</summary>
    internal static void StampTextFetch(CollectorContext context, int textsRead, long fetchMs)
    {
        context.PerItemTextFetchMs = fetchMs;
        context.PerItemTextTargetMs = fetchMs;
        context.Measure("texts_read", textsRead);
        context.Measure("text_fetch_ms", fetchMs);
    }

    /// <summary>
    /// The second half of a deferred query_stats read (#5158): renders only plans the host has not committed, in bounded
    /// chunks under a lock timeout and budget (#9535), one per plan shape (#8994). A skipped plan is not cached.
    /// <para>A failed fetch ships rows without plans and does not fail the run. A stop or budget expiry propagates. Rendered
    /// plans return as pending keys, confirmed after the batch commits or discarded. A plan that timed out is asked for last,
    /// on its own, next run (<c>_queryStatsPlanFetchLater</c>). The lock timeout is restored in a <c>finally</c>.</para>
    /// <para>A recompile between the main query and this fetch can store the new plan under the old identity, for one run.</para>
    /// </summary>
    internal async Task<(List<QueryStatsPlanKey> Plans, List<QueryStatsPlanShapeKey> Shapes)> FetchDeferredQueryStatsPlansAsync(
        ITargetProvider provider,
        DbConnection targetConnection,
        ServerRuntime server,
        CollectorContext context,
        List<QueryStatsCollector.Row> rows,
        CancellationToken cancellationToken)
    {
        var cache = _queryStatsPlanCaches.GetOrAdd(server.ServerId, static _ => new PlanDigestCache<QueryStatsPlanKey>());
        var shapes = _queryStatsShapeCaches.GetOrAdd(server.ServerId, static _ => new PlanDigestCache<QueryStatsPlanShapeKey>());
        var pending = new List<QueryStatsPlanKey>();
        var pendingShapes = new List<QueryStatsPlanShapeKey>();
        var now = DateTime.UtcNow;

        cache.Prune(now - QueryStatsPlanCacheMaxAge);
        shapes.Prune(now - QueryStatsPlanCacheMaxAge);

        var misses = PartitionDeferredQueryStatsPlans(server.ServerId, rows, cache, now, shapes);

        if (BetweenPlanPhasesForTests is { } hook)
        {
            await hook(cancellationToken);
        }

        var renderedRows = 0;
        long renderedBytes = 0;
        var fetchedByShape = new Dictionary<QueryStatsPlanShapeKey, (string? PlanXml, long? Bytes)>();
        var fetchWatch = Stopwatch.StartNew();
        if (misses.Count == 0)
        {
            /* Nothing to render: no fetch ran, so the stamps read 0 and the measurements say so. */
            fetchWatch.Stop();
            StampPlanFetch(context, 0, 0, 0);
            return (pending, pendingShapes);
        }

        BoundedPlanFetch.Outcome? bounds = null;
        var later = _queryStatsPlanFetchLater.GetOrAdd(
            server.ServerId, static _ => new PlanFetchLaterKeys<QueryStatsPlanKey>(QueryStatsCollector.MaxPlansPerRun));
        try
        {
            /* #9535: every fetch command of this phase waits at most the bounded lock timeout, and the finally below puts
               the default back whatever ends the phase, a statement that may have reached the server included. */
            await SetPlanFetchLockTimeoutAsync(provider, targetConnection, cancellationToken);
            bounds = await BoundedPlanFetch.RunAsync(
                misses,
                async (chunk, token) =>
                {
                    var query = QueryStatsCollector.BuildPlanFetchQuery(context, chunk.Select(m => m.Key.ToFetchKey()).ToList());
                    var unjudged = new HashSet<int>();
                    using var command = CreateCollectorCommand(provider, query, targetConnection, BoundedPlanFetch.CommandTimeoutSeconds);
                    using var planReader = await command.ExecuteReaderAsync(token);
                    /* #4348: one filter session per fetch call; the digest below is taken from the FILTERED plan. */
                    var fetched = await QueryStatsCollector.ReadPlanFetchAsync(planReader, context.BeginStatementScrub(), token, unjudged);
                    var answers = new Dictionary<int, ((string? PlanXml, long? Bytes) Plan, bool Unjudged)>(fetched.Count);
                    foreach (var (ord, plan) in fetched)
                    {
                        answers[ord] = (plan, unjudged.Contains(ord));
                    }

                    return answers;
                },
                (ord, fetched) =>
                {
                    var (key, row) = misses[ord];
                    if (ApplyFetchedDeferredPlan(
                            server.ServerId, key, row, fetched.Plan, fetched.Unjudged,
                            cache, shapes, pending, pendingShapes, fetchedByShape, now))
                    {
                        renderedRows++;
                        renderedBytes += fetched.Plan.Bytes ?? 0;
                    }
                },
                ex => IsBoundedPlanFetchFault(provider, ex),
                PlanFetchBudgetSpan,
                () => fetchWatch.Elapsed,
                later,
                miss => miss.Key,
                cancellationToken,
                PlanFetchStallWatchFor(QueryStatsCollector.Instance.Name, server, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException
                                   && !cancellationToken.IsCancellationRequested)
        {
            _logger?.LogWarning(
                ex,
                "{Collector} on '{Server}': the plan fetch failed, so this run's rows ship without plans for the plans not yet stored; they are fetched again next cycle (#5158).",
                QueryStatsCollector.Instance.Name, server.Config.DisplayName);
        }
        finally
        {
            await RestorePlanFetchLockTimeoutAsync(provider, targetConnection);

            fetchWatch.Stop();
            StampPlanFetch(context, renderedRows, renderedBytes, fetchWatch.ElapsedMilliseconds);
            StampPlanFetchBounds(context, bounds);
            LogPlanFetchBounds(QueryStatsCollector.Instance.Name, server, bounds);
        }

        ShareFetchedPlansByShape(server.ServerId, rows, fetchedByShape);
        return (pending, pendingShapes);
    }

    /// <summary>
    /// Applies one fetched plan to its row and caches. Returns false for a plan that aged out (nothing set or cached).
    /// Only a stored plan enters the shape cache (#8994). An over-cap, unjudged, withheld or aged-out plan leaves the shape a
    /// miss so the next run picks it again.
    /// </summary>
    internal static bool ApplyFetchedDeferredPlan(
        int serverId,
        QueryStatsPlanKey key,
        QueryStatsCollector.Row row,
        (string? PlanXml, long? Bytes) result,
        bool unjudged,
        PlanDigestCache<QueryStatsPlanKey> cache,
        PlanDigestCache<QueryStatsPlanShapeKey> shapes,
        List<QueryStatsPlanKey> pending,
        List<QueryStatsPlanShapeKey> pendingShapes,
        Dictionary<QueryStatsPlanShapeKey, (string? PlanXml, long? Bytes)> fetchedByShape,
        DateTime now)
    {
        if (result.PlanXml is null && result.Bytes is null)
        {
            /* Aged out between the two queries: no plan and no size, and nothing worth caching. */
            return false;
        }

        row.QueryPlanXmlBytes = result.Bytes;

        if (result.PlanXml is null)
        {
            /* Over the cap: the size, a NULL plan, and an entry that stops the next run rendering it again. The shape's
               other rows of this run carry the size, as each did when it was fetched on its own. */
            cache.AddPending(key, null, result.Bytes, now);
            if (QueryStatsPlanShapeKey.TryCreate(serverId, row) is { } overCapShape)
            {
                fetchedByShape[overCapShape] = (null, result.Bytes);
            }
        }
        else if (unjudged)
        {
            /* #4348: the filter's budget ran out before or during this plan. This row stores the marker; nothing
               is cached and nothing is pending, so the next cycle fetches and filters the plan again with a
               fresh budget instead of answering from a cached marker digest. A plan withheld whole for its own
               sake (its judge threw, it cannot be parsed) is not in this set: it fails the same way every
               cycle, so it is recorded like any fetched plan and the next cycle's dedup sees it (A-L4). */
            row.QueryPlanXml = result.PlanXml;
            return true;
        }
        else
        {
            row.QueryPlanXml = result.PlanXml;
            var digest = Convert.ToHexString(
                PayloadDimensions.Digest(PgCollectorRowWriter.StorableText(result.PlanXml)));
            cache.AddPending(key, digest, result.Bytes, now);

            /* The marker of a plan withheld for its own sake is a verdict on this one plan, not the shape's plan. */
            if (!SensitiveStatements.IsWithheldPlan(result.PlanXml))
            {
                RecordFetchedShape(serverId, row, digest, shapes, pendingShapes, fetchedByShape, now);
            }
        }

        pending.Add(key);
        return true;
    }

    /// <summary>
    /// #8994: records a plan this run fetched and stored as its shape's plan: pending in <paramref name="shapes"/> until the batch
    /// commits, and in <paramref name="fetchedByShape"/> for this run's other rows of the shape.
    /// </summary>
    internal static void RecordFetchedShape(
        int serverId,
        QueryStatsCollector.Row row,
        string digest,
        PlanDigestCache<QueryStatsPlanShapeKey> shapes,
        List<QueryStatsPlanShapeKey> pendingShapes,
        Dictionary<QueryStatsPlanShapeKey, (string? PlanXml, long? Bytes)> fetchedByShape,
        DateTime now)
    {
        if (row.QueryPlanXml is null || QueryStatsPlanShapeKey.TryCreate(serverId, row) is not { } shape)
        {
            return;
        }

        shapes.AddPending(shape, digest, row.QueryPlanXmlBytes, now);
        pendingShapes.Add(shape);
        fetchedByShape[shape] = (row.QueryPlanXml, row.QueryPlanXmlBytes);
    }

    /// <summary>
    /// #8994: gives each row this run left without a plan the plan fetched for its shape in the same run (the rows
    /// <see cref="ChooseDeferredQueryStatsMisses"/> skipped because an earlier row of their shape took the slot). They carry the
    /// same XML, so the batch stores it once. A row with a plan, a known digest or a size is left alone.
    /// </summary>
    internal static void ShareFetchedPlansByShape(
        int serverId,
        IEnumerable<QueryStatsCollector.Row> rows,
        IReadOnlyDictionary<QueryStatsPlanShapeKey, (string? PlanXml, long? Bytes)> fetchedByShape)
    {
        if (fetchedByShape.Count == 0)
        {
            return;
        }

        foreach (var row in rows)
        {
            if (row.QueryPlanXml is not null || row.KnownPlanDigest is not null || row.QueryPlanXmlBytes is not null)
            {
                continue;
            }

            if (QueryStatsPlanShapeKey.TryCreate(serverId, row) is { } shape
                && fetchedByShape.TryGetValue(shape, out var plan))
            {
                row.QueryPlanXml = plan.PlanXml;
                row.QueryPlanXmlBytes = plan.Bytes;
            }
        }
    }

    /// <summary>
    /// The hit-or-miss split of <see cref="FetchDeferredQueryStatsPlansAsync"/>, separate so the cap is testable (#7156).
    /// A cached row takes its digest and size, and misses go to <see cref="ChooseDeferredQueryStatsMisses"/>. A miss past the
    /// cap, or a repeat of a picked shape, is not fetched or cached by identity and is retried on a later run.
    /// </summary>
    internal static List<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)> PartitionDeferredQueryStatsPlans(
        int serverId,
        IEnumerable<QueryStatsCollector.Row> rows,
        PlanDigestCache<QueryStatsPlanKey> cache,
        DateTime now,
        PlanDigestCache<QueryStatsPlanShapeKey>? shapes = null)
    {
        var candidates = new List<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)>();
        foreach (var row in rows)
        {
            if (QueryStatsPlanKey.TryCreate(serverId, row) is not { } key)
            {
                continue;
            }

            if (cache.TryGet(key, now, out var hit))
            {
                /* The cached size rides along with the digest, so a reused row is the row it always was. A null
                   digest is an over-cap plan: the size and no plan, the pairing the inline capture produces. */
                row.KnownPlanDigest = hit.Digest;
                row.QueryPlanXmlBytes = hit.Bytes;
            }
            else if (shapes is not null
                     && QueryStatsPlanShapeKey.TryCreate(serverId, row) is { } shape
                     && shapes.TryGet(shape, now, out var shapeHit)
                     && shapeHit.Digest is not null)
            {
                /* #8994: a new identity of a shape this host already stored (an ad hoc statement run again with other
                   literals): the row links to the stored plan and nothing is rendered. */
                row.KnownPlanDigest = shapeHit.Digest;
                row.QueryPlanXmlBytes = shapeHit.Bytes;
            }
            else
            {
                candidates.Add((key, row));
            }
        }

        return ChooseDeferredQueryStatsMisses(candidates);
    }

    /// <summary>
    /// Picks the plans one deferred run fetches (#7344): one per shape (#8994), in input order, up to
    /// <see cref="QueryStatsCollector.MaxPlansPerRun"/>. Input order is the in-interval elapsed rank, so a fresh regression
    /// and a heavy occasional statement both fit. A miss past the cap is neither fetched nor cached.
    /// </summary>
    internal static List<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)> ChooseDeferredQueryStatsMisses(
        IReadOnlyList<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)> candidates)
    {
        /* #8994: one slot per shape. A later miss of a shape already chosen is not fetched: it takes the plan or the size
           the chosen row fetches (ShareFetchedPlansByShape), and ships without either when that fetch stores no plan and
           has no size to share. A row with no usable shape is its own. */
        var chosen = new List<(QueryStatsPlanKey Key, QueryStatsCollector.Row Row)>();
        var seen = new HashSet<QueryStatsPlanShapeKey>();
        foreach (var candidate in candidates)
        {
            if (chosen.Count == QueryStatsCollector.MaxPlansPerRun)
            {
                break;
            }

            if (QueryStatsPlanShapeKey.TryCreate(candidate.Key.ServerId, candidate.Row) is { } shape && !seen.Add(shape))
            {
                continue;
            }

            chosen.Add(candidate);
        }

        return chosen;
    }

    /// <summary>
    /// #5158: records one deferred fetch on the context, then renders the run's measurements from the context, so the stamp is the
    /// single source and the collection_log note only reads it. <c>PerItemPlanFetchMs</c> is "inside <c>sql:</c>, not drain".
    /// </summary>
    internal static void StampPlanFetch(CollectorContext context, int renderedRows, long renderedBytes, long fetchMs)
    {
        context.PerItemPlanRenderedRows = renderedRows;
        context.PerItemPlanRenderedBytes = renderedBytes;
        context.PerItemPlanFetchMs = fetchMs;
        context.Measure("plans_rendered", context.PerItemPlanRenderedRows);
        context.Measure("plans_rendered_bytes", context.PerItemPlanRenderedBytes);
        context.Measure("plan_fetch_ms", context.PerItemPlanFetchMs);
    }

    /// <summary>
    /// #9535: whether a plan fetch command ended in a way the bounded fetch retries or skips: the lock timeout it set
    /// (error 1222) or its own command timeout. Anything else is a failure of the phase.
    /// </summary>
    internal static bool IsBoundedPlanFetchFault(ITargetProvider provider, Exception exception)
        => provider.Classify(exception, yieldsOnLockTimeout: true)
            is CollectorTargetFault.LockTimeoutYield or CollectorTargetFault.CommandTimeout;

    /// <summary>#9535: sets the bounded lock timeout on the connection the plan fetch commands run on.</summary>
    private static async Task SetPlanFetchLockTimeoutAsync(
        ITargetProvider provider, DbConnection targetConnection, CancellationToken cancellationToken)
    {
        using var command = CreateCollectorCommand(
            provider, BoundedPlanFetch.SetLockTimeout, targetConnection, BoundedPlanFetch.CommandTimeoutSeconds);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Restores the connection's lock timeout after the plan fetch so later commands do not inherit the short one (#9535).
    /// Runs from a <c>finally</c> with no token, because a cancelled run's token is already cancelled. Never throws.
    /// </summary>
    private async Task RestorePlanFetchLockTimeoutAsync(ITargetProvider provider, DbConnection targetConnection)
    {
        try
        {
            using var command = CreateCollectorCommand(
                provider, BoundedPlanFetch.RestoreLockTimeout, targetConnection, BoundedPlanFetch.CommandTimeoutSeconds);
            await command.ExecuteNonQueryAsync(CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _logger?.LogDebug(ex, "The plan fetch could not put the lock timeout back on its connection (#9535).");
        }
    }

    /// <summary>
    /// #9535: the bounded fetch's skips in the run's note. <c>plan_fetch_skipped</c> counts plans whose own command ended in a
    /// lock timeout or command timeout, and <c>plan_fetch_not_attempted</c> plans the phase did not ask for because its budget
    /// was spent. Neither is written for a run that skipped nothing.
    /// </summary>
    internal static void StampPlanFetchBounds(CollectorContext context, BoundedPlanFetch.Outcome? bounds)
    {
        if (bounds is null)
        {
            return;
        }

        if (bounds.Skipped > 0)
        {
            context.Measure("plan_fetch_skipped", bounds.Skipped);
        }

        if (bounds.NotAttempted > 0)
        {
            context.Measure("plan_fetch_not_attempted", bounds.NotAttempted);
        }
    }

    /// <summary>
    /// #9535: the stall watch of one plan fetch phase run (<see cref="PlanFetchStallWatch"/>), or null where no probe can be
    /// taken: a target that is not SQL Server, or a runner with no store. The probe runs on the phase's
    /// <paramref name="cancellationToken"/>.
    /// </summary>
    private PlanFetchStallWatch? PlanFetchStallWatchFor(string collector, ServerRuntime server, CancellationToken cancellationToken)
    {
        if (_postgres is null || server.Target.Engine != CollectorTargetEngine.SqlServer)
        {
            return null;
        }

        return new PlanFetchStallWatch(observation => StallWaitProbeRunner.RunAsync(
            _postgres, server, collector, PlanFetchBudgetSpan, observation, _logger, cancellationToken));
    }

    private void LogPlanFetchBounds(string collector, ServerRuntime server, BoundedPlanFetch.Outcome? bounds)
    {
        if (bounds is null || (bounds.Skipped == 0 && bounds.NotAttempted == 0))
        {
            return;
        }

        _logger?.LogWarning(
            "{Collector} on '{Server}': the plan fetch skipped {Skipped} plan(s) that waited on a lock or timed out, and left {NotAttempted} plan(s) unasked when its {Budget} budget was spent. Their rows ship without plans and the plans are fetched again next cycle (#9535).",
            collector, server.Config.DisplayName, bounds.Skipped, bounds.NotAttempted, EnumeratedCollectorDriver.DescribeBudget(PlanFetchBudgetSpan));
    }

    /// <summary>
    /// procedure_stats' plan phase (#5449): fetches plans for the first <see cref="ProcedureStatsCollector.MaxPlansPerRun"/>
    /// rows with a parsable handle, bounded by <see cref="BoundedPlanFetch"/> (#9535). Closes the main reader first (one
    /// command at a time on the connection). A skipped plan ships marked skipped and is asked last next run. Any other query
    /// failure drops every answer, so the reuse pass counts no miss. A stop or budget expiry propagates. Returns milliseconds.
    /// A null <paramref name="mainReader"/> means it is already disposed (<see cref="RunProcedureStatsDatabasePlanPhaseAsync"/>).
    /// </summary>
    internal async Task<long> RunProcedureStatsPlanPhaseAsync(
        ITargetProvider provider,
        DbDataReader? mainReader,
        DbConnection targetConnection,
        ServerRuntime server,
        CollectorContext context,
        List<ProcedureStatsCollector.Row> rows,
        CancellationToken cancellationToken)
    {
        var indexes = ProcedureStatsCollector.SelectPlanPhaseRows(rows, out var handles);
        if (indexes.Count == 0)
        {
            ProcedureStatsCollector.ApplyPlanPhase(rows, indexes, new Dictionary<int, ProcedureStatsCollector.PlanPhaseResult>());
            return 0;
        }

        if (mainReader is not null)
        {
            await mainReader.CloseAsync();
        }

        var watch = Stopwatch.StartNew();
        Dictionary<int, ProcedureStatsCollector.PlanPhaseResult>? results = null;
        BoundedPlanFetch.Outcome? bounds = null;
        try
        {
            if (ProcedureStatsCollector.PlanPhaseRendersPlans(context))
            {
                /* #9535: a phase that renders plans waits on schema locks, so it takes the bounds of the deferred fetch.
                   A handle that is skipped or not reached has no result, and ApplyPlanPhase marks its row skipped. */
                var answers = new Dictionary<int, ProcedureStatsCollector.PlanPhaseResult>();
                var later = _procedureStatsPlanFetchLater.GetOrAdd(
                    server.ServerId, static _ => new PlanFetchLaterKeys<string>(ProcedureStatsCollector.MaxPlansPerRun));
                try
                {
                    await SetPlanFetchLockTimeoutAsync(provider, targetConnection, cancellationToken);
                    bounds = await BoundedPlanFetch.RunAsync(
                        handles,
                        async (chunk, token) =>
                        {
                            var query = ProcedureStatsCollector.BuildPlanPhaseQuery(context, chunk);
                            using var command = CreateCollectorCommand(provider, query, targetConnection, BoundedPlanFetch.CommandTimeoutSeconds);
                            using var phaseReader = await command.ExecuteReaderAsync(token);
                            return await ProcedureStatsCollector.ReadPlanPhaseAsync(phaseReader, context, token);
                        },
                        (ord, result) => answers[ord] = result,
                        ex => IsBoundedPlanFetchFault(provider, ex),
                        PlanFetchBudgetSpan,
                        () => watch.Elapsed,
                        later,
                        Convert.ToHexString,
                        cancellationToken,
                        PlanFetchStallWatchFor(ProcedureStatsCollector.Instance.Name, server, cancellationToken));
                }
                finally
                {
                    await RestorePlanFetchLockTimeoutAsync(provider, targetConnection);
                }

                results = answers;
            }
            else
            {
                /* An identity-only phase reads aggregates over a DMV and takes no schema lock: one command. */
                var query = ProcedureStatsCollector.BuildPlanPhaseQuery(context, handles);
                using var command = CreateCollectorCommand(provider, query, targetConnection, CommandTimeoutSeconds);
                using var phaseReader = await command.ExecuteReaderAsync(cancellationToken);
                results = await ProcedureStatsCollector.ReadPlanPhaseAsync(phaseReader, context, cancellationToken);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException
                                   && !cancellationToken.IsCancellationRequested)
        {
            _logger?.LogWarning(
                ex,
                "{Collector} on '{Server}': the plan query failed, so this run's rows ship without plans; they are fetched again next cycle (#5449).",
                ProcedureStatsCollector.Instance.Name, server.Config.DisplayName);
        }

        ProcedureStatsCollector.ApplyPlanPhase(rows, indexes, results);
        StampPlanFetchBounds(context, bounds);
        LogPlanFetchBounds(ProcedureStatsCollector.Instance.Name, server, bounds);
        return Math.Max(1L, watch.ElapsedMilliseconds);
    }

    /// <summary>
    /// The plan phase for ONE database of an Azure SQL Database collection (#6182). Azure runs procedure_stats in Off mode, so
    /// the phase renders plans itself with no reuse pass. A failed query ships the rows without plans.
    /// </summary>
    internal async Task RunProcedureStatsDatabasePlanPhaseAsync(
        ITargetProvider provider,
        DbConnection databaseConnection,
        ServerRuntime server,
        CollectorContext context,
        List<ProcedureStatsCollector.Row> rows,
        CancellationToken cancellationToken)
    {
        if (rows.Count == 0 || !ProcedureStatsCollector.PlanPhaseApplies(context))
        {
            return;
        }

        var planPhaseMs = await RunProcedureStatsPlanPhaseAsync(provider, null, databaseConnection, server, context, rows, cancellationToken);
        if (planPhaseMs <= 0)
        {
            return;
        }

        StampProcedureStatsOffPlanPhase(context, rows, planPhaseMs);
        context.PerItemPlanTargetMs = planPhaseMs;
        context.PerItemPlanIdsAttempted = rows.Count(row => !row.PlanPhaseSkipped);
    }

    /// <summary>#6009: a server's watch list and when it was read, so the databases of one Azure SQL Database collection share one store read.</summary>
    private readonly ConcurrentDictionary<int, (long ReadAtMs, IReadOnlyList<ProcedureStatsCollector.WatchedModule> Modules)> _watchedModules = new();

    /// <summary>#6009: how long a read watch list is reused: longer than one collection's fan-out over databases, far shorter than the collection interval.</summary>
    private const long WatchedModulesReuseMs = 30_000;

    private async Task<IReadOnlyList<ProcedureStatsCollector.WatchedModule>> WatchedModulesAsync(
        int serverId, CancellationToken cancellationToken, NpgsqlConnection? lentConnection = null)
    {
        var now = Environment.TickCount64;
        if (_watchedModules.TryGetValue(serverId, out var held) && now - held.ReadAtMs < WatchedModulesReuseMs)
        {
            return held.Modules;
        }

        var modules = await ProcedureStatsModuleDates.ReadWatchedAsync(_postgres, serverId, _logger, cancellationToken, lentConnection);
        _watchedModules[serverId] = (now, modules);
        return modules;
    }

    /// <summary>
    /// procedure_stats' module phase (#6009): per database with a watched module, one query for those objects' <c>modify_date</c>.
    /// Nothing watched sends nothing. Closes the main reader first when it sends. A failed query warns and ships rows without
    /// a date. Returns the queries sent.
    /// </summary>
    internal async Task<int> RunProcedureStatsModulePhaseAsync(
        ITargetProvider provider,
        DbDataReader? mainReader,
        DbConnection targetConnection,
        ServerRuntime server,
        CollectorContext context,
        List<ProcedureStatsCollector.Row> rows,
        IReadOnlyList<ProcedureStatsCollector.WatchedModule>? watched,
        CancellationToken cancellationToken)
    {
        watched ??= await WatchedModulesAsync(server.ServerId, cancellationToken);
        var byDatabase = ProcedureStatsCollector.SelectWatchedModules(rows, watched.ToArray());
        if (byDatabase.Count == 0)
        {
            return 0;
        }

        if (mainReader is not null)
        {
            await mainReader.CloseAsync();
        }

        var sent = 0;
        foreach (var (databaseName, modules) in byDatabase)
        {
            sent++;
            try
            {
                var query = ProcedureStatsCollector.BuildModulePhaseQuery(context, databaseName, modules);
                using var command = CreateCollectorCommand(provider, query, targetConnection, CommandTimeoutSeconds);
                using var moduleReader = await command.ExecuteReaderAsync(cancellationToken);
                var results = await ProcedureStatsCollector.ReadModulePhaseAsync(moduleReader, cancellationToken);
                ProcedureStatsCollector.ApplyModulePhase(rows, databaseName, results);
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException
                                       && !cancellationToken.IsCancellationRequested)
            {
                _logger?.LogWarning(
                    ex,
                    "{Collector} on '{Server}': the module query for [{Database}] failed, so this run's rows ship without a module modify_date; it is read again next cycle (#6009).",
                    ProcedureStatsCollector.Instance.Name, server.Config.DisplayName, databaseName);
            }
        }

        return sent;
    }

    /// <summary>
    /// #5449: Off mode renders plans in the plan phase and has no reuse pass, so the run stamps what the phase rendered and how
    /// long it took. A failed phase stamps zero rendered rows and still records the milliseconds.
    /// </summary>
    internal static void StampProcedureStatsOffPlanPhase(
        CollectorContext context, List<ProcedureStatsCollector.Row> rows, long planPhaseMs)
    {
        var renderedRows = 0;
        long renderedBytes = 0;
        foreach (var row in rows)
        {
            if (row.QueryPlanXml is not null || row.QueryPlanXmlBytes is not null)
            {
                renderedRows++;
                renderedBytes += row.QueryPlanXmlBytes ?? 0;
            }
        }

        StampPlanFetch(context, renderedRows, renderedBytes, planPhaseMs);
    }

    /// <summary>The cache a server's procedure_stats runs have filled so far, for a test to confirm and inspect.</summary>
    internal PlanDigestCache<ProcedureStatsPlanKey>? ProcedureStatsPlanCacheForTests(int serverId) =>
        _procedureStatsPlanCaches.TryGetValue(serverId, out var cache) ? cache : null;

    /// <summary>
    /// procedure_stats' plan reuse (#5158). In shadow it only measures whether each plan identity
    /// (<see cref="ProcedureStatsPlanKey"/>) would have been recognized and right. In "on" mode, recognized identities get the
    /// stored digest and the others are rendered here, bounded by <see cref="BoundedPlanFetch"/> (#9535). A failed second
    /// query drops every answer, ships rows without plans and does not fail the run. Returns the keys to confirm or discard.
    /// </summary>
    internal async Task<List<ProcedureStatsPlanKey>> ApplyProcedureStatsPlanReuseAsync(
        ITargetProvider provider,
        DbConnection targetConnection,
        ServerRuntime server,
        CollectorContext context,
        List<ProcedureStatsCollector.Row> rows,
        ProcedureStatsPlanFetchMode mode,
        CancellationToken cancellationToken,
        long planPhaseMs = 0)
    {
        var cache = _procedureStatsPlanCaches.GetOrAdd(server.ServerId, static _ => new PlanDigestCache<ProcedureStatsPlanKey>());
        if (_procedureStatsPlanCacheModes.TryGetValue(server.ServerId, out var cachedUnderMode) && cachedUnderMode != mode)
        {
            cache.Clear();
        }

        _procedureStatsPlanCacheModes[server.ServerId] = mode;

        var now = DateTime.UtcNow;
        cache.Prune(now - ProcedureStatsPlanCacheMaxAge);

        /* The mode the run was STAMPED with, passed in; never re-resolved from the live knob or capture setting. */
        var shadow = mode == ProcedureStatsPlanFetchMode.Shadow;
        var captureOrdinal = context.CapturePlanXml
            ? _procedureStatsCaptureOrdinals.AddOrUpdate(server.ServerId, 1L, static (_, previous) => previous + 1)
            : _procedureStatsCaptureOrdinals.GetOrAdd(server.ServerId, 0L);

        ProcedureStatsPlanReuse.Outcome outcome;
        /* #5449: the plan phase's own time is part of the run's plan time, in every mode. */
        long fetchMs = planPhaseMs;
        if (shadow)
        {
            outcome = ProcedureStatsPlanReuse.ApplyShadow(
                server.ServerId, cache, rows, captureOrdinal, now,
                (key, cause) => _logger?.LogWarning(
                    "procedure_stats on server {ServerId}: a plan identity the cache recognized rendered a different plan this run (a false hit): {Key}. Why: {Reason} (#5158).",
                    server.ServerId, key, ProcedureStatsPlanReuse.DescribeFalseHit(cause)));
        }
        else
        {
            if (BetweenPlanPhasesForTests is { } hook)
            {
                await hook(cancellationToken);
            }

            var fetchWatch = Stopwatch.StartNew();
            var unjudgedOrdinals = new HashSet<int>();
            BoundedPlanFetch.Outcome? bounds = null;
            outcome = await ProcedureStatsPlanReuse.ApplyOnAsync(
                server.ServerId, cache, rows, context.CapturePlanXml, captureOrdinal, now,
                async (handles, token) =>
                {
                    /* #9535: the same bounds as query_stats' fetch. An answer is kept under the handle's position in
                       the whole list, so a skipped handle is simply absent and its row ships without a plan. */
                    var answers = new Dictionary<int, (string? PlanXml, long? Bytes)>();
                    var later = _procedureStatsPlanFetchLater.GetOrAdd(
                        server.ServerId, static _ => new PlanFetchLaterKeys<string>(ProcedureStatsCollector.MaxPlansPerRun));
                    try
                    {
                        await SetPlanFetchLockTimeoutAsync(provider, targetConnection, token);
                        bounds = await BoundedPlanFetch.RunAsync(
                            handles,
                            async (chunk, chunkToken) =>
                            {
                                var query = ProcedureStatsCollector.BuildPlanFetchQuery(context, chunk);
                                var unjudged = new HashSet<int>();
                                using var command = CreateCollectorCommand(provider, query, targetConnection, BoundedPlanFetch.CommandTimeoutSeconds);
                                using var planReader = await command.ExecuteReaderAsync(chunkToken);
                                var fetched = await QueryStatsCollector.ReadPlanFetchAsync(planReader, context.BeginStatementScrub(), chunkToken, unjudged);
                                var chunkAnswers = new Dictionary<int, ((string? PlanXml, long? Bytes) Plan, bool Unjudged)>(fetched.Count);
                                foreach (var (ord, plan) in fetched)
                                {
                                    chunkAnswers[ord] = (plan, unjudged.Contains(ord));
                                }

                                return chunkAnswers;
                            },
                            (ord, fetched) =>
                            {
                                answers[ord] = fetched.Plan;
                                if (fetched.Unjudged)
                                {
                                    unjudgedOrdinals.Add(ord);
                                }
                            },
                            ex => IsBoundedPlanFetchFault(provider, ex),
                            PlanFetchBudgetSpan,
                            () => fetchWatch.Elapsed,
                            later,
                            Convert.ToHexString,
                            token,
                            PlanFetchStallWatchFor(ProcedureStatsCollector.Instance.Name, server, token));
                    }
                    finally
                    {
                        await RestorePlanFetchLockTimeoutAsync(provider, targetConnection);
                    }

                    return answers;
                },
                cancellationToken,
                unjudgedOrdinals);
            fetchWatch.Stop();
            fetchMs += fetchWatch.ElapsedMilliseconds;
            StampPlanFetchBounds(context, bounds);
            LogPlanFetchBounds(ProcedureStatsCollector.Instance.Name, server, bounds);

            if (outcome.FetchFailure is { } failure)
            {
                _logger?.LogWarning(
                    failure,
                    "{Collector} on '{Server}': the plan fetch failed, so this run's rows ship without plans for the plans not yet stored; they are fetched again next cycle (#5158).",
                    ProcedureStatsCollector.Instance.Name, server.Config.DisplayName);
            }
        }

        /* The same seam query_stats uses, so plans_rendered, plans_rendered_bytes and plan_fetch_ms come from one stamp.
           Shadow issues no further query after the plan phase, so its fetch time is the plan phase's. */
        StampPlanFetch(context, outcome.Rendered, outcome.RenderedBytes, fetchMs);
        if (shadow)
        {
            context.Measure("deferred_would_hit", outcome.WouldHit);
            context.Measure("deferred_false_hit", outcome.FalseHit);
            context.Measure("deferred_false_hit_shape", outcome.FalseHitShape);
            context.Measure("deferred_false_hit_no_shape", outcome.FalseHitNoShape);
            context.Measure("deferred_false_hit_over_cap", outcome.FalseHitOverCap);
            context.Measure("deferred_false_hit_unparsed", outcome.FalseHitUnparsed);
            context.Measure("deferred_same_shape", outcome.SameShape);
        }
        else
        {
            context.Measure("deferred_hit", outcome.Hit);
            context.Measure("deferred_over_cap", outcome.OverCap);
        }

        context.Measure("deferred_miss", outcome.Miss);

        _logger?.LogInformation(
            "procedure_stats on server {ServerId} ({Mode}, {Cycle} cycle): deferred: {Counters} rendered={Rendered}.",
            server.ServerId,
            shadow ? "shadow" : "on",
            context.CapturePlanXml ? "capture" : "gated",
            shadow
                ? $"would_hit={outcome.WouldHit} false_hit={outcome.FalseHit} (shape={outcome.FalseHitShape} no_shape={outcome.FalseHitNoShape} over_cap={outcome.FalseHitOverCap} unparsed={outcome.FalseHitUnparsed}) same_shape={outcome.SameShape} miss={outcome.Miss}"
                : $"hit={outcome.Hit} miss={outcome.Miss} over_cap={outcome.OverCap}",
            outcome.Rendered);

        return outcome.Pending;
    }

    /// <summary>
    /// The connection for a collector that reads the server as a whole, engine-resolved from the probed target, never constructed
    /// directly. Extracted so a test can pin it: the non-per-database branch once built a <c>SqlConnection</c> literally, so six
    /// PostgreSQL collectors got a SQL Server connection and failed in the connection-string parser.
    /// </summary>
    internal static DbConnection CreateTargetConnection(ServerRuntime server, ITargetProvider? provider = null)
    {
        ArgumentNullException.ThrowIfNull(server);

        return (provider ?? TargetProviders.For(server.Target)).CreateConnection(server.ConnectionString);
    }

    /// <summary>
    /// The engine-neutral per-database connection: same monitored server, one specific database. A PostgreSQL connection is bound
    /// to one database for its lifetime (SQL Server can use <c>EXECUTE [db].sys.sp_executesql</c>), so a per-database PostgreSQL
    /// collector costs one connection per database per cycle, which is why those collectors get slow cadences.
    /// <para>A SQL Server database whose last open failed is opened without SqlClient's retry (<see cref="FailedDatabaseOpens"/>).</para>
    /// </summary>
    internal static async Task<DbConnection> OpenDatabaseConnectionAsync(
        ITargetProvider provider, ServerRuntime server, string databaseName, CancellationToken cancellationToken)
    {
        var isSqlServer = provider.Engine == CollectorTargetEngine.SqlServer;
        var serverKey = server.ServerId.ToString(CultureInfo.InvariantCulture);
        var connectionString = provider.WithDatabase(server.ConnectionString, databaseName);
        if (isSqlServer
            && FailedDatabaseOpens.Shared.SkipsRetry(
                serverKey, databaseName, () => new SqlConnectionStringBuilder(server.ConnectionString).InitialCatalog))
        {
            connectionString = provider.WithoutOpenRetry(connectionString);
        }

        var connection = provider.CreateConnection(connectionString);

        try
        {
            await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);
            /* #12189: the per-database tick confirms the encrypted session too (see the server-wide open). */
            await PostgresTargetProvider.ConfirmTlsStillInUseAsync(connection, cancellationToken);
            if (isSqlServer)
            {
                FailedDatabaseOpens.Shared.NoteOpened(serverKey, databaseName);
            }

            return connection;
        }
        catch
        {
            if (isSqlServer)
            {
                FailedDatabaseOpens.Shared.NoteFailed(serverKey, databaseName);
            }

            /* The caller only disposes what it receives, so a connection that fails to open must be
               disposed HERE or it leaks — once per database per cycle, on exactly the unreachable
               database the per-database loop is designed to skip and keep going past. */
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// Lists the databases to fan out over on a PostgreSQL target. Unlike the Azure twin it has no master-inaccessible fallback or
    /// re-probe throttle: <c>pg_database</c> is a shared catalog readable from the connected database, so a failure means the
    /// login or server is broken, and falling back would turn a permissions problem into a quiet partial collection.
    /// </summary>
    internal async Task<List<string>> GetPostgresDatabaseListAsync(ServerRuntime server, IReadOnlyList<string>? databaseScope, CancellationToken cancellationToken)
    {
        var provider = TargetProviders.For(server.Target);
        var (connectionString, query) = provider.BuildDatabaseListPlan(
            server.ConnectionString, server.Config.ExcludedDatabases, databaseScope);

        var databases = new List<string>();

        using var connection = provider.CreateConnection(connectionString);
        await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);
        using var command = CreateCollectorCommand(provider, query, connection, CommandTimeoutSeconds);
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            databases.Add(reader.GetString(0));
        }

        return databases;
    }

    /// <summary>
    /// The value of one server setting, read on a server connection, or null when the server has none (#12103). <c>current_setting(name, true)</c>
    /// answers NULL for an extension setting whose library is not loaded instead of raising, and an empty string is also read as none.
    /// </summary>
    internal static async Task<string?> ReadPostgresSettingAsync(DbConnection connection, string settingName, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        using var command = connection.CreateCommand();
        command.CommandTimeout = commandTimeoutSeconds;
        command.CommandText = "SELECT pg_catalog.current_setting(@name, true)";
        var parameter = command.CreateParameter();
        parameter.ParameterName = "name";
        parameter.Value = settingName;
        command.Parameters.Add(parameter);
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is string text && text.Length > 0 ? text : null;
    }

    private async Task<string?> ReadPostgresSettingAsync(ServerRuntime server, string settingName, CancellationToken cancellationToken)
    {
        using var connection = TargetProviders.For(server.Target).CreateConnection(server.ConnectionString);
        await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);
        return await ReadPostgresSettingAsync(connection, settingName, CommandTimeoutSeconds, cancellationToken);
    }

    /// <summary>
    /// The sweep list for a collector that reads one database (#12103): the database the setting names, matched by exact name, or
    /// none of the list when it names a database the sweep does not cover. With no setting value the first listed database stands
    /// in, so the run still answers as the missing extension it is rather than reading nothing.
    /// </summary>
    internal static List<string> NarrowToSettingDatabase(List<string> databases, string? named) =>
        named is null
            ? databases.GetRange(0, Math.Min(1, databases.Count))
            : databases.FindAll(database => string.Equals(database, named, StringComparison.Ordinal));

    /* #2220: delegates to the shared rule. Both runners carried their own copy of this predicate, and a
       sweep-scoping rule that disagrees between Lite and Darling is the same class of defect as the one
       #2220 fixes. */
    private static List<string> SingleDbOrEmpty(string? targetDb) =>
        AzureSweepScope.OwnDatabaseOrEmpty(targetDb);

    /// <summary>
    /// Whether a master enumeration error means database-scoped collectors fall back to the connection's own catalog (#857).
    /// Broader than "cannot read master": a 40615 firewall rejection also falls back, because database-level rules apply
    /// first (#1631). A reachability error is never a rights verdict (#1506). See <see cref="SqlErrorClassification"/>.
    /// </summary>
    internal static bool ShouldFallBackToSingleDatabaseError(int errorNumber) =>
        SqlErrorClassification.ShouldFallBackToSingleDatabase(errorNumber);

    /* Internal, not private: QueryStoreBackfill (#2022) builds its slice commands through the same
       parameter mapping so the two paths cannot drift on a type.

       Still SqlCommand-typed and still SQL-Server-only, because every caller of THIS overload is:
       Query Store backfill and the Azure per-database/master paths are SQL Server features by
       definition. The engine-neutral path goes through CreateCollectorCommand(ITargetProvider, ...)
       below, and both end up in the same parameter mapping inside SqlServerTargetProvider, so a
       parameter type cannot be mapped two ways. */
    internal static SqlCommand CreateCollectorCommand(CollectorQuery plan, SqlConnection connection, int commandTimeoutSeconds)
        => (SqlCommand)SqlServerTargetProvider.Instance.CreateCommand(plan, connection, commandTimeoutSeconds);

    /// <summary>
    /// The engine-neutral command factory: same collector query, whichever engine the target is.
    /// </summary>
    private static DbCommand CreateCollectorCommand(
        ITargetProvider provider, CollectorQuery plan, DbConnection connection, int commandTimeoutSeconds)
        => provider.CreateCommand(plan, connection, commandTimeoutSeconds);
}
