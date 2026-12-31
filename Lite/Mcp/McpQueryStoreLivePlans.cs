/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// #10842: what a live Query Store plan fetch brought back: the plan XML by (database, plan_id), and why a database gave none (a
/// database is named here only when at least one of its plans did not come back). <see cref="Slow"/> (#12908) names the databases
/// that did not answer in time, which <see cref="LivePlanHoldOff"/> leaves alone for a while.
/// </summary>
internal sealed record LiveQueryStorePlans(
    IReadOnlyDictionary<(string DatabaseName, long PlanId), string> Plans,
    IReadOnlyDictionary<string, string> Problems,
    IReadOnlySet<string>? Slow = null);

/// <summary>
/// #10842: the live Query Store plan fetch behind <c>get_query_store_regressions</c> (the seam a test replaces). The tool cancels
/// <paramref name="cancellationToken"/> when <paramref name="budget"/> is spent. An implementation reports a database it could not
/// read in <see cref="LiveQueryStorePlans.Problems"/> and throws only when it could connect to none.
/// </summary>
internal delegate Task<LiveQueryStorePlans> LiveQueryStorePlanFetch(
    IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget, CancellationToken cancellationToken);

/// <summary>
/// #11245: the first connection of a live fetch, opened on a worker thread from <see cref="Start"/> so the open overlaps the caller's
/// next work. <see cref="Fetch"/> waits for it inside the fetch's own deadline. A failed open fails <see cref="Fetch"/> with the
/// exception a direct open gives. <see cref="Dispose"/> releases the connection whether or not it was used. Never throws.
/// </summary>
internal sealed class EarlyLivePlanFetch : IDisposable
{
    private readonly Task _opening;
    private readonly long _startedAt = System.Diagnostics.Stopwatch.GetTimestamp();
    private Action _release = static () => { };
    private long _openTicks = -1;
    private long _waitTicks;
    private int _disposed;
    private int _fetched;

    private EarlyLivePlanFetch(Task opening, Func<EarlyLivePlanFetch, LiveQueryStorePlanFetch> fetch)
    {
        _opening = opening;
        Fetch = fetch(this);

        /* Reading Exception observes a failed open, so a call that never fetches leaves no unobserved task exception behind. */
        _ = opening.ContinueWith(
            t =>
            {
                _ = t.Exception;
                Interlocked.Exchange(ref _openTicks, System.Diagnostics.Stopwatch.GetTimestamp() - _startedAt);
            },
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    /// <summary>The fetch that reads on the early connection. Hand it to <c>FillMissingAsync</c> as any other.</summary>
    internal LiveQueryStorePlanFetch Fetch { get; }

    /// <summary>
    /// Starts <paramref name="open"/> on a worker thread and returns at once. <paramref name="fetchOn"/> reads on what it opened.
    /// </summary>
    internal static EarlyLivePlanFetch Start<TConnection>(
        Func<Task<TConnection>> open,
        Func<TConnection, IReadOnlyDictionary<string, IReadOnlyList<long>>, TimeSpan, CancellationToken, Task<LiveQueryStorePlans>> fetchOn)
        where TConnection : IDisposable
    {
        var opening = Task.Run(open);
        var early = new EarlyLivePlanFetch(opening, self => async (planIds, budget, cancellationToken) =>
        {
            Interlocked.Exchange(ref self._fetched, 1);
            var waitStart = System.Diagnostics.Stopwatch.GetTimestamp();
            TConnection opened;
            try
            {
                opened = await opening.WaitAsync(cancellationToken);
            }
            finally
            {
                Interlocked.Exchange(ref self._waitTicks, System.Diagnostics.Stopwatch.GetTimestamp() - waitStart);
            }
            return await fetchOn(opened, planIds, budget, cancellationToken);
        });

        /* The connection is released whether the open ends before or after the dispose. */
        early._release = () => _ = opening.ContinueWith(
            t =>
            {
                if (t.IsCompletedSuccessfully)
                    t.Result.Dispose();
            },
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return early;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
            _release();
    }

    /// <summary>
    /// For the slow-read line: how long the first connection took to open, and how long the fetch waited for it (the rest of the fetch
    /// phase is the reads). The open runs beside the store reads, so its time is not a phase of the call.
    /// </summary>
    internal string Describe()
    {
        var open = Interlocked.Read(ref _openTicks);
        var openText = open < 0
            ? "open unfinished, still opening when the call ended"
            : string.Create(CultureInfo.InvariantCulture, $"open {(long)System.Diagnostics.Stopwatch.GetElapsedTime(0, open).TotalMilliseconds} ms{(_opening.IsCompletedSuccessfully ? "" : " and failed")}");
        var wait = (long)System.Diagnostics.Stopwatch.GetElapsedTime(0, Interlocked.Read(ref _waitTicks)).TotalMilliseconds;
        /* A call that made no fetch (no rows, or every plan known) waited on nothing, so it does not say it waited 0 ms. */
        var waitText = Volatile.Read(ref _fetched) == 0
            ? "no fetch used it"
            : string.Create(CultureInfo.InvariantCulture, $"and the fetch waited {wait} ms for it");
        return $"live fetch first connection {openText}, started with the store reads, {waitText}";
    }
}

/// <summary>
/// #10842: Lite's store holds no Query Store plan text, so the compiled parameters of a regression row's recent plan come from the
/// monitored instance, live, as <c>analyze_query_store_plan</c> reads a plan. One budget covers the whole call.
/// </summary>
internal static class McpQueryStoreLivePlans
{
    /// <summary>The whole live fetch of one tool call, every database in it.</summary>
    internal static readonly TimeSpan Budget = TimeSpan.FromSeconds(3);

    /// <summary>A fetch installed by a test host, which has no monitored instance to reach. Null in the shipped app.</summary>
    internal static LiveQueryStorePlanFetch? Override { get; set; }

    /// <summary>The fetch against the monitored server a call resolved to. <paramref name="storedEdition"/> as in
    /// <see cref="McpPlanTools.LiveQueryStoreConnectionPerDatabaseAsync"/>.</summary>
    internal static LiveQueryStorePlanFetch ForServer(ServerManager serverManager, string storageName, Func<Task<int>> storedEdition) =>
        Override ?? (async (planIds, budget, cancellationToken) =>
            await McpPlanTools.LiveQueryStoreConnectionPerDatabaseAsync(serverManager, storageName, storedEdition) is { } perDatabase
                ? await McpPlanTools.FetchLiveQueryStorePlansPerDatabaseAsync(perDatabase, planIds, budget, cancellationToken)
                : await McpPlanTools.FetchLiveQueryStorePlansAsync(serverManager, storageName, planIds, budget, cancellationToken));

    /// <summary>
    /// #11245: opens the first connection of the live fetch now, so the cold login (an empty pool on the first call after start) runs
    /// beside the store reads. Null when a test host's override answers the fetch. The caller disposes it, used or not. A server that
    /// cannot be resolved or reached fails the fetch later, never here. An Azure SQL Database server registered without a database opens
    /// none early: its connections are per database, and the databases are not known yet (#13652).
    /// </summary>
    internal static EarlyLivePlanFetch? StartForServer(ServerManager serverManager, string storageName, Func<Task<int>> storedEdition) =>
        Override is not null
            ? null
            : EarlyLivePlanFetch.Start(
                async () =>
                {
                    if (await McpPlanTools.LiveQueryStoreConnectionPerDatabaseAsync(serverManager, storageName, storedEdition) is { } perDatabase)
                        return new OpenedLiveConnection("", null, perDatabase);

                    var connectionString = McpPlanTools.LiveQueryStoreConnectionString(serverManager, storageName);
                    var connection = new SqlConnection(connectionString);
                    try
                    {
                        await connection.OpenAsync();
                    }
                    catch
                    {
                        connection.Dispose();
                        throw;
                    }
                    return new OpenedLiveConnection(connectionString, connection, null);
                },
                (opened, planIds, budget, cancellationToken) =>
                    opened.PerDatabase is { } perDatabase
                        ? McpPlanTools.FetchLiveQueryStorePlansPerDatabaseAsync(perDatabase, planIds, budget, cancellationToken)
                        : McpPlanTools.FetchLiveQueryStorePlansOnAsync(opened.ConnectionString, opened.Connection!, planIds, budget, cancellationToken));

    /// <summary>The open connection, or <see cref="PerDatabase"/> and no connection.</summary>
    private sealed class OpenedLiveConnection(string connectionString, SqlConnection? connection, Func<string, string>? perDatabase) : IDisposable
    {
        internal string ConnectionString { get; } = connectionString;
        internal SqlConnection? Connection { get; } = connection;
        internal Func<string, string>? PerDatabase { get; } = perDatabase;
        public void Dispose() => Connection?.Dispose();
    }

    /// <summary>
    /// Fills in the compiled values of every entry with no plan text, first from <paramref name="cache"/> (#11245, keyed by
    /// <paramref name="serverKey"/>, database, plan_id and the stored plan hash), then from one live fetch inside
    /// <paramref name="budget"/> through the statement filter. A plan the filter judged is cached. A plan it withheld whole is not,
    /// because it may only have run out of time. #12908: a database <paramref name="holdOff"/> holds is not asked, unless it is
    /// <paramref name="namedDatabase"/>, which the caller asked for by name. Returns the note saying why some rows have no values, or
    /// null. Never throws.
    /// </summary>
    internal static async Task<string?> FillMissingAsync(
        Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan> recentPlans,
        LiveQueryStorePlanFetch fetch, TimeSpan budget, LivePlanValueCache cache, string serverKey,
        LivePlanHoldOff holdOff, string? namedDatabase)
    {
        var missing = recentPlans.Where(kv => string.IsNullOrEmpty(kv.Value.PlanXml)).ToList();

        /* #11245: a plan_id's plan never changes, so a plan this process fetched before is filled from memory and only the ids it has
           not seen go to the monitored instance. */
        for (var i = missing.Count - 1; i >= 0; i--)
        {
            var (key, plan) = (missing[i].Key, missing[i].Value);
            if (string.IsNullOrEmpty(plan.PlanHash) || !cache.TryGet(serverKey, key.DatabaseName, plan.PlanId, plan.PlanHash, out var cached))
                continue;
            recentPlans[key] = plan with { CompiledValues = cached };
            missing.RemoveAt(i);
        }

        if (missing.Count == 0)
            return null;

        var held = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var database in missing.Select(kv => kv.Key.DatabaseName).Distinct(StringComparer.Ordinal))
        {
            if (!string.Equals(database, namedDatabase, StringComparison.OrdinalIgnoreCase) && holdOff.TryGet(serverKey, database, out var hold))
                held[database] = "not asked in this call, because its last try at " + Stamp(hold.LastTry) +
                    " did not answer in time. The next try is from " + NextStamp(hold.NextTry) + ", or now with database_name set to it";
        }

        var planIds = missing
            .Where(kv => !held.ContainsKey(kv.Key.DatabaseName))
            .GroupBy(kv => kv.Key.DatabaseName, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => (IReadOnlyList<long>)g.Select(kv => kv.Value.PlanId).Distinct().ToList(), StringComparer.Ordinal);

        LiveQueryStorePlans? fetched = null;
        string? failure = null;
        var holdsStarted = new Dictionary<string, DateTimeOffset>(StringComparer.Ordinal);
        using var deadline = new CancellationTokenSource(budget);
        try
        {
            if (planIds.Count > 0)
                fetched = await fetch(planIds, budget, deadline.Token);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            /* #12925: the reads catch their own cancel, so this one means the connection did not open in time. That says nothing about
               the databases, and the open goes on into the pool, so no database is held and the next call asks again. */
            failure = "the " + BudgetWords(budget) + " budget ran out";
        }
        catch (Exception ex)
        {
            failure = "the monitored instance could not be read (" + Short(ex.Message) + ")";
        }

        if (fetched is not null)
        {
            foreach (var database in planIds.Keys)
            {
                if (fetched.Slow?.Contains(database) == true)
                    holdsStarted[database] = holdOff.Hold(serverKey, database);
                else if (!fetched.Problems.ContainsKey(database))
                    holdOff.Clear(serverKey, database);
            }
        }

        var unfetched = new SortedDictionary<string, string>(StringComparer.Ordinal);
        var rowsWithout = 0;
        var valuesByPlan = new Dictionary<(string DatabaseName, long PlanId), IReadOnlyList<KeyValuePair<string, string?>>>();
        var judged = new HashSet<(string DatabaseName, long PlanId)>();
        foreach (var (key, plan) in missing)
        {
            if (fetched is not null && fetched.Plans.TryGetValue((key.DatabaseName, plan.PlanId), out var xml) && !string.IsNullOrEmpty(xml))
            {
                /* The values the response reads, from the statement-filtered plan, as before. Only a plan the fetch returned is kept, a cut
                   fetch's finished plans among them (#12908). A plan that did not come back caches nothing and is asked for again. The
                   filter answers the withheld-plan marker when it runs out of its time (or fails) as well as when it names the plan, and
                   the two look alike, so a withheld plan gives this call no values and is not kept: a large plan on a busy machine
                   would otherwise lose its values for the life of the process. */
                if (!valuesByPlan.TryGetValue((key.DatabaseName, plan.PlanId), out var values))
                {
                    var filtered = McpPlanTools.FilterStoredPlan(xml);
                    values = PlanInputComparison.CompiledValues(filtered) ?? Array.Empty<KeyValuePair<string, string?>>();
                    valuesByPlan[(key.DatabaseName, plan.PlanId)] = values;
                    if (!SensitiveStatements.IsWithheldPlan(filtered))
                        judged.Add((key.DatabaseName, plan.PlanId));
                }
                if (judged.Contains((key.DatabaseName, plan.PlanId)) && !string.IsNullOrEmpty(plan.PlanHash))
                    cache.Add(serverKey, key.DatabaseName, plan.PlanId, plan.PlanHash, values);
                recentPlans[key] = plan with { CompiledValues = values };
                continue;
            }

            rowsWithout++;
            unfetched[key.DatabaseName] = held.GetValueOrDefault(key.DatabaseName)
                ?? (failure
                    ?? (fetched!.Problems.TryGetValue(key.DatabaseName, out var why)
                        ? why
                        : "the plan was not returned (Query Store is off there, or the plan was purged)"))
                + (holdsStarted.TryGetValue(key.DatabaseName, out var nextTry)
                    ? ". The next try is from " + NextStamp(nextTry) + ", or now with database_name set to it"
                    : "");
        }

        if (rowsWithout == 0)
            return null;

        return
            RowsWithoutPrefix + rowsWithout.ToString(CultureInfo.InvariantCulture) + " row(s): Lite keeps no Query Store plan text, and the live fetch from the monitored instance " +
            $"(one {BudgetWords(budget)} budget for the whole call) did not return those plans: " +
            string.Join("; ", unfetched.Take(5).Select(kv => $"{kv.Key}: {kv.Value}")) +
            (unfetched.Count > 5 ? "; and " + (unfetched.Count - 5).ToString(CultureInfo.InvariantCulture) + " more database(s)" : "") +
            ". compiled_parameters_plan_id still names the plan each row's values belong to.";
    }

    /// <summary>
    /// #12930: <paramref name="note"/> for a page cut to <paramref name="rows"/>. The count of the live fetch's note is the rows of the
    /// page still without their plan; any other note is returned as it is.
    /// </summary>
    internal static string? NoteFor(
        string? note, IEnumerable<QueryStoreRegressionRow> rows,
        Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>? recentPlans)
    {
        if (note is null || recentPlans is null || !note.StartsWith(RowsWithoutPrefix, StringComparison.Ordinal))
            return note;

        var without = rows.Count(r => recentPlans.TryGetValue((r.DatabaseName, r.QueryId), out var plan)
            && string.IsNullOrEmpty(plan.PlanXml) && plan.CompiledValues is null);
        return without == 0
            ? null
            : RowsWithoutPrefix + without.ToString(CultureInfo.InvariantCulture) + note[note.IndexOf(" row(s)", StringComparison.Ordinal)..];
    }

    private const string RowsWithoutPrefix = "compiled_parameters is null on ";

    /// <summary>The note for a call that did no live fetch because <c>mcp.dataDetail</c> is <c>metadataOnly</c>, which withholds the values.</summary>
    internal const string SkippedNote =
        "compiled_parameters is null: mcp.dataDetail is metadataOnly, which withholds parameter values, so no live fetch was made. " +
        "compiled_parameters_plan_id names the plan each row's values would belong to.";

    private static string Stamp(DateTimeOffset time) =>
        time.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    /// <summary>Rounded up to the whole second, so the printed time is never before the hold ends.</summary>
    private static string NextStamp(DateTimeOffset time) =>
        Stamp(time.AddTicks((TimeSpan.TicksPerSecond - time.UtcTicks % TimeSpan.TicksPerSecond) % TimeSpan.TicksPerSecond));

    private static string BudgetWords(TimeSpan budget) =>
        budget.TotalSeconds >= 1
            ? budget.TotalSeconds.ToString("0.#", CultureInfo.InvariantCulture) + " s"
            : budget.TotalMilliseconds.ToString("0", CultureInfo.InvariantCulture) + " ms";

    /// <summary>One line, cut at 160 characters: server error text can name a login, so it is never quoted whole.</summary>
    internal static string Short(string message)
    {
        var line = message.ReplaceLineEndings(" ");
        return line.Length <= 160 ? line : line[..160] + "...";
    }
}
