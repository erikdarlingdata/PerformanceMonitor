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
/// database is named here only when at least one of its plans did not come back).
/// </summary>
internal sealed record LiveQueryStorePlans(
    IReadOnlyDictionary<(string DatabaseName, long PlanId), string> Plans,
    IReadOnlyDictionary<string, string> Problems);

/// <summary>
/// #10842: the live Query Store plan fetch behind <c>get_query_store_regressions</c> (the seam a test replaces). The tool owns the
/// deadline: it cancels <paramref name="cancellationToken"/> when <paramref name="budget"/> is spent, and the fetch sizes each command
/// from what is left of it. An implementation reports a database it could not read in <see cref="LiveQueryStorePlans.Problems"/> and
/// throws only when it could read none (it could not connect).
/// </summary>
internal delegate Task<LiveQueryStorePlans> LiveQueryStorePlanFetch(
    IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase, TimeSpan budget, CancellationToken cancellationToken);

/// <summary>
/// #11245: the first connection of a live fetch, opened on a worker thread from the moment <see cref="Start"/> returns, so that the
/// open overlaps whatever the caller does next. <see cref="Fetch"/> waits for that open (inside the fetch's own deadline) and reads on it.
/// An open that fails fails <see cref="Fetch"/> with the same exception a direct open gives. <see cref="Dispose"/> releases the
/// connection whether or not it was used, also when the open ends after the dispose. Never throws.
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
    /// <summary>The whole live fetch of one tool call: every database, one connection.</summary>
    internal static readonly TimeSpan Budget = TimeSpan.FromSeconds(3);

    /// <summary>A fetch installed by a test host, which has no monitored instance to reach. Null in the shipped app.</summary>
    internal static LiveQueryStorePlanFetch? Override { get; set; }

    /// <summary>The fetch against the monitored server a call resolved to.</summary>
    internal static LiveQueryStorePlanFetch ForServer(ServerManager serverManager, string storageName) =>
        Override ?? ((planIds, budget, cancellationToken) =>
            McpPlanTools.FetchLiveQueryStorePlansAsync(serverManager, storageName, planIds, budget, cancellationToken));

    /// <summary>
    /// #11245: opens the first connection of the live fetch now, for the call that is about to read its store, so the cold login (an
    /// empty pool on the first call after start) runs beside the store reads and not after them. Null when a test host's override
    /// answers the fetch. The caller disposes it, used or not. A server that cannot be resolved or reached fails the fetch later, with
    /// the same note it always had, never here.
    /// </summary>
    internal static EarlyLivePlanFetch? StartForServer(ServerManager serverManager, string storageName) =>
        Override is not null
            ? null
            : EarlyLivePlanFetch.Start(
                async () =>
                {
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
                    return new OpenedLiveConnection(connectionString, connection);
                },
                (opened, planIds, budget, cancellationToken) =>
                    McpPlanTools.FetchLiveQueryStorePlansOnAsync(opened.ConnectionString, opened.Connection, planIds, budget, cancellationToken));

    private sealed class OpenedLiveConnection(string connectionString, SqlConnection connection) : IDisposable
    {
        internal string ConnectionString { get; } = connectionString;
        internal SqlConnection Connection { get; } = connection;
        public void Dispose() => Connection.Dispose();
    }

    /// <summary>
    /// Fills in the compiled values of every entry that has no plan text, first from <paramref name="cache"/> (#11245, keyed by
    /// <paramref name="serverKey"/>, database, plan_id and the stored row's plan hash), then from one live fetch of the rest inside
    /// <paramref name="budget"/>, the plan passed through the statement filter as every plan read is. A plan the fetch returns and the filter
    /// judged is cached, any other is not (a plan the filter withheld whole may only have run out of its time, so it is asked again). An entry the
    /// fetch does not return keeps null text. Returns the note that says why
    /// some rows have no values (null when every plan was fetched or none needed it). A failed or late fetch never throws.
    /// </summary>
    internal static async Task<string?> FillMissingAsync(
        Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan> recentPlans,
        LiveQueryStorePlanFetch fetch, TimeSpan budget, LivePlanValueCache cache, string serverKey)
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

        var planIds = missing
            .GroupBy(kv => kv.Key.DatabaseName, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => (IReadOnlyList<long>)g.Select(kv => kv.Value.PlanId).Distinct().ToList(), StringComparer.Ordinal);

        LiveQueryStorePlans? fetched = null;
        string? failure = null;
        using var deadline = new CancellationTokenSource(budget);
        try
        {
            fetched = await fetch(planIds, budget, deadline.Token);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            failure = "the " + BudgetWords(budget) + " budget ran out";
        }
        catch (Exception ex)
        {
            failure = "the monitored instance could not be read (" + Short(ex.Message) + ")";
        }

        var unfetched = new SortedDictionary<string, string>(StringComparer.Ordinal);
        var rowsWithout = 0;
        var valuesByPlan = new Dictionary<(string DatabaseName, long PlanId), IReadOnlyList<KeyValuePair<string, string?>>>();
        var judged = new HashSet<(string DatabaseName, long PlanId)>();
        foreach (var (key, plan) in missing)
        {
            if (fetched is not null && fetched.Plans.TryGetValue((key.DatabaseName, plan.PlanId), out var xml) && !string.IsNullOrEmpty(xml))
            {
                /* The values the response reads, from the statement-filtered plan, as before. Only a plan the fetch returned is kept: a
                   database it could not read, a purged plan and a failed or late fetch cache nothing, so the next call asks again. The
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
            unfetched[key.DatabaseName] = failure
                ?? (fetched!.Problems.TryGetValue(key.DatabaseName, out var why)
                    ? why
                    : "the plan was not returned (Query Store is off there, or the plan was purged)");
        }

        if (rowsWithout == 0)
            return null;

        return
            "compiled_parameters is null on " + rowsWithout.ToString(CultureInfo.InvariantCulture) + " row(s): Lite keeps no Query Store plan text, and the live fetch from the monitored instance " +
            $"(one {BudgetWords(budget)} budget for the whole call) did not return those plans: " +
            string.Join("; ", unfetched.Take(5).Select(kv => $"{kv.Key}: {kv.Value}")) +
            (unfetched.Count > 5 ? "; and " + (unfetched.Count - 5).ToString(CultureInfo.InvariantCulture) + " more database(s)" : "") +
            ". compiled_parameters_plan_id still names the plan each row's values belong to.";
    }

    /// <summary>The note for a call that did no live fetch because <c>mcp.dataDetail</c> is <c>metadataOnly</c>, which withholds the values.</summary>
    internal const string SkippedNote =
        "compiled_parameters is null: mcp.dataDetail is metadataOnly, which withholds parameter values, so no live fetch was made. " +
        "compiled_parameters_plan_id names the plan each row's values would belong to.";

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
