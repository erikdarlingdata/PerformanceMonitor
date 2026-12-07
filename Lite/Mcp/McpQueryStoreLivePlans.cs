/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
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
        {
            var server = serverManager.GetEnabledServers().Find(s =>
                string.Equals(RemoteCollectorService.GetServerNameForStorage(s), storageName, StringComparison.OrdinalIgnoreCase))
                ?? throw new InvalidOperationException("no connection details for this server");
            var connectionString = serverManager.CredentialResolver.GetConnectionString(server);
            return LocalDataService.FetchQueryStorePlansAsync(connectionString, planIds, budget, cancellationToken);
        });

    /// <summary>
    /// Fills in the plan text of every entry that has none, from one live fetch inside <paramref name="budget"/>, passed through the
    /// statement filter as every plan read is. An entry the fetch does not return keeps null text. Returns the note that says why
    /// some rows have no values (null when every plan was fetched or none needed it). A failed or late fetch never throws.
    /// </summary>
    internal static async Task<string?> FillMissingAsync(
        Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan> recentPlans,
        LiveQueryStorePlanFetch fetch, TimeSpan budget)
    {
        var missing = recentPlans.Where(kv => string.IsNullOrEmpty(kv.Value.PlanXml)).ToList();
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
        foreach (var (key, plan) in missing)
        {
            if (fetched is not null && fetched.Plans.TryGetValue((key.DatabaseName, plan.PlanId), out var xml) && !string.IsNullOrEmpty(xml))
            {
                recentPlans[key] = plan with { PlanXml = McpPlanTools.FilterStoredPlan(xml) };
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

    private static string Short(string message)
    {
        var line = message.ReplaceLineEndings(" ");
        return line.Length <= 160 ? line : line[..160] + "...";
    }
}
