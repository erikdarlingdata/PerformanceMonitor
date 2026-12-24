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
using System.Threading.Tasks;

namespace PerformanceMonitor.Common;

/// <summary>
/// #12948: the sections of "resource use by tag". An empty section is an all-clear only for a server whose
/// collector watched the range, so every other server's section says what was watched instead.
/// </summary>
public static class QueryTagSectionWatch
{
    /// <summary>The sections and the collector that fills each one.</summary>
    private static readonly (string Section, string Collector)[] Collectors =
    [
        ("plan_cache", "query_stats"),
        ("query_store", "query_store"),
        ("procedures", "procedure_stats"),
        ("blocking_reports", "blocked_process_report"),
        ("blocking_snapshots", "dmv_blocking_snapshot"),
        ("deadlocks", "deadlocks"),
        ("pg_active_sessions", "pg_session_states"),
    ];

    /// <summary>
    /// Judges every (server, collector) pair whose section is quiet, in one call, and returns the verdicts that are no all-clear.
    /// <paramref name="quietServers"/> answers the servers with no row in a section, or null for a section that is not judged.
    /// A pair <paramref name="judge"/> leaves out is unknown.
    /// </summary>
    public static async Task<IReadOnlyDictionary<(string Section, int ServerId), WatchVerdict>> JudgeAsync(
        Func<string, IEnumerable<int>?> quietServers,
        Func<IReadOnlyList<(int ServerId, string Collector)>, Task<IReadOnlyDictionary<(int ServerId, string Collector), WatchVerdict>>> judge)
    {
        var asks = Collectors
            .SelectMany(c => (quietServers(c.Section) ?? []).Select(id => (c.Section, Pair: (ServerId: id, c.Collector))))
            .ToList();
        var unwatched = new Dictionary<(string Section, int ServerId), WatchVerdict>();
        if (asks.Count == 0)
        {
            return unwatched;
        }

        var verdicts = await judge(asks.Select(a => a.Pair).ToList());
        foreach (var (section, pair) in asks)
        {
            var verdict = verdicts.GetValueOrDefault(pair) ?? WatchVerdict.Unknown;
            if (!verdict.IsAllClear)
            {
                unwatched[(section, pair.ServerId)] = verdict;
            }
        }

        return unwatched;
    }

    /// <summary>
    /// Writes the verdicts into a built section: each empty server block gets its own sentence, and an empty all-servers section names the
    /// first server nothing is known about, else the first partly watched one. Only an <c>empty</c> block changes. A section whose all-servers
    /// total leaves servers out says how many it holds in <c>fleet_total_note</c>.
    /// </summary>
    public static Dictionary<string, object?> Apply(
        Dictionary<string, object?> block, IReadOnlyList<(int Id, string Name)> scope, bool allServers,
        IReadOnlyDictionary<(string Section, int ServerId), WatchVerdict>? unwatched)
    {
        if (unwatched is null || unwatched.Count == 0 || block.GetValueOrDefault("section") is not string section)
        {
            return block;
        }

        if (!allServers)
        {
            if (unwatched.TryGetValue((section, scope[0].Id), out var only))
            {
                Write(block, only, only.Sentence);
            }

            return block;
        }

        var named = new List<(string Name, WatchVerdict Verdict)>();
        if (block.GetValueOrDefault("servers") is IEnumerable<object> servers)
        {
            /* The blocks are in the scope's order, one for each server. */
            foreach (var (server, (id, name)) in servers.OfType<Dictionary<string, object?>>().Zip(scope))
            {
                if (unwatched.TryGetValue((section, id), out var verdict) && Write(server, verdict, verdict.Sentence))
                {
                    named.Add((name, verdict));
                }
            }
        }

        if (named.Count > 0)
        {
            if (MeasuredNote(block) is { } note)
            {
                block["fleet_total_note"] = note;
            }

            var (name, verdict) = named.OrderBy(n => n.Verdict.Kind == WatchKind.PartlyWatched).First();
            Write(block, verdict, $"{name}: {verdict.Sentence}");
        }

        return block;
    }

    /// <summary>Whether <paramref name="message"/> is a sentence <see cref="Apply"/> wrote, which says more than "None in ...".</summary>
    public static bool IsVerdict(string? message, IReadOnlyDictionary<(string Section, int ServerId), WatchVerdict>? unwatched) =>
        message is not null && unwatched is not null
        && unwatched.Values.Any(v => v.Sentence is { } sentence && message.EndsWith(sentence, StringComparison.Ordinal));

    /// <summary>"N of M servers measured": a server whose section is <c>unavailable</c> adds nothing, and one that does not collect it is not counted.</summary>
    private static string? MeasuredNote(Dictionary<string, object?> block)
    {
        var statuses = ((IEnumerable<object>)block["servers"]!).OfType<Dictionary<string, object?>>()
            .Select(s => s.GetValueOrDefault("status") as string).Where(s => s != "not_collected").ToList();
        var measured = statuses.Count(s => s != "unavailable");
        return measured == statuses.Count ? null : $"{measured} of {statuses.Count} servers measured";
    }

    private static bool Write(Dictionary<string, object?> block, WatchVerdict verdict, string? sentence)
    {
        if (block.GetValueOrDefault("status") as string != "empty")
        {
            return false;
        }

        block["status"] = verdict.Kind == WatchKind.PartlyWatched ? "empty" : "unavailable";
        block["message"] = sentence;
        block["window_state"] = verdict.State;
        return true;
    }
}
