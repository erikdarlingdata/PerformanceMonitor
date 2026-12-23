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
/// #12948: the blocking and deadlock sections of "resource use by tag". An empty section is an all-clear only for a server whose
/// collector watched the range, so every other server's section says what was watched instead.
/// </summary>
public static class QueryTagSectionWatch
{
    /// <summary>The event sections and the collector that fills each one.</summary>
    private static readonly (string Section, string Collector)[] Collectors =
    [
        ("blocking_reports", "blocked_process_report"),
        ("blocking_snapshots", "dmv_blocking_snapshot"),
        ("deadlocks", "deadlocks"),
    ];

    /// <summary>
    /// Judges each server with no row in an event section, <paramref name="atOnce"/> at a time, and returns the verdicts that are no
    /// all-clear. <paramref name="serversWithRows"/> answers null for a section that could not be read, which is not judged.
    /// </summary>
    public static async Task<IReadOnlyDictionary<(string Section, int ServerId), WatchVerdict>> JudgeAsync(
        IEnumerable<int> serverIds, Func<string, IReadOnlyCollection<int>?> serversWithRows, Func<int, string, Task<WatchVerdict>> judge, int atOnce)
    {
        var ids = serverIds.ToList();
        var asks = Collectors
            .Select(c => (c.Section, c.Collector, WithRows: serversWithRows(c.Section)))
            .Where(c => c.WithRows is not null)
            .SelectMany(c => ids.Where(id => !c.WithRows!.Contains(id)).Select(id => (c.Section, c.Collector, Id: id)));
        var unwatched = new Dictionary<(string Section, int ServerId), WatchVerdict>();
        foreach (var part in asks.Chunk(atOnce))
        {
            var verdicts = await Task.WhenAll(part.Select(a => judge(a.Id, a.Collector)));
            for (var i = 0; i < part.Length; i++)
            {
                if (!verdicts[i].IsAllClear)
                {
                    unwatched[(part[i].Section, part[i].Id)] = verdicts[i];
                }
            }
        }

        return unwatched;
    }

    /// <summary>
    /// Writes the verdicts into a built section: each empty server block gets its own sentence, and an empty all-servers section names the
    /// first server nothing is known about, else the first partly watched one. Only an <c>empty</c> block changes.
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
            var (name, verdict) = named.OrderBy(n => n.Verdict.Kind == WatchKind.PartlyWatched).First();
            Write(block, verdict, $"{name}: {verdict.Sentence}");
        }

        return block;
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
