/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One line of a section's table. <c>Kind</c> is <c>tag</c>, <c>untagged</c> or <c>total</c>.</summary>
public sealed record QueryTagUsageRow(string Kind, string Label, IReadOnlyList<string> Cells);

/// <summary>One section's table for one scope (one server, or the fleet line). Sections are never added together.</summary>
public sealed record QueryTagUsageTable(
    string Section, string Title, string Status, string? Message, string? Note,
    IReadOnlyList<string> Columns, IReadOnlyList<QueryTagUsageRow> Rows);

/// <summary>The view's answer: a top-level message (or null) and the tables, in section order.</summary>
public sealed record QueryTagUsageResult(string? Message, IReadOnlyList<QueryTagUsageTable> Tables);

/// <summary>
/// #5988 part B: the "Resource use by tag" view's model, the twin of Lite's <c>QueryTagUsageView</c>. It shapes what
/// <see cref="DarlingQueryTagRollupReader"/> assembles (the figures <c>get_resource_use_by_tag</c> answers) into one table per
/// section: the tag rows, the <c>untagged</c> row and the section's total. It never adds one section to another. Pure: no WPF.
/// </summary>
public static class QueryTagUsageView
{
    private static readonly QueryTagRollupSection[] Additive =
    [
        QueryTagRollupSection.PlanCache, QueryTagRollupSection.QueryStore, QueryTagRollupSection.Procedures,
        QueryTagRollupSection.BlockingReports, QueryTagRollupSection.BlockingSnapshots,
    ];

    /// <summary>The choice in the tag picker that means no filter.</summary>
    public const string AllChoice = "All tags";

    /// <summary>The picker's choices: all, then every tag by its path, in path order.</summary>
    public static List<string> Choices(IReadOnlyList<QueryTagNode> tags) => [AllChoice, .. Paths(tags).Values.Order(StringComparer.OrdinalIgnoreCase)];

    /// <summary>The tag a picker choice names, or null for all (or a path no tag has).</summary>
    public static int? FilterFor(IReadOnlyList<QueryTagNode> tags, string? choice) =>
        string.IsNullOrWhiteSpace(choice) || choice == AllChoice
            ? null
            : Paths(tags).Where(p => p.Value == choice).Select(p => (int?)p.Key).FirstOrDefault();

    /// <summary>Each tag's path, parents first, joined with the one separator the read joins use.</summary>
    public static Dictionary<int, string> Paths(IReadOnlyList<QueryTagNode> tags)
    {
        var byId = tags.ToDictionary(t => t.Id);
        var paths = new Dictionary<int, string>();
        foreach (var node in tags)
        {
            var parts = new List<string> { node.Name };
            var parent = node.ParentId;
            var steps = 0;
            while (parent is int id && byId.TryGetValue(id, out var up) && steps++ < 64)
            {
                parts.Add(up.Name);
                parent = up.ParentId;
            }

            parts.Reverse();
            paths[node.Id] = string.Join(QueryTagReadJoin.PathSeparator, parts);
        }

        return paths;
    }

    /// <summary>
    /// #7374: the servers whose engine cannot run the collectors these sections read (a PostgreSQL target has no SQL Server
    /// sources), each with the engine reason from <see cref="CollectorEngineCapability.NotCollectedMessage"/>, as
    /// <c>get_resource_use_by_tag</c> does. It is asked AFTER the read and only of a server with no rows in any section (a Query
    /// Store section the interval-table gate refused counts as none), so a registry row that says PostgreSQL but holds SQL Server
    /// rows in the window keeps its data (the <c>DarlingEngineCapability</c> contract). A server the engine can serve is left out.
    /// </summary>
    public static Dictionary<int, string> NotCollectedReasons(IEnumerable<DarlingServer> servers, QueryTagRollupData data)
    {
        var withRows = ServersWithRows(data);
        var reasons = new Dictionary<int, string>();
        foreach (var server in servers)
        {
            if (withRows.Contains(server.ServerId))
            {
                continue;
            }

            var reason =CollectorEngineCapability.NotCollectedMessage(server.DisplayName, server.EngineEdition, server.EngineKind, "query_stats", server.AwsRdsKind);
            if (reason is not null)
            {
                reasons[server.ServerId] = reason;
            }
        }

        return reasons;
    }

    /// <summary>
    /// The servers with at least one row in any of the six SQL Server sections (before any tag filter). #12363: a PostgreSQL server's session
    /// samples are not a SQL Server row, so they keep it reading not_collected in the six sections, as the MCP tool does.
    /// </summary>
    public static HashSet<int> ServersWithRows(QueryTagRollupData data)
    {
        var ids = new HashSet<int>();
        foreach (var (name, facts) in data.Sections)
        {
            if (name == QueryTagRollupSection.PgActiveSessions.Name)
            {
                continue;
            }

            foreach (var fact in facts)
            {
                ids.Add(fact.ServerId);
            }
        }

        foreach (var deadlock in data.Deadlocks)
        {
            ids.Add(deadlock.ServerId);
        }

        return ids;
    }

    /// <param name="notCollected">#7374: servers in <paramref name="scope"/> that the read found no rows for and whose engine collects none of these sources (see <see cref="NotCollectedReasons"/>): each reads not_collected in every table, with the engine reason.</param>
    public static QueryTagUsageResult Build(
        QueryTagRollupData data, IReadOnlyList<(int Id, string Name)> scope, bool allServers, int? tagFilter, int limit = 200,
        IReadOnlyDictionary<int, string>? notCollected = null, IReadOnlyDictionary<int, string>? queryStoreNotCollected = null,
        double rangeHours = 0)
    {
        /* #7376: a missing interval table is a gap that can close, so the section stays unavailable with the Missing reason, whatever a server reads (the tool's `!unavailable` guard). */
        var tableMissing = QueryStoreTableMissing(data);
        if (tableMissing)
        {
            queryStoreNotCollected = null;
        }

        var tables = new List<QueryTagUsageTable>();
        var notServed = new List<string>();
        /* #12363: a scope of PostgreSQL targets that holds no SQL Server row has no SQL Server table to show (the MCP tool sends none); a mixed
           scope, or a server whose registry row says PostgreSQL but that holds SQL Server rows (#7374), shows both arms, each in its own unit. */
        var pgIds = data.PgServerIds ?? [];
        var pgScope = scope.Where(s => pgIds.Contains(s.Id)).ToList();
        var pgOnly = pgScope.Count > 0 && pgScope.Count == scope.Count && ServersWithRows(data).Count == 0;
        var anyUnfiltered = data.Deadlocks.Count > 0;
        var anyData = tagFilter is null
            ? data.Deadlocks.Count > 0
            : data.Deadlocks.Any(d => d.ProcessesByTag.Keys.Any(k => IsUnder(k, tagFilter.Value, data.Tags)));

        foreach (var section in pgOnly ? Array.Empty<QueryTagRollupSection>() : Additive)
        {
            var facts = data.Sections.GetValueOrDefault(section.Name) ?? [];
            anyUnfiltered |= facts.Count > 0;
            anyData |= tagFilter is null ? facts.Count > 0 : facts.Any(f => f.TagId is int id && IsUnder(id, tagFilter.Value, data.Tags));
            data.Unavailable.TryGetValue(section.Name, out var why);
            string? sectionNotCollected = null;
            var qsExcluded = section == QueryTagRollupSection.QueryStore && !tableMissing ? ExcludedFromGate(notCollected, queryStoreNotCollected) : [];
            if (why is not null && qsExcluded.Count > 0 && data.Refused.Count > 0)
            {
                /* #7374: the gate's refusal of a server that reads not_collected is no reason Query Store is unserved: say only what the others were refused for. */
                var remaining = data.Refused.Where(r => !qsExcluded.ContainsKey(r.Key)).Select(r => r.Value).ToList();
                if (remaining.Count > 0)
                {
                    why = QueryTagUsageNotes.QueryStoreNotReadable(remaining);
                }
                else
                {
                    /* #7376: every server the gate refused reads not_collected, so the section is not_collected and is not named under "Sections not served". */
                    why = null;
                    sectionNotCollected = allServers
                        ? "Query Store is not collected for any server in this read: each server says why."
                        : qsExcluded[scope[0].Id];
                }
            }

            if (why is not null)
            {
                notServed.Add($"{PerformanceMonitor.Common.QueryTagUsageLabels.SectionTitle(section.Name)} is unavailable: {why}");
            }

            var block = Wrap(section, facts, scope, allServers, data.Tags, tagFilter, limit, why, why is null && section == QueryTagRollupSection.QueryStore ? data.Refused : null, notCollected,
                sectionNotCollected, section == QueryTagRollupSection.QueryStore ? queryStoreNotCollected : null);
            if (data.Notes.TryGetValue(section.Name, out var note))
            {
                SetNote(block, note);
            }

            Add(tables, PerformanceMonitor.Common.QueryTagSectionWatch.Apply(block, scope, allServers, data.Unwatched), section);
        }

        if (!pgOnly)
        {
            data.Unavailable.TryGetValue(QueryTagRollupSection.Deadlocks.Name, out var deadlockWhy);
            if (deadlockWhy is not null)
            {
                notServed.Add($"{PerformanceMonitor.Common.QueryTagUsageLabels.SectionTitle(QueryTagRollupSection.Deadlocks.Name)} is unavailable: {deadlockWhy}");
            }

            Add(tables, PerformanceMonitor.Common.QueryTagSectionWatch.Apply(WrapDeadlocks(data.Deadlocks, scope, allServers, data.Tags, tagFilter, limit, data.ScanTruncated, deadlockWhy, notCollected), scope, allServers, data.Unwatched), QueryTagRollupSection.Deadlocks);
        }

        /* #12363: the PostgreSQL table, last, in its own unit (sampled active sessions, never CPU or time) and added to no other section. */
        if (pgScope.Count > 0)
        {
            var pg = QueryTagRollupSection.PgActiveSessions;
            var pgFacts = data.Sections.GetValueOrDefault(pg.Name) ?? [];
            anyUnfiltered |= pgFacts.Count > 0;
            anyData |= tagFilter is null ? pgFacts.Count > 0 : pgFacts.Any(f => f.TagId is int id && IsUnder(id, tagFilter.Value, data.Tags));
            data.Unavailable.TryGetValue(pg.Name, out var pgWhy);
            if (pgWhy is not null)
            {
                notServed.Add($"{PerformanceMonitor.Common.QueryTagUsageLabels.SectionTitle(pg.Name)} is unavailable: {pgWhy}");
            }

            var pgBlock = Wrap(pg, pgFacts, pgScope, allServers, data.Tags, tagFilter, limit, pgWhy, null, null);
            if (pgFacts.Count == 0 && pgWhy is null)
            {
                pgBlock["message"] = "No active session samples in the window.";
            }

            SetNote(pgBlock, PerformanceMonitor.Common.QueryTagUsageLabels.PgSamplesNote);
            Add(tables, PerformanceMonitor.Common.QueryTagSectionWatch.Apply(pgBlock, pgScope, allServers, data.Unwatched), pg);
        }

        string? message = null;
        if (tagFilter is int tagId && !anyData && anyUnfiltered)
        {
            message = $"The window held resource use, but none of it is under query tag '{data.Tags.First(t => t.Id == tagId).Name}', so every section is empty for that tag. Choose All tags to see what the window holds.";
        }
        else if (!anyData)
        {
            message = "No resource use was collected in the window" + (allServers ? " on any server." : " on this server.");
        }

        if (notServed.Count > 0)
        {
            message = (message is null ? "" : message + " ") + "Sections not served: " + string.Join(" ", notServed);
        }

        /* #12805: an empty section says the range, as the web page does. The PostgreSQL table keeps its own sentence. */
        var none = PerformanceMonitor.Common.QueryTagUsageLabels.NoneIn(rangeHours);
        for (var i = 0; i < tables.Count; i++)
        {
            if (tables[i].Status == "empty" && tables[i].Section != "pg_active_sessions"
                && !PerformanceMonitor.Common.QueryTagSectionWatch.IsVerdict(tables[i].Message, data.Unwatched))
            {
                tables[i] = tables[i] with { Message = none };
            }
        }

        return new QueryTagUsageResult(message, tables);
    }

    /// <summary>A section's note on its block and, in the all-servers view, on each server's own table (#6794).</summary>
    private static void SetNote(Dictionary<string, object?> block, string note)
    {
        block["note"] = note;
        if (block.GetValueOrDefault("servers") is IEnumerable<object> perServer)
        {
            foreach (var server in perServer.OfType<Dictionary<string, object?>>())
            {
                /* #7374: a section note says how the read reached the window, which says nothing about a server the engine never collects for. */
                if (server.GetValueOrDefault("status") as string == "not_collected")
                {
                    continue;
                }

                server["note"] = note;
            }
        }
    }

    /// <summary>#7376: the read found the Query Store interval table missing (its section is unavailable with the Missing reason), as opposed to the gate refusing every server. A missing table is a gap that can close, so no server is read not_collected for it.</summary>
    public static bool QueryStoreTableMissing(QueryTagRollupData data) =>
        data.Unavailable.TryGetValue(QueryTagRollupSection.QueryStore.Name, out var why)
        && string.Equals(why, QueryTagUsageNotes.Missing(QueryTagRollupSection.QueryStore.Name), StringComparison.Ordinal);

    /// <summary>#7376: the servers the Query Store gate's refusal says nothing true about: those that read not_collected in every section (the engine, #7374) and those that read it in Query Store alone (a readable secondary).</summary>
    private static Dictionary<int, string> ExcludedFromGate(IReadOnlyDictionary<int, string>? notCollected, IReadOnlyDictionary<int, string>? queryStoreNotCollected)
    {
        var excluded = new Dictionary<int, string>();
        foreach (var source in new[] { notCollected, queryStoreNotCollected })
        {
            if (source is null)
            {
                continue;
            }

            foreach (var (id, reason) in source)
            {
                excluded.TryAdd(id, reason);
            }
        }

        return excluded;
    }

    private static bool IsUnder(int tagId, int ancestor, IReadOnlyList<QueryTagNode> tags)
    {
        var byId = tags.ToDictionary(t => t.Id);
        return byId.ContainsKey(tagId) && DarlingQueryTagRollupReader.IsUnder(tagId, ancestor, byId);
    }

    private static Dictionary<string, object?> Wrap(
        QueryTagRollupSection section, List<QueryTagRollupFact> facts, IReadOnlyList<(int Id, string Name)> scope, bool allServers,
        IReadOnlyList<QueryTagNode> tags, int? tagFilter, int limit, string? unavailableWhy, IReadOnlyDictionary<int, string>? refused,
        IReadOnlyDictionary<int, string>? notCollected, string? sectionNotCollected = null, IReadOnlyDictionary<int, string>? sectionServerNotCollected = null)
    {
        var status = sectionNotCollected is not null ? "not_collected" : unavailableWhy is not null ? "unavailable" : facts.Count == 0 ? "empty" : "ok";
        var message = sectionNotCollected ?? unavailableWhy ?? (facts.Count == 0 ? "No rows in the window." : null);
        if (!allServers)
        {
            var one = facts.Count == 0
                ? DarlingQueryTagRollupReader.Empty(section, status, message ?? string.Empty, tagFilter)
                : DarlingQueryTagRollupReader.Assemble(section, facts, tags, tagFilter, limit);
            if (refused is not null && refused.TryGetValue(scope[0].Id, out var why) && sectionNotCollected is null
                && !(sectionServerNotCollected?.ContainsKey(scope[0].Id) ?? false))
            {
                one["status"] = "unavailable";
                one["message"] = "Not readable for this server: " + why + ".";
            }

            return one;
        }

        var servers = scope.Select(s =>
        {
            var mine = facts.Where(f => f.ServerId == s.Id).ToList();
            var block = notCollected is not null && notCollected.TryGetValue(s.Id, out var engineReason)
                ? DarlingQueryTagRollupReader.Empty(section, "not_collected", engineReason, tagFilter)
                : sectionServerNotCollected is not null && sectionServerNotCollected.TryGetValue(s.Id, out var sectionReason)
                ? DarlingQueryTagRollupReader.Empty(section, "not_collected", sectionReason, tagFilter)
                : refused is not null && refused.TryGetValue(s.Id, out var why)
                ? DarlingQueryTagRollupReader.Empty(section, "unavailable", "Not readable for this server: " + why + ".", tagFilter)
                : mine.Count == 0
                    ? DarlingQueryTagRollupReader.Empty(section, status == "ok" ? "empty" : status, message ?? "No rows in the window for this server.", tagFilter)
                    : DarlingQueryTagRollupReader.Assemble(section, mine, tags, tagFilter, limit);
            block["server"] = s.Name;
            return (object)block;
        }).ToList();
        return new Dictionary<string, object?>
        {
            ["section"] = section.Name,
            ["status"] = status,
            ["message"] = message,
            ["servers"] = servers,
            ["fleet_total"] = DarlingQueryTagRollupReader.FleetTotal(section, facts, tags, tagFilter),
        };
    }

    private static Dictionary<string, object?> WrapDeadlocks(
        List<QueryTagDeadlockFact> facts, IReadOnlyList<(int Id, string Name)> scope, bool allServers,
        IReadOnlyList<QueryTagNode> tags, int? tagFilter, int limit, bool scanTruncated, string? unavailableWhy,
        IReadOnlyDictionary<int, string>? notCollected)
    {
        var section = QueryTagRollupSection.Deadlocks;
        var status = unavailableWhy is not null ? "unavailable" : facts.Count == 0 ? "empty" : "ok";
        var message = unavailableWhy ?? (facts.Count == 0 ? "No deadlock graphs in the window." : null);

        Dictionary<string, object?> One(IReadOnlyList<QueryTagDeadlockFact> mine)
        {
            if (mine.Count > 0)
            {
                return DarlingQueryTagRollupReader.AssembleDeadlocks(mine, tags, tagFilter, limit);
            }

            return DarlingQueryTagRollupReader.Empty(section, status == "ok" ? "empty" : status, message ?? "No deadlock graphs in the window.", tagFilter);
        }

        if (!allServers)
        {
            var block = One(facts);
            block["note"] = scanTruncated ? PerformanceMonitor.Common.QueryTagUsageLabels.DeadlockScanCut(DarlingQueryTagRollupReader.DeadlockScanCeiling) : null;
            return block;
        }

        var servers = scope.Select(s =>
        {
            var block = notCollected is not null && notCollected.TryGetValue(s.Id, out var engineReason)
                ? DarlingQueryTagRollupReader.Empty(section, "not_collected", engineReason, tagFilter)
                : One(facts.Where(f => f.ServerId == s.Id).ToList());
            block["server"] = s.Name;
            return (object)block;
        }).ToList();
        return new Dictionary<string, object?>
        {
            ["section"] = section.Name,
            ["status"] = status,
            ["message"] = message,
            ["note"] = "A deadlock is counted once for each tag among its processes, so the deadlock rows do not add up to the total."
                + (scanTruncated ? " " + PerformanceMonitor.Common.QueryTagUsageLabels.DeadlockScanCut(DarlingQueryTagRollupReader.DeadlockScanCeiling) : ""),
            ["servers"] = servers,
            ["fleet_total"] = DarlingQueryTagRollupReader.FleetDeadlockTotal(facts, tags, tagFilter),
        };
    }

    private static void Add(List<QueryTagUsageTable> tables, Dictionary<string, object?> block, QueryTagRollupSection section)
    {
        if (block.TryGetValue("servers", out var servers) && servers is IEnumerable<object> list)
        {
            foreach (var server in list.OfType<Dictionary<string, object?>>())
            {
                tables.Add(One(server, section, $"{PerformanceMonitor.Common.QueryTagUsageLabels.SectionTitle(section.Name)} - {server["server"]}"));
            }

            if (block.TryGetValue("fleet_total", out var fleet) && fleet is Dictionary<string, object> figures)
            {
                tables.Add(new QueryTagUsageTable(section.Name, $"{PerformanceMonitor.Common.QueryTagUsageLabels.SectionTitle(section.Name)} - Fleet",
                    block["status"]?.ToString() ?? "ok", block.GetValueOrDefault("message") as string, Note(block), Columns(section),
                    [new QueryTagUsageRow("total", "Fleet total" + (block.GetValueOrDefault("fleet_total_note") is string measured ? $", {measured}" : ""), Cells(figures, section))]));
            }

            return;
        }

        tables.Add(One(block, section, PerformanceMonitor.Common.QueryTagUsageLabels.SectionTitle(section.Name)));
    }

    private static QueryTagUsageTable One(Dictionary<string, object?> block, QueryTagRollupSection section, string title)
    {
        var rows = new List<QueryTagUsageRow>();
        if (block.GetValueOrDefault("tag_rows") is IEnumerable<object> tagRows)
        {
            foreach (var row in tagRows.OfType<Dictionary<string, object?>>())
            {
                /* #12805: the tag with its children, as the web page shows it: the rows are ordered by it and a click opens that subtree. */
                rows.Add(new QueryTagUsageRow("tag", row["path"]?.ToString() ?? "", Cells((Dictionary<string, object>)row["subtree"]!, section)));
            }
        }

        if (block.GetValueOrDefault("untagged") is Dictionary<string, object> untagged)
        {
            rows.Add(new QueryTagUsageRow("untagged", "untagged", Cells(untagged, section)));
        }

        if (block.GetValueOrDefault("total") is Dictionary<string, object> total)
        {
            rows.Add(new QueryTagUsageRow("total", "Total", Cells(total, section)));
        }

        return new QueryTagUsageTable(section.Name, title, block["status"]?.ToString() ?? "ok", block.GetValueOrDefault("message") as string, Note(block), Columns(section), rows);
    }

    /* A block under a tag filter has no untagged figures and its total leaves the unreadable deadlocks out. */
    private static string? Note(Dictionary<string, object?> block) => PerformanceMonitor.Common.QueryTagUsageLabels.JoinNotes(
        block.GetValueOrDefault("note") as string,
        block.GetValueOrDefault("untagged") is not null && block.GetValueOrDefault("unparsed_graphs") is int unreadable
            ? PerformanceMonitor.Common.QueryTagUsageLabels.UnreadableDeadlocks(unreadable) : null);

    private static List<string> Columns(QueryTagRollupSection section) => ["Tag", .. section.Measures.Select(m => PerformanceMonitor.Common.QueryTagUsageLabels.MeasureLabel(m.Name))];

    private static List<string> Cells(Dictionary<string, object> figures, QueryTagRollupSection section) =>
        section.Measures.Select(m => PerformanceMonitor.Common.QueryTagUsageLabels.Figure(Convert.ToDouble(figures[m.Name], CultureInfo.InvariantCulture))).ToList();
}
