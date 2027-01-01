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
using System.Reflection;
using System.Text.RegularExpressions;
using ModelContextProtocol.Server;
using PerformanceMonitor.Darling.Service.FrontDoor;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Server instructions sent to MCP clients during initialization. A tool's own description in <c>tools/list</c> is the
/// authoritative surface (#3898, #5779). This text holds only what one description cannot say: which tool answers a question its
/// name does not show (#14474), the status words, the <c>as_of</c> rule and the PostgreSQL wait instruments.
/// </summary>
internal static class DarlingMcpInstructions
{
    /// <summary>The instructions over the whole catalog with no peer disclosure. The host sends <c>Build</c> over the served tools instead (#5789).</summary>
    public static string Text => TextOnce.Value;

    /* #9474: lazy, so the text is built after the static fields of this class and of the policy class it reads are initialized. */
    private static readonly Lazy<string> TextOnce = new(() => Build(DarlingPeerDirectory.Snapshot.Empty));

    private static readonly Lazy<List<string>> CatalogOnce = new(RegisteredToolNames);

    /// <summary>The instructions over the whole catalog, with the fleet-coverage section (#2339) when the operator declared any.</summary>
    public static string Build(DarlingPeerDirectory.Snapshot peers) => Build(peers, CatalogOnce.Value, CatalogOnce.Value);

    /// <summary>
    /// #5789: the instructions THIS server sends. The count is of <paramref name="served"/>, the collection <c>tools/list</c> lists.
    /// <paramref name="agentMuteRules"/> is the served <c>mcp.allowAgentMuteRules</c>.
    /// </summary>
    internal static string Build(
        DarlingPeerDirectory.Snapshot peers, IReadOnlyCollection<string> catalog, IReadOnlyCollection<string> served, bool agentMuteRules = true, bool frontDoor = false)
        => Compose(peers, catalog, served,
            InvestigationsArmServed(served)
                ? DarlingMcpWritePolicy.InvestigationsArmInstructionsLine(agentMuteRules)
                : DarlingMcpWritePolicy.InstructionsLine,
            SwitchOff(served), frontDoor);

    /// <summary>
    /// #6542: the instructions for a request that presented a NAMED token. The settings paragraph names the role, not the
    /// <c>mcp.allowWrites</c> and <c>mcp.allowInvestigations</c> switches.
    /// </summary>
    internal static string BuildForNamedToken(
        DarlingPeerDirectory.Snapshot peers, IReadOnlyCollection<string> catalog, IReadOnlyCollection<string> served,
        DarlingMcpWritePolicy.Effective policy, bool agentMuteRules = true, bool frontDoor = false)
        => Compose(peers, catalog, served, DarlingMcpWritePolicy.NamedInstructionsLine(policy, agentMuteRules), "", frontDoor);

    private static string Compose(
        DarlingPeerDirectory.Snapshot peers, IReadOnlyCollection<string> catalog, IReadOnlyCollection<string> served,
        string settings, string switchOff, bool frontDoor)
    {
        /* #5789: a step or a pick that names an unserved tool is dropped, so no client is pointed at a tool tools/list lacks. */
        var tail = served.Contains(MuteTool) ? BodyTail : BodyTail.Replace(WorkflowMuteStep, "", StringComparison.Ordinal);
        var count = $"This server exposes {served.Count} of its {catalog.Count} tools{switchOff}.";
        var text = WithoutUnservedPicks(Opening + Picks, served.Contains) + "\n\n" + Boundaries + " " + count + "\n\n" + settings;
        if (frontDoor)
            text += "\n\n" + DarlingFrontDoorFanOut.InstructionsLine;
        text += "\n\n" + tail;

        /* Operator text of any length goes last, so what it pushes past a client's limit is only itself (#14474). */
        var section = DarlingPeerDirectory.InstructionsSection(peers);
        return section.Length == 0 ? text : text + "\n\n" + section;
    }

    /// <summary><paramref name="text"/> less each "Picking a tool" line that names a tool <paramref name="served"/> does not hold.</summary>
    internal static string WithoutUnservedPicks(string text, Func<string, bool> served)
    {
        foreach (var line in Picks.ReplaceLineEndings("\n").Split('\n'))
        {
            if (!BacktickedName.Matches(line).All(m => served(m.Groups[1].Value)))
                text = text.Replace(line + "\r\n", "", StringComparison.Ordinal).Replace(line + "\n", "", StringComparison.Ordinal);
        }

        return text;
    }

    private static readonly Regex BacktickedName = new("`([a-z_]+)`", RegexOptions.CultureInvariant);

    private const string MuteTool = "mute_analysis_finding";

    /// <summary>True when <paramref name="served"/> holds a write tool outside the server admin and agent action sets: the writes arm.
    /// The agent action tools are writes an agent may call under the investigations arm (#5915), so they do not make the writes arm "on".</summary>
    private static bool WritesArmServed(IReadOnlyCollection<string> served) =>
        served.Any(n => DarlingMcpWritePolicy.IsWrite(n) && !DarlingMcpWritePolicy.IsServerAdmin(n)
            && !DarlingMcpWritePolicy.AgentActionTools.Contains(n) && !DarlingMcpWritePolicy.ChangeWindowTools.Contains(n));

    /// <summary>True when <paramref name="served"/> is what the investigations arm serves: an investigation tool, and not the writes arm.</summary>
    private static bool InvestigationsArmServed(IReadOnlyCollection<string> served) =>
        served.Any(DarlingMcpWritePolicy.IsInvestigation) && !WritesArmServed(served);

    /// <summary>Which write switch is off, for the sentence that counts the tools, or "" when both are on.</summary>
    private static string SwitchOff(IReadOnlyCollection<string> served) =>
        !WritesArmServed(served) ? ": the write tools are off"
        : !served.Any(DarlingMcpWritePolicy.IsServerAdmin) ? $": {DarlingMcpWritePolicy.ServerAdminSetting} is off"
        : "";

    /// <summary>The Workflow line's last step, which names a write tool. <see cref="Compose"/> drops it when that
    /// tool is not served. <c>RenderedInstructions_NameOnlyServedTools</c> fails if this stops matching the line.</summary>
    private const string WorkflowMuteStep = " -> `mute_analysis_finding` to silence an accepted pattern";

    /// <summary>
    /// The protocol name of every registered tool, read from the tool attributes (#9474), less <c>call_tool</c> (served on
    /// <c>/lean</c> only, and left out of every count by <see cref="DarlingMcpWritePolicy.ToolNames"/>, #9388).
    /// </summary>
    internal static List<string> RegisteredToolNames()
    {
        var names = new List<string>();
        foreach (var type in typeof(DarlingMcpInstructions).Assembly.GetTypes())
        {
            foreach (var method in type.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance | BindingFlags.DeclaredOnly))
            {
                var name = method.GetCustomAttribute<McpServerToolAttribute>()?.Name;
                if (name is not null && !string.Equals(name, DarlingLeanToolProfile.CallToolName, StringComparison.Ordinal))
                    names.Add(name);
            }
        }

        return names;
    }

    private const string Opening = """
        You are connected to PerformanceMonitor Darling, the headless collector service that monitors SQL Server and PostgreSQL.

        ## Picking a tool

        A tool's name does not always say what it answers. Load several candidates and read their descriptions before you choose. What these names do not show:

        """;

    /// <summary>One line for each tool whose name hides what it answers (#14474). Every backticked name on a line is a tool.</summary>
    private const string Picks = """
        - `get_job_history`: also whether the SQL Agent service is running, per server and fleet.
        - `get_daily_health_report`: one day's briefing for all servers (alerts, failed jobs, overdue backups and CHECKDB, low disk). `get_daily_summary_range`: one row per day for a server, to find the bad days.
        - `get_fleet_overview`: compares or ranks all servers (CPU, memory, blocking, deadlocks).
        - `find_hotspots`: finds when tempdb was under pressure if you have no time to start from.
        - `get_blocking_stats`: how long and how bad blocking was. `get_blocking`: the events.
        - `get_server_properties`: when SQL Server last started. `get_service_starts`: this monitoring service's own starts.
        - `get_collector_readiness`: whether each collector ran clean since this service restarted. `get_store_maintenance_readiness`: whether this tool's store is safe to upgrade or change now.
        - `get_read_latency`: how slow this tool's own pages and MCP reads are.
        - `get_pg_log_events`: restarts and crashes of a self-hosted PostgreSQL (`get_pg_instance_events` is cloud only). `get_pg_database_stats`: deadlock counts, also when `get_pg_deadlocks` is empty.
        """;

    private const string Boundaries = """
        ## What this server can and cannot do

        It reads collected performance data and cannot run SQL on a monitored server. Only the server action tools act on one.
        """;

    private const string BodyTail = """
        Most collectors run every 1 to 15 minutes, some hourly or daily. `server_name` can be a partial name.

        ## Reading an answer with no data

        Branch on `status`, not on the message text:
        - `empty`: we looked and found nothing. A true negative.
        - `unavailable`: no data now, or nothing watched the range. Check collection health.
        - `not_collected`: not collected here. When the reason is the engine, that is permanent: nothing to enable or fix. For a PostgreSQL target use the `get_pg_*` reads.
        - `precondition`: the one to act on. A setup step on the monitored server is missing, and the message gives the fix. A few also need a service reconnect, and say so.
        - `error`: the read failed. Retry or report it, never read it as an all-clear.
        - `invalid`: the request was refused. Correct `hints.parameter` before you resend.
        - `busy`: correct but not run. Call again after `hints.retry_after_seconds`.

        PostgreSQL waits: Aurora native > the `pg_wait_sampling` extension > the service-side sampler (`engine_cumulative`, `extension_sampled`, `service_sampled`). Sampled waits are a floor, not parity. Never add instruments.

        ## Past windows

        `as_of` (ISO-8601 UTC) moves the window's end off "now", and `hours_back` stays the length. Use it for past-time questions, not a wider `hours_back`, which is a different aggregate.

        ## Workflow

        `list_servers` -> `get_collection_health` -> `analyze_server` (follow each finding's `next_tools`) -> `compare_analysis`/`audit_config` -> `mute_analysis_finding` to silence an accepted pattern.
        """;
}
