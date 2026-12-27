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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One deadlock event as the alert engine consumes it: the fields the shared
/// <see cref="AlertContextBuilders.BuildDeadlockContext"/> builder, the <c>DeadlockIncidentGrouper</c> and
/// <c>DeadlockObjectExtractor</c> projections, and the excluded-database check
/// (<see cref="AlertContextBuilders.IsDeadlockExcluded"/>) touch. Lite's grid row (<c>DeadlockRow</c>) derives from this.
/// </summary>
public class DeadlockAlertRow
{
    public string VictimProcessId { get; set; } = "";
    public string VictimSqlText { get; set; } = "";
    public string DeadlockGraphXml { get; set; } = "";

    /// <summary>The instant this row's source data was last collected (UTC), or null when the host does not
    /// have a UTC instant for it (#5642). Feeds the alert's newest-sample age line
    /// (<c>AlertContext.NewestSample</c>). Read from the same <c>MAX(collection_time)</c> the check already
    /// reads; a pre-UTC local stamp is never put here, so null means "no age line", not "unknown age".</summary>
    public DateTime? NewestSampleUtc { get; set; }
    public bool HasDeadlockXml => !string.IsNullOrEmpty(DeadlockGraphXml);

    /// <summary>#12630: how many of the alert read's newest deadlocks keep their graph, for the card, the incidents and the
    /// rollup. The older rows are only counted.</summary>
    public const int AlertGraphRows = 50;

    private IReadOnlyList<string>? _droppedDatabases;
    private bool _droppedMonitorVictim;

    /// <summary>True once <see cref="DropGraph"/> ran: the row is counted and is not on the card.</summary>
    public bool GraphDropped => _droppedDatabases is not null;

    /// <summary>Keeps the two answers the count takes from the graph, then lets the XML go.</summary>
    public void DropGraph()
    {
        _droppedMonitorVictim = MonitorApplicationNames.VictimIsMonitorSession(DeadlockGraphXml, VictimProcessId);
        _droppedDatabases = DeadlockGraphDatabases.Names(DeadlockGraphXml);
        DeadlockGraphXml = "";
    }

    /// <summary>The victim is one of the monitor's own sessions (#7086).</summary>
    public bool IsMonitorVictim => GraphDropped
        ? _droppedMonitorVictim
        : MonitorApplicationNames.VictimIsMonitorSession(DeadlockGraphXml, VictimProcessId);

    /// <summary>The database of every process in the graph that names one.</summary>
    public IReadOnlyList<string> Databases => _droppedDatabases ?? DeadlockGraphDatabases.Names(DeadlockGraphXml);

    /// <summary>Every process in the graph ran in an excluded database. A graph that names none is never excluded.</summary>
    public bool IsInExcluded(IReadOnlyList<string> excludedDatabases) => _droppedDatabases is { } names
        ? names.Count > 0 && names.All(n => DatabaseNamePattern.MatchesAny(excludedDatabases, n))
        : DeadlockGraphDatabases.AllInExcluded(DeadlockGraphXml, excludedDatabases);

    /// <summary>
    /// Parses the deadlock graph XML and returns a summary of all processes involved
    /// ("SPID 55 (victim) vs SPID 60"). Computed on access, see <see cref="DeadlockGraphSummary.Summarize"/>.
    /// </summary>
    public string ProcessSummary => DeadlockGraphSummary.Summarize(DeadlockGraphXml, VictimProcessId);

    /// <summary>
    /// One labelled fact per party to the deadlock (session, isolation level, requested lock mode, statement), see
    /// <see cref="DeadlockGraphSummary.PartyFacts"/>. Computed on access. Empty when the graph is absent or does not parse.
    /// </summary>
    public IReadOnlyList<(string Label, string Value)> PartyFacts =>
        DeadlockGraphSummary.PartyFacts(DeadlockGraphXml, VictimProcessId);
}

/// <summary>
/// The alert body's deadlock processes: the one-line roster and the per-process facts.
/// <para>Both come off <see cref="DeadlockGraphProcessParser.TryParseGraph{T}"/>, the walk behind both apps' deadlock grids,
/// so the two readings cannot drift.</para>
/// <para><see cref="Summarize"/> is also the MCP tools' <c>process_summary</c>. A process without a <c>spid</c> renders
/// <c>SPID ?</c>, and the victim marker matches the STORED victim process id, not the graph's victim-list.</para>
/// </summary>
public static class DeadlockGraphSummary
{
    /// <summary>
    /// How many distinct parties the per-process facts render, with a visible remainder. The complete graph is attached to the
    /// same alert (#3330). <see cref="PartyLabel"/> keeps labels inside the web alert-history parser's grammar.
    /// </summary>
    public const int MaxParties = 4;

    /// <summary>
    /// The per-party statement budget, below the 300 of "Victim SQL" because up to <see cref="MaxParties"/> of these render
    /// on one card and one party's whole value must stay inside the 2,000 characters a single Slack field entry carries.
    /// </summary>
    public const int StatementMaxLength = 200;

    /// <summary>The fact naming how many parties the <see cref="MaxParties"/> cap left out.</summary>
    public const string OmittedFactName = "Processes Omitted";

    /// <summary>
    /// The nth party's fact name: "Process A", "Process B". Lettered because the Darling web alert-history parser reads labels
    /// of letters and spaces only, so <c>Process 1:</c> would fold into the preceding value. Labels must be distinct: PagerDuty
    /// keys <c>custom_details</c> by heading plus label.
    /// </summary>
    public static string PartyLabel(int index) => "Process " + (char)('A' + index);

    /// <summary>
    /// What separates the segments inside one party's value. Not a pipe: the generic-webhook channel flattens the body by
    /// joining fields with <c>" | "</c>, so a pipe inside a value looks like a field boundary. A comma matches the Database
    /// and Involved Objects lists.
    /// </summary>
    private const string SegmentSeparator = ", ";

    /// <summary>
    /// Parses the deadlock graph XML and returns a summary of all processes involved ("SPID 55 (victim) vs SPID 60").
    /// Returns "" for empty or unparseable XML, and the builder then omits the field.
    /// </summary>
    public static string Summarize(string? deadlockGraphXml, string? victimProcessId)
    {
        if (!TryParties(deadlockGraphXml, out var processes))
        {
            return "";
        }

        var summaries = new List<string>(processes.Count);
        foreach (var proc in processes)
        {
            summaries.Add($"SPID {SpidLabel(proc)}{(IsVictim(proc, victimProcessId) ? " (victim)" : "")}");
        }

        return string.Join(" vs ", summaries);
    }

    /// <summary>
    /// One labelled fact per party (session, isolation level, lock mode, statement), lettered in graph order to match
    /// <see cref="Summarize"/>. Empty for empty or unparseable XML.
    /// <para>The stack's procedure name wins over <c>inputbuf</c>, which holds <c>Proc [Database Id = N Object Id = M]</c> for an
    /// RPC (#3307). The value says which source it took.</para>
    /// <para>Identical parties (a parallel deadlock's tasks of one session) collapse with a task count, and any member's victim
    /// marker carries over. The roster still lists every process.</para>
    /// <para>No timestamps: graph instants are on the monitored server's clock, and #3421 needs a UTC offset this builder lacks.
    /// No <c>clientapp</c>, <c>hostname</c> or <c>loginname</c>: they say who ran it, not why the statements conflict.</para>
    /// </summary>
    public static List<(string Label, string Value)> PartyFacts(
        string? deadlockGraphXml, string? victimProcessId)
    {
        var facts = new List<(string Label, string Value)>();
        if (!TryParties(deadlockGraphXml, out var processes))
        {
            return facts;
        }

        var order = new List<string>();
        var first = new Dictionary<string, DeadlockProcessInfo>(StringComparer.Ordinal);
        var tasks = new Dictionary<string, int>(StringComparer.Ordinal);
        var victims = new HashSet<string>(StringComparer.Ordinal);

        foreach (var proc in processes)
        {
            var key = PartyKey(proc);
            if (!tasks.TryGetValue(key, out var seen))
            {
                order.Add(key);
                first[key] = proc;
                seen = 0;
            }
            tasks[key] = seen + 1;
            if (IsVictim(proc, victimProcessId))
            {
                victims.Add(key);
            }
        }

        var shown = order.Count < MaxParties ? order.Count : MaxParties;
        for (var n = 0; n < shown; n++)
        {
            var key = order[n];
            facts.Add((PartyLabel(n), PartyValue(first[key], victims.Contains(key), tasks[key])));
        }

        if (order.Count > shown)
        {
            facts.Add((OmittedFactName, $"{order.Count - shown} (see the attached deadlock graph)"));
        }

        return facts;
    }

    /* The shared walk over one graph, with the row fields this project has no use for left null: the
       deadlock time and victim plan belong to the grids' per-process rows, and the victim SQL only feeds
       the fallback row TryParseGraph does not produce. */
    private static bool TryParties(string? deadlockGraphXml, out List<DeadlockProcessInfo> processes) =>
        DeadlockGraphProcessParser.TryParseGraph(
            new DeadlockGraphProcessParser.DeadlockGraphInput(deadlockGraphXml, null, null, null),
            out processes);

    /* The STORED victim process id decides the marker, not the walk's victim-list membership, so the
       roster renders exactly what it always did. Empty is never a match: a graph whose process carries no
       id attribute would otherwise be marked the victim by a row whose victim id column is blank. */
    private static bool IsVictim(DeadlockProcessInfo proc, string? victimProcessId) =>
        !string.IsNullOrEmpty(victimProcessId) &&
        string.Equals(proc.ProcessId, victimProcessId, StringComparison.OrdinalIgnoreCase);

    /* The walk parses spid into an int and leaves 0 when the attribute is absent or not a number. 0 is
       not a session id, so it renders as the same "?" the roster has always shown for that case. */
    private static string SpidLabel(DeadlockProcessInfo proc) =>
        proc.Spid > 0 ? proc.Spid.ToString(System.Globalization.CultureInfo.InvariantCulture) : "?";

    /* Identity for the task collapse: every rendered fact except the victim marker, which the group takes
       from any member. Two processes differing in any of these stay separate parties, so the collapse can
       never hide a difference a reader can see. */
    private static string PartyKey(DeadlockProcessInfo proc) =>
        string.Join("\u001f", SpidLabel(proc), proc.IsolationLevel, proc.LockMode, Statement(proc));

    private static string PartyValue(DeadlockProcessInfo proc, bool isVictim, int tasks)
    {
        var value = new System.Text.StringBuilder();
        value.Append("SPID ").Append(SpidLabel(proc));
        if (isVictim)
        {
            value.Append(" (victim)");
        }

        /* Ahead of the statement, like every other fact, so the statement's truncation is the only thing
           truncation can reach. */
        if (tasks > 1)
        {
            value.Append(" [").Append(tasks.ToString(System.Globalization.CultureInfo.InvariantCulture))
                 .Append(" tasks]");
        }

        if (!string.IsNullOrWhiteSpace(proc.IsolationLevel))
        {
            value.Append(SegmentSeparator).Append("isolation: ").Append(proc.IsolationLevel.Trim());
        }

        if (!string.IsNullOrWhiteSpace(proc.LockMode))
        {
            value.Append(SegmentSeparator).Append("lock: ").Append(proc.LockMode.Trim());
        }

        var statement = Statement(proc);
        if (statement.Length > 0)
        {
            /* Last, so the truncation can only ever cut the statement and never a fact behind it.
               TruncateStatement judges the whole statement first (#5320), then collapses newlines to
               spaces, which is what keeps an inputbuf carrying a multi-statement batch from emitting body lines that the mute pre-fill's label matcher would
               read as fields of their own. */
            value.Append(SegmentSeparator).Append(HasProcName(proc) ? "proc: " : "sql: ")
                 .Append(AlertContextBuilders.TruncateStatement(statement, StatementMaxLength));
        }

        return value.ToString();
    }

    private static bool HasProcName(DeadlockProcessInfo proc) => !string.IsNullOrWhiteSpace(proc.ProcName);

    private static string Statement(DeadlockProcessInfo proc) =>
        HasProcName(proc) ? proc.ProcName.Trim() : proc.SqlText.Trim();
}
