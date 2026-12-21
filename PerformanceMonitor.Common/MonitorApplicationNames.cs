/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The application names the Darling service and Lite connect to a monitored SQL Server with (#7086), and the test for
/// "this session is the monitor's own". Both connection-string builders take their name from here.
/// </summary>
public static class MonitorApplicationNames
{
    /// <summary>The Darling service's name on a monitored SQL Server connection. Its helper connections
    /// (<c>-Remediation</c>, <c>-HypotheticalIndex</c>) extend it with a suffix.</summary>
    public const string Darling = "PerformanceMonitorDarling";

    /// <summary>Lite's name on a monitored SQL Server connection.</summary>
    public const string Lite = "PerformanceMonitorLite";

    /// <summary>
    /// The prefix every monitored-server connection the monitor opens carries: Darling (and its helpers) and Lite. The
    /// viewer, web host and MCP host connect only to the store. The ONE value the own-session predicates build from (#7416).
    /// </summary>
    public const string SqlProgramNamePrefix = "PerformanceMonitor";

    /// <summary>
    /// The T-SQL <c>LIKE</c> pattern for <see cref="SqlProgramNamePrefix"/>: a PREFIX match, so a user's application that
    /// merely contains the words (<c>MyPerformanceMonitorTool</c>) is kept. Case follows the monitored server's collation.
    /// </summary>
    public const string SqlProgramNameLikePattern = SqlProgramNamePrefix + "%";

    /// <summary>
    /// Keeps a store row (PostgreSQL or DuckDB, both <c>ILIKE</c>) that is NOT the monitor's: <paramref name="column"/> is
    /// NULL (never hidden) or does not match <see cref="SqlProgramNameLikePattern"/>. The ONE copy for the Active Queries
    /// and Waiting Tasks switches (#7573).
    /// </summary>
    public static string StoreNotMonitorProgramPredicate(string column)
        => StoreNotMonitorProgramNamePredicate.Replace(StoreProgramNameColumn, column);

    /// <summary>The column name <see cref="StoreNotMonitorProgramNamePredicate"/> is spelled over.</summary>
    private const string StoreProgramNameColumn = "program_name";

    /// <summary>
    /// <see cref="StoreNotMonitorProgramPredicate"/> over the bare <c>program_name</c> column, as a constant, for a store read whose SQL is itself a
    /// <c>const</c> string (the Analysis fact and drill-down reads, the pile-up readers). The method above is built from this, so the rule has one copy.
    /// </summary>
    public const string StoreNotMonitorProgramNamePredicate =
        "(" + StoreProgramNameColumn + " IS NULL OR " + StoreProgramNameColumn + " NOT ILIKE '" + SqlProgramNameLikePattern + "')";

    /// <summary>
    /// #9340: for a store read over the blocked-process-report columns, drops a blocking pair only when BOTH sides are the
    /// monitor's own sessions. A pair with one user side stays. NULL-safe: a missing app name is not the monitor's, and a
    /// bare <c>NOT (a AND b)</c> would turn a NULL side into NULL and drop the row. Column names are unqualified.
    /// </summary>
    public const string StoreNotMonitorOnlyBlockingPairPredicate =
        "NOT (COALESCE(blocked_client_app ILIKE '" + SqlProgramNameLikePattern + "', FALSE) AND COALESCE(blocking_client_app ILIKE '" + SqlProgramNameLikePattern + "', FALSE))";

    /// <summary>The C# twin of <see cref="StoreNotMonitorOnlyBlockingPairPredicate"/>: true when both sessions of a blocking pair carry the
    /// monitor's program-name prefix. For the pair rows the chain fact reads, which merge DMV snapshots in memory (#9340).</summary>
    public static bool IsMonitorOnlyBlockingPair(string? blockedClientApp, string? blockingClientApp)
        => MatchesSqlProgramNamePattern(blockedClientApp) && MatchesSqlProgramNamePattern(blockingClientApp);

    /// <summary>The C# twin of the <c>LIKE</c> pattern above: true when the program name begins with
    /// <see cref="SqlProgramNamePrefix"/> (ordinal, ignoring case), so a test can check each name the monitor
    /// connects under against the same prefix the SQL uses.</summary>
    public static bool MatchesSqlProgramNamePattern(string? programName)
        => programName is not null && programName.StartsWith(SqlProgramNamePrefix, StringComparison.OrdinalIgnoreCase);

    /// <summary>True when <paramref name="applicationName"/> is the Darling service's or Lite's (or one of their
    /// suffixed helper connections), compared ordinal and case-insensitive.</summary>
    public static bool IsMonitorApplication(string? applicationName)
    {
        if (string.IsNullOrEmpty(applicationName)) return false;
        return applicationName.StartsWith(Darling, StringComparison.OrdinalIgnoreCase)
            || applicationName.StartsWith(Lite, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// True when the deadlock's VICTIM process connected with a monitor application name (the graph's
    /// <c>process/@clientapp</c>). Such a deadlock is still stored and shown, but the alert does not count it. A user victim
    /// counts even when a monitor session sits in the graph. The victims are <paramref name="victimProcessId"/> plus any
    /// <c>victim-list/victimProcess/@id</c> (a parallel deadlock can list several), and every one must be the monitor's.
    /// Unparseable XML or an unfindable victim is never the monitor's.
    /// </summary>
    public static bool VictimIsMonitorSession(string? graphXml, string? victimProcessId)
    {
        if (string.IsNullOrEmpty(graphXml)) return false;
        try
        {
            var doc = System.Xml.Linq.XElement.Parse(graphXml);
            var victimIds = new System.Collections.Generic.HashSet<string>(StringComparer.OrdinalIgnoreCase);
            if (!string.IsNullOrEmpty(victimProcessId)) victimIds.Add(victimProcessId);
            foreach (var v in doc.Descendants("victimProcess"))
            {
                var id = v.Attribute("id")?.Value;
                if (!string.IsNullOrEmpty(id)) victimIds.Add(id);
            }

            var victims = doc.Descendants("process")
                .Where(p => p.Attribute("id")?.Value is { Length: > 0 } id && victimIds.Contains(id))
                .ToList();
            return victims.Count > 0
                && victims.All(p => IsMonitorApplication(p.Attribute("clientapp")?.Value));
        }
        catch { return false; }
    }
}
