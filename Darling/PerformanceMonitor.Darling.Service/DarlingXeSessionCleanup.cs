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
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>Where an Extended Events session lives: on the server (on-premises, Managed Instance, AWS RDS) or inside one
/// database (Azure SQL Database, which has no server-scoped sessions).</summary>
public enum XeSessionScope
{
    /// <summary><c>DROP EVENT SESSION [name] ON SERVER</c>.</summary>
    Server,

    /// <summary><c>DROP EVENT SESSION [name] ON DATABASE</c>, run on a connection to that database.</summary>
    Database,
}

/// <summary>One Darling session found on a target. <see cref="Database"/> is set for <see cref="XeSessionScope.Database"/>
/// and only then.</summary>
public sealed record ExistingXeSession(string Name, XeSessionScope Scope, string? Database = null);

/// <summary>One planned DROP. <see cref="Statement"/> comes only from <see cref="DarlingXeSessionCleanup.DropStatement"/>,
/// which accepts Darling's own session names.</summary>
public sealed record XeSessionDrop(ExistingXeSession Session, string? InstallId = null)
{
    /// <summary>The single statement that drops <see cref="Session"/>, bracket-quoted.</summary>
    public string Statement => DarlingXeSessionCleanup.DropStatement(Session.Name, Session.Scope, InstallId);
}

/// <summary>What a search of one target found: the Darling sessions that exist, and a sentence for each monitored place
/// that could not be searched, each of which fails the run. <see cref="Notes"/> holds the non-failing sentences.</summary>
public sealed record XeSessionSearch(IReadOnlyList<ExistingXeSession> Sessions, IReadOnlyList<string> Problems)
{
    /// <summary>A sentence for each excluded database that could not be searched for the long-query session, and one for this
    /// install's long-query session left in place because another registration keeps it. The verb prints each on stderr and
    /// does not change its exit code. A session left in such a database needs a manual drop.</summary>
    public IReadOnlyList<string> Notes { get; init; } = Array.Empty<string>();

    /// <summary>The sessions of other installs the search found (<see cref="DarlingXeSessionCleanup.ComposeFindOthersSql"/>).
    /// The verb lists them and never drops them.</summary>
    public IReadOnlyList<ExistingXeSession> Others { get; init; } = Array.Empty<ExistingXeSession>();
}

/// <summary>What the verb reads from the store before connecting: install id, schedule overrides, instance names.</summary>
/// <param name="InstallId">This install's id, or null when none or unreadable.</param>
/// <param name="ScheduleOverrides">Every schedule row, or null when unreadable: then every other registration counts
/// as having its long-query trace on.</param>
/// <param name="InstanceNames">Last-known <c>@@SERVERNAME</c> by registration id. A registration with none matches no
/// instance, so a session is never left in place for it.</param>
/// <param name="Note">Why the id is not known, when it is not.</param>
internal sealed record XeCleanupStoreFacts(
    string? InstallId,
    IReadOnlyList<ScheduleOverride>? ScheduleOverrides = null,
    IReadOnlyDictionary<int, string>? InstanceNames = null,
    string? Note = null)
{
    /// <summary>A store that holds no install id and nothing else the verb reads.</summary>
    public static XeCleanupStoreFacts NoId { get; } = new(InstallId: null);
}

/// <summary>
/// The seam between the cleanup verb's decisions and the SQL Server it runs against, so the whole verb is testable
/// without one (#4732). The real implementation is <see cref="SqlServerXeSessionCleanupTarget"/>.
/// </summary>
public interface IXeSessionCleanupTarget
{
    /// <summary>Which of Darling's sessions exist on the target. Throws when the target itself cannot be searched; a
    /// monitored place inside it that cannot be searched comes back as a <see cref="XeSessionSearch.Problems"/> entry instead,
    /// and an excluded database that cannot be searched for the long-query session as a <see cref="XeSessionSearch.Notes"/>
    /// entry.</summary>
    Task<XeSessionSearch> FindSessionsAsync(CancellationToken cancellationToken);

    /// <summary>Runs one planned drop. Throws when the server refuses it.</summary>
    Task DropAsync(XeSessionDrop drop, CancellationToken cancellationToken);
}

/// <summary>
/// The <c>--drop-xe-sessions</c> verb (#4732, #4961): drops the Extended Events sessions Darling can leave on a server
/// and lists other installs' sessions for the operator. It covers what server removal could not drop, and the shared
/// sessions the service never drops because Lite and other services use those names.
/// <para>Only Darling's own names, never one from input: <see cref="DropStatement"/> refuses others and
/// <see cref="PlanDrops"/> rewrites a match to the constant. It and <see cref="GuardedDropScript"/> are pure.</para>
/// </summary>
public static class DarlingXeSessionCleanup
{
    /// <summary>The sessions this verb may drop, in the order it reports and drops them. The find queries, the drop
    /// statements, the <c>--print-sql</c> script and the help text are all built from this one list.</summary>
    public static IReadOnlyList<string> SessionNames { get; } = new[]
    {
        DeadlocksCollector.XeSessionName,
        BlockedProcessReportCollector.XeSessionName,
        AlwaysOnXeSessions.AttentionXeSessionName,
        /* The legacy long-query name, on purpose (#4961): this verb finds and drops the session that older versions made and
           every install shared. An install now makes its own session, named from its id, and this list does not name it yet. */
        LongQueryCompletionsCollector.LegacyXeSessionName,
    };

    /// <summary>
    /// This install's own sessions (#4961), made by the builders the collectors use. Empty when
    /// <paramref name="installId"/> is not an install id.
    /// </summary>
    public static IReadOnlyList<string> InstallSessionNames(string? installId)
    {
        if (!InstallId.IsValid(installId))
        {
            return Array.Empty<string>();
        }

        return new[]
        {
            LongQueryCompletionsCollector.XeSessionNameFor(LongQueryCompletionsCollector.DarlingProduct, installId),
            AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, installId, AlwaysOnXeSessionKind.Deadlock),
            AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, installId, AlwaysOnXeSessionKind.BlockedProcess),
            AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, installId, AlwaysOnXeSessionKind.Attention),
            AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, installId, AlwaysOnXeSessionKind.AgentActivity),
            SchemaChangesXeSession.NameFor(installId),
        };
    }

    /// <summary>The sessions the verb may drop for an install: <see cref="SessionNames"/> (the two shared names and the old
    /// shared long-query name), then <see cref="InstallSessionNames"/>. The one allow-list: <see cref="DropStatement"/>, the
    /// plan and the find text all read it.</summary>
    public static IReadOnlyList<string> NamesToDrop(string? installId) => SessionNames.Concat(InstallSessionNames(installId)).ToList();

    /* The per-install shapes, cut from the shared names so no second spelling exists: PerformanceMonitor_{product}_{id}_{suffix}
       becomes a LIKE pattern with the underscores escaped. The shared names and the old shared long-query name carry no middle
       segment, so none of them matches. */
    private const string SharedNamePrefix = "PerformanceMonitor_";

    private static string PerInstallPattern(string sharedName) =>
        "PerformanceMonitor[_]%[_]" + sharedName.Substring(SharedNamePrefix.Length);

    /* The schema-changes session (#7643) has no shared name, so its shape is cut from its suffix. */
    private static readonly string SchemaChangesPattern = "PerformanceMonitor[_]%[_]" + SchemaChangesXeSession.SessionSuffix.Substring(1);

    /* The agent activity session (#14086) has no shared name either, and its kind is its suffix. */
    private const string AgentActivityPattern = "PerformanceMonitor[_]%[_]" + nameof(AlwaysOnXeSessionKind.AgentActivity);

    /// <summary>The LIKE pattern of every per-install session, for the find query and the printed script.</summary>
    private static readonly IReadOnlyList<string> PerInstallPatterns =
    [
        PerInstallPattern(LongQueryCompletionsCollector.LegacyXeSessionName),
        PerInstallPattern(DeadlocksCollector.XeSessionName),
        PerInstallPattern(BlockedProcessReportCollector.XeSessionName),
        PerInstallPattern(AlwaysOnXeSessions.AttentionXeSessionName),
        AgentActivityPattern,
        SchemaChangesPattern,
    ];

    /// <summary>
    /// True when <paramref name="name"/> is the exact shape of another install's session
    /// (<c>PerformanceMonitor_{Lite|Darling}_{id}_</c> plus a known suffix) and not one of this install's own. False for every
    /// name when <paramref name="installId"/> is not an id. The exact shape, not the LIKE match, decides, so a name is never
    /// printed into a statement unless it is the product, a hex id and a fixed suffix.
    /// </summary>
    public static bool IsOtherInstallSessionName(string? name, string? installId)
    {
        if (name is null || !InstallId.IsValid(installId))
        {
            return false;
        }

        var shaped = LongQueryCompletionsCollector.IsInstallSessionName(name)
            || AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.Deadlock)
            || AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.BlockedProcess)
            || AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.Attention)
            || AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.AgentActivity)
            || SchemaChangesXeSession.IsInstallSessionName(name);
        return shaped && !InstallSessionNames(installId).Contains(name, StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>
    /// The query that lists the sessions of every install in the catalog of <paramref name="scope"/>. The caller drops this
    /// install's own names from the result (<see cref="IsOtherInstallSessionName"/>). The patterns are fixed text, never input.
    /// </summary>
    internal static string ComposeFindOthersSql(XeSessionScope scope)
    {
        var (catalogView, alias) = scope switch
        {
            XeSessionScope.Server => ("sys.server_event_sessions", "ses"),
            XeSessionScope.Database => ("sys.database_event_sessions", "des"),
            _ => throw new ArgumentOutOfRangeException(nameof(scope)),
        };


        var conditions = string.Join(Environment.NewLine + "OR ", PerInstallPatterns.Select(pattern => $"{alias}.name LIKE N'{pattern}'"));
        return $@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    {alias}.name
FROM {catalogView} AS {alias}
WHERE {conditions};";
    }

    /// <summary>The line above the sessions of other installs the verb lists. It says the verb never drops them.</summary>
    public const string OtherInstallsHeading =
        "Sessions of other installs on this server. This verb lists them and never drops them. "
        + "Run a statement below only when that install no longer monitors this server:";

    /// <summary>What the verb says when the store holds no install id: it leaves every session named for an install alone.</summary>
    public const string NoInstallIdNote =
        "The store has no install id yet, so this run leaves alone every session named for an install. "
        + "The service makes the id when it starts.";

    /// <summary>The guarded DROP of one session as lines of text: an <c>IF EXISTS</c> against the catalog of its scope around the
    /// DROP. The caller has already limited the name to one it may print (<see cref="DropStatement"/>'s list, or
    /// <see cref="IsOtherInstallSessionName"/>).</summary>
    internal static IReadOnlyList<string> GuardedDropLines(string name, XeSessionScope scope)
    {
        var (catalogView, alias) = scope switch
        {
            XeSessionScope.Server => ("sys.server_event_sessions", "ses"),
            XeSessionScope.Database => ("sys.database_event_sessions", "des"),
            _ => throw new ArgumentOutOfRangeException(nameof(scope)),
        };

        return new[]
        {
            "IF EXISTS",
            "(",
            "    SELECT",
            "        1/0",
            $"    FROM {catalogView} AS {alias}",
            $"    WHERE {alias}.name = N'{name.Replace("'", "''", StringComparison.Ordinal)}'",
            ")",
            "BEGIN",
            "    " + ComposeDropStatement(name, scope),
            "END;",
        };
    }

    /// <summary>The names as one phrase for console and help text: <c>A, B and C</c>.</summary>
    public static string SessionNamesPhrase() => JoinAsPhrase(SessionNames);

    /// <summary><c>A, B and C</c>; a single item stands alone.</summary>
    private static string JoinAsPhrase(IReadOnlyList<string> items) =>
        items.Count < 2
            ? string.Join(string.Empty, items)
            : string.Join(", ", items.Take(items.Count - 1)) + " and " + items[^1];

    /// <summary>
    /// The one warning both modes print, without its prefix. Lite, a Darling service and the deprecated Full Dashboard
    /// installer (<c>install/22_collect_blocked_processes.sql</c>, <c>install/24_collect_deadlock_xml.sql</c>) each create a
    /// missing session again. Only Lite and Darling create the long-query completion session (#4732).
    /// </summary>
    public const string SharedNamesWarning =
        "a Lite app, a deprecated Full Dashboard install or another Darling service that still monitors this server uses "
        + "the same session names and creates a missing session again (Lite on its next collection cycle, the Dashboard on "
        + "its next collection run, Darling on its next connect to the server or, for the long query completions session, "
        + "within an hour; the long query completions session only where that collector is turned on, and never by the "
        + "Dashboard), "
        + "so run this only once nothing else monitors it.";

    /// <summary>What each session captures, in the words the note after a drop uses. A name with no entry reads as itself, so
    /// a session added to <see cref="SessionNames"/> is never left out of the note.</summary>
    private static string? CapturePhrase(string name) =>
        name == DeadlocksCollector.XeSessionName || AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.Deadlock) ? "deadlocks"
        : name == BlockedProcessReportCollector.XeSessionName || AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.BlockedProcess) ? "blocked processes"
        : name == AlwaysOnXeSessions.AttentionXeSessionName || AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.Attention) ? "client timeouts"
        : AlwaysOnXeSessions.IsOwnName(name, AlwaysOnXeSessionKind.AgentActivity) ? "agent activity"
        : name == LongQueryCompletionsCollector.LegacyXeSessionName || LongQueryCompletionsCollector.IsInstallSessionName(name) ? "long query completions"
        : SchemaChangesXeSession.IsInstallSessionName(name) ? "schema changes"
        : null;

    /// <summary>
    /// The line a run that dropped at least one session prints after its results, or null when nothing was dropped (#4732).
    /// A dropped session is created again only when the service next connects, so until then it captures nothing. The note is
    /// read from the dropped sessions, so it never claims a capture whose session is still there.
    /// </summary>
    internal static string? CaptureStopsNote(IEnumerable<ExistingXeSession> dropped)
    {
        ArgumentNullException.ThrowIfNull(dropped);

        var order = new[] { "deadlocks", "blocked processes", "client timeouts", "long query completions", "schema changes" };
        var captures = dropped
            .Select(d => CapturePhrase(d.Name))
            .OfType<string>()
            .Distinct(StringComparer.Ordinal)
            .OrderBy(phrase => Array.IndexOf(order, phrase))
            .ToList();
        return captures.Count == 0
            ? null
            : "NOTE: capture of " + JoinAsPhrase(captures) + " on that server stops until this service reconnects to it, so remove the server next.";
    }

    /// <summary>Server-scoped sessions of Darling's names, composed by <see cref="ComposeFindSql"/> so the search can never look
    /// for fewer names than the plan accepts (#4732). It reads <see cref="SessionNames"/> during static initialization, so that
    /// property stays declared above it.</summary>
    internal static readonly string FindServerSessionsSql = ComposeFindSql(XeSessionScope.Server, SessionNames);

    /// <summary>Database-scoped sessions of Darling's names, read inside one Azure SQL Database database. Composed as
    /// <see cref="FindServerSessionsSql"/> is.</summary>
    internal static readonly string FindDatabaseSessionsSql = ComposeFindSql(XeSessionScope.Database, SessionNames);

    /// <summary>
    /// The query that lists which of <paramref name="names"/> exist as Extended Events sessions in the catalog of
    /// <paramref name="scope"/>. The names are the caller's constants, never input. Quotes in them are doubled anyway, a guard
    /// against a future rename. Every cleanup target composes through here, so tests run the text the product sends (#4732).
    /// </summary>
    internal static string ComposeFindSql(XeSessionScope scope, IReadOnlyList<string> names)
    {
        ArgumentNullException.ThrowIfNull(names);

        var (catalogView, alias) = scope switch
        {
            XeSessionScope.Server => ("sys.server_event_sessions", "ses"),
            XeSessionScope.Database => ("sys.database_event_sessions", "des"),
            _ => throw new ArgumentOutOfRangeException(nameof(scope)),
        };

        /* N'a', N'b', N'c': the names as Unicode string literals for the IN list. */
        var literals = string.Join(", ", names.Select(n => "N'" + n.Replace("'", "''", StringComparison.Ordinal) + "'"));
        return $@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorDarling */
    {alias}.name
FROM {catalogView} AS {alias}
WHERE {alias}.name IN ({literals});";
    }

    /// <summary>Brackets an identifier, doubling any closing bracket. Darling's names contain none, so this is a guard
    /// against a future rename, not a path input takes.</summary>
    internal static string BracketQuote(string identifier) => "[" + identifier.Replace("]", "]]", StringComparison.Ordinal) + "]";

    /// <summary>
    /// <c>DROP EVENT SESSION [name] ON SERVER;</c> or <c>... ON DATABASE;</c> for one of <see cref="SessionNames"/>.
    /// Throws <see cref="ArgumentException"/> for any other name, which is the whole of the "never a name from input" rule.
    /// </summary>
    public static string DropStatement(string sessionName, XeSessionScope scope, string? installId = null)
    {
        var canonical = Canonical(sessionName, installId)
            ?? throw new ArgumentException("Only Darling's own session names can be dropped by this verb.", nameof(sessionName));
        if (!string.Equals(canonical, sessionName, StringComparison.Ordinal))
        {
            throw new ArgumentException("The session name is not spelled exactly as Darling creates it.", nameof(sessionName));
        }

        return ComposeDropStatement(canonical, scope);
    }

    /// <summary>
    /// The STOP of one session in a database, for a session on a read-only replica (#4961). Run state is per replica, so a
    /// registration with read-only intent stops the session over its own connection and then drops it over one without the
    /// intent. It throws <see cref="ArgumentException"/> for any name <see cref="DropStatement"/> refuses. It is guarded on
    /// <c>sys.dm_xe_database_sessions</c>, so a replica where the session does not run is a no-op.
    /// </summary>
    public static string StopStatement(string sessionName, string? installId = null)
    {
        var canonical = Canonical(sessionName, installId)
            ?? throw new ArgumentException("Only Darling's own session names can be stopped by this verb.", nameof(sessionName));
        if (!string.Equals(canonical, sessionName, StringComparison.Ordinal))
        {
            throw new ArgumentException("The session name is not spelled exactly as Darling creates it.", nameof(sessionName));
        }

        return ComposeStopStatement(canonical);
    }

    /// <summary>
    /// The STOP for a name the caller has already limited to a list it owns, as <see cref="ComposeDropStatement"/> is for the
    /// drop. The two shared names have no builder, so they get the long-query builder's guard around one STOP.
    /// </summary>
    internal static string ComposeStopStatement(string sessionName)
    {
        if (string.Equals(sessionName, LongQueryCompletionsCollector.LegacyXeSessionName, StringComparison.Ordinal)
            || LongQueryCompletionsCollector.IsInstallSessionName(sessionName))
        {
            return LongQueryCompletionsCollector.BuildStopSessionSql(sessionName);
        }

        if (SchemaChangesXeSession.IsInstallSessionName(sessionName))
        {
            return SchemaChangesXeSession.BuildStopSql(sessionName);
        }

        foreach (var kind in new[] { AlwaysOnXeSessionKind.Deadlock, AlwaysOnXeSessionKind.BlockedProcess, AlwaysOnXeSessionKind.Attention })
        {
            if (AlwaysOnXeSessions.IsOwnName(sessionName, kind))
            {
                return AlwaysOnXeSessions.BuildAzureStopSql(kind, sessionName);
            }
        }

        return $@"
IF EXISTS
(
    SELECT
        1/0
    FROM sys.dm_xe_database_sessions
    WHERE name = N'{sessionName.Replace("'", "''", StringComparison.Ordinal)}'
)
BEGIN
    ALTER EVENT SESSION {BracketQuote(sessionName)} ON DATABASE STATE = STOP;
END;";
    }

    /// <summary>
    /// <c>DROP EVENT SESSION [name] ON SERVER;</c> or <c>... ON DATABASE;</c>, with no check on the name: the caller has
    /// already limited it. The plan and every cleanup target compose here, so tests drop with the product's text (#4732).
    /// </summary>
    internal static string ComposeDropStatement(string sessionName, XeSessionScope scope) => scope switch
    {
        XeSessionScope.Server => $"DROP EVENT SESSION {BracketQuote(sessionName)} ON SERVER;",
        XeSessionScope.Database => $"DROP EVENT SESSION {BracketQuote(sessionName)} ON DATABASE;",
        _ => throw new ArgumentOutOfRangeException(nameof(scope)),
    };

    /// <summary>The constant spelling of <paramref name="name"/> when it is one of <see cref="NamesToDrop"/>, else null.</summary>
    private static string? Canonical(string? name, string? installId) =>
        NamesToDrop(installId).FirstOrDefault(n => string.Equals(n, name, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// The drops for the sessions that were found. Anything not in <see cref="SessionNames"/> is ignored. A name that differs
    /// from the constant only by case is planned under the constant. The order is server scope, then databases by name, then
    /// the order of <see cref="SessionNames"/>. Duplicates collapse.
    /// </summary>
    public static IReadOnlyList<XeSessionDrop> PlanDrops(IEnumerable<ExistingXeSession> existing, string? installId = null)
    {
        ArgumentNullException.ThrowIfNull(existing);

        var planned = new List<ExistingXeSession>();
        foreach (var session in existing)
        {
            var canonical = Canonical(session.Name, installId);
            if (canonical is null)
            {
                continue;
            }

            if (session.Scope == XeSessionScope.Database && string.IsNullOrWhiteSpace(session.Database))
            {
                throw new ArgumentException("A database-scoped session needs the database it was found in.", nameof(existing));
            }

            var database = session.Scope == XeSessionScope.Database ? session.Database : null;
            var candidate = new ExistingXeSession(canonical, session.Scope, database);
            if (!planned.Any(p => p.Scope == candidate.Scope
                    && p.Name == candidate.Name
                    && string.Equals(p.Database, candidate.Database, StringComparison.OrdinalIgnoreCase)))
            {
                planned.Add(candidate);
            }
        }

        return planned
            .OrderBy(p => p.Scope)
            .ThenBy(p => p.Database, StringComparer.OrdinalIgnoreCase)
            .ThenBy(p => SessionIndex(p.Name, installId))
            .Select(p => new XeSessionDrop(p, installId))
            .ToList();
    }

    private static int SessionIndex(string canonicalName, string? installId)
    {
        var names = NamesToDrop(installId);
        for (var i = 0; i < names.Count; i++)
        {
            if (names[i] == canonicalName)
            {
                return i;
            }
        }

        return names.Count;
    }

    /// <summary>How one found or dropped session reads on the console.</summary>
    public static string Describe(ExistingXeSession session) =>
        session.Scope == XeSessionScope.Server
            ? $"{session.Name} (server scope)"
            : $"{session.Name} (database scope, in database {session.Database})";

    /// <summary>
    /// The <c>--print-sql</c> script: no connection, no input. Every DROP sits behind an <c>IF EXISTS</c> against the catalog
    /// view of its scope, so a second run changes nothing. Part 1 is the server scope. Part 2 is the database scope, run in each
    /// monitored database on Azure SQL Database, where <c>sys.server_event_sessions</c> does not exist.
    /// </summary>
    public static string GuardedDropScript()
    {
        var lines = new List<string>
        {
            "-- PerformanceMonitor Darling: drop the Extended Events sessions Darling creates on a monitored server.",
            "-- WARNING: " + SharedNamesWarning,
            "--",
            "-- Part 1 of 2 - run once on the SQL Server instance (on-premises, Managed Instance, AWS RDS).",
        };

        foreach (var name in SessionNames)
        {
            lines.AddRange(GuardedDropLines(DropStatementName(name, XeSessionScope.Server), XeSessionScope.Server));
            lines.Add(string.Empty);
        }

        lines.AddRange(PerInstallListing(XeSessionScope.Server));
        lines.Add(string.Empty);

        lines.Add("-- Part 2 of 2 - run inside EACH monitored database on Azure SQL Database (a database-scoped session lives in its own database, never in master).");

        foreach (var name in SessionNames)
        {
            lines.AddRange(GuardedDropLines(DropStatementName(name, XeSessionScope.Database), XeSessionScope.Database));
            lines.Add(string.Empty);
        }

        lines.AddRange(PerInstallListing(XeSessionScope.Database));
        lines.Add(string.Empty);

        return string.Join(Environment.NewLine, lines);
    }

    /// <summary>A name the allow-list accepts, returned as it was given: the script prints a name only after
    /// <see cref="DropStatement"/> has accepted it.</summary>
    private static string DropStatementName(string name, XeSessionScope scope)
    {
        _ = DropStatement(name, scope);
        return name;
    }

    /// <summary>
    /// The script's part for sessions named for an install: a query that lists each in the catalog of <paramref name="scope"/>
    /// with its DROP statement as a column. The script cannot know this install's id, so the operator reads it from the store.
    /// </summary>
    private static IEnumerable<string> PerInstallListing(XeSessionScope scope)
    {
        var (catalogView, alias, on) = scope == XeSessionScope.Server
            ? ("sys.server_event_sessions", "ses", "SERVER")
            : ("sys.database_event_sessions", "des", "DATABASE");

        yield return "-- Sessions named for an install (" + (scope == XeSessionScope.Server ? "server scope" : "database scope") + "): the query lists each one with its DROP statement.";
        yield return "-- This install's sessions carry this install's id (the install_id column of config.config_install_id in the Darling store): run those statements.";
        yield return "-- A session with another id belongs to another install: run its statement only when that install no longer monitors this server.";
        yield return "SELECT";
        yield return $"    {alias}.name,";
        yield return $"    N'DROP EVENT SESSION ' + QUOTENAME({alias}.name) + N' ON {on};' AS drop_statement";
        yield return $"FROM {catalogView} AS {alias}";
        for (var i = 0; i < PerInstallPatterns.Count; i++)
        {
            yield return (i == 0 ? "WHERE " : "OR ") + $"{alias}.name LIKE N'{PerInstallPatterns[i]}'";
        }

        yield return $"ORDER BY {alias}.name;";
    }

    /// <summary>
    /// The connected half of the verb: find, warn about shared names BEFORE any drop, drop unless
    /// <paramref name="dryRun"/>, and print what stops. A failed search or drop returns
    /// <see cref="DarlingCliCommands.DropXeSessionsExitCode.TargetUnavailable"/>, and a refused drop does not stop the
    /// rest.
    /// </summary>
    internal static async Task<int> RunAsync(
        string serverLabel,
        bool dryRun,
        IXeSessionCleanupTarget target,
        TextWriter output,
        TextWriter error,
        CancellationToken cancellationToken,
        string? installId = null)
    {
        XeSessionSearch search;
        try
        {
            search = await target.FindSessionsAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not search '{serverLabel}' for Extended Events sessions: {ex.Message}");
            error.WriteLine(PrintSqlHint);
            return DarlingCliCommands.DropXeSessionsExitCode.TargetUnavailable;
        }

        var exitCode = DarlingCliCommands.DropXeSessionsExitCode.Success;
        foreach (var problem in search.Problems)
        {
            error.WriteLine(problem);
            exitCode = DarlingCliCommands.DropXeSessionsExitCode.TargetUnavailable;
        }

        /* A note is not a failure: it names an excluded database the search opened only for the long-query session and could not
           open, which the verb never searched before that session was added to the search. Exit code untouched. */
        foreach (var note in search.Notes)
        {
            error.WriteLine(note);
        }

        if (!InstallId.IsValid(installId))
        {
            output.WriteLine(NoInstallIdNote);
        }

        var drops = PlanDrops(search.Sessions, installId);
        if (drops.Count == 0)
        {
            /* "In the places searched": a database that could not be searched (a Problems entry, exit 2, or a note) may hold a session. */
            output.WriteLine($"No Darling Extended Events sessions ({string.Join(", ", NamesToDrop(installId))}) were found on '{serverLabel}'; nothing to drop in the places searched.");
        }

        /* Before the first drop: the warning says other installs recreate a shared session, which the operator needs to know
           before the sessions are gone, not after. */
        output.WriteLine("WARNING: " + SharedNamesWarning);

        var dropped = new List<ExistingXeSession>();
        foreach (var drop in drops)
        {
            cancellationToken.ThrowIfCancellationRequested();
            output.WriteLine($"  Found {Describe(drop.Session)}");

            if (dryRun)
            {
                output.WriteLine($"  [WOULD DROP] {drop.Statement}");
                continue;
            }

            try
            {
                await target.DropAsync(drop, cancellationToken);
                dropped.Add(drop.Session);
                output.WriteLine($"  [DROPPED] {Describe(drop.Session)}");
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"  [FAILED] {Describe(drop.Session)}: {ex.Message}");
                exitCode = DarlingCliCommands.DropXeSessionsExitCode.TargetUnavailable;
            }
        }

        if (dryRun && drops.Count > 0)
        {
            output.WriteLine("Dry run: nothing was dropped.");
        }

        /* Another install's sessions are text for the operator: listed with a guarded statement, never handed to the target. */
        var others = search.Others
            .Where(other => IsOtherInstallSessionName(other.Name, installId)
                && (other.Scope == XeSessionScope.Server || !string.IsNullOrWhiteSpace(other.Database)))
            .DistinctBy(other => (other.Scope, other.Name, Database: other.Database?.ToUpperInvariant()))
            .OrderBy(other => other.Scope)
            .ThenBy(other => other.Database, StringComparer.OrdinalIgnoreCase)
            .ThenBy(other => other.Name, StringComparer.Ordinal)
            .ToList();
        if (others.Count > 0)
        {
            output.WriteLine();
            output.WriteLine(OtherInstallsHeading);
            foreach (var other in others)
            {
                output.WriteLine($"  {Describe(other)}");
                foreach (var line in GuardedDropLines(other.Name, other.Scope))
                {
                    output.WriteLine("    " + line);
                }
            }
        }

        if (CaptureStopsNote(dropped) is { } captureStops)
        {
            output.WriteLine();
            output.WriteLine(captureStops);
        }

        return exitCode;
    }

    /// <summary>What to do when the server cannot be reached from where the verb runs.</summary>
    internal const string PrintSqlHint =
        "If the server cannot be reached from this machine, run --drop-xe-sessions --print-sql to print the DROP statements and run them where it can.";
}

/// <summary>
/// <see cref="IXeSessionCleanupTarget"/> over SQL Server (#4732). Azure SQL Database skips master, which cannot host a
/// session. The long-query session is searched in every online database, except one monitored as its own server or
/// kept by another registration (<see cref="PlanAzureSearch"/>). An unopenable database is a problem only when
/// monitored.
/// </summary>
internal sealed class SqlServerXeSessionCleanupTarget : IXeSessionCleanupTarget
{
    private const int CommandTimeoutSeconds = 60;

    private readonly ServerRuntime _server;

    private readonly string[] _sessionNames;

    private readonly IReadOnlyList<MonitoredServer> _registry;

    private readonly string? _installId;

    private readonly IReadOnlyList<ScheduleOverride>? _scheduleOverrides;

    private readonly IReadOnlyDictionary<int, string>? _instanceNames;

    /// <param name="server">The connected server.</param>
    /// <param name="sessionNames">Names to search and drop. Product callers pass null (<see
    /// cref="DarlingXeSessionCleanup.SessionNames"/>). The live test passes a test-only name (#4732).</param>
    /// <param name="registry">Monitored servers, to tell which Azure databases belong to another registration.</param>
    /// <param name="facts">Store facts: the install id adds this install's session names and lists other installs'.</param>
    internal SqlServerXeSessionCleanupTarget(
        ServerRuntime server,
        IReadOnlyList<string>? sessionNames = null,
        IReadOnlyList<MonitoredServer>? registry = null,
        XeCleanupStoreFacts? facts = null)
    {
        _server = server ?? throw new ArgumentNullException(nameof(server));
        _registry = registry ?? Array.Empty<MonitoredServer>();
        _installId = sessionNames is null && InstallId.IsValid(facts?.InstallId) ? facts!.InstallId : null;
        _scheduleOverrides = facts?.ScheduleOverrides;
        _instanceNames = facts?.InstanceNames;
        _sessionNames = (sessionNames ?? DarlingXeSessionCleanup.NamesToDrop(_installId)).ToArray();
        if (_sessionNames.Length == 0 || _sessionNames.Any(string.IsNullOrWhiteSpace))
        {
            throw new ArgumentException("A cleanup target needs at least one session name, and none of them blank.", nameof(sessionNames));
        }

        FindServerSql = DarlingXeSessionCleanup.ComposeFindSql(XeSessionScope.Server, _sessionNames);
        FindDatabaseSql = DarlingXeSessionCleanup.ComposeFindSql(XeSessionScope.Database, _sessionNames);
        if (_installId is not null)
        {
            FindOthersServerSql = DarlingXeSessionCleanup.ComposeFindOthersSql(XeSessionScope.Server);
            FindOthersDatabaseSql = DarlingXeSessionCleanup.ComposeFindOthersSql(XeSessionScope.Database);
        }
    }

    /// <summary>The query that lists the sessions of every install on a server that has server-scoped sessions. Null when the
    /// target has no install id: it then lists none.</summary>
    internal string? FindOthersServerSql { get; }

    /// <summary>The same query in each database on Azure SQL Database. Null when the target has no install id.</summary>
    internal string? FindOthersDatabaseSql { get; }

    /// <summary>Whether a session of this name is a long-query session: the old shared one or an install's own. Both are searched
    /// for in the same databases, which are not the deadlock and blocked-process sessions'.</summary>
    internal static bool IsLongQuerySession(string sessionName) =>
        string.Equals(sessionName, LongQueryCompletionsCollector.LegacyXeSessionName, StringComparison.OrdinalIgnoreCase)
        || LongQueryCompletionsCollector.IsInstallSessionName(sessionName);

    /// <summary>The query <see cref="FindSessionsAsync"/> runs on a server that has server-scoped sessions.</summary>
    internal string FindServerSql { get; }

    /// <summary>The query <see cref="FindSessionsAsync"/> runs in each database on Azure SQL Database.</summary>
    internal string FindDatabaseSql { get; }

    /// <summary>The DROP for one found session, and the only text <see cref="DropAsync"/> sends. It is refused unless the name
    /// is one of the names this target was given, spelled exactly; otherwise it is the statement
    /// <see cref="DarlingXeSessionCleanup.ComposeDropStatement"/> builds, which is also what the plan's
    /// <see cref="XeSessionDrop.Statement"/> is for Darling's own names.</summary>
    internal string StatementFor(XeSessionDrop drop)
    {
        ArgumentNullException.ThrowIfNull(drop);

        var session = drop.Session;
        if (!_sessionNames.Contains(session.Name, StringComparer.Ordinal))
        {
            throw new ArgumentException("Only the session names this target was given can be dropped by it.", nameof(drop));
        }

        return DarlingXeSessionCleanup.ComposeDropStatement(session.Name, session.Scope);
    }

    /// <summary>
    /// Where a search of an Azure SQL Database server looks, and which sessions it reports in each database.
    /// </summary>
    /// <param name="AlwaysOnDatabases">The databases searched for every session but the long-query one: the registration's
    /// monitored databases.</param>
    /// <param name="LongQueryDatabases">The databases searched for the long-query session.</param>
    internal sealed record AzureSearchPlan(IReadOnlyList<string> AlwaysOnDatabases, IReadOnlyList<string> LongQueryDatabases)
    {
        /// <summary>Every database the search opens, once, in order.</summary>
        public IReadOnlyList<string> Visited { get; } =
            AlwaysOnDatabases.Concat(LongQueryDatabases).Distinct(StringComparer.OrdinalIgnoreCase).ToList();

        /// <summary>Whether a session of this name, found in this database, belongs in the result.</summary>
        public bool Reports(string database, string sessionName) =>
            (IsLongQuerySession(sessionName)
                ? LongQueryDatabases
                : AlwaysOnDatabases).Contains(database, StringComparer.OrdinalIgnoreCase);

        /// <summary>
        /// The sentence for a database the search could not open, and whether it fails the run. A monitored database that cannot
        /// be opened is a problem (<see cref="XeSessionSearch.Problems"/>). A database only in <see cref="LongQueryDatabases"/> is
        /// excluded from monitoring, so a failure to open it is a note (<see cref="XeSessionSearch.Notes"/>).
        /// </summary>
        public (string Text, bool IsProblem) Unsearched(string database, string reason) =>
            AlwaysOnDatabases.Contains(database, StringComparer.OrdinalIgnoreCase)
                ? ($"Could not search database {database} for Extended Events sessions: {reason}", true)
                : ($"Database {database} is excluded from monitoring and could not be searched for the long-query completion session ({reason}), so a {LongQueryCompletionsCollector.LegacyXeSessionName} session left there needs a manual drop.", false);
    }

    /// <summary>
    /// The databases the search visits. <paramref name="monitored"/> is the registration's monitored databases;
    /// <paramref name="every"/> is every online database, with no exclusions.
    /// </summary>
    internal AzureSearchPlan PlanAzureSearch(IReadOnlyList<string> monitored, IReadOnlyList<string> every)
    {
        var alwaysOn = monitored.Where(database => !string.Equals(database, "master", StringComparison.OrdinalIgnoreCase)).ToList();
        if (!_sessionNames.Any(IsLongQuerySession))
        {
            return new AzureSearchPlan(alwaysOn, Array.Empty<string>());
        }

        /* The long-query session follows the worker's rule for a trace that is off (LongQueryTraceDatabases.Plan), the one
           the off-side reconcile applies: every listed database, the registration's exclusions not applied, because a session
           created before a database was excluded stays there. Never master, never a database monitored as its own server, and
           never a database where another registration of the logical server keeps the session (#4961). Another registration
           keeps it when its effective long-query setting is on, its own override or else the install's default, from the
           schedule rows the verb read (TraceOn). Its database scope is not read, so it counts as keeping the session in every
           database it does not exclude, which leaves more, never fewer. */
        var host = _server.Config.Host;
        var selfId = _server.ServerId.ToString(CultureInfo.InvariantCulture);
        var registrations = DarlingWorker.LongQueryTraceRegistrations(
            host, _registry, TraceOn, databaseScope: _ => Array.Empty<string>());
        var separatelyMonitored = AzureMasterScope.SeparatelyMonitoredDatabases(
            isAzureSqlDb: true, selfId, host, _server.Config.Database, DarlingWorker.LiveAlertTargets(_registry));
        var keptElsewhere = LongQueryTraceDatabases.KeptElsewhere(
            selfId, host, every, registrations, DarlingWorker.LongQueryTraceServerSeparatelyMonitored(host, _registry));

        var off = LongQueryTraceDatabases.Plan(enabled: false, every, Array.Empty<string>(), separatelyMonitored, keptElsewhere);
        return new AzureSearchPlan(alwaysOn, off.Drop);
    }

    /// <summary>
    /// Whether another registration's long-query trace is on, by its effective setting
    /// (<see cref="StoreConfigProvider.ResolveSchedule"/>). With no schedule rows read, every other registration counts as on.
    /// </summary>
    private bool TraceOn(int registrationId) =>
        _scheduleOverrides is null
        || StoreConfigProvider.ResolveSchedule(LongQueryCompletionsCollector.Instance.Name, registrationId, _scheduleOverrides).Enabled;

    /// <summary>
    /// The identity row of one registration, in the form the service's guard reads it (<see cref="ServerEpoch.LastKnownNameAsync"/>).
    /// No name is no row.
    /// </summary>
    private Task<Dictionary<string, string>> IdentityRowAsync(int registrationId, string carrier)
    {
        var state = new Dictionary<string, string>();
        if (_instanceNames is not null && _instanceNames.TryGetValue(registrationId, out var name))
        {
            state[ServerEpoch.IdentityStateKey] = ServerEpoch.Serialize(new ServerEpoch.Stamp(null, name));
        }

        return Task.FromResult(state);
    }

    /// <summary>
    /// The server-scope search (every engine but Azure SQL Database).
    /// <para>#4961: this install's long-query session is not dropped when another registration on the same instance has
    /// its trace on (<see cref="DarlingWorker.LongQueryTraceInstanceGuardFor"/>). An unknown name matches nothing. The
    /// shared sessions are never left.</para>
    /// </summary>
    internal async Task<XeSessionSearch> ServerScopeSearchAsync(IReadOnlyList<string> foundNames, IReadOnlyList<string> otherNames)
    {
        var found = foundNames.Select(name => new ExistingXeSession(name, XeSessionScope.Server)).ToList();
        var others = otherNames.Select(name => new ExistingXeSession(name, XeSessionScope.Server)).ToList();
        var notes = new List<string>();

        if (_installId is not null)
        {
            var ownLongQuery = LongQueryCompletionsCollector.XeSessionNameFor(LongQueryCompletionsCollector.DarlingProduct, _installId);
            var own = found.Find(session => string.Equals(session.Name, ownLongQuery, StringComparison.OrdinalIgnoreCase));

            /* Asked only when the session is there to drop, so a server without it reads no registry and no state. */
            if (own is not null && (await DarlingWorker.LongQueryTraceInstanceGuardFor(_server.ServerId, _registry, TraceOn, IdentityRowAsync)).Kept)
            {
                found.Remove(own);
                notes.Add($"Left in place: {DarlingXeSessionCleanup.Describe(own)}. Another registration of this install keeps it on the same instance.");
            }
        }

        return new XeSessionSearch(found, new List<string>()) { Others = others, Notes = notes };
    }

    public async Task<XeSessionSearch> FindSessionsAsync(CancellationToken cancellationToken)
    {
        if (!_server.Target.IsAzureSqlDb)
        {
            var problems = new List<string>();
            var foundNames = await ReadServerNamesAsync(FindServerSql, problems, cancellationToken);
            var otherNames = FindOthersServerSql is null
                ? new List<string>()
                : await ReadServerNamesAsync(FindOthersServerSql, problems, cancellationToken);
            return (await ServerScopeSearchAsync(foundNames, otherNames)) with { Problems = problems };
        }

        var monitored = await ListAzureDatabasesAsync(applyExclusions: true, cancellationToken);

        /* The second listing only where exclusions could make it differ, and only for a search that includes the long-query
           session. */
        var every = _server.Config.ExcludedDatabases.Count > 0
            && _sessionNames.Any(IsLongQuerySession)
                ? await ListAzureDatabasesAsync(applyExclusions: false, cancellationToken)
                : monitored;
        return await SearchAzureDatabasesAsync(
            PlanAzureSearch(monitored, every), NamesInDatabaseAsync, cancellationToken, FindOthersDatabaseSql is null ? null : OthersInDatabaseAsync);
    }

    /// <summary>
    /// The Azure SQL Database search over the plan's databases, with the read of one database passed in. A database that
    /// cannot be searched is filed by <see cref="AzureSearchPlan.Unsearched"/>.
    /// </summary>
    internal static async Task<XeSessionSearch> SearchAzureDatabasesAsync(
        AzureSearchPlan plan,
        Func<string, CancellationToken, Task<IReadOnlyList<string>>> namesInDatabase,
        CancellationToken cancellationToken,
        Func<string, CancellationToken, Task<IReadOnlyList<string>>>? othersInDatabase = null)
    {
        var found = new List<ExistingXeSession>();
        var problems = new List<string>();
        var notes = new List<string>();
        var others = new List<ExistingXeSession>();

        foreach (var database in plan.Visited)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                foreach (var name in await namesInDatabase(database, cancellationToken))
                {
                    if (plan.Reports(database, name))
                    {
                        found.Add(new ExistingXeSession(name, XeSessionScope.Database, database));
                    }
                }

                /* The sessions of other installs are listed from every database the search opened. */
                if (othersInDatabase is not null)
                {
                    foreach (var name in await othersInDatabase(database, cancellationToken))
                    {
                        others.Add(new ExistingXeSession(name, XeSessionScope.Database, database));
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var (text, isProblem) = plan.Unsearched(database, ex.Message);
                (isProblem ? problems : notes).Add(text);
            }
        }

        return new XeSessionSearch(found, problems) { Notes = notes, Others = others };
    }

    private async Task<IReadOnlyList<string>> NamesInDatabaseAsync(string database, CancellationToken cancellationToken)
    {
        using var connection = new SqlConnection(SqlServerTargetProvider.Instance.WithDatabase(_server.ConnectionString, database));
        await connection.OpenAsync(cancellationToken);
        return await ReadNamesAsync(connection, FindDatabaseSql, cancellationToken);
    }

    private async Task<IReadOnlyList<string>> OthersInDatabaseAsync(string database, CancellationToken cancellationToken)
    {
        using var connection = new SqlConnection(SqlServerTargetProvider.Instance.WithDatabase(_server.ConnectionString, database));
        await connection.OpenAsync(cancellationToken);
        return await ReadNamesAsync(connection, FindOthersDatabaseSql!, cancellationToken);
    }

    /// <summary>A test's stand-in for the connection a drop opens: called with the connection string it would open, it answers
    /// the database the drop's statements run through. Null in production, which opens a SQL connection.</summary>
    internal Func<string, CancellationToken, Task<IAlwaysOnXeDatabase>>? OpenDatabaseForTests { get; set; }

    /// <summary>The STOP that goes before the DROP of one found session over a registration with read-only intent (#4961). It
    /// is refused unless the name is one this target was given, as <see cref="StatementFor"/> is, and it is for a
    /// database-scoped session only, because only Azure SQL Database has read-only replicas.</summary>
    internal string StopStatementFor(XeSessionDrop drop)
    {
        ArgumentNullException.ThrowIfNull(drop);

        var session = drop.Session;
        if (session.Scope != XeSessionScope.Database)
        {
            throw new ArgumentException("Only a database-scoped session is stopped before it is dropped.", nameof(drop));
        }

        if (!_sessionNames.Contains(session.Name, StringComparer.Ordinal))
        {
            throw new ArgumentException("Only the session names this target was given can be stopped by it.", nameof(drop));
        }

        return DarlingXeSessionCleanup.ComposeStopStatement(session.Name);
    }

    /// <summary>
    /// Drops one found session. On Azure SQL Database a session cannot be dropped over a read-only connection. For a
    /// registration with read-only intent the session is stopped over its own connection when it runs there, then dropped over a
    /// connection with the intent forced off (#4961). A server-scoped
    /// schema-changes session is dropped without the intent, as it was made. Every other drop is one DROP over the target's own connection.
    /// </summary>
    public async Task DropAsync(XeSessionDrop drop, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(drop);

        /* Built before any connection opens, so a name this target may not drop is refused without touching the server. */
        var statement = StatementFor(drop);
        var connectionString = drop.Session.Scope == XeSessionScope.Database
            ? SqlServerTargetProvider.Instance.WithDatabase(_server.ConnectionString, drop.Session.Database!)
            : SchemaChangesXeSession.IsInstallSessionName(drop.Session.Name)
            ? DarlingXeSessions.WithoutReadOnlyIntent(_server.ConnectionString)
            : _server.ConnectionString;
        var readOnlyIntent = drop.Session.Scope == XeSessionScope.Database && DarlingXeSessions.HasReadOnlyIntent(connectionString);
        var stop = readOnlyIntent ? StopStatementFor(drop) : null;

        var own = await OpenDatabaseAsync(connectionString, cancellationToken);
        IAlwaysOnXeDatabase database = own;
        try
        {
            if (!readOnlyIntent)
            {
                await own.ExecuteAsync(statement, cancellationToken);
                return;
            }

            /* The services' own wrapper: reads and the stop go over the own connection, the drop over one without the intent. */
            database = DarlingAlwaysOnXeSessions.WithReadOnlyIntent(connectionString, own, OpenDatabaseForTests);
            /* Hyperscale limit (#4961): with several high-availability replicas, a read-only connection lands on one replica the app
               cannot choose, so this stop reaches only that one, and a copy of the session that runs on another replica is not stopped.
               Microsoft Learn describes no way to address one HA replica; it says the read-intent workload is "distributed arbitrarily
               across all available HA replicas": https://learn.microsoft.com/azure/azure-sql/database/service-tier-hyperscale-replicas#connect-to-an-ha-replica */
            if (await database.IsStartedAsync(drop.Session.Name, cancellationToken))
            {
                await database.ExecuteAsync(stop!, cancellationToken);
            }

            await database.ExecuteWithoutReadOnlyIntentAsync(statement, cancellationToken);
        }
        finally
        {
            (database as IDisposable)?.Dispose();
            if (!ReferenceEquals(database, own))
            {
                (own as IDisposable)?.Dispose();
            }
        }
    }

    private async Task<IAlwaysOnXeDatabase> OpenDatabaseAsync(string connectionString, CancellationToken cancellationToken)
    {
        if (OpenDatabaseForTests is { } open)
        {
            return await open(connectionString, cancellationToken);
        }

        var connection = new SqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }

        return new DarlingAlwaysOnXeSessions.Database(connection, ownsConnection: true);
    }

    /// <summary>A test's stand-in for one server-scoped search: the connection string it would open and its statement. Null in production.</summary>
    internal Func<string, string, CancellationToken, Task<List<string>>>? ReadServerNamesForTests { get; set; }

    /// <summary>
    /// One server-scoped search. A schema-changes session is made without the read-only intent, so behind a listener it is on
    /// another replica than the rest: its names come from a connection without the intent, the others from the registration's own.
    /// A failure without the intent is added to <paramref name="problems"/> once, and not tried again.
    /// </summary>
    private async Task<List<string>> ReadServerNamesAsync(string sql, List<string> problems, CancellationToken cancellationToken)
    {
        var names = await ReadServerNamesAsync(_server.ConnectionString, sql, cancellationToken);
        if (!DarlingXeSessions.HasReadOnlyIntent(_server.ConnectionString))
        {
            return names;
        }

        names.RemoveAll(SchemaChangesXeSession.IsInstallSessionName);
        if (problems.Count > 0)
        {
            return names;
        }

        try
        {
            var withoutIntent = await ReadServerNamesAsync(DarlingXeSessions.WithoutReadOnlyIntent(_server.ConnectionString), sql, cancellationToken);
            names.AddRange(withoutIntent.Where(SchemaChangesXeSession.IsInstallSessionName));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            problems.Add($"Could not search for the schema-changes Extended Events session over a connection without read-only intent: {ex.Message}");
        }

        return names;
    }

    private async Task<List<string>> ReadServerNamesAsync(string connectionString, string sql, CancellationToken cancellationToken)
    {
        if (ReadServerNamesForTests is { } read)
        {
            return await read(connectionString, sql, cancellationToken);
        }

        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        return await ReadNamesAsync(connection, sql, cancellationToken);
    }

    private static async Task<List<string>> ReadNamesAsync(SqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        var names = new List<string>();
        using var command = new SqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }

    /// <summary>
    /// Azure SQL Database's databases, by the runner's rule: a named database sweeps only itself (#2220), else master is
    /// enumerated. A master failure propagates, since there is no fallback.
    /// </summary>
    private async Task<IReadOnlyList<string>> ListAzureDatabasesAsync(bool applyExclusions, CancellationToken cancellationToken)
    {
        var own = AzureSweepScope.OwnDatabaseOrEmpty(new SqlConnectionStringBuilder(_server.ConnectionString).InitialCatalog);
        if (own.Count > 0)
        {
            return own;
        }

        var (masterConnectionString, query) = DarlingCollectorRunner.AzureDatabaseListPlan(_server, databaseScope: null, applyExclusions);

        var databases = new List<string>();
        using var connection = new SqlConnection(masterConnectionString);
        await connection.OpenAsync(cancellationToken);
        using var command = DarlingCollectorRunner.CreateCollectorCommand(query, connection, CommandTimeoutSeconds);
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            databases.Add(reader.GetString(0));
        }

        return databases;
    }
}
