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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Where the opt-in long-query trace keeps its Extended Events session on Azure SQL Database, where each database
/// holds its own session. Lite and Darling both plan every create and drop here.
/// <list type="bullet">
/// <item>Trace ON: create the session in each monitored database, and drop it from each listed database outside
/// that set, because the trace costs overhead.</item>
/// <item>Trace OFF: drop it from every listed database. That list has no exclusions and no database scope, so a session
/// created before a database was left out is removed too.</item>
/// <item>Both: never touch <c>master</c>, which cannot hold a database-scoped session, or a database monitored as its own
/// server (<c>AzureMasterScope.SeparatelyMonitoredDatabases</c>), whose own registration manages its session.</item>
/// <item>A drop also skips a database while another registration of the same logical server has the trace on there
/// (<see cref="KeptElsewhere"/>), whatever either registration's read-only intent. The session is one object per
/// database.</item>
/// <item>Where the session is the server's own, a drop skips it while another registration of the same instance has the
/// trace on (<see cref="KeptOnInstance"/>), for the trace turned off and for a removed server alike.</item>
/// </list>
/// The always-on deadlock and blocked-process sessions do not use this. They are created in every inventoried database
/// whatever the database scope, because they are cheap and the alerts read them.
/// </summary>
public static class LongQueryTraceDatabases
{
    /// <summary>
    /// Failed cleanup passes in a row, for one registration, before it stops retrying every cycle. Without a cap, a database
    /// that refuses the drop forever would repeat a warning every cycle. After the cap it retries every <see cref="RetryInterval"/>.
    /// </summary>
    public const int DropAttemptCap = 5;

    /// <summary>
    /// The wait between the attempts that follow the cap (<see cref="LongQueryTraceDropRetry"/>). Darling also re-runs
    /// the create side this often while the trace is on, so a session dropped from outside comes back.
    /// </summary>
    public static readonly TimeSpan RetryInterval = TimeSpan.FromHours(1);

    /* Characters no database name can contain, one for each level of a state key, so a key cannot read two ways:
       names within one list, the lists inside one co-owner, the co-owners, and the key's parts. */
    private const char NameSeparator = '\u001F';
    private const char ListSeparator = '\u001D';
    private const char CoOwnerSeparator = '\u001C';
    private const char PartSeparator = '\u001E';

    /// <summary>
    /// Whether a database can hold the trace's database-scoped session: every database but <c>master</c>. The plan, the
    /// check for where another registration keeps the session, and the long-query read all use this rule, so the read never
    /// opens a database the trace cannot create its session in (#4961).
    /// </summary>
    public static bool CanHoldSession(string database) =>
        !string.Equals(database, "master", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The error a read-only database answers <c>CREATE EVENT SESSION</c> with: "Failed to update database because the
    /// database is read-only". A registration that points straight at one, such as an Azure geo-secondary, lands there
    /// without read-only intent (#4961).
    /// </summary>
    public const int ReadOnlyDatabaseErrorNumber = 3906;

    /// <summary>
    /// Whether one of the errors a refused create carries is <see cref="ReadOnlyDatabaseErrorNumber"/>. Plain error
    /// numbers, because this project has no SqlClient: each app reads them off its own exception.
    /// </summary>
    public static bool IsReadOnlyDatabaseRefusal(IEnumerable<int> errorNumbers) =>
        errorNumbers.Any(number => number == ReadOnlyDatabaseErrorNumber);

    /// <summary>
    /// The error a replica answers <c>ALTER EVENT SESSION</c> with for a session whose definition it does not show yet: "Cannot
    /// alter the event session, because it does not exist or you do not have permission". A definition created over the
    /// primary reaches a read-only replica a moment later (#4961).
    /// </summary>
    public const int EventSessionNotVisibleErrorNumber = 15151;

    /// <summary>
    /// Whether one of the errors a refused start carries is <see cref="EventSessionNotVisibleErrorNumber"/>. Plain error
    /// numbers, like <see cref="IsReadOnlyDatabaseRefusal"/>.
    /// </summary>
    public static bool IsEventSessionNotVisible(IEnumerable<int> errorNumbers) =>
        errorNumbers.Any(number => number == EventSessionNotVisibleErrorNumber);

    /// <summary>
    /// The one message for a create that a read-only database refused: why it cannot work, and what to change. Both apps
    /// log it, so the two cannot word it apart. The refusal is not retried for <see cref="RetryInterval"/>.
    /// </summary>
    public static string ReadOnlyDatabaseMessage() =>
        "The long-query trace could not create its Extended Events session: the database this registration reaches is read-only "
        + $"(error {ReadOnlyDatabaseErrorNumber}), as an Azure geo-secondary is, and a read-only database cannot hold a session. "
        + "Register the primary database instead, or turn the long-query trace off for this registration.";

    /// <summary>The databases one reconcile creates the session in and drops it from.</summary>
    /// <param name="enabled">Whether the trace is on for this registration.</param>
    /// <param name="listedDatabases">Every online database the registration can see, with no exclusions and no
    /// database scope. For a registration that names a database, that database alone.</param>
    /// <param name="monitoredDatabases">The databases the registration monitors: the listed ones minus its
    /// exclusions and, in Darling, narrowed by the trace's database scope. Read only while the trace is on.</param>
    /// <param name="separatelyMonitoredDatabases">The databases monitored as their own servers.</param>
    /// <param name="keptElsewhere">The databases where another registration keeps the session
    /// (<see cref="KeptElsewhere"/>). Applied to the drops only: a create never removes anything.</param>
    public static LongQueryTracePlan Plan(
        bool enabled,
        IEnumerable<string> listedDatabases,
        IEnumerable<string> monitoredDatabases,
        IEnumerable<string> separatelyMonitoredDatabases,
        IEnumerable<string> keptElsewhere)
    {
        var ownedElsewhere = new HashSet<string>(separatelyMonitoredDatabases, StringComparer.OrdinalIgnoreCase);
        var kept = new HashSet<string>(keptElsewhere, StringComparer.OrdinalIgnoreCase);
        bool CanTouch(string database) => CanHoldSession(database) && !ownedElsewhere.Contains(database);

        if (!enabled)
        {
            return new LongQueryTracePlan(
                Array.Empty<string>(),
                DistinctInOrder(listedDatabases.Where(database => CanTouch(database) && !kept.Contains(database))));
        }

        var create = DistinctInOrder(monitoredDatabases.Where(CanTouch));
        var keep = new HashSet<string>(monitoredDatabases, StringComparer.OrdinalIgnoreCase);
        var drop = DistinctInOrder(listedDatabases.Where(database => CanTouch(database) && !keep.Contains(database) && !kept.Contains(database)));
        return new LongQueryTracePlan(create, drop);
    }

    /// <summary>
    /// The settings a plan depends on, apart from the database lists. A change means the last reconcile is out of date
    /// for where the session belongs, so it runs again. While the trace is on that is the database scope, the exclusions, the
    /// separately monitored databases and the co-owners. While it is off the plan ignores scope and exclusions. The co-owners
    /// are in the key so a drop skipped for another registration runs once that one turns its trace off.
    /// </summary>
    /// <param name="coOwners">The other registrations that keep the session somewhere on this logical server
    /// (<see cref="CoOwners"/>).</param>
    public static string StateKey(
        bool enabled,
        IEnumerable<string>? databaseScope,
        IEnumerable<string>? excludedDatabases,
        IEnumerable<string> separatelyMonitoredDatabases,
        IEnumerable<string> coOwners,
        IEnumerable<string>? xeSessionDatabases = null)
    {
        var owned = JoinNames(separatelyMonitoredDatabases);
        var others = string.Join(CoOwnerSeparator, coOwners.Distinct(StringComparer.Ordinal).OrderBy(owner => owner, StringComparer.Ordinal));

        /* #7639: the "Databases that get Extended Events sessions" list narrows the creates, so a change to it must run the
           reconcile again. Part of the key only while it is set, so a registration without the list keeps the key it had. */
        var xeList = xeSessionDatabases is null ? string.Empty : JoinNames(xeSessionDatabases);
        return enabled
            ? (xeList.Length == 0
                ? string.Join(PartSeparator, "on", JoinNames(databaseScope), JoinNames(excludedDatabases), owned, others)
                : string.Join(PartSeparator, "on", JoinNames(databaseScope), JoinNames(excludedDatabases), owned, others, "xe", xeList))
            : string.Join(PartSeparator, "off", owned, others);
    }

    /// <summary>
    /// The candidates where another registration of the same logical server keeps the session, so a drop by this
    /// registration would remove a session that one still uses. Another registration counts when it is enabled, has the
    /// trace on, and names the same host (trimmed, ignoring case, as <c>AzureMasterScope</c> matches), whatever its
    /// read-only intent:
    /// <list type="bullet">
    /// <item>A registration that names a database keeps the session in that database.</item>
    /// <item>A logical server's registration keeps it in each database it creates it in: not <c>master</c>, not a
    /// database monitored as its own server, not one it excludes, and inside its database scope.</item>
    /// </list>
    /// The coverage is exact: two logical server registrations that both exclude a database do not keep the session there
    /// for each other, so a session left in that database is still dropped.
    /// </summary>
    /// <param name="selfId">This registration, which never counts as another.</param>
    /// <param name="host">This registration's host.</param>
    /// <param name="candidates">The databases this registration would drop the session from.</param>
    /// <param name="registrations">Every registration the app monitors. The others are filtered here.</param>
    /// <param name="separatelyMonitored">The databases monitored as their own servers on this logical server: the databases
    /// its creates leave out. The same list for every registration of the server, including one that names a database.</param>
    public static IReadOnlyList<string> KeptElsewhere(
        string selfId,
        string host,
        IEnumerable<string> candidates,
        IEnumerable<LongQueryTraceRegistration> registrations,
        IEnumerable<string> separatelyMonitored)
    {
        var owners = OtherOwners(selfId, host, registrations).ToList();
        if (owners.Count == 0)
        {
            return Array.Empty<string>();
        }

        var ownedElsewhere = new HashSet<string>(separatelyMonitored, StringComparer.OrdinalIgnoreCase);
        return DistinctInOrder(candidates.Where(database => owners.Any(owner => Keeps(owner, database, ownedElsewhere))));
    }

    /// <summary>
    /// Where the session is the server's own (every engine but Azure SQL Database), whether another registration of this
    /// install keeps it on the same instance, so a drop by this registration would stop its trace (#4961). The instance
    /// decides, not the host, because a host name can be written many ways: two registrations match when each one's
    /// last-known <c>@@SERVERNAME</c> is known and the two agree, ignoring case. An unknown name matches nothing.
    /// </summary>
    /// <param name="serverName">This registration's last-known <c>@@SERVERNAME</c>, or null when it is not known.</param>
    /// <param name="others">The other registrations of this install, with each one's last-known name.</param>
    public static bool KeptOnInstance(string? serverName, IEnumerable<LongQueryTraceInstance> others)
    {
        if (string.IsNullOrWhiteSpace(serverName))
        {
            return false;
        }

        var name = serverName.Trim();
        return others.Any(other =>
            other.Enabled
            && other.TraceOn
            && !string.IsNullOrWhiteSpace(other.ServerName)
            && string.Equals(other.ServerName.Trim(), name, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// The co-owner part of <see cref="StateKey"/>: one entry for each other registration <see cref="KeptElsewhere"/> counts,
    /// holding what decides where it keeps the session: its database for one that names a database, otherwise its exclusions,
    /// database scope and <paramref name="separatelyMonitored"/>.
    /// </summary>
    public static IReadOnlyList<string> CoOwners(
        string selfId,
        string host,
        IEnumerable<LongQueryTraceRegistration> registrations,
        IEnumerable<string> separatelyMonitored)
    {
        var owned = JoinNames(separatelyMonitored);
        return OtherOwners(selfId, host, registrations)
            .Select(owner => IsLogicalServer(owner.Database)
                ? "srv:" + string.Join(ListSeparator, JoinNames(owner.ExcludedDatabases), JoinNames(owner.DatabaseScope), owned)
                : "db:" + owner.Database!.Trim().ToUpperInvariant())
            .Distinct(StringComparer.Ordinal)
            .OrderBy(owner => owner, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// Drops the session in each database, trying every one before it gives up, so one database that refuses cannot keep
    /// the session in the others. When any drop failed, throws one <see cref="LongQueryTraceDropException"/> naming each
    /// database where it failed.
    /// </summary>
    /// <param name="databases">The databases to drop the session from (a plan's <see cref="LongQueryTracePlan.Drop"/>).</param>
    /// <param name="dropOne">Drops the session in one database.</param>
    /// <param name="onFailure">Called once for each database whose drop failed, before the next one is tried.</param>
    /// <param name="createNote">Trace ON only: the create side's note about databases it could not create the
    /// session in, carried on the exception so a failed drop does not lose it.</param>
    /// <param name="cancellationToken">Cancels the remaining drops.</param>
    public static async Task DropEachAsync(
        IReadOnlyList<string> databases,
        Func<string, CancellationToken, Task> dropOne,
        Action<string, Exception> onFailure,
        string? createNote,
        CancellationToken cancellationToken)
    {
        var failed = new List<string>();
        Exception? firstFailure = null;

        foreach (var database in databases)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                await dropOne(database, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed.Add(database);
                firstFailure ??= ex;
                onFailure(database, ex);
            }
        }

        if (firstFailure is not null)
        {
            throw new LongQueryTraceDropException(failed, firstFailure, createNote);
        }
    }

    /// <summary>
    /// The one warning a registration logs when it stops retrying every cycle (<see cref="DropAttemptCap"/>). It names each
    /// database where the session may remain, or says so when the last pass could not list the databases.
    /// <paramref name="retryNote"/> adds what else makes this app try again.
    /// </summary>
    public static string GiveUpWarning(IReadOnlyList<string> databases, string? retryNote = null) => (databases.Count == 0
        ? $"Stopped retrying the long-query trace cleanup after {DropAttemptCap} failed attempts in a row. The databases could not be listed, so the session may remain in any of them."
        : $"Stopped retrying the long-query trace cleanup after {DropAttemptCap} failed attempts in a row. The session may remain in: {string.Join(", ", databases)}.")
        + " It tries again once an hour, and right away after a restart, a change to the trace's settings, or a change to another registration of these databases."
        + retryNote;

    /// <summary>
    /// <see cref="GiveUpWarning(IReadOnlyList{string}, string?)"/> for the failure the cap gave up on. Where the session is
    /// the server's (<see cref="LongQueryTraceDropException.OnServer"/>) there are no databases to name, and only a restart
    /// or a change to the trace's settings tries again.
    /// </summary>
    public static string GiveUpWarning(LongQueryTraceDropException failure, string? retryNote = null) => failure.OnServer
        ? $"Stopped retrying the long-query trace cleanup after {DropAttemptCap} failed attempts in a row. The session may remain on the server."
            + " It tries again once an hour, and right away after a restart or a change to the trace's settings."
            + retryNote
        : GiveUpWarning(failure.Databases, retryNote);

    private static IEnumerable<LongQueryTraceRegistration> OtherOwners(
        string selfId, string host, IEnumerable<LongQueryTraceRegistration> registrations)
    {
        var hostKey = host.Trim();
        return registrations.Where(other =>
            other.Id != selfId
            && other.Enabled
            && other.TraceOn
            && string.Equals(other.Host.Trim(), hostKey, StringComparison.OrdinalIgnoreCase));
    }

    private static bool Keeps(LongQueryTraceRegistration owner, string database, HashSet<string> separatelyMonitored)
    {
        if (!IsLogicalServer(owner.Database))
        {
            return string.Equals(owner.Database!.Trim(), database, StringComparison.OrdinalIgnoreCase);
        }

        return CanHoldSession(database)
            && !separatelyMonitored.Contains(database)
            && !PerformanceMonitor.Common.DatabaseNamePattern.MatchesAnyTrimmed(owner.ExcludedDatabases, database)
            && (owner.DatabaseScope is null
                || owner.DatabaseScope.Count == 0
                || owner.DatabaseScope.Any(inScope => string.Equals(inScope.Trim(), database, StringComparison.OrdinalIgnoreCase)));
    }

    /* A registration with no database, or with master, is of the logical server (AzureMasterScope's rule). */
    private static bool IsLogicalServer(string? database) =>
        string.IsNullOrWhiteSpace(database) || string.Equals(database.Trim(), "master", StringComparison.OrdinalIgnoreCase);

    private static string JoinNames(IEnumerable<string>? names) =>
        names is null
            ? string.Empty
            : string.Join(NameSeparator, names
                .Select(name => name.Trim())
                .Where(name => name.Length > 0)
                .Select(name => name.ToUpperInvariant())
                .Distinct(StringComparer.Ordinal)
                .OrderBy(name => name, StringComparer.Ordinal));

    private static List<string> DistinctInOrder(IEnumerable<string> names)
    {
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var result = new List<string>();
        foreach (var name in names)
        {
            if (seen.Add(name))
            {
                result.Add(name);
            }
        }

        return result;
    }
}

/// <summary>What one long-query trace reconcile does on Azure SQL Database (<see cref="LongQueryTraceDatabases.Plan"/>).</summary>
/// <param name="Create">The databases to create the session in. Empty while the trace is off.</param>
/// <param name="Drop">The databases to drop the session from.</param>
public sealed record LongQueryTracePlan(IReadOnlyList<string> Create, IReadOnlyList<string> Drop);

/// <summary>
/// One registration the app monitors, as <see cref="LongQueryTraceDatabases.KeptElsewhere"/> sees it: enough to say
/// where it keeps the long-query trace's session on an Azure SQL Database logical server.
/// </summary>
/// <param name="Id">The registration's id in its app.</param>
/// <param name="Host">The server name it connects to.</param>
/// <param name="Database">The database it names. Blank or <c>master</c> for the logical server's registration.</param>
/// <param name="Enabled">Whether it is monitored.</param>
/// <param name="TraceOn">Whether its long-query trace is on.</param>
/// <param name="ExcludedDatabases">The databases it excludes.</param>
/// <param name="DatabaseScope">The trace's database scope. Null or empty means every database.</param>
public sealed record LongQueryTraceRegistration(
    string Id,
    string Host,
    string? Database,
    bool Enabled,
    bool TraceOn,
    IReadOnlyCollection<string> ExcludedDatabases,
    IReadOnlyCollection<string>? DatabaseScope);

/// <summary>
/// One other registration of this install, as <see cref="LongQueryTraceDatabases.KeptOnInstance"/> sees it: whether it is
/// monitored, whether its long-query trace is on, and the <c>@@SERVERNAME</c> its instance last reported.
/// </summary>
/// <param name="Enabled">Whether it is monitored.</param>
/// <param name="TraceOn">Whether its long-query trace is on.</param>
/// <param name="ServerName">The last-known <c>@@SERVERNAME</c>, or null when no collector run has reported it yet.</param>
public sealed record LongQueryTraceInstance(bool Enabled, bool TraceOn, string? ServerName);

/// <summary>
/// What an on-premises drop needs to know about the instance (<see cref="LongQueryTraceDatabases.KeptOnInstance"/>): this
/// registration's own last-known <c>@@SERVERNAME</c>, beside the other monitored registrations of this install with their
/// trace on. An app reads the names only when another registration could keep the session.
///
/// <para>The two callers treat an unknown name differently. The trace turned off drops unless a positive match says
/// another registration keeps the session (<see cref="Kept"/>). A removed server is checked once and never again, so it
/// leaves its session in place whenever another registration could keep it and the match cannot be ruled out
/// (<see cref="RemovalSkipReason"/>): a wrong drop is worse than a stopped session left behind.</para>
/// </summary>
/// <param name="ServerName">This registration's last-known <c>@@SERVERNAME</c>, or null when it is not known.</param>
/// <param name="Keepers">The other registrations of this install that are monitored with their trace on.</param>
public sealed record LongQueryTraceInstanceGuard(string? ServerName, IReadOnlyList<LongQueryTraceInstance> Keepers)
{
    /// <summary>The guard of a registration that no other registration could keep a session for.</summary>
    public static LongQueryTraceInstanceGuard NoKeepers { get; } = new(null, Array.Empty<LongQueryTraceInstance>());

    /// <summary>True on a positive match: another registration keeps the trace on this registration's instance.</summary>
    public bool Kept => LongQueryTraceDatabases.KeptOnInstance(ServerName, Keepers);

    /// <summary>
    /// Why a removed server's session must stay, or null when it may be dropped. Null when no other registration could keep
    /// it. Otherwise an unknown name, this registration's own or a keeper's, cannot rule the others out, and a match says one
    /// of them keeps it.
    /// </summary>
    public string? RemovalSkipReason()
    {
        var traceOn = Keepers.Where(keeper => keeper.Enabled && keeper.TraceOn).ToList();
        if (traceOn.Count == 0)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(ServerName))
        {
            return "this server's instance name is not known, so another registration of this install on the same instance cannot be ruled out";
        }

        if (Kept)
        {
            return "another registration of this install keeps it on the same instance";
        }

        return traceOn.Any(keeper => string.IsNullOrWhiteSpace(keeper.ServerName))
            ? "the instance name of another registration of this install that keeps the trace on is not known, so it cannot be ruled out as the same instance"
            : null;
    }
}

/// <summary>
/// What a failed cleanup pass leads to (<see cref="LongQueryTraceDropRetry.RecordFailure"/>).
/// </summary>
public enum LongQueryTraceDropOutcome
{
    /// <summary>Under the cap: the next cycle tries again, and the caller logs the failure as a warning.</summary>
    TryAgainNextCycle,

    /// <summary>
    /// The last pass the cap allows: the caller marks the reconcile done and logs
    /// <see cref="LongQueryTraceDatabases.GiveUpWarning"/> once. The next attempt comes an hour later.
    /// </summary>
    GaveUp,

    /// <summary>An attempt after the cap failed: the caller logs it at Debug, and the next attempt comes an hour later.</summary>
    TryAgainInAnHour,
}

/// <summary>
/// Counts one registration's failed cleanup passes in a row for <see cref="LongQueryTraceDatabases.DropAttemptCap"/>, and
/// keeps the clock for the attempts after the cap, one every <see cref="LongQueryTraceDatabases.RetryInterval"/>. The count
/// belongs to one <see cref="LongQueryTraceDatabases.StateKey"/>: a success or any change to the key restarts it. The
/// caller passes the time.
/// </summary>
public sealed class LongQueryTraceDropRetry
{
    private readonly object _gate = new();
    private string? _stateKey;
    private int _failures;
    private DateTime? _nextAttemptUtc;

    /// <summary>When the next attempt after the cap is due. Null until the cap gives up under the current key.</summary>
    public DateTime? NextAttemptUtc
    {
        get
        {
            lock (_gate)
            {
                return _nextAttemptUtc;
            }
        }
    }

    /// <summary>Records a failed pass under this state key, and says what the caller does next.</summary>
    public LongQueryTraceDropOutcome RecordFailure(string stateKey, DateTime utcNow)
    {
        lock (_gate)
        {
            if (!string.Equals(_stateKey, stateKey, StringComparison.Ordinal))
            {
                _stateKey = stateKey;
                _failures = 0;
                _nextAttemptUtc = null;
            }

            if (_nextAttemptUtc is not null)
            {
                _nextAttemptUtc = utcNow + LongQueryTraceDatabases.RetryInterval;
                return LongQueryTraceDropOutcome.TryAgainInAnHour;
            }

            _failures++;
            if (_failures < LongQueryTraceDatabases.DropAttemptCap)
            {
                return LongQueryTraceDropOutcome.TryAgainNextCycle;
            }

            _failures = 0;
            _nextAttemptUtc = utcNow + LongQueryTraceDatabases.RetryInterval;
            return LongQueryTraceDropOutcome.GaveUp;
        }
    }

    /// <summary>
    /// True when the cap gave up under this state key and the next attempt is due. The caller then runs the cleanup
    /// pass again, although the reconcile is marked done.
    /// </summary>
    public bool RetryDue(string stateKey, DateTime utcNow)
    {
        lock (_gate)
        {
            return _nextAttemptUtc is { } next
                && utcNow >= next
                && string.Equals(_stateKey, stateKey, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// Starts the count again and stops the attempts after the cap: after a cleanup pass that succeeds, and in Darling
    /// after every reconnect.
    /// </summary>
    public void Reset()
    {
        lock (_gate)
        {
            _stateKey = null;
            _failures = 0;
            _nextAttemptUtc = null;
        }
    }
}

/// <summary>
/// A long-query trace reconcile that could not finish its drops. On Azure SQL Database the database list could not be
/// read or the drop failed in some databases (the others were still dropped). On every other engine
/// (<see cref="ForServer"/>) the drop of the server's session failed. The caller does not mark the reconcile done, so the
/// next cycle retries up to <see cref="LongQueryTraceDatabases.DropAttemptCap"/> passes, then once an hour
/// (<see cref="LongQueryTraceDropRetry"/>). Every drop failure reaches the caller as this type, so the general handler
/// stays for the create side.
/// </summary>
public sealed class LongQueryTraceDropException : Exception
{
    /// <summary>Creates the exception for the given databases. An empty list means the databases could not be listed.</summary>
    public LongQueryTraceDropException(IReadOnlyList<string> databases, Exception firstFailure, string? createNote = null)
        : base(Describe(databases, firstFailure), firstFailure)
    {
        Databases = databases;
        CreateNote = createNote;
    }

    private LongQueryTraceDropException(Exception firstFailure)
        : base($"Could not drop the long-query trace session: {firstFailure.Message}", firstFailure)
    {
        Databases = Array.Empty<string>();
        OnServer = true;
    }

    /// <summary>
    /// Creates the exception for a drop that failed where the session is the server's, on every engine but Azure SQL
    /// Database. There is no database to name and no list to read.
    /// </summary>
    public static LongQueryTraceDropException ForServer(Exception firstFailure) => new(firstFailure);

    /// <summary>True when the failed drop was of the server's own session, not of a database's. <see cref="Databases"/> is empty then.</summary>
    public bool OnServer { get; }

    /// <summary>The databases where the drop failed, so the session may remain there. Empty when the list could not be read.</summary>
    public IReadOnlyList<string> Databases { get; }

    /// <summary>Trace ON only: the create side's note about databases it could not create the session in.</summary>
    public string? CreateNote { get; }

    private static string Describe(IReadOnlyList<string> databases, Exception firstFailure) => databases.Count == 0
        ? $"Could not list the databases to drop the long-query trace session from: {firstFailure.Message}"
        : $"Could not drop the long-query trace session in {CountText.Plural(databases.Count, "database")} ({string.Join(", ", databases)}): {firstFailure.Message}";
}
