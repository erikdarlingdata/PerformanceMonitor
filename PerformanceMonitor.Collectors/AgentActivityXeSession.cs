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
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A marked agent login under the name it has on one server (#14086). With <paramref name="StoredElsewhere"/> the session captures it, and
/// another registration of the same instance stores its rows.
/// </summary>
public sealed record AgentLogin(long IdentityId, string LoginName, bool StoredElsewhere = false);

/// <summary>
/// The session as the catalog has it (#14086). <paramref name="Predicates"/> holds each event's predicate. <paramref name="Targets"/> holds
/// each target's file name, which is null for a target that is not a file.
/// </summary>
public sealed record AgentActivitySessionState(IReadOnlyDictionary<string, string?> Predicates, IReadOnlyList<string?> Targets, bool IsRunning);

/// <summary>What an ensure does to the agent activity session (#14086).</summary>
public enum AgentActivitySessionStep
{
    None,
    Create,
    Start,
    Recreate,
}

/// <summary>The statements of an install's own agent activity session, filtered to the marked logins (#14086).</summary>
public static partial class AgentActivityXeSession
{
    /// <summary>The events the session captures.</summary>
    public static readonly IReadOnlyList<string> Events = [BatchEvent, RpcEvent, ErrorEvent];

    /// <summary>The event of an error the login received. A denied permission is severity 14.</summary>
    public const string ErrorEvent = "error_reported";

    public const string BatchEvent = "sql_batch_completed";

    public const string RpcEvent = "rpc_completed";

    /// <summary>The lowest severity of an error the session captures.</summary>
    public const int MinErrorSeverity = 14;

    /// <summary>What a run says when this install has no id to name its own session with.</summary>
    public const string NoSessionNameMessage =
        "The agent activity session is one per install, named from the install's id, and this install has no id for now, so there is no session to create or read.";

    /// <summary>The longest predicate SQL Server accepts on an event.</summary>
    public const int MaxPredicateLength = 3000;

    /* Amazon RDS lets a session write its files only here: https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/SQLServer.ExtendedEvents.html */
    private const string RdsFolder = @"D:\rdsdbdata\log\";

    private static readonly string s_errorFilter = $"severity >= {MinErrorSeverity} AND ";

    /// <summary>One row per captured event: whether the session runs, the event, its predicate and what the running session has dropped.</summary>
    public const string ProbeSql = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT
    is_running =
        CONVERT
        (
            bit,
            CASE
                WHEN dxs.name IS NOT NULL
                THEN 1
                ELSE 0
            END
        ),
    event_name = sese.name,
    sese.predicate,
    dropped_event_count = CONVERT(bigint, dxs.dropped_event_count)
FROM sys.server_event_sessions AS ses
LEFT JOIN sys.server_event_session_events AS sese
  ON sese.event_session_id = ses.event_session_id
LEFT JOIN sys.dm_xe_sessions AS dxs
  ON dxs.name = ses.name
WHERE ses.name = @session_name
OPTION(RECOMPILE);";

    /// <summary>One row per target of the session: the file it writes to, or null when it is not a file.</summary>
    public const string TargetsSql = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT
    file_name = CONVERT(nvarchar(4000), sesf.value)
FROM sys.server_event_sessions AS ses
JOIN sys.server_event_session_targets AS sest
  ON sest.event_session_id = ses.event_session_id
LEFT JOIN sys.server_event_session_fields AS sesf
  ON  sesf.event_session_id = sest.event_session_id
  AND sesf.object_id = sest.target_id
  AND sesf.name = N'filename'
  AND sest.name = N'event_file'
WHERE ses.name = @session_name
OPTION(RECOMPILE);";

    /// <summary>The file the running session writes to now. No row when it does not run.</summary>
    public const string CurrentPositionSql = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT
    file_name = CONVERT(xml, dxst.target_data).value('(EventFileTarget/File/@name)[1]', 'nvarchar(260)'),
    server_time_utc = SYSUTCDATETIME()
FROM sys.dm_xe_sessions AS dxs
JOIN sys.dm_xe_session_targets AS dxst
  ON dxst.event_session_address = dxs.address
WHERE dxs.name = @session_name
AND   dxst.target_name = N'event_file'
OPTION(RECOMPILE);";

    /// <summary>The instance a connection reached. Through a listener, the host does not say which replica that is.</summary>
    public const string InstanceNameSql = "SELECT instance_name = CONVERT(nvarchar(128), SERVERPROPERTY(N'ServerName'));";

    /// <summary>The instance a connection reached, and when that instance started.</summary>
    public const string InstanceStampSql = @"
SELECT
    instance_name = CONVERT(nvarchar(128), SERVERPROPERTY(N'ServerName')),
    server_start_time = dosi.sqlserver_start_time
FROM sys.dm_os_sys_info AS dosi;";

    /// <summary>The name of the login with a sid. A sid can also belong to a server role, which is no login.</summary>
    public const string LoginNameSql = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT
    login_name = sp.name
FROM sys.server_principals AS sp
WHERE sp.sid = @sid
AND   sp.type <> 'R'
OPTION(RECOMPILE);";

    /// <summary>The session's file target, without the suffix SQL Server adds. A name with no folder lands in the instance's log folder.</summary>
    public static string FileStem(string sessionName, bool isAwsRds) => (isAwsRds ? RdsFolder : string.Empty) + RequireOwn(sessionName);

    /// <summary>The file name the session's target is created with.</summary>
    public static string TargetFile(string sessionName, bool isAwsRds) => FileStem(sessionName, isAwsRds) + ".xel";

    /// <summary>
    /// The filter on the login that opened the connection, so a batch inside EXECUTE AS still counts. Distinct and ordered.
    /// Refuses an empty set, because a session with no filter captures every login.
    /// </summary>
    public static string BuildPredicate(IEnumerable<string> loginNames)
    {
        var names = Distinct(loginNames);
        if (names.Count == 0)
        {
            throw new ArgumentException("The agent activity session needs at least one login.", nameof(loginNames));
        }

        var predicate = string.Join(
            " OR ",
            names.Select(static n => $"sqlserver.session_server_principal_name = N'{n.Replace("'", "''", StringComparison.Ordinal)}'"));
        /* The error event's predicate is the longest: it adds the severity and two parentheses. */
        var longest = predicate.Length + s_errorFilter.Length + 2;
        return longest <= MaxPredicateLength
            ? predicate
            : throw new InvalidOperationException(
                $"The filter on this server's {names.Count} marked logins is {longest} characters, and SQL Server takes {MaxPredicateLength}. The agent activity session is unchanged. Unmark some logins to capture the rest.");
    }

    public static string BuildCreateSql(string sessionName, IEnumerable<string> loginNames, bool isAwsRds)
    {
        var name = RequireOwn(sessionName);
        var predicate = BuildPredicate(loginNames);
        const string actions = @"
        sqlserver.client_app_name,
        sqlserver.client_hostname,
        sqlserver.database_name,
        sqlserver.server_principal_name,
        sqlserver.session_id,
        sqlserver.session_server_principal_name";

        return $@"
CREATE EVENT SESSION
    [{name}]
ON SERVER
ADD EVENT sqlserver.{BatchEvent}
(
    SET collect_batch_text = 1
    ACTION
    ({actions}
    )
    WHERE {predicate}
),
ADD EVENT sqlserver.{RpcEvent}
(
    SET collect_statement = 1
    ACTION
    ({actions}
    )
    WHERE {predicate}
),
ADD EVENT sqlserver.{ErrorEvent}
(
    ACTION
    ({actions}
    )
    WHERE {s_errorFilter}({predicate})
)
ADD TARGET package0.event_file
(
    SET filename = N'{TargetFile(name, isAwsRds)}',
        max_file_size = 50,
        max_rollover_files = 4
)
WITH
(
    MAX_MEMORY = 4096KB,
    EVENT_RETENTION_MODE = ALLOW_SINGLE_EVENT_LOSS,
    MAX_DISPATCH_LATENCY = 30 SECONDS,
    STARTUP_STATE = ON
);";
    }

    public static string BuildStartSql(string sessionName) =>
        $"ALTER EVENT SESSION [{RequireOwn(sessionName)}] ON SERVER STATE = START;";

    public static string BuildDropIfExistsSql(string sessionName)
    {
        var name = RequireOwn(sessionName);
        return $@"
IF EXISTS
(
    SELECT
        1/0
    FROM sys.server_event_sessions AS ses
    WHERE ses.name = N'{name}'
)
BEGIN
    DROP EVENT SESSION [{name}] ON SERVER;
END;";
    }

    /// <summary>
    /// Compares the session, null when there is none, with the wanted logins. The names, every other condition and the one target's file
    /// must be the ones a create gives, because the read looks only at files of the name <paramref name="targetFile"/>.
    /// </summary>
    public static AgentActivitySessionStep StepFor(AgentActivitySessionState? session, string targetFile, IEnumerable<string> loginNames)
    {
        if (session is null)
        {
            return AgentActivitySessionStep.Create;
        }

        var wanted = Distinct(loginNames);
        var predicates = session.Predicates;
        var matches = session.Targets.Count == 1
            && string.Equals(session.Targets[0], targetFile, StringComparison.OrdinalIgnoreCase)
            && predicates.Count == Events.Count
            && Events.All(e => predicates.TryGetValue(e, out var predicate) && HasOwnShape(e, predicate) && LoginNamesIn(predicate).SequenceEqual(wanted, StringComparer.Ordinal));
        return !matches ? AgentActivitySessionStep.Recreate
            : session.IsRunning ? AgentActivitySessionStep.None
            : AgentActivitySessionStep.Start;
    }

    /// <summary>
    /// What happened to the session since the last run left it with <paramref name="lastLogins"/>, or null when it is as it was left.
    /// A changed set of marks is not a finding, because the comparison is with the logins of that run.
    /// </summary>
    public static string? FindingFor(AgentActivitySessionState? session, string targetFile, IReadOnlyCollection<string> lastLogins)
    {
        ArgumentNullException.ThrowIfNull(lastLogins);
        return lastLogins.Count == 0 ? null : StepFor(session, targetFile, lastLogins) switch
        {
            AgentActivitySessionStep.Create => "The agent activity session was missing.",
            AgentActivitySessionStep.Start => "The agent activity session was stopped.",
            AgentActivitySessionStep.Recreate => "The events, the filter or the file of the agent activity session were changed.",
            _ => null,
        };
    }

    /* The catalog writes [source].[field]=N'x' and [severity]>=(14). Without the names and the parentheses only ORs may be left. */
    private static bool HasOwnShape(string eventName, string? predicate)
    {
        var rest = LoginComparison().Replace(predicate ?? string.Empty, string.Empty)
            .Replace("(", string.Empty, StringComparison.Ordinal).Replace(")", string.Empty, StringComparison.Ordinal);
        if (eventName == ErrorEvent)
        {
            var severity = $"[severity]>={MinErrorSeverity} AND ";
            if (!rest.StartsWith(severity, StringComparison.Ordinal))
            {
                return false;
            }

            rest = rest[severity.Length..];
        }

        return rest.Replace(" OR ", string.Empty, StringComparison.Ordinal).Trim().Length == 0;
    }

    /// <summary>The login names in a predicate's text, distinct and ordered.</summary>
    public static IReadOnlyList<string> LoginNamesIn(string? predicate) =>
        Distinct(Literal().Matches(predicate ?? string.Empty).Select(static m => m.Groups[1].Value.Replace("''", "'", StringComparison.Ordinal)));

    private static List<string> Distinct(IEnumerable<string> names) =>
        names.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();

    private static string RequireOwn(string sessionName) =>
        AlwaysOnXeSessions.IsOwnName(sessionName, AlwaysOnXeSessionKind.AgentActivity)
            ? sessionName
            : throw new ArgumentException("Not this install's own agent activity session name.", nameof(sessionName));

    [GeneratedRegex(@"\[sqlserver\]\.\[session_server_principal_name\]=N'(?:[^']|'')*'")]
    private static partial Regex LoginComparison();

    [GeneratedRegex("N'((?:[^']|'')*)'")]
    private static partial Regex Literal();
}
