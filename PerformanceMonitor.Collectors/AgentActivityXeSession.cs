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

/// <summary>A marked agent login under the name it has on one server (#14086).</summary>
public sealed record AgentLogin(long IdentityId, string LoginName);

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
    public static readonly IReadOnlyList<string> Events = ["sql_batch_completed", "rpc_completed", ErrorEvent];

    /// <summary>The event of an error the login received. A denied permission is severity 14.</summary>
    public const string ErrorEvent = "error_reported";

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

    /// <summary>The session's file target, without the suffix SQL Server adds. A name with no folder lands in the instance's log folder.</summary>
    public static string FileStem(string sessionName, bool isAwsRds) => (isAwsRds ? RdsFolder : string.Empty) + RequireOwn(sessionName);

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
ADD EVENT sqlserver.sql_batch_completed
(
    SET collect_batch_text = 1
    ACTION
    ({actions}
    )
    WHERE {predicate}
),
ADD EVENT sqlserver.rpc_completed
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
    SET filename = N'{FileStem(name, isAwsRds)}.xel',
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
    /// Compares the session with the wanted logins. <paramref name="predicates"/> holds each event's predicate as the catalog gives it,
    /// and is null when there is no session. The names and every other condition must be the ones a create gives.
    /// </summary>
    public static AgentActivitySessionStep StepFor(IReadOnlyDictionary<string, string?>? predicates, bool isRunning, IEnumerable<string> loginNames)
    {
        if (predicates is null)
        {
            return AgentActivitySessionStep.Create;
        }

        var wanted = Distinct(loginNames);
        var matches = predicates.Count == Events.Count
            && Events.All(e => predicates.TryGetValue(e, out var predicate) && HasOwnShape(e, predicate) && LoginNamesIn(predicate).SequenceEqual(wanted, StringComparer.Ordinal));
        return !matches ? AgentActivitySessionStep.Recreate
            : isRunning ? AgentActivitySessionStep.None
            : AgentActivitySessionStep.Start;
    }

    /// <summary>
    /// What happened to the session since the last run left it with <paramref name="lastLogins"/>, or null when it is as it was left.
    /// A changed set of marks is not a finding, because the comparison is with the logins of that run.
    /// </summary>
    public static string? FindingFor(IReadOnlyDictionary<string, string?>? predicates, bool isRunning, IReadOnlyCollection<string> lastLogins)
    {
        ArgumentNullException.ThrowIfNull(lastLogins);
        return lastLogins.Count == 0 ? null : StepFor(predicates, isRunning, lastLogins) switch
        {
            AgentActivitySessionStep.Create => "The agent activity session was missing.",
            AgentActivitySessionStep.Start => "The agent activity session was stopped.",
            AgentActivitySessionStep.Recreate => "The events or the filter of the agent activity session were changed.",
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
