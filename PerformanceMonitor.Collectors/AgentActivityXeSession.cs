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
    public static readonly IReadOnlyList<string> Events = ["sql_batch_completed", "rpc_completed"];

    /// <summary>What a run says when this install has no id to name its own session with.</summary>
    public const string NoSessionNameMessage =
        "The agent activity session is one per install, named from the install's id, and this install has no id for now, so there is no session to create or read.";

    /// <summary>The longest predicate SQL Server accepts on an event.</summary>
    public const int MaxPredicateLength = 3000;

    /* Amazon RDS lets a session write its files only here: https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/SQLServer.ExtendedEvents.html */
    private const string RdsFolder = @"D:\rdsdbdata\log\";

    /// <summary>One row per captured event: whether the session runs, the event and its predicate.</summary>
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
    sese.predicate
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
        return predicate.Length <= MaxPredicateLength
            ? predicate
            : throw new InvalidOperationException(
                $"The filter on this server's {names.Count} marked logins is {predicate.Length} characters, and SQL Server takes {MaxPredicateLength}. The agent activity session is unchanged. Unmark some logins to capture the rest.");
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
    /// and is null when there is no session. The catalog rewrites the operators, so only the literals are compared.
    /// </summary>
    public static AgentActivitySessionStep StepFor(IReadOnlyDictionary<string, string?>? predicates, bool isRunning, IEnumerable<string> loginNames)
    {
        if (predicates is null)
        {
            return AgentActivitySessionStep.Create;
        }

        var wanted = Distinct(loginNames);
        var matches = predicates.Count == Events.Count
            && Events.All(e => predicates.TryGetValue(e, out var predicate) && LoginNamesIn(predicate).SequenceEqual(wanted, StringComparer.Ordinal));
        return !matches ? AgentActivitySessionStep.Recreate
            : isRunning ? AgentActivitySessionStep.None
            : AgentActivitySessionStep.Start;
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

    [GeneratedRegex("N'((?:[^']|'')*)'")]
    private static partial Regex Literal();
}
