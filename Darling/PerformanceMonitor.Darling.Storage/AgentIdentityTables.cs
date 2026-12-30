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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V419 (#14039): the marked agent identities, the captures of what they hold, the grants that appeared or vanished between two
/// captures, and when each standing alert last went out.
/// </summary>
public static class AgentIdentityTables
{
    /// <summary>The rung that creates the tables.</summary>
    public const int Version = 419;

    private const string HandWrittenSql = @"
CREATE TABLE IF NOT EXISTS config.agent_identities (
    identity_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    server_id integer,
    principal_name text NOT NULL,
    sid bytea,
    kind text NOT NULL,
    marked_by text NOT NULL,
    marked_at timestamptz NOT NULL DEFAULT now(),
    note text,
    CONSTRAINT ck_agent_identities_kind CHECK (kind IN ('login', 'user_without_login', 'contained_user')),
    CONSTRAINT ck_agent_identities_sid CHECK (kind = 'login' OR sid IS NOT NULL)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_agent_identities_mark
    ON config.agent_identities ((COALESCE(server_id::bigint, -9223372036854775808)), kind, principal_name, (CASE WHEN kind = 'login' THEN ''::bytea ELSE sid END));

CREATE TABLE IF NOT EXISTS collect.agent_permission_changes (
    change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    server_id integer NOT NULL,
    server_name text NOT NULL,
    identity_id bigint NOT NULL,
    principal_name text NOT NULL,
    identity_kind text NOT NULL,
    change_kind text NOT NULL,
    row_type text NOT NULL,
    database_name text NOT NULL,
    permission_name text NOT NULL,
    permission_state text NOT NULL,
    class_desc text NOT NULL,
    schema_name text NOT NULL,
    object_name text NOT NULL,
    column_name text NOT NULL,
    previous_capture_time timestamp,
    capture_time timestamp NOT NULL,
    announced_at timestamp,
    CONSTRAINT ck_agent_permission_changes_kind CHECK (change_kind IN ('appeared', 'vanished'))
);

CREATE INDEX IF NOT EXISTS idx_agent_permission_changes_time
    ON collect.agent_permission_changes(server_id, capture_time);

CREATE TABLE IF NOT EXISTS collect.agent_alert_marks (
    server_id integer NOT NULL,
    mark_key text NOT NULL,
    alerted_at timestamp NOT NULL,
    PRIMARY KEY (server_id, mark_key)
);";

    /// <summary>The four tables and their indexes, the rung's text.</summary>
    public static readonly string MigrationSql = PgInstanceEventsTable.InCollect(AgentPermissionSnapshotsCollector.Instance) + "\n" + HandWrittenSql;
}

/// <summary>One row of <c>config.agent_identities</c>. A null <see cref="ServerId"/> is every server.</summary>
public sealed record MarkedAgentIdentity(AgentIdentity Identity, int? ServerId, string MarkedBy, DateTime MarkedAtUtc, string? Note);

/// <summary>The sid and note a repeated mark replaced.</summary>
public sealed record ReplacedAgentMark(byte[]? Sid, string? Note);

/// <summary>A login whose sampled sessions carry an agent-like program name.</summary>
public sealed record SuggestedAgentLogin(string LoginName, string ProgramName, DateTime LastSeenUtc, string? DatabaseName);

/// <summary>Reads and writes the agent identity marks (#14039).</summary>
public static class AgentIdentityStore
{
    /// <summary>The <c>collect.agent_alert_marks</c> key of a login already recorded is this and the login's name.</summary>
    public const string LoginMarkPrefix = "login:";

    private const string Columns = "SELECT identity_id, principal_name, kind, sid, server_id, marked_by, marked_at, note FROM config.agent_identities";

    /// <summary>Marks an identity. Marking it again keeps its id, so its captures still compare. <c>Replaced</c> is null for a new mark.</summary>
    public static async Task<(long IdentityId, ReplacedAgentMark? Replaced)> MarkAsync(
        NpgsqlDataSource store, int? serverId, string principalName, string kind, byte[]? sid, string markedBy, string? note, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand(@"
WITH earlier AS
(
    SELECT sid, note
    FROM config.agent_identities
    WHERE server_id IS NOT DISTINCT FROM $1
    AND   principal_name = $2
    AND   kind = $3
    AND   (kind = 'login' OR sid = $4)
)
INSERT INTO config.agent_identities (server_id, principal_name, kind, sid, marked_by, note)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT ((COALESCE(server_id::bigint, -9223372036854775808)), kind, principal_name, (CASE WHEN kind = 'login' THEN ''::bytea ELSE sid END))
DO UPDATE SET sid = EXCLUDED.sid, marked_by = EXCLUDED.marked_by, marked_at = now(), note = EXCLUDED.note
RETURNING identity_id, EXISTS (SELECT 1 FROM earlier), (SELECT e.sid FROM earlier AS e), (SELECT e.note FROM earlier AS e)");
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)serverId ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Integer });
        command.Parameters.AddWithValue(principalName);
        command.Parameters.AddWithValue(kind);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)sid ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Bytea });
        command.Parameters.AddWithValue(markedBy);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)note ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return (reader.GetInt64(0), reader.GetBoolean(1)
            ? new ReplacedAgentMark(reader.IsDBNull(2) ? null : reader.GetFieldValue<byte[]>(2), reader.IsDBNull(3) ? null : reader.GetString(3))
            : null);
    }

    /// <summary>Removes a mark. The captures and changes already stored stay until their retention ends.</summary>
    public static async Task<bool> UnmarkAsync(NpgsqlDataSource store, long identityId, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand("DELETE FROM config.agent_identities WHERE identity_id = $1");
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(identityId);
        return await command.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    public static async Task<IReadOnlyList<MarkedAgentIdentity>> ListAsync(NpgsqlDataSource store, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand(Columns + " ORDER BY principal_name, identity_id");
        command.CommandTimeout = timeoutSeconds;
        return await ReadAsync(command, cancellationToken);
    }

    /// <summary>The identities that apply to one server. A mark for the server wins over a fleet mark of the same principal.</summary>
    public static async Task<IReadOnlyList<AgentIdentity>> ReadForServerAsync(NpgsqlDataSource store, int serverId, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand(Columns + " WHERE server_id = $1 OR server_id IS NULL ORDER BY server_id NULLS LAST, identity_id");
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        return (await ReadAsync(command, cancellationToken))
            .Select(static m => m.Identity)
            .DistinctBy(static i => (i.Kind, i.PrincipalName, i.Kind == AgentIdentity.Login ? "" : Convert.ToHexString(i.Sid ?? [])))
            .ToList();
    }

    /// <summary>
    /// The logins seen since <paramref name="sinceUtc"/> with an agent-like program name (<see cref="AgentProgramPatterns"/>), without
    /// the marked logins and contained users. Once a capture finds a mark's sid under another name, the marked name counts only for older samples.
    /// A contained user's mark counts per database, under the names captures found there. Where no capture could look for the user, the marked name counts.
    /// With <paramref name="unrecordedOnly"/> a login that has an alert mark is left out too. It reads <c>query_snapshots</c>, because
    /// <c>session_stats</c> stores no login.
    /// </summary>
    public static async Task<IReadOnlyList<SuggestedAgentLogin>> SuggestAsync(
        NpgsqlDataSource store, int serverId, DateTime sinceUtc, int timeoutSeconds, CancellationToken cancellationToken, bool unrecordedOnly = false)
    {
        ArgumentNullException.ThrowIfNull(store);
        await using var command = store.CreateCommand(@"
WITH effective AS MATERIALIZED
(
    /* One mark per identity, the one ReadForServerAsync picks for the capture. */
    SELECT DISTINCT ON (ai.kind, ai.principal_name, CASE WHEN ai.kind = 'login' THEN ''::bytea ELSE COALESCE(ai.sid, ''::bytea) END)
           ai.identity_id,
           ai.principal_name,
           ai.kind,
           ai.sid
    FROM config.agent_identities AS ai
    WHERE ai.server_id = $1
    OR    ai.server_id IS NULL
    ORDER BY ai.kind,
             ai.principal_name,
             CASE WHEN ai.kind = 'login' THEN ''::bytea ELSE COALESCE(ai.sid, ''::bytea) END,
             ai.server_id NULLS LAST,
             ai.identity_id
),
named AS MATERIALIZED
(
    SELECT ai.identity_id,
           ai.principal_name,
           ai.sid,
           (
               SELECT s.object_name
               FROM collect.agent_permission_snapshots AS s
               WHERE s.server_id = $1
               AND   s.identity_id = ai.identity_id
               AND   s.row_type = $4
               AND   s.collection_time =
                     (
                         SELECT max(n.collection_time)
                         FROM collect.agent_permission_snapshots AS n
                         WHERE n.server_id = $1
                         AND   n.identity_id = ai.identity_id
                     )
               LIMIT 1
           ) AS current_name
    FROM effective AS ai
    WHERE ai.kind = 'login'
),
marked AS MATERIALIZED
(
    SELECT n.principal_name,
           n.current_name,
           NULL::text AS database_name,
           /* The first capture of the current name, when the newest capture found the marked sid. A capture can predate a new sid. */
           (
               SELECT min(s.collection_time)
               FROM collect.agent_permission_snapshots AS s
               WHERE s.server_id = $1
               AND   s.identity_id = n.identity_id
               AND   s.row_type = $4
               AND   s.object_name = n.current_name
               AND   s.collection_time > COALESCE(
                     (
                         SELECT max(o.collection_time)
                         FROM collect.agent_permission_snapshots AS o
                         WHERE o.server_id = $1
                         AND   o.identity_id = n.identity_id
                         AND   o.row_type = $4
                         AND   o.object_name <> n.current_name
                     ), '-infinity')
               AND   EXISTS
                     (
                         SELECT 1
                         FROM collect.agent_permission_snapshots AS p
                         WHERE p.server_id = $1
                         AND   p.identity_id = n.identity_id
                         AND   p.row_type = $7
                         AND   p.object_name = '0x' || upper(encode(n.sid, 'hex'))
                         AND   p.collection_time =
                               (
                                   SELECT max(l.collection_time)
                                   FROM collect.agent_permission_snapshots AS l
                                   WHERE l.server_id = $1
                                   AND   l.identity_id = n.identity_id
                               )
                     )
           ) AS named_at
    FROM named AS n

    UNION ALL

    /* A contained user signs in under its user name, which can differ between the databases that hold its sid.
       The marked name counts only in a database where a capture found the sid under it. */
    SELECT CASE WHEN h.last_marked_at IS NOT NULL THEN h.principal_name END AS principal_name,
           u.object_name AS current_name,
           h.database_name,
           /* The first capture of another name, or of no user, after the last capture of the marked name in the database. */
           (
               SELECT min(s.collection_time)
               FROM collect.agent_permission_snapshots AS s
               WHERE s.server_id = $1
               AND   s.identity_id = h.identity_id
               AND   s.database_name = h.database_name
               AND   s.row_type IN ($8, $10)
               AND   s.collection_time > h.last_marked_at
           ) AS named_at
    FROM
    (
        SELECT ai.identity_id,
               ai.principal_name,
               d.database_name,
               max(d.collection_time) FILTER (WHERE d.object_name = ai.principal_name) AS last_marked_at
        FROM effective AS ai
        JOIN collect.agent_permission_snapshots AS d
          ON  d.server_id = $1
          AND d.identity_id = ai.identity_id
          AND d.row_type = $8
        WHERE ai.kind = $9
        GROUP BY ai.identity_id, ai.principal_name, d.database_name
    ) AS h
    LEFT JOIN collect.agent_permission_snapshots AS u
      ON  u.server_id = $1
      AND u.identity_id = h.identity_id
      AND u.database_name = h.database_name
      AND u.row_type = $8
      AND u.collection_time =
          (
              SELECT max(n.collection_time)
              FROM collect.agent_permission_snapshots AS n
              WHERE n.server_id = $1
              AND   n.identity_id = h.identity_id
          )
),
/* The databases where a capture looked for a contained user and found it or did not. An unread database is not one. */
evidence AS MATERIALIZED
(
    SELECT DISTINCT
           e.identity_id,
           e.database_name
    FROM collect.agent_permission_snapshots AS e
    WHERE e.server_id = $1
    AND   e.identity_kind = $9
    AND   e.row_type IN ($8, $10)
)
SELECT DISTINCT ON (q.login_name) q.login_name, q.program_name, q.collection_time, NULLIF(q.database_name, '')
FROM collect.query_snapshots AS q
WHERE q.server_id = $1
AND   q.collection_time > $2
AND   q.login_name <> ''
AND   q.program_name ILIKE ANY ($3)
AND   NOT EXISTS
      (
          SELECT 1
          FROM marked AS m
          WHERE (m.database_name IS NULL OR q.database_name = m.database_name)
          AND   (q.login_name = m.current_name
                 OR (q.login_name = m.principal_name AND (m.named_at IS NULL OR q.collection_time <= m.named_at)))
      )
AND   NOT EXISTS
      (
          SELECT 1
          FROM effective AS ai
          WHERE ai.kind = $9
          AND   ai.principal_name = q.login_name
          AND   q.database_name <> ''
          AND   NOT EXISTS
                (
                    SELECT 1
                    FROM evidence AS e
                    WHERE e.identity_id = ai.identity_id
                    AND   e.database_name = q.database_name
                )
      )
AND   NOT ($5 AND EXISTS
      (
          SELECT 1
          FROM collect.agent_alert_marks AS am
          WHERE am.server_id = $1
          AND   am.mark_key = $6 || q.login_name
      ))
ORDER BY q.login_name, q.collection_time DESC, q.program_name
LIMIT 200");
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(AgentProgramPatterns.LikePatterns.ToArray());
        command.Parameters.AddWithValue(AgentGrant.LoginName);
        command.Parameters.AddWithValue(unrecordedOnly);
        command.Parameters.AddWithValue(LoginMarkPrefix);
        command.Parameters.AddWithValue(AgentGrant.Principal);
        command.Parameters.AddWithValue(AgentGrant.DatabaseUser);
        command.Parameters.AddWithValue(AgentIdentity.ContainedUser);
        command.Parameters.AddWithValue(AgentGrant.NoDatabaseUser);
        var logins = new List<SuggestedAgentLogin>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            logins.Add(new SuggestedAgentLogin(reader.GetString(0), reader.GetString(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
                reader.IsDBNull(3) ? null : reader.GetString(3)));
        }

        return logins;
    }

    /// <summary>
    /// The marked logins, not contained users, under the name the newest capture found, or else the marked name. A sid that capture did not
    /// find can be newer than it, so <paramref name="nameOfSid"/> gives its name, and with none the mark is left out: a login of the marked
    /// name is another one. A mark for the server wins over a fleet mark of the same login.
    /// </summary>
    public static async Task<IReadOnlyList<AgentLogin>> ReadLoginsForServerAsync(
        NpgsqlDataSource store, int serverId, Func<byte[], CancellationToken, Task<string?>> nameOfSid, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(nameOfSid);
        await using var command = store.CreateCommand(@"
SELECT ai.identity_id,
       CASE
           /* The capture is of the sid the mark had before. */
           WHEN ai.sid IS NOT NULL AND c.sid <> '0x' || upper(encode(ai.sid, 'hex')) THEN ai.principal_name
           ELSE COALESCE(c.login_name, ai.principal_name)
       END AS login_name,
       CASE WHEN c.is_absent THEN ai.sid END AS absent_sid
FROM config.agent_identities AS ai
CROSS JOIN LATERAL
(
    SELECT max(s.object_name) FILTER (WHERE s.row_type = $2) AS login_name,
           max(s.object_name) FILTER (WHERE s.row_type = $4) AS sid,
           COALESCE(bool_or(s.row_type = $5), false) AS is_absent
    FROM collect.agent_permission_snapshots AS s
    WHERE s.server_id = $1
    AND   s.identity_id = ai.identity_id
    AND   s.collection_time =
          (
              SELECT max(n.collection_time)
              FROM collect.agent_permission_snapshots AS n
              WHERE n.server_id = $1
              AND   n.identity_id = ai.identity_id
          )
) AS c
WHERE ai.kind = $3
AND   (ai.server_id = $1 OR ai.server_id IS NULL)
ORDER BY ai.server_id NULLS LAST, ai.identity_id");
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(AgentGrant.LoginName);
        command.Parameters.AddWithValue(AgentIdentity.Login);
        command.Parameters.AddWithValue(AgentGrant.Principal);
        command.Parameters.AddWithValue(AgentGrant.Absent);
        var marks = new List<(long IdentityId, string LoginName, byte[]? AbsentSid)>();
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                marks.Add((reader.GetInt64(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetFieldValue<byte[]>(2)));
            }
        }

        var logins = new List<AgentLogin>();
        foreach (var (identityId, loginName, absentSid) in marks)
        {
            if ((absentSid is null ? loginName : await nameOfSid(absentSid, cancellationToken)) is { } name)
            {
                logins.Add(new AgentLogin(identityId, name));
            }
        }

        return logins.DistinctBy(static l => l.LoginName).ToList();
    }

    private static async Task<List<MarkedAgentIdentity>> ReadAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var marks = new List<MarkedAgentIdentity>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            marks.Add(new MarkedAgentIdentity(
                new AgentIdentity(reader.GetInt64(0), reader.GetString(1), reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3), EveryServer: reader.IsDBNull(4)),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.GetString(5),
                reader.GetDateTime(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return marks;
    }
}
