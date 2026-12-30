/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>One row of <c>agent_identities</c>. A null <see cref="ServerId"/> is every server.</summary>
public sealed record MarkedAgentIdentity(AgentIdentity Identity, int? ServerId, string MarkedBy, DateTime MarkedAtUtc, string? Note);

/// <summary>The sid and note a repeated mark replaced.</summary>
internal sealed record ReplacedAgentMark(byte[]? Sid, string? Note);

/// <summary>A login whose sampled sessions carry an agent-like program name.</summary>
public sealed record SuggestedAgentLogin(string LoginName, string ProgramName, DateTime LastSeenUtc, string? DatabaseName);

/// <summary>A stored grant change that no alert has announced yet.</summary>
internal sealed record StoredAgentChange(long ChangeId, long IdentityId, string PrincipalName, string Kind, DateTime CaptureTime, AgentGrantChange Difference);

/// <summary>
/// v97 (#14085), the twin of Darling's <c>AgentIdentityTables</c>: the marked agent identities, the grants that appeared or vanished
/// between two captures, and when each standing alert last went out. The captures are a generated collector table.
/// </summary>
internal sealed partial class AgentIdentityStore(DuckDbInitializer db)
{
    /// <summary>The <c>agent_alert_marks</c> key of a login already recorded is this and the login's name.</summary>
    internal const string LoginMarkPrefix = "login:";

    /// <summary>How long a grant change stays in <c>agent_permission_changes</c>.</summary>
    internal const int ChangeRetentionDays = 365;

    private const string MarkColumns =
        "SELECT identity_id, principal_name, kind, hex(sid), server_id, marked_by, marked_at, note FROM agent_identities";

    /// <summary>
    /// Marks an identity. Marking it again keeps its id, so its captures still compare. The exclusive lock keeps one row per mark,
    /// because DuckDB takes no ON CONFLICT on an expression index. <c>Replaced</c> is null for a new mark.
    /// </summary>
    internal async Task<(long IdentityId, ReplacedAgentMark? Replaced)> MarkAsync(int? serverId, string principalName, string kind, byte[]? sid, string markedBy, string? note)
    {
        if (!AgentIdentity.Kinds.Contains(kind))
        {
            throw new ArgumentException($"'{kind}' is not an identity kind.", nameof(kind));
        }

        if (kind != AgentIdentity.Login && sid is null)
        {
            throw new ArgumentException("A database user needs its sid.", nameof(sid));
        }

        using var writeLock = db.AcquireWriteLock();
        PreservedTableRestore.ThrowIfRestorePending(db.ArchivePath, "agent_identities");
        using var connection = db.CreateConnection();
        await connection.OpenAsync();
        var existing = (await ReadMarksAsync(connection, MarkColumns + @"
WHERE server_id IS NOT DISTINCT FROM $1
AND   kind = $2
AND   principal_name = $3
AND   (kind = 'login' OR hex(sid) = $4)", serverId, kind, principalName, sid is null ? null : Convert.ToHexString(sid))).FirstOrDefault();

        /* An id is never used twice, so a new mark cannot compare against a removed mark's captures. */
        var id = existing?.Identity.IdentityId ?? CollectionIdGenerator.Next();
        using var write = Command(connection, existing is not null
            ? "UPDATE agent_identities SET sid = unhex($2), marked_by = $3, marked_at = $4, note = $5 WHERE identity_id = $1"
            : "INSERT INTO agent_identities (identity_id, sid, marked_by, marked_at, note, server_id, principal_name, kind) VALUES ($1, unhex($2), $3, $4, $5, $6, $7, $8)",
            id, sid is null ? null : Convert.ToHexString(sid), markedBy, Unspecified(DateTime.UtcNow), note);
        if (existing is null)
        {
            Add(write, serverId, principalName, kind);
        }

        await write.ExecuteNonQueryAsync();
        return (id, existing is null ? null : new ReplacedAgentMark(existing.Identity.Sid, existing.Note));
    }

    /// <summary>Removes a mark. The captures and changes already stored stay until their retention ends.</summary>
    internal async Task<bool> UnmarkAsync(long identityId)
    {
        using var writeLock = db.AcquireWriteLock();
        PreservedTableRestore.ThrowIfRestorePending(db.ArchivePath, "agent_identities");
        using var connection = db.CreateConnection();
        await connection.OpenAsync();
        using var command = Command(connection, "DELETE FROM agent_identities WHERE identity_id = $1", identityId);
        return await command.ExecuteNonQueryAsync() > 0;
    }

    internal Task<List<MarkedAgentIdentity>> ListAsync() =>
        WithReadLockAsync(connection => ReadMarksAsync(connection, MarkColumns + " ORDER BY principal_name, identity_id"));

    /// <summary>The identities that apply to one server. A mark for the server wins over a fleet mark of the same principal.</summary>
    internal Task<List<AgentIdentity>> ReadForServerAsync(int serverId) => WithReadLockAsync(async connection =>
        (await ReadMarksAsync(connection, MarkColumns + " WHERE server_id = $1 OR server_id IS NULL ORDER BY server_id NULLS LAST, identity_id", serverId))
            .Select(static m => m.Identity)
            .DistinctBy(PrincipalKey)
            .ToList());

    /// <summary>
    /// The logins seen since <paramref name="sinceUtc"/> with an agent-like program name, without the marked logins and contained users,
    /// by the rules of Darling's <c>SuggestAsync</c>. With <paramref name="unrecordedOnly"/> a login that has an alert mark is left out too.
    /// </summary>
    internal Task<List<SuggestedAgentLogin>> SuggestAsync(int serverId, DateTime sinceUtc, bool unrecordedOnly = false) => WithReadLockAsync(async connection =>
    {
        var programs = string.Join(" OR ", AgentProgramPatterns.LikePatterns.Select(static p => $"q.program_name ILIKE '{p}'"));
        /* A store reset moves the samples to the archive (#14085). Only the archive files that can hold the window are read. */
        var snapshots = db.ArchiveFilesRelationFrom("query_snapshots", Unspecified(sinceUtc)) ?? "v_query_snapshots";
        using var command = Command(connection, $@"
WITH samples AS MATERIALIZED
(
    SELECT q.login_name, q.program_name, q.collection_time, q.database_name
    FROM {snapshots} AS q
    WHERE q.server_id = $1
    AND   q.collection_time > $2
    AND   q.login_name <> ''
    AND   ({programs})
),
/* One mark per identity, the one ReadForServerAsync picks for the capture. */
marks AS MATERIALIZED
(
    SELECT ai.identity_id, ai.principal_name, ai.kind, ai.sid
    FROM agent_identities AS ai
    WHERE ai.server_id = $1
    OR    ai.server_id IS NULL
    QUALIFY row_number() OVER
            (
                PARTITION BY ai.kind, ai.principal_name, CASE WHEN ai.kind = '{AgentIdentity.Login}' THEN '' ELSE COALESCE(hex(ai.sid), '') END
                ORDER BY ai.server_id NULLS LAST, ai.identity_id
            ) = 1
),
captures AS MATERIALIZED
(
    SELECT s.identity_id, s.collection_time, s.row_type, s.database_name, s.object_name
    FROM v_agent_permission_snapshots AS s
    WHERE s.server_id = $1
    AND   s.identity_id IN (SELECT m.identity_id FROM marks AS m)
),
newest AS MATERIALIZED
(
    SELECT c.identity_id, max(c.collection_time) AS collection_time
    FROM captures AS c
    GROUP BY c.identity_id
),
current_names AS MATERIALIZED
(
    SELECT c.identity_id, min(c.object_name) AS object_name
    FROM captures AS c
    JOIN newest AS n
      ON  n.identity_id = c.identity_id
      AND n.collection_time = c.collection_time
    WHERE c.row_type = '{AgentGrant.LoginName}'
    GROUP BY c.identity_id
),
other_names AS
(
    SELECT c.identity_id, max(c.collection_time) AS last_at
    FROM captures AS c
    JOIN current_names AS cn
      ON cn.identity_id = c.identity_id
    WHERE c.row_type = '{AgentGrant.LoginName}'
    AND   c.object_name <> cn.object_name
    GROUP BY c.identity_id
),
/* The first capture of the current name, when the newest capture found the marked sid. A capture can predate a new sid. */
login_named_at AS
(
    SELECT c.identity_id, min(c.collection_time) AS named_at
    FROM captures AS c
    JOIN current_names AS cn
      ON  cn.identity_id = c.identity_id
      AND cn.object_name = c.object_name
    LEFT JOIN other_names AS o
      ON o.identity_id = c.identity_id
    WHERE c.row_type = '{AgentGrant.LoginName}'
    AND   (o.last_at IS NULL OR c.collection_time > o.last_at)
    AND   c.identity_id IN
          (
              SELECT p.identity_id
              FROM captures AS p
              JOIN newest AS n
                ON  n.identity_id = p.identity_id
                AND n.collection_time = p.collection_time
              JOIN marks AS m
                ON m.identity_id = p.identity_id
              WHERE p.row_type = '{AgentGrant.Principal}'
              AND   p.object_name = '0x' || hex(m.sid)
          )
    GROUP BY c.identity_id
),
/* A contained user signs in under its user name, which can differ between the databases that hold its sid. */
users AS MATERIALIZED
(
    SELECT m.identity_id, m.principal_name, c.database_name,
           max(c.collection_time) FILTER (WHERE c.object_name = m.principal_name) AS last_marked_at
    FROM marks AS m
    JOIN captures AS c
      ON  c.identity_id = m.identity_id
      AND c.row_type = '{AgentGrant.DatabaseUser}'
    WHERE m.kind = '{AgentIdentity.ContainedUser}'
    GROUP BY m.identity_id, m.principal_name, c.database_name
),
/* The first capture of another name, or of no user, after the last capture of the marked name in the database. */
user_named_at AS
(
    SELECT u.identity_id, u.database_name, min(c.collection_time) AS named_at
    FROM users AS u
    JOIN captures AS c
      ON  c.identity_id = u.identity_id
      AND c.database_name = u.database_name
      AND c.row_type IN ('{AgentGrant.DatabaseUser}', '{AgentGrant.NoDatabaseUser}')
      AND c.collection_time > u.last_marked_at
    GROUP BY u.identity_id, u.database_name
),
marked AS MATERIALIZED
(
    SELECT m.principal_name, cn.object_name AS current_name, NULL::VARCHAR AS database_name, na.named_at
    FROM marks AS m
    LEFT JOIN current_names AS cn
      ON cn.identity_id = m.identity_id
    LEFT JOIN login_named_at AS na
      ON na.identity_id = m.identity_id
    WHERE m.kind = '{AgentIdentity.Login}'

    UNION ALL

    SELECT CASE WHEN u.last_marked_at IS NOT NULL THEN u.principal_name END, c.object_name, u.database_name, na.named_at
    FROM users AS u
    JOIN newest AS n
      ON n.identity_id = u.identity_id
    LEFT JOIN captures AS c
      ON  c.identity_id = u.identity_id
      AND c.database_name = u.database_name
      AND c.row_type = '{AgentGrant.DatabaseUser}'
      AND c.collection_time = n.collection_time
    LEFT JOIN user_named_at AS na
      ON  na.identity_id = u.identity_id
      AND na.database_name = u.database_name
),
/* A contained user's marked name counts in a database where no capture could look for it. */
unproven AS MATERIALIZED
(
    SELECT DISTINCT s.login_name, s.database_name
    FROM samples AS s
    JOIN marks AS m
      ON  m.principal_name = s.login_name
      AND m.kind = '{AgentIdentity.ContainedUser}'
    LEFT JOIN captures AS c
      ON  c.identity_id = m.identity_id
      AND c.database_name = s.database_name
      AND c.row_type IN ('{AgentGrant.DatabaseUser}', '{AgentGrant.NoDatabaseUser}')
    WHERE s.database_name <> ''
    AND   c.identity_id IS NULL
)
SELECT DISTINCT ON (q.login_name) q.login_name, q.program_name, q.collection_time, NULLIF(q.database_name, '')
FROM samples AS q
WHERE NOT EXISTS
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
          FROM unproven AS u
          WHERE u.login_name = q.login_name
          AND   u.database_name = q.database_name
      )
{(unrecordedOnly ? $@"AND   NOT EXISTS
      (
          SELECT 1
          FROM agent_alert_marks AS am
          WHERE am.server_id = $1
          AND   am.mark_key = '{LoginMarkPrefix}' || q.login_name
      )" : "")}
ORDER BY q.login_name, q.collection_time DESC, q.program_name
LIMIT 200", serverId, Unspecified(sinceUtc));
        var logins = new List<SuggestedAgentLogin>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            logins.Add(new SuggestedAgentLogin(reader.GetString(0), reader.GetString(1), DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
                reader.IsDBNull(3) ? null : reader.GetString(3)));
        }

        return logins;
    });

    /// <summary>The newest capture of each of these identities on one server.</summary>
    internal Task<Dictionary<long, AgentPermissionGate.Capture>> ReadNewestCapturesAsync(int serverId, IEnumerable<long> identityIds) =>
        WithReadLockAsync(connection => Task.FromResult(AgentPermissionGate.ReadNewest(connection, serverId, identityIds)));

    /// <summary>The oldest unannounced changes of the marked identities, in whole captures: the time bound keeps the row cap from splitting one.</summary>
    internal Task<List<StoredAgentChange>> ReadUnannouncedChangesAsync(int serverId, IEnumerable<long> identityIds) => WithReadLockAsync(async connection =>
    {
        var changes = new List<StoredAgentChange>();
        var ids = IdList(identityIds);
        if (ids.Length == 0)
        {
            return changes;
        }

        using var command = Command(connection, $@"
WITH pending AS
(
    SELECT *
    FROM agent_permission_changes
    WHERE server_id = $1
    AND   identity_id IN ({ids})
    AND   announced_at IS NULL
)
SELECT s.change_id, s.identity_id, s.principal_name, s.identity_kind, s.change_kind = 'appeared', s.row_type, s.database_name, s.permission_name,
       s.permission_state, s.class_desc, s.schema_name, s.object_name, s.column_name, 0, 0, s.capture_time
FROM pending AS s
WHERE s.capture_time <= (SELECT max(f.capture_time) FROM (SELECT p.capture_time FROM pending AS p ORDER BY p.capture_time LIMIT 5000) AS f)
ORDER BY s.capture_time, s.change_id", serverId);
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            changes.Add(new StoredAgentChange(
                reader.GetInt64(0), reader.GetInt64(1), reader.GetString(2), reader.GetString(3), reader.GetDateTime(15),
                new AgentGrantChange(reader.GetBoolean(4), AgentPermissionGate.ReadGrant(reader, 5))));
        }

        return changes;
    });

    internal Task StampAnnouncedAsync(IReadOnlyCollection<long> changeIds, DateTime now) => changeIds.Count == 0
        ? Task.CompletedTask
        : ExecuteAsync($"UPDATE agent_permission_changes SET announced_at = $1 WHERE change_id IN ({IdList(changeIds)})", Unspecified(now));

    internal Task<Dictionary<string, DateTime>> ReadAlertMarksAsync(int serverId) => WithReadLockAsync(async connection =>
    {
        using var command = Command(connection, "SELECT mark_key, alerted_at FROM agent_alert_marks WHERE server_id = $1", serverId);
        var marks = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            marks[reader.GetString(0)] = reader.GetDateTime(1);
        }

        return marks;
    });

    internal Task StampAlertMarksAsync(int serverId, IReadOnlyCollection<string> keys, DateTime now) => WithReadLockAsync(async connection =>
    {
        using var transaction = connection.BeginTransaction();
        foreach (var key in keys)
        {
            using var command = Command(connection, @"
INSERT INTO agent_alert_marks (server_id, mark_key, alerted_at)
VALUES ($1, $2, $3)
ON CONFLICT (server_id, mark_key) DO UPDATE SET alerted_at = EXCLUDED.alerted_at", serverId, key, Unspecified(now));
            await command.ExecuteNonQueryAsync();
        }

        transaction.Commit();
        return keys.Count;
    });

    internal Task ClearAlertMarkAsync(int serverId, string key) =>
        ExecuteAsync("DELETE FROM agent_alert_marks WHERE server_id = $1 AND mark_key = $2", serverId, key);

    /// <summary>Deletes the changes older than <see cref="ChangeRetentionDays"/>. Nothing else shrinks the table.</summary>
    internal async Task<int> PurgeOldChangesAsync(DateTime utcNow)
    {
        using var writeLock = db.AcquireWriteLock(LocalDataService.WriteLockBudget);
        using var connection = db.CreateConnection();
        await connection.OpenAsync();
        using var command = Command(connection, "DELETE FROM agent_permission_changes WHERE capture_time < $1", Unspecified(utcNow.AddDays(-ChangeRetentionDays)));
        return await command.ExecuteNonQueryAsync();
    }

    /// <summary>Reads a sid written as 0x and hexadecimal digits.</summary>
    internal static bool TryParseSid(string text, out byte[]? sid)
    {
        sid = null;
        if (!text.StartsWith("0x", StringComparison.OrdinalIgnoreCase) || text.Length is < 4 or > 172 || text.Length % 2 != 0
            || !text.AsSpan(2).ToString().All(char.IsAsciiHexDigit))
        {
            return false;
        }

        sid = Convert.FromHexString(text.AsSpan(2));
        return true;
    }

    internal static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>The ids as an IN list. They are numbers, so they need no parameter.</summary>
    internal static string IdList(IEnumerable<long> ids) => string.Join(", ", ids.Select(static i => i.ToString(CultureInfo.InvariantCulture)));

    internal static DuckDBCommand Command(DuckDBConnection connection, string sql, params object?[] values)
    {
        var command = connection.CreateCommand();
        command.CommandText = sql;
        Add(command, values);
        return command;
    }

    private static void Add(DuckDBCommand command, params object?[] values)
    {
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }
    }

    private static async Task<List<MarkedAgentIdentity>> ReadMarksAsync(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = Command(connection, sql, values);
        var marks = new List<MarkedAgentIdentity>();
        using DbDataReader reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            marks.Add(new MarkedAgentIdentity(
                new AgentIdentity(reader.GetInt64(0), reader.GetString(1), reader.GetString(2),
                    reader.IsDBNull(3) ? null : Convert.FromHexString(reader.GetString(3)), EveryServer: reader.IsDBNull(4)),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.GetString(5),
                DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return marks;
    }

    /// <summary>One statement under the shared lock, which the collectors' row writes take too.</summary>
    private Task<int> ExecuteAsync(string sql, params object?[] values) => WithReadLockAsync(async connection =>
    {
        using var command = Command(connection, sql, values);
        return await command.ExecuteNonQueryAsync();
    });

    /* The lock belongs to its thread, so the body runs to its end on the thread that took it. DuckDB's calls complete synchronously. */
    private async Task<T> WithReadLockAsync<T>(Func<DuckDBConnection, Task<T>> body)
    {
        using var readLock = db.AcquireReadLock();
        using var connection = db.CreateConnection();
        await connection.OpenAsync();
        return await body(connection);
    }
}
