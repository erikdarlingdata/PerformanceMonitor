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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// One Identity Capacity exclusion (#10154): an identity column the operator manages by hand (values assigned with <c>IDENTITY_INSERT</c> that
/// reuse the gaps, or a range that also uses the negative side), so its percent used does not say the table is running out. An excluded column
/// still shows in the Identity Capacity tab and in <c>get_identity_capacity</c>, marked excluded with this reason, but it bands nothing: it is not
/// counted on the server's card or the fleet tile and the Identity Capacity alert does not judge it.
/// </summary>
/// <param name="Id">The row id; <c>remove_identity_capacity_exclusion</c> takes it.</param>
/// <param name="ServerId">The one server it covers, or null for every server.</param>
/// <param name="ServerName">The covered server's registered name, null for every server.</param>
/// <param name="DatabasePattern">The database: a name, or a <c>LIKE</c> pattern (<c>%</c> any run of characters, <c>_</c> one character), compared without case.</param>
/// <param name="SchemaName">The schema, compared without case.</param>
/// <param name="TableName">The table, compared without case.</param>
/// <param name="ColumnName">The identity column, compared without case.</param>
/// <param name="Reason">Why the column is excluded, shown beside it.</param>
/// <param name="SetBy">Who set it.</param>
/// <param name="UpdatedAt">When it was set or last changed (UTC).</param>
public sealed record IdentityCapacityExclusion(
    long Id,
    int? ServerId,
    string? ServerName,
    string DatabasePattern,
    string SchemaName,
    string TableName,
    string ColumnName,
    string Reason,
    string SetBy,
    DateTime UpdatedAt)
{
    /// <summary>Whether this exclusion covers the column <paramref name="database"/>.<paramref name="schema"/>.<paramref name="table"/>.<paramref name="column"/> on <paramref name="serverId"/>.</summary>
    public bool Covers(int serverId, string? database, string? schema, string? table, string? column) =>
        (ServerId is null || ServerId == serverId)
        && database is not null
        && string.Equals(SchemaName, schema, StringComparison.OrdinalIgnoreCase)
        && string.Equals(TableName, table, StringComparison.OrdinalIgnoreCase)
        && string.Equals(ColumnName, column, StringComparison.OrdinalIgnoreCase)
        && IdentityCapacityExclusionStore.Like(database, DatabasePattern);
}

/// <summary>
/// V336 (#10154): <c>config.identity_capacity_exclusions</c>, and the one copy of the SQL over it. The MCP tools
/// <c>get_identity_capacity_exclusions</c>, <c>set_identity_capacity_exclusion</c> and <c>remove_identity_capacity_exclusion</c> write and list it;
/// every read that judges identity columns (<see cref="DarlingIdentityCapacityReader"/>, the fleet tile's read, the alert) applies it through
/// <see cref="Find"/>. The table is small and read on every judgement, so a change takes effect on the next read with no reload.
///
/// <para>A rung of its own, not a column scope on <c>config.config_threshold_overrides</c>: an override is one value for an exact server and an
/// exact database, keyed by threshold, and every override surface (web, MCP, Viewer, the agent's undo) reads that shape. An exclusion names a
/// column, matches the database with <c>LIKE</c> (the same table lives in many client databases) and may cover every server. The rows hold no
/// secret. An older build never reads the table, so rolling back past this rung brings the column's band back and loses nothing else.</para>
/// </summary>
public static class IdentityCapacityExclusionStore
{
    /// <summary>The store schema version that has the table.</summary>
    public const int Version = 336;

    /// <summary>The table, and the viewer probe's sentinel.</summary>
    public const string Table = "config.identity_capacity_exclusions";

    /// <summary>The longest name or pattern a row holds: a SQL Server <c>sysname</c>.</summary>
    public const int MaxNameLength = 128;

    /// <summary>The longest reason a row holds.</summary>
    public const int MaxReasonLength = 500;

    /// <summary>
    /// The DDL of the rung. A server-scoped row goes with its server (<c>ON DELETE CASCADE</c>, as the threshold overrides do). One row per
    /// scope: the unique index folds case the way the match does, and a NULL server (every server) is one scope of its own.
    /// </summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS config.identity_capacity_exclusions
(
    id bigint GENERATED ALWAYS AS IDENTITY,
    server_id integer,
    database_pattern text NOT NULL,
    schema_name text NOT NULL,
    table_name text NOT NULL,
    column_name text NOT NULL,
    reason text NOT NULL,
    set_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_identity_capacity_exclusions PRIMARY KEY (id),
    CONSTRAINT fk_identity_capacity_exclusions_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ck_identity_capacity_exclusions_names CHECK (btrim(database_pattern) <> '' AND btrim(schema_name) <> '' AND btrim(table_name) <> '' AND btrim(column_name) <> ''),
    CONSTRAINT ck_identity_capacity_exclusions_reason CHECK (btrim(reason) <> ''),
    CONSTRAINT ck_identity_capacity_exclusions_set_by CHECK (btrim(set_by) <> '')
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_identity_capacity_exclusions_scope
    ON config.identity_capacity_exclusions ((coalesce(server_id, 0)), lower(database_pattern), lower(schema_name), lower(table_name), lower(column_name));
""";

    private const string Columns =
        "e.id, e.server_id, s.name, e.database_pattern, e.schema_name, e.table_name, e.column_name, e.reason, e.set_by, e.updated_at";

    private const string From =
        " FROM config.identity_capacity_exclusions AS e LEFT JOIN config.config_monitored_servers AS s ON s.server_id = e.server_id";

    /// <summary>Every exclusion, or (with $1 set) the ones that cover that server: its own and the every-server ones. Every-server rows first.</summary>
    public const string ReadSql = "SELECT " + Columns + From +
        " WHERE ($1::integer IS NULL OR e.server_id IS NULL OR e.server_id = $1)" +
        " ORDER BY e.server_id NULLS FIRST, lower(e.database_pattern), lower(e.schema_name), lower(e.table_name), lower(e.column_name), e.id";

    /// <summary>The one row of a scope: $1 server (null = every server), $2 database pattern, $3 schema, $4 table, $5 column.</summary>
    public const string FindSql = "SELECT " + Columns + From +
        " WHERE coalesce(e.server_id, 0) = coalesce($1::integer, 0) AND lower(e.database_pattern) = lower($2) AND lower(e.schema_name) = lower($3)" +
        " AND lower(e.table_name) = lower($4) AND lower(e.column_name) = lower($5)";

    /// <summary>One row by id.</summary>
    public const string FindByIdSql = "SELECT " + Columns + From + " WHERE e.id = $1";

    /// <summary>Sets a scope's row: inserts it, or replaces the reason (and the names' spelling) of the row the scope already has.</summary>
    public const string UpsertSql = """
INSERT INTO config.identity_capacity_exclusions (server_id, database_pattern, schema_name, table_name, column_name, reason, set_by)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT ((coalesce(server_id, 0)), lower(database_pattern), lower(schema_name), lower(table_name), lower(column_name)) DO UPDATE
SET database_pattern = EXCLUDED.database_pattern,
    schema_name = EXCLUDED.schema_name,
    table_name = EXCLUDED.table_name,
    column_name = EXCLUDED.column_name,
    reason = EXCLUDED.reason,
    set_by = EXCLUDED.set_by,
    updated_at = now()
RETURNING id
""";

    /// <summary>Removes one row by id.</summary>
    public const string DeleteSql = "DELETE FROM config.identity_capacity_exclusions WHERE id = $1";

    /// <summary>Every exclusion (<paramref name="serverId"/> null), or the ones that cover that server.</summary>
    public static async Task<List<IdentityCapacityExclusion>> ReadAsync(
        NpgsqlDataSource postgres, int? serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(ReadSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)serverId ?? DBNull.Value });
        return await ReadRowsAsync(command, cancellationToken);
    }

    /// <summary>The row of one scope, or null.</summary>
    public static async Task<IdentityCapacityExclusion?> FindAsync(
        NpgsqlDataSource postgres, int? serverId, string databasePattern, string schemaName, string tableName, string columnName,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(FindSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)serverId ?? DBNull.Value });
        command.Parameters.AddWithValue(databasePattern);
        command.Parameters.AddWithValue(schemaName);
        command.Parameters.AddWithValue(tableName);
        command.Parameters.AddWithValue(columnName);
        return (await ReadRowsAsync(command, cancellationToken)).FirstOrDefault();
    }

    /// <summary>One row by id, or null.</summary>
    public static async Task<IdentityCapacityExclusion?> FindByIdAsync(
        NpgsqlDataSource postgres, long id, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(FindByIdSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(id);
        return (await ReadRowsAsync(command, cancellationToken)).FirstOrDefault();
    }

    /// <summary>Sets the row of a scope and returns its id.</summary>
    public static async Task<long> SetAsync(
        NpgsqlDataSource postgres, int? serverId, string databasePattern, string schemaName, string tableName, string columnName,
        string reason, string setBy, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(UpsertSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)serverId ?? DBNull.Value });
        command.Parameters.AddWithValue(databasePattern);
        command.Parameters.AddWithValue(schemaName);
        command.Parameters.AddWithValue(tableName);
        command.Parameters.AddWithValue(columnName);
        command.Parameters.AddWithValue(reason);
        command.Parameters.AddWithValue(setBy);
        return (long)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>Removes one row by id; true when a row was removed.</summary>
    public static async Task<bool> RemoveAsync(
        NpgsqlDataSource postgres, long id, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(DeleteSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(id);
        return await command.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    /// <summary>
    /// The exclusion that covers the column, or null. With more than one, a server's own row wins over an every-server one (the list is read
    /// every-server first), then the first in the list.
    /// </summary>
    public static IdentityCapacityExclusion? Find(
        IReadOnlyList<IdentityCapacityExclusion>? exclusions, int serverId, string? database, string? schema, string? table, string? column)
    {
        if (exclusions is null || exclusions.Count == 0 || column is null)
            return null;

        IdentityCapacityExclusion? found = null;
        foreach (var exclusion in exclusions)
        {
            if (!exclusion.Covers(serverId, database, schema, table, column))
                continue;
            if (exclusion.ServerId is not null)
                return exclusion;
            found ??= exclusion;
        }

        return found;
    }

    /// <summary>
    /// SQL <c>LIKE</c> without case: <c>%</c> matches any run of characters (none too), <c>_</c> exactly one, every other character itself
    /// (compared with <see cref="char.ToUpperInvariant"/>). No escape character: a database name with <c>_</c> in it is matched by the same
    /// <c>_</c>, which matches any one character.
    /// </summary>
    public static bool Like(string value, string pattern)
    {
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(pattern);
        int v = 0, p = 0, starP = -1, starV = 0;
        while (v < value.Length)
        {
            if (p < pattern.Length && (pattern[p] == '_' || (pattern[p] != '%' && char.ToUpperInvariant(pattern[p]) == char.ToUpperInvariant(value[v]))))
            {
                v++;
                p++;
            }
            else if (p < pattern.Length && pattern[p] == '%')
            {
                starP = p++;
                starV = v;
            }
            else if (starP >= 0)
            {
                p = starP + 1;
                v = ++starV;
            }
            else
            {
                return false;
            }
        }

        while (p < pattern.Length && pattern[p] == '%')
            p++;
        return p == pattern.Length;
    }

    private static async Task<List<IdentityCapacityExclusion>> ReadRowsAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<IdentityCapacityExclusion>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new IdentityCapacityExclusion(
                reader.GetInt64(0),
                reader.IsDBNull(1) ? null : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetString(5),
                reader.GetString(6),
                reader.GetString(7),
                reader.GetString(8),
                DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc)));
        }

        return rows;
    }
}
