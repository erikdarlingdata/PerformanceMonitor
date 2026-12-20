/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V387 (#12189): <c>config.pg_server_certificate</c>, one row per PostgreSQL target holding the TLS certificate the server last presented to the
/// collector, with the time it was seen. A new empty table: nothing is scanned and no existing table is altered. One row per server, replaced in
/// place, so there is no time series and nothing for retention to prune. A row goes with its server (<c>ON DELETE CASCADE</c>). An older build never
/// reads or writes it, so a rollback reads nothing differently.
/// </summary>
public static class PgServerCertificateTable
{
    /// <summary>The store schema version that has <see cref="TableName"/>.</summary>
    public const int Version = 387;

    public const string TableName = "pg_server_certificate";

    /// <summary>A certificate was captured at a TLS handshake: the date and name columns are set.</summary>
    public const string StatePresented = "presented";

    /// <summary>Written by the first build of this table for a verifying SSL Mode, before the daily probe replaced it. No build writes it now, and the check constraint still accepts it.</summary>
    public const string StateNotExposed = "not_exposed";

    /// <summary>The server was reached without TLS (SSL Mode Disable, or Prefer and Allow when the server did not offer it).</summary>
    public const string StateNone = "none";

    /// <summary>The rung's script.</summary>
    public const string MigrationSql = """
CREATE TABLE IF NOT EXISTS config.pg_server_certificate
(
    server_id integer NOT NULL,
    seen_time timestamp NOT NULL,
    tls_state text NOT NULL,
    not_before timestamp,
    not_after timestamp,
    subject text,
    issuer text,
    thumbprint text,
    CONSTRAINT pk_pg_server_certificate PRIMARY KEY (server_id),
    CONSTRAINT fk_pg_server_certificate_server FOREIGN KEY (server_id)
        REFERENCES config.config_monitored_servers (server_id) ON DELETE CASCADE,
    CONSTRAINT ck_pg_server_certificate_state CHECK (tls_state IN ('presented', 'not_exposed', 'none'))
);
""";

    /// <summary>The replace-in-place write. <c>$1</c> server_id, <c>$2</c> seen time (naive UTC), <c>$3</c> state, <c>$4</c>-<c>$8</c> not_before, not_after, subject, issuer, thumbprint.</summary>
    public const string UpsertSql = """
INSERT INTO config.pg_server_certificate
    (server_id, seen_time, tls_state, not_before, not_after, subject, issuer, thumbprint)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (server_id) DO UPDATE SET
    seen_time = EXCLUDED.seen_time,
    tls_state = EXCLUDED.tls_state,
    not_before = EXCLUDED.not_before,
    not_after = EXCLUDED.not_after,
    subject = EXCLUDED.subject,
    issuer = EXCLUDED.issuer,
    thumbprint = EXCLUDED.thumbprint
""";

    /// <summary>The read. <c>$1</c> server_id.</summary>
    public const string ReadSql = """
SELECT seen_time, tls_state, not_before, not_after, subject, issuer, thumbprint
FROM config.pg_server_certificate
WHERE server_id = $1
""";

    /// <summary>What the store holds for one server. The times are naive UTC read as <see cref="DateTimeKind.Utc"/>.</summary>
    public sealed record Row(
        DateTime SeenUtc, string State, DateTime? NotBeforeUtc, DateTime? NotAfterUtc, string? Subject, string? Issuer, string? Thumbprint);

    /// <summary>Replaces the server's row. A null <paramref name="certificate"/> stores the state alone, with the certificate columns NULL.</summary>
    public static async Task UpsertAsync(
        NpgsqlDataSource postgres, int serverId, string state, DateTime seenUtc, PostgresServerCertificateObserver.Snapshot? certificate,
        CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken).ConfigureAwait(false);
        await using var command = new NpgsqlCommand(UpsertSql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, Naive(seenUtc));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, state);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, certificate is null ? DBNull.Value : Naive(certificate.NotBeforeUtc));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, certificate is null ? DBNull.Value : Naive(certificate.NotAfterUtc));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)certificate?.Subject ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)certificate?.Issuer ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)certificate?.Thumbprint ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /* The store's timestamp columns are naive UTC, and Npgsql refuses a Utc-kind value for them. */
    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    /// <summary>The server's row, or null when none was written.</summary>
    public static async Task<Row?> ReadAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken).ConfigureAwait(false);
        return await ReadAsync(connection, serverId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The server's row read on an open connection, or null when none was written.</summary>
    public static async Task<Row?> ReadAsync(NpgsqlConnection connection, int serverId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ReadSql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
        command.Parameters.AddWithValue(serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);
        return new Row(
            Utc(reader.GetDateTime(0)), reader.GetString(1),
            reader.IsDBNull(2) ? null : Utc(reader.GetDateTime(2)),
            reader.IsDBNull(3) ? null : Utc(reader.GetDateTime(3)),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.IsDBNull(6) ? null : reader.GetString(6));
    }
}
