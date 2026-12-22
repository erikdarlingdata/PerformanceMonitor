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
/// The relation every read of <c>collect.attention_events</c> uses (#9024). Until <see cref="AttentionLegacyCopy"/> drops
/// the legacy table, older rows exist only there, so reading the plain table alone zeroes the Client Timeouts baseline.
/// <para><see cref="DerivedRelation"/> is every legacy row plus plain rows LATER than the server's newest legacy row, so
/// each counts once at any copy progress (<c>UNION ALL</c> would double count). <c>$1</c> = server_id.</para>
/// <para>Writes, the copy, retention and table setup use the plain table, never this class.</para>
/// </summary>
public static class AttentionReadRelation
{
    /// <summary>The relation the reads used before the swap, and still use once the legacy table is gone.</summary>
    public const string PlainRelation = "attention_events";

    private const string LegacyTable = "collect.attention_events_legacy";

    /* The existence check is one catalog lookup. */
    private const int LegacyCheckTimeoutSeconds = 15;

    private const string Columns =
        "attention_event_id, collection_time, server_id, event_time, event_kind, attention_count, database_name, client_app_name, "
        + "client_hostname, session_id, interrupt_duration_us, statement_fingerprint, statement_text";

    /// <summary>The derived table that stands in for the plain relation while the legacy table exists. Binds <c>$1</c> = server_id.</summary>
    public const string DerivedRelation =
        "(SELECT " + Columns + " FROM " + LegacyTable
        + " UNION ALL SELECT " + Columns + " FROM collect.attention_events"
        + " WHERE collection_time > COALESCE((SELECT MAX(l.collection_time) FROM " + LegacyTable + " AS l WHERE l.server_id = $1), '-infinity'::timestamp)"
        + ") AS attention_events";

    /// <summary>
    /// Runs <paramref name="read"/> with the relation text to read. A read that hits an undefined table (SQLSTATE 42P01) on the derived text
    /// runs once more with the plain relation: the copy dropped the legacy table between the check and the read, which happens once per store.
    /// </summary>
    public static async Task<T> ReadAsync<T>(
        NpgsqlConnection connection, Func<string, Task<T>> read, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(read);

        if (!await LegacyExistsAsync(connection, cancellationToken).ConfigureAwait(false))
        {
            return await read(PlainRelation).ConfigureAwait(false);
        }

        try
        {
            return await read(DerivedRelation).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return await read(PlainRelation).ConfigureAwait(false);
        }
    }

    private static async Task<bool> LegacyExistsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT to_regclass('" + LegacyTable + "') IS NOT NULL", connection) { CommandTimeout = LegacyCheckTimeoutSeconds };
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }
}
