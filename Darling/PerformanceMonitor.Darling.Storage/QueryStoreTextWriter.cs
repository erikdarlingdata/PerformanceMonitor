/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One statement's text as the fetch returned it.</summary>
/// <param name="QueryHash">SQL Server's <c>query_hash</c>. The probe compares it with the live one, and a changed hash is a
/// reason to fetch the text again (#2312), not proof that the id names another statement (#14177).</param>
/// <param name="FirstCompiledUtc">When Query Store first compiled the statement (UTC). Null is not known.</param>
public readonly record struct FetchedQueryText(long QueryId, string? QueryText, string? QueryHash, DateTime? FirstCompiledUtc = null);

/// <summary>
/// Lands what the query-text fetch returned into <see cref="QueryStoreTextStore"/> (#2150). There is no content dimension to write
/// first, so there is no torn-write ordering, no digest, and no transaction: a single upsert lands or it does not.
/// </summary>
public static class QueryStoreTextWriter
{
    /// <summary>
    /// Stores a fetch's statement text for one database and returns the stored <c>query_id</c>s in supplied order, which the
    /// caller clears from its budget-carry-over set (#2312).
    /// <para>Null text is stored as null (fetched, nothing there): readers <c>COALESCE</c> onto the fact row, and the row stops
    /// the probe re-selecting the id.</para>
    /// <para>Each text goes through the statement filter and the filtered value is stored, a named statement as the marker (#4348).
    /// A text the filter could not judge because its batch budget ran out (<see cref="SensitiveStatements.Session.TryText"/>
    /// false) is DROPPED: the store is write-once per (query_id, query_hash), so a stored marker would stand for good, while an
    /// absent row is fetched again. A dropped id is not returned. <paramref name="scrub"/> is the cycle's session, null starts
    /// a standalone one.</para>
    /// </summary>
    public static async Task<IReadOnlyList<long>> WriteAsync(
        NpgsqlConnection connection,
        int serverId,
        string databaseName,
        IReadOnlyList<FetchedQueryText> texts,
        DateTime collectionTimeUtc,
        int commandTimeoutSeconds,
        SensitiveStatements.Session? scrub = null,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        if (texts is null)
        {
            throw new ArgumentNullException(nameof(texts));
        }

        var landed = new List<long>(texts.Count);
        if (texts.Count == 0)
        {
            return landed;
        }

        scrub ??= new SensitiveStatements.Session();
        var serverIds = new List<int>(texts.Count);
        var databases = new List<string>(texts.Count);
        var queryIds = new List<long>(texts.Count);
        var bodies = new List<string?>(texts.Count);
        var hashes = new List<string?>(texts.Count);
        var stamps = new List<DateTime>(texts.Count);
        var firstCompiled = new List<DateTime?>(texts.Count);

        /* Naive() on the stamp, not the raw UTC value: last_seen is a ::timestamp parameter, and Npgsql
           infers timestamptz from a Kind=Utc value and lets Postgres convert it into the session zone on the
           way in (#1969). A last_seen written at the wrong hour ages rows out ahead of the facts that
           reference them, and does it silently. */
        var stamp = QueryStorePlanMap.Naive(collectionTimeUtc);

        foreach (var text in texts)
        {
            /* #4348: judged HERE, before the row is built, so what is stored is the filtered value. A text the
               budget left unjudged is dropped from the batch (see the method comment), not stored as the marker. */
            if (!scrub.TryText(text.QueryText, out var body))
            {
                continue;
            }

            landed.Add(text.QueryId);

            serverIds.Add(serverId);
            databases.Add(databaseName);
            queryIds.Add(text.QueryId);
            bodies.Add(body);
            hashes.Add(text.QueryHash);
            stamps.Add(stamp);
            firstCompiled.Add(text.FirstCompiledUtc is { } compiled ? QueryStorePlanMap.Naive(compiled) : null);
        }

        if (landed.Count == 0)
        {
            return landed;
        }

        /* #2776: explicit store-side budget, same reason as the plan writer. Text bodies are not compressed
           and carry no decompression cost on the way in, so this upsert is the cheaper of the two writes —
           but it was inheriting the same unchosen 30s default, and a cancel here has the identical effect:
           the ids read as still-missing and the target re-ships the same statements next cycle. */
        using var upsert = new NpgsqlCommand(QueryStoreTextStore.UpsertSql, connection) { CommandTimeout = commandTimeoutSeconds };
        upsert.Parameters.AddWithValue(serverIds.ToArray());
        upsert.Parameters.AddWithValue(databases.ToArray());
        upsert.Parameters.AddWithValue(queryIds.ToArray());
        upsert.Parameters.AddWithValue(bodies.ToArray());
        upsert.Parameters.AddWithValue(hashes.ToArray());
        upsert.Parameters.AddWithValue(stamps.ToArray());
        upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = firstCompiled.ToArray() });
        await upsert.ExecuteNonQueryAsync(cancellationToken);

        return landed;
    }
}
