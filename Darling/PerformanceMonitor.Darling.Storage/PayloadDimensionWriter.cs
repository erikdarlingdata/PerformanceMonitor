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
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Flushes one collection batch's diverted payloads into the dimension tables (#1767).
/// Runs in the same transaction as the batch's fact COPY, so no session sees a fact row whose digest has no dim row. A dims-first
/// pass is not possible: WritePayload consumes the delta state, so a second call would report every delta as zero.
/// </summary>
public static class PayloadDimensionWriter
{
    /// <summary>
    /// Upserts every distinct payload the batch accumulated, one statement per dimension table with the batch as two parallel arrays.
    /// Callers pass the batch's collection time as the last-seen watermark so a replayed batch cannot stamp content fresher than its rows.
    ///
    /// <para><paramref name="commandTimeoutSeconds"/> defaults to null (Npgsql's default). Only the Query Store plan-fetch caller sets it,
    /// because a 12 MB flush plus map upsert was cancelled at 30s (#2776).</para>
    ///
    /// <para>Digests the batch references without content (<see cref="PayloadDimensionBatch.AddTouch"/>) get
    /// <see cref="PayloadDimensions.TouchSql"/> under the same <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> guard. The result is
    /// the touched digests with no dim row, as upper-case hex, so callers compare case-insensitively. Empty when nothing is touched.</para>
    /// </summary>
    public static async Task<IReadOnlyList<string>> FlushAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        PayloadDimensionBatch batch,
        DateTime collectionTime,
        CancellationToken cancellationToken,
        bool compressPlanContent = true,
        int? commandTimeoutSeconds = null,
        ILogger? logger = null)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        if (batch is null)
        {
            throw new ArgumentNullException(nameof(batch));
        }

        if (batch.IsEmpty)
        {
            return Array.Empty<string>();
        }

        /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
        var lastSeen = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified);

        foreach (var dimTable in batch.DimTables)
        {
            var (digests, payloads) = batch.ToArrays(dimTable);
            if (digests.Length == 0)
            {
                continue;
            }

            /* #2069: the plan dim stores gzip bytes (measured 14.0x vs lz4-TOAST's 8.9x on live
               content). Compressed HERE — one seam — with the digest untouched: it was computed
               over the uncompressed text upstream, so content identity is format-stable.
               #2171: plan_xml_compression = 'none' turns the seam off — the plan dim takes the same
               text path as every other dim, and lz4 TOAST carries the compression so direct-SQL
               consumers can read query_plan_xml bare. The digest is identical either way. */
            var compress = compressPlanContent
                && string.Equals(dimTable, PayloadDimensions.CompressedContentDimTable, StringComparison.Ordinal);

            await using var command = new NpgsqlCommand(PayloadDimensions.UpsertSql(dimTable, compress), connection, transaction);
            if (commandTimeoutSeconds is int timeout)
            {
                command.CommandTimeout = timeout;
            }

            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                Value = digests,
            });
            command.Parameters.Add(compress
                ? new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                    Value = payloads.Select(PayloadDimensions.CompressContent).ToArray(),
                }
                : new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
                    Value = payloads,
                });
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = lastSeen,
            });

            await command.ExecuteNonQueryAsync(cancellationToken);

            /* #9304: the insert above never updates a dimension row, so the stamp of a digest this batch found already stored
               (or inserted a moment ago, which the trigger stamped fresh and this statement then skips) is refreshed here, under
               the same guard, on the narrow stamp table. Its result (the absent digests) is empty for digests the insert
               just made present, and is not read. */
            await using var stamp = new NpgsqlCommand(PayloadDimensions.TouchSql(dimTable), connection, transaction);
            if (commandTimeoutSeconds is int stampTimeout)
            {
                stamp.CommandTimeout = stampTimeout;
            }

            stamp.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                Value = digests,
            });
            stamp.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = lastSeen,
            });
            await stamp.ExecuteNonQueryAsync(cancellationToken);
        }

        List<string>? absent = null;
        foreach (var dimTable in batch.TouchedDimTables)
        {
            var touched = batch.TouchedDigests(dimTable);
            if (touched.Length == 0)
            {
                continue;
            }

            await using var command = new NpgsqlCommand(PayloadDimensions.TouchSql(dimTable), connection, transaction);
            if (commandTimeoutSeconds is int timeout)
            {
                command.CommandTimeout = timeout;
            }

            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                Value = touched,
            });
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = lastSeen,
            });

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                (absent ??= new List<string>()).Add(Convert.ToHexString(reader.GetFieldValue<byte[]>(0)));
            }
        }

        if (absent is null)
        {
            return Array.Empty<string>();
        }

        logger?.LogDebug(
            "{AbsentDigests} referenced payload digest(s) have no dimension row; their rows will read without content",
            absent.Count);
        return absent;
    }
}
