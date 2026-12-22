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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One plan the plan-XML fetch landed, before it has been given a content digest.</summary>
/// <param name="PlanId">The Query Store plan id, unique within its database.</param>
/// <param name="PlanXml">The plan XML, or null for a plan too large to persist, which still ships so the store records
/// the content-less marker (#2312).</param>
/// <param name="PlanHash">SQL Server's <c>query_plan_hash</c>, readable without decompressing the plan, the baseline
/// <c>QueryStorePlanMap.TouchAndProbeSql</c> compares live hashes against.</param>
public readonly record struct FetchedPlan(long PlanId, string? PlanXml, string? PlanHash);

/// <summary>
/// Writes fetched plans into the shared <c>query_plan_dim</c> (gzip, content-keyed, fleet-wide dedup) and one map row per plan (#2210),
/// reusing <see cref="PayloadDimensionBatch"/> and <see cref="PayloadDimensionWriter"/>. Both writes go in ONE transaction, dimension row
/// first: a map row must never point at a digest the dimension lacks. Content nothing points at is reclaimed by the GC.
/// </summary>
public static class QueryStorePlanWriter
{
    /// <summary>
    /// Lands a fetch's plans for one database and returns the landed plan_ids in order, so the caller can clear its carry-over set. NULL
    /// XML gets
    /// a map row with a NULL digest (#2312), or the probe re-selects it every cycle. The statement filter runs BEFORE the digest (#4348). A
    /// plan it
    /// cannot judge within the batch budget is DROPPED with no map row, so it is refetched under a fresh budget. A null
    /// <paramref name="scrub"/>
    /// starts a standalone session.
    /// </summary>
    public static async Task<IReadOnlyList<long>> WriteAsync(
        NpgsqlConnection connection,
        int serverId,
        string databaseName,
        IReadOnlyList<FetchedPlan> plans,
        DateTime collectionTimeUtc,
        int commandTimeoutSeconds,
        SensitiveStatements.Session? scrub = null,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        if (plans is null)
        {
            throw new ArgumentNullException(nameof(plans));
        }

        var landed = new List<long>(plans.Count);
        if (plans.Count == 0)
        {
            return landed;
        }

        scrub ??= new SensitiveStatements.Session();
        var batch = new PayloadDimensionBatch();
        var mapServerIds = new List<int>(plans.Count);
        var mapDatabases = new List<string>(plans.Count);
        var mapPlanIds = new List<long>(plans.Count);
        var mapDigests = new List<byte[]?>(plans.Count);
        var mapHashes = new List<string?>(plans.Count);

        /* Naive() on the stamp, not the raw UTC value: these are ::timestamp parameters, and Npgsql would infer
           timestamptz from a Utc Kind and let Postgres convert into the session zone on the way in. See
           QueryStorePlanMap.Naive — a last_seen written at the wrong hour ages rows out ahead of the facts that
           reference them, which is silent. */
        var stamp = QueryStorePlanMap.Naive(collectionTimeUtc);

        foreach (var plan in plans)
        {
            /* #4348: judged before the digest, so the digest is of the filtered plan; an unjudged plan is dropped
               (see the method comment) and never reaches the batch or the map. */
            if (!scrub.TryXml(plan.PlanXml, out var planXml))
            {
                continue;
            }

            landed.Add(plan.PlanId);

            byte[]? digest = null;
            if (!string.IsNullOrEmpty(planXml))
            {
                digest = PayloadDimensions.Digest(planXml!);
                batch.Add(PayloadDimensions.QueryPlanDimTable, digest, planXml!);
            }

            mapServerIds.Add(serverId);
            mapDatabases.Add(databaseName);
            mapPlanIds.Add(plan.PlanId);
            mapDigests.Add(digest);
            mapHashes.Add(plan.PlanHash);
        }

        if (landed.Count == 0)
        {
            return landed;
        }

        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        /* #2776: THIS transaction is the one the 30s Npgsql default was cutting. The dimension flush below
           writes up to the whole per-pass plan-XML budget (12 MB) and the map upsert follows it, both inside
           this single transaction, on a store concurrently serving a 4-wide sweep — the longest store-side
           operation the collector performs. Both commands now carry the caller's explicit budget instead of
           inheriting a default nobody chose. */

        /* Dimension FIRST — see the class comment on why the torn-write side matters. */
        await PayloadDimensionWriter.FlushAsync(connection, transaction, batch, stamp, cancellationToken, commandTimeoutSeconds: commandTimeoutSeconds);

        using (var upsert = new NpgsqlCommand(QueryStorePlanMap.UpsertSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            upsert.Parameters.AddWithValue(mapServerIds.ToArray());
            upsert.Parameters.AddWithValue(mapDatabases.ToArray());
            upsert.Parameters.AddWithValue(mapPlanIds.ToArray());
            upsert.Parameters.AddWithValue(mapDigests.ToArray());
            upsert.Parameters.AddWithValue(mapHashes.ToArray());
            upsert.Parameters.AddWithValue(CreateStamps(stamp, mapPlanIds.Count));
            await upsert.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return landed;
    }

    private static DateTime[] CreateStamps(DateTime stamp, int count)
    {
        var stamps = new DateTime[count];
        for (var i = 0; i < count; i++)
        {
            stamps[i] = stamp;
        }

        return stamps;
    }
}
