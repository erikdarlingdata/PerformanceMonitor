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
/// Writes what the plan fetch landed: the XML into the shared <c>query_plan_dim</c> (gzip, content-keyed,
/// fleet-wide deduplicated) and one map row per plan pointing at it (#2210).
///
/// <para>It reuses <see cref="PayloadDimensionBatch"/> and <see cref="PayloadDimensionWriter"/> so compression, dedup, the GC
/// and the readers are shared with the other collectors.</para>
///
/// <para>Both writes go in ONE transaction, dimension row first. A map row pointing at a digest not yet in the dimension is the
/// missing-content state. A torn write then leaves content with nothing pointing at it, which the GC reclaims.</para>
/// </summary>
public static class QueryStorePlanWriter
{
    /// <summary>
    /// Lands a fetch's plans for one database. Returns the plan_ids that landed, in the order supplied, so the caller can clear its
    /// budget-carry-over set.
    ///
    /// <para>A plan with NULL XML gets NO dimension row but DOES get a map row with a NULL digest, the #2312 content-less marker.
    /// Without it the probe reads the plan as missing and the fetch re-selects it every cycle. A NULL digest joins to no dimension row.</para>
    ///
    /// <para>#4348: each plan goes through the statement filter BEFORE its digest is taken, so the dimension row, digest and map
    /// row all carry the filtered plan. A plan the filter could not fully judge because its per-batch budget ran out
    /// (<see cref="SensitiveStatements.Session.TryXml"/> false) is DROPPED from the batch and the returned list. With no map row the
    /// probe refetches it next cycle under a fresh budget, where a marker would stand for it for good. <paramref name="scrub"/> is
    /// the cycle's session, null starts a standalone one.</para>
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
