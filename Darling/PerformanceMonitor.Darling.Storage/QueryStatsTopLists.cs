/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V418 (#13613): the fleet's top database and query hash pairs of each finished day, and of today so far, stored so a ranked panel over days need not group
/// every pair again.
/// <para>A list holds the pairs that are in the top <see cref="PairsPerMeasure"/> by worker time, by elapsed time or by executions, each with all three exact
/// sums over every server. A list's cut for a measure is an upper bound of that measure for any pair the list does not hold.</para>
/// <para>A pair with a NULL database or hash is never listed: the cuts are at least as large as its sums.</para>
/// </summary>
public static partial class QueryStatsTopLists
{
    /// <summary>The rung that creates the tables.</summary>
    public const int Version = 418;

    /// <summary>One row per list, in the <c>collect</c> schema.</summary>
    public const string ListTable = "query_stats_top_list";

    /// <summary>The pairs of every list, in the <c>collect</c> schema.</summary>
    public const string PairTable = "query_stats_top_pair";

    /// <summary>The pairs a list takes for each measure.</summary>
    public const int PairsPerMeasure = 1000;

    /// <summary>The days whose lists are kept. A panel's longest window is shorter.</summary>
    public const int KeepDays = 92;

    /// <summary>A day the io daily's refresh policy can still change needs a list at most this old: the policy's one day and time for the rebuild.</summary>
    public static readonly TimeSpan RefreshedDayMaxAge = TimeSpan.FromHours(26);

    /// <summary>The list of today so far is rebuilt each hour, so one older than this has a writer that does not run.</summary>
    public static readonly TimeSpan SoFarMaxAge = TimeSpan.FromHours(2);

    /// <summary>
    /// The tables. Times are UTC. <c>so_far</c> marks the one list that starts at <c>bucket</c> and ends at <c>through_at</c>, a day the io daily does not
    /// hold whole; every other list covers the whole day <c>bucket</c>.
    /// </summary>
    public const string MigrationSql = @"
CREATE TABLE IF NOT EXISTS collect.query_stats_top_list
(
    so_far boolean NOT NULL,
    bucket timestamp NOT NULL,
    through_at timestamp NOT NULL,
    worker_time_cut numeric NOT NULL,
    elapsed_time_cut numeric NOT NULL,
    execution_count_cut numeric NOT NULL,
    pairs integer NOT NULL,
    built_at timestamp NOT NULL,
    PRIMARY KEY (so_far, bucket)
);
CREATE TABLE IF NOT EXISTS collect.query_stats_top_pair
(
    so_far boolean NOT NULL,
    bucket timestamp NOT NULL,
    database_name text NOT NULL,
    query_hash text NOT NULL,
    worker_time_sum numeric NULL,
    elapsed_time_sum numeric NULL,
    execution_count_sum numeric NULL
);
CREATE INDEX IF NOT EXISTS ix_query_stats_top_pair_list ON collect.query_stats_top_pair (so_far, bucket);";
}
