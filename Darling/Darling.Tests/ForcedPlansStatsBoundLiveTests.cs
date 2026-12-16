/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11774: the forced-plan stats read bounds its scan of <c>query_store_stats</c> by the target databases and query ids, so a compressed chunk (segmented by
/// server only) does not hand every row of the server to the join. The bound is only a pre-filter: this holds the read to each target's own plans and run counts,
/// with decoy rows that match the database of one target and the query id of another (the cross product the bound lets through and the join must drop).
/// </summary>
/* #1776 own-store: the test mints its own scratch store database through ScratchPostgres. */
public sealed class ForcedPlansStatsBoundLiveTests
{
    private const int ServerId = 117741;
    private const string ServerName = "s11774";

    [Fact]
    public async Task TheStatsRead_ReturnsEachTargetsOwnPlansAndRunCounts_AndNeverACrossPairRow()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live forced-plan stats test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var to = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var from = to.AddHours(-48);
        /* Targets: (DbA, query 1, forced plan 11) and (DbB, query 2, forced plan 22). Decoys: (DbA, query 2), (DbB, query 1) and (DbC, query 1) are each half a target. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_store_stats
(collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, runtime_stats_interval_id,
 interval_start_time_utc, first_execution_time, last_execution_time, execution_count, avg_cpu_time_us, avg_duration_us, avg_rowcount, is_forced_plan, force_failure_count)
SELECT $1 + n * 100 + p, $2 - n * interval '1 hour', $3, $4, x.db, x.q, (x.q * 10 + 1 + p)::bigint, 'Regular', n, $2 - n * interval '1 hour' - interval '30 minutes',
       $2 - n * interval '1 hour' - interval '30 minutes', $2 - n * interval '1 hour' - interval '5 minutes', 3 + n, 5000 + n, 7000 + p, 1, false, 0
FROM generate_series(0, 40) n CROSS JOIN generate_series(0, 2) p
CROSS JOIN (VALUES ('DbA', 1), ('DbB', 2), ('DbA', 2), ('DbB', 1), ('DbC', 1)) AS x(db, q)",
            CollectionIdGenerator.Next(), to, ServerId, ServerName);

        string[] databases = ["DbA", "DbB"];
        long[] queries = [1, 2];
        long[] plans = [11, 22];
        DateTime[] since = [from, from];

        await using var command = new NpgsqlCommand(DarlingForcedPlanStateReader.StatsSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, databases);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, queries);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Bigint, plans);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, since);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, since);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
        var actual = new List<string>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                actual.Add(string.Join("|", Enumerable.Range(0, 4).Select(i => Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
            }
        }

        /* Target database, forced plan, plan, runs. Each plan ran 3 + n times in hour n, for n from 0 to 40: 41 * 3 + 820 = 943. The decoys' plans
           (21 to 23 under DbA, 11 to 13 under DbB) belong to no target. */
        Assert.Equal(
            ["DbA|11|11|943", "DbA|11|12|943", "DbA|11|13|943", "DbB|22|21|943", "DbB|22|22|943", "DbB|22|23|943"],
            actual.OrderBy(r => r, StringComparer.Ordinal).ToArray());
    }
}
