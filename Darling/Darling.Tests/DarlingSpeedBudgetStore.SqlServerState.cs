/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace Darling.Tests;

/// <summary>
/// #11715 phase 2, part F3: the seed values the FinOps reads and the SQL Server state reads need to answer with data.
/// </summary>
internal static partial class DarlingSpeedBudgetStore
{
    /// <summary>
    /// Values a real SQL Server reports, for the columns where the generic value (a hash modulo 100000) is a number no server produces and a read
    /// then fails on it: <c>get_finops</c> and <c>get_finops_inventory</c> cast <c>sqlserver_cpu_utilization</c> to <c>DECIMAL(5,2)</c> and answered
    /// <c>22003 numeric field overflow</c> on a seeded 5-digit CPU percent. A CPU percent is 0 to 100. Memory is a total below its target below the
    /// machine's memory, and a memory grant never uses more than it was given (the grant efficiency read casts that ratio to <c>DECIMAL(5,1)</c>).
    /// Returns null for every other column, which keeps its generic value. <paramref name="key"/> is the SQL name of the row's key.
    /// </summary>
    private static string? SqlServerStateValue(string table, string column, string key)
    {
        string Base(int salt) => Hash(key + " * 131 + " + salt.ToString(CultureInfo.InvariantCulture));

        switch (table, column)
        {
            case ("cpu_utilization_stats", "sqlserver_cpu_utilization"): return "(20 + " + Base(1) + " % 60)::int";
            case ("cpu_utilization_stats", "other_process_cpu_utilization"): return "(" + Base(2) + " % 10)::int";
            case ("cpu_utilization_stats", "system_idle_cpu_utilization"): return "(10 + " + Base(3) + " % 10)::int";
            case ("memory_stats", "total_server_memory_mb"): return "(60000 + " + Base(4) + " % 2000)::bigint";
            case ("memory_stats", "target_server_memory_mb"): return "65536::bigint";
            case ("memory_stats", "total_physical_memory_mb"): return "131072::bigint";
            case ("memory_stats", "buffer_pool_mb"): return "(40000 + " + Base(5) + " % 5000)::bigint";
            case ("memory_grant_stats", "granted_memory_mb"): return "(1000 + " + Base(6) + " % 1000)::bigint";
            case ("memory_grant_stats", "used_memory_mb"): return "((1000 + " + Base(6) + " % 1000) * (50 + " + Base(7) + " % 40) / 100)::bigint";
            case ("memory_grant_stats", "target_memory_mb"): return "4000::bigint";
            /* get_query_trend reads one (hash, database) of query_stats, and the pass takes the busiest hash and the busiest database as two separate facts.
               With a database per hash (k % 20) the busiest hash lived in one database and the busiest database held a different hash, so the read found
               nothing. Half the rows go to the first database, whatever their hash: that database is the busiest, and every busy hash has rows in it. */
            case ("query_stats", "database_name"):
                return "CASE WHEN " + Hash("i * 977") + " % 2 = 0 THEN 'SeedDb000' ELSE 'SeedDb' || lpad((" + key + " % " + QueryDatabases + ")::text, 3, '0') END";
            default: return null;
        }
    }
}
