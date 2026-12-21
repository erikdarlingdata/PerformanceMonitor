/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.ObjectReferences;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The read side of the per-day sums behind <c>get_object_usage</c> (#12402, <see cref="ObjectUsageDaySums"/>): which days of a window take
/// their sums, and the statement and executions SQL with those days' sums in place of their snapshots.
/// </summary>
public partial class LocalDataService
{
    /// <summary>
    /// The days of the window whose sums equal their raw rows now (a catalog fingerprint equal to the one the window's rows give), and the
    /// <c>collection_time</c> ranges of the days read from the raw rows. A store with no usable day, or no sums tables, plans the read
    /// without sums. With <paramref name="open"/> the plan runs on that connection, inside the caller's transaction.
    /// </summary>
    internal async Task<ObjectUsageDayPlan> PlanObjectUsageDaysAsync(int serverId, DateTime windowStartUtc, LockedConnection? open = null)
    {
        var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
        using var own = open is null ? await OpenConnectionAsync() : null;
        var connection = open ?? own!;
        /* A store that holds only some of the sums tables reads every row. The check runs first: a statement that fails in the caller's transaction can abort it. */
        using (var present = connection.CreateCommand())
        {
            present.CommandText = ObjectUsageDaySums.TablesPresentSql;
            if (Convert.ToInt64(await present.ExecuteScalarAsync(), CultureInfo.InvariantCulture) != ObjectUsageDaySums.AllTables.Length)
            {
                return ObjectUsageDayPlan.None;
            }
        }

        using (var usable = connection.CreateCommand())
        {
            usable.CommandText = ObjectUsageDaySums.UsableDaysSql;
            usable.Parameters.Add(new DuckDBParameter { Value = serverId });
            if (Convert.ToInt64(await usable.ExecuteScalarAsync(), CultureInfo.InvariantCulture) == 0)
            {
                return ObjectUsageDayPlan.None;
            }
        }

        var days = new List<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)>();
        var anyNoStart = false;
        using (var command = connection.CreateCommand())
        {
            command.CommandText = ObjectUsageDaySums.PlanSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = start });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                days.Add((reader.GetDateTime(0), reader.GetDateTime(1), reader.GetDateTime(2), reader.GetBoolean(3)));
                anyNoStart |= Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture) > 0;
            }
        }

        /* A day that holds a row of an interval with a no-start snapshot is read from its rows, whichever day that snapshot sits on. */
        if (anyNoStart)
        {
            var tied = new HashSet<DateTime>();
            using var command = connection.CreateCommand();
            command.CommandText = ObjectUsageDaySums.TiedDaysSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = start });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                tied.Add(reader.GetDateTime(0));
            }

            for (var i = 0; i < days.Count; i++)
            {
                if (tied.Contains(days[i].Day))
                {
                    days[i] = (days[i].Day, days[i].MinCt, days[i].MaxCt, false);
                }
            }
        }

        return ObjectUsageDaySums.BuildPlan(days);
    }

    /// <summary>How many times the split read runs before the single-transaction read takes over (#12566).</summary>
    private const int SplitReadTries = 2;

    /// <summary>True when both plans take the same days from the sums and read the same raw ranges (#12566).</summary>
    internal static bool SamePlan(ObjectUsageDayPlan first, ObjectUsageDayPlan second)
        => first.SummedDays.SequenceEqual(second.SummedDays) && first.RawRanges.SequenceEqual(second.RawRanges);

    /// <summary>
    /// The executions and references reads of one window and their plan (#12402), each in its own read-lock hold so a writer gets in
    /// between them (#12566). A plan or archive view change across the reads reruns the split read once, then runs the one-transaction read.
    /// <paramref name="afterPlan"/> and <paramref name="betweenReads"/> are test seams that run after the plan and between the reads.
    /// </summary>
    internal async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References)> ReadObjectUsageStatementsAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases = null, QueryTextScanCache? scanCache = null,
        Func<Task>? afterPlan = null, Func<Task>? betweenReads = null)
    {
        var token = ReadScope.Effective(CancellationToken.None);
        for (var attempt = 0; attempt < SplitReadTries; attempt++)
        {
            var generation = _duckDb.ArchiveViewGeneration;
            var plan = await PlanObjectUsageDaysTimedAsync(serverId, windowStartUtc, phases);
            if (afterPlan is not null)
            {
                await afterPlan();
            }

            await _duckDb.YieldToPollingWriterAsync(token);
            var executions = await GetObjectExecutionsAsync(serverId, databaseName, windowStartUtc, phases, plan);
            await _duckDb.YieldToPollingWriterAsync(token);
            if (betweenReads is not null)
            {
                await betweenReads();
            }

            var references = await GetObjectReferencesAsync(serverId, databaseName, windowStartUtc, executions, phases, scanCache, plan);
            await _duckDb.YieldToPollingWriterAsync(token);

            /* The plan is read again under its own short hold: the reads took the days the first plan named, so an equal plan means no day moved. */
            var again = await PlanObjectUsageDaysTimedAsync(serverId, windowStartUtc, phases);
            if (SamePlan(plan, again) && generation == _duckDb.ArchiveViewGeneration)
            {
                return (executions, references);
            }
        }

        return await ReadObjectUsageStatementsInOneTransactionAsync(serverId, databaseName, windowStartUtc, phases, scanCache, afterPlan);
    }

    private Task<ObjectUsageDayPlan> PlanObjectUsageDaysTimedAsync(int serverId, DateTime windowStartUtc, ReadPhaseSplit? phases)
        => phases is null
            ? PlanObjectUsageDaysAsync(serverId, windowStartUtc)
            : phases.TimeAsync("day sums plan", () => PlanObjectUsageDaysAsync(serverId, windowStartUtc));

    /// <summary>The plan, executions and references reads on one connection in one transaction (#12402), so a build of a day between
    /// them cannot change what the reads take from the sums. It holds the read lock for all three reads.</summary>
    private async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References)> ReadObjectUsageStatementsInOneTransactionAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases, QueryTextScanCache? scanCache, Func<Task>? afterPlan)
    {
        using var connection = await OpenConnectionAsync();
        using (var begin = connection.CreateCommand())
        {
            begin.CommandText = "BEGIN TRANSACTION";
            await begin.ExecuteNonQueryAsync();
        }

        var plan = phases is null
            ? await PlanObjectUsageDaysAsync(serverId, windowStartUtc, connection)
            : await phases.TimeAsync("day sums plan", () => PlanObjectUsageDaysAsync(serverId, windowStartUtc, connection));
        if (afterPlan is not null)
        {
            await afterPlan();
        }

        var executions = await GetObjectExecutionsAsync(serverId, databaseName, windowStartUtc, phases, plan, connection);
        var references = await GetObjectReferencesAsync(serverId, databaseName, windowStartUtc, executions, phases, scanCache, plan, connection);
        using (var commit = connection.CreateCommand())
        {
            commit.CommandText = "COMMIT";
            await commit.ExecuteNonQueryAsync();
        }

        return (executions, references);
    }

    /// <summary>
    /// <see cref="ObjectUsageStatementsSql"/> with the plan's summed days read from the sums tables: the raw rows are limited to the plan's
    /// days, the summed days' distinct texts join the window's texts, and their executions join the deduped snapshots' counts.
    /// </summary>
    internal static string ObjectUsageStatementsSqlFor(ObjectUsageDayPlan? plan)
    {
        if (plan is null || !plan.UsesSums)
        {
            return ObjectUsageStatementsSql;
        }

        var days = plan.DayList;
        return ObjectUsageStatementsSql
            .Replace("/*RESIDUAL*/", "\n    AND   " + plan.RawPredicate, StringComparison.Ordinal)
            .Replace(
                "/*SUMS_TEXTS*/",
                " UNION ALL SELECT t.database_name, t.query_id, d.query_text"
                + " FROM (SELECT DISTINCT database_name, query_id, text_hash FROM object_usage_day_texts WHERE server_id = $1 AND day IN (" + days + ")) AS t"
                + " LEFT JOIN object_usage_text_dim AS d ON d.text_hash = t.text_hash",
                StringComparison.Ordinal)
            .Replace(
                "/*SUMS_FROM*/deduped",
                "(SELECT database_name, query_id, newest FROM deduped UNION ALL"
                + " SELECT st.database_name, st.query_id, struct_pack(execution_count := st.executions, last_execution_time := st.last_execution_time)"
                + " FROM object_usage_day_statements AS st"
                + " JOIN wanted AS w ON w.database_name = st.database_name AND w.query_id IS NOT DISTINCT FROM st.query_id"
                + " WHERE st.server_id = $1 AND st.day IN (" + days + ")) AS deduped",
                StringComparison.Ordinal);
    }

    /// <summary><see cref="ObjectUsageExecutionsSql"/> with the plan's summed days' module sums in place of their snapshots.</summary>
    internal static string ObjectUsageExecutionsSqlFor(ObjectUsageDayPlan? plan)
    {
        if (plan is null || !plan.UsesSums)
        {
            return ObjectUsageExecutionsSql;
        }

        return ObjectUsageExecutionsSql
            .Replace("/*RESIDUAL*/", "\n    AND   " + plan.RawPredicate, StringComparison.Ordinal)
            .Replace(
                "/*SUMS_FROM*/deduped",
                "(SELECT newest FROM deduped UNION ALL"
                + " SELECT struct_pack(module_name := m.module_name, execution_count := m.executions, last_execution_time := m.last_execution_time)"
                + " FROM object_usage_day_modules AS m"
                + " WHERE m.server_id = $1 AND m.database_name = $2 AND m.day IN (" + plan.DayList + ")) AS deduped",
                StringComparison.Ordinal);
    }
}
