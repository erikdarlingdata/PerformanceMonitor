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

        long usableDays;
        using (var usable = connection.CreateCommand())
        {
            usable.CommandText = ObjectUsageDaySums.UsableDaysSql;
            usable.Parameters.Add(new DuckDBParameter { Value = serverId });
            usableDays = Convert.ToInt64(await usable.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            if (usableDays == 0)
            {
                return ObjectUsageDayPlan.None;
            }
        }

        /* The whole days before the recent ones are read against the catalog once per watermark of their rows (#12496). The window's first partial
           day and the recent days are read every time. */
        var recentFrom = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddDays(-ObjectUsageDaySums.RecentDays), DateTimeKind.Unspecified);
        var wholeFrom = start == start.Date ? start : start.Date.AddDays(1);
        var days = new List<ObjectUsageDaySums.PlanDay>();
        if (wholeFrom < recentFrom)
        {
            if (wholeFrom > start)
            {
                days.AddRange(await ReadPlanDaysAsync(connection, ObjectUsageDaySums.PlanBeforeSql, serverId, start, wholeFrom));
            }

            days.AddRange(await ReadOldPlanDaysAsync(connection, serverId, wholeFrom, recentFrom, usableDays));
            days.AddRange(await ReadPlanDaysAsync(connection, ObjectUsageDaySums.PlanSql, serverId, recentFrom, null));
        }
        else
        {
            days.AddRange(await ReadPlanDaysAsync(connection, ObjectUsageDaySums.PlanSql, serverId, start, null));
        }

        var anyNoStart = days.Any(d => d.NullStarts > 0);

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
                    days[i] = days[i] with { Summed = false };
                }
            }
        }

        return ObjectUsageDaySums.BuildPlan(days.Select(d => (d.Day, d.MinCt, d.MaxCt, d.Summed)).ToList());
    }

    private static async Task<List<ObjectUsageDaySums.PlanDay>> ReadPlanDaysAsync(
        LockedConnection connection, string sql, int serverId, DateTime from, DateTime? before)
    {
        var days = new List<ObjectUsageDaySums.PlanDay>();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = from });
        if (before is { } upTo)
        {
            command.Parameters.Add(new DuckDBParameter { Value = upTo });
        }

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            days.Add(new ObjectUsageDaySums.PlanDay(
                reader.GetDateTime(0), reader.GetDateTime(1), reader.GetDateTime(2), reader.GetBoolean(3),
                Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture)));
        }

        return days;
    }

    /// <summary>The plan's days before <paramref name="recentFrom"/>, from the plan held for this window while the watermark of those days' rows,
    /// the catalog and the archive files are unchanged (#12496), else read now and held.</summary>
    private async Task<IReadOnlyList<ObjectUsageDaySums.PlanDay>> ReadOldPlanDaysAsync(
        LockedConnection connection, int serverId, DateTime start, DateTime recentFrom, long usableDays)
    {
        var catalogGeneration = ObjectUsageDaySums.CatalogGeneration(_duckDb);
        var archiveGeneration = _duckDb.ArchiveViewGeneration;
        ObjectUsageDaySums.Watermark mark;
        using (var command = connection.CreateCommand())
        {
            command.CommandText = ObjectUsageDaySums.WatermarkSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = start });
            command.Parameters.Add(new DuckDBParameter { Value = recentFrom });
            using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            mark = new ObjectUsageDaySums.Watermark(
                Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture),
                reader.IsDBNull(1) ? null : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture));
        }

        var held = ObjectUsageDaySums.OldPlans(_duckDb);
        if (held.TryGetValue((serverId, start), out var plan) && plan.Mark == mark && plan.UsableDays == usableDays
            && plan.CatalogGeneration == catalogGeneration && plan.ArchiveGeneration == archiveGeneration)
        {
            return plan.Days;
        }

        var days = await ReadPlanDaysAsync(connection, ObjectUsageDaySums.PlanBeforeSql, serverId, start, recentFrom);
        if (held.Count >= ObjectUsageDaySums.MaxCachedPlans)
        {
            held.Clear();
        }

        held[(serverId, start)] = new ObjectUsageDaySums.OldPlan(mark, usableDays, catalogGeneration, archiveGeneration, days);
        return days;
    }

    /// <summary>The executions and references reads of one window and their plan, on one connection in one transaction (#12402), so a build of a
    /// day between them cannot change what the reads take from the sums. <paramref name="afterPlan"/> is a test seam that runs between the plan
    /// and the reads.</summary>
    internal async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References)> ReadObjectUsageStatementsAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases = null, QueryTextScanCache? scanCache = null,
        Func<Task>? afterPlan = null)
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
