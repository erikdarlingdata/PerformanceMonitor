/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5582 part 3, lane 1: the unit facts of the V173 rung and the builder. No connection: the SQL texts, the order the
/// builder works in, the 3-hour lag, the column map that the compiler and the builder share, and the rung's place in the
/// ladder (the sentinel, the version map, the tick).
/// </summary>
public sealed class QueryStoreComposeStampTests
{
    /// <summary>The probe ordinal of this rung's sentinel in the viewer's version probe.</summary>
    internal const int ProbeOrdinal = 148;

    /* ---- the column map ------------------------------------------------------------------------------- */

    /// <summary>#5871: <see cref="QueryStoreComposeStamp.FailuresRungVersion"/> is read by no code, so a renumber at merge could miss it and still
    /// compile. The rung that creates the failure table is the migration that carries the table's DDL.</summary>
    [Fact]
    public void TheFailuresRungVersion_IsTheVersionOfTheMigrationThatCreatesTheFailureTable()
    {
        var rung = Assert.Single(PgMigrations.Scripts, s => s.Sql == QueryStoreComposeStamp.FailuresCreateSql);
        Assert.Equal(QueryStoreComposeStamp.FailuresRungVersion, rung.Version);
    }

    [Fact]
    public void TheMap_HasUniqueColumnsAndExpressions_OverTheFactAlias_NeverDoublePrecision()
    {
        var map = QueryStoreComposeStamp.PartialColumnMap;
        Assert.Equal(map.Count, map.Select(c => c.Column).Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(map.Count, map.Select(c => c.FactExpression).Distinct(StringComparer.Ordinal).Count());
        foreach (var column in map)
        {
            Assert.Contains(column.SqlType, new[] { "bigint", "numeric" });
            Assert.DoesNotContain("double", column.SqlType, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("double", column.FactExpression, StringComparison.OrdinalIgnoreCase);
            if (column.FactExpression != "COUNT(*)")
            {
                Assert.Contains(QueryStoreComposeStamp.FactAlias + ".", column.FactExpression, StringComparison.Ordinal);
            }
        }

        /* The 8-byte columns come first, then the numerics. */
        var types = map.Select(c => c.SqlType).ToList();
        Assert.Equal(types.OrderBy(t => t == "numeric" ? 1 : 0), types);
    }

    [Fact]
    public void TheMap_IsTheTableTheRungCreates_ColumnForColumn()
    {
        var sql = QueryStoreComposeStamp.CreateSql;
        var start = sql.IndexOf("CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp\r\n", StringComparison.Ordinal);
        if (start < 0)
        {
            start = sql.IndexOf("CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp\n", StringComparison.Ordinal);
        }

        Assert.True(start >= 0, "the rung has no CREATE TABLE for the rollup");
        var open = sql.IndexOf('(', start);
        var close = sql.IndexOf(");", open, StringComparison.Ordinal);
        var columns = sql[(open + 1)..close].Split('\n').Select(l => l.Trim().TrimEnd(',')).Where(l => l.Length > 0)
            .Select(l => l.Split(' ', 2)).Select(p => (Name: p[0], Type: p[1])).ToList();

        var expected = new List<(string Name, string Type)> { ("collection_time", "timestamp NOT NULL") };
        expected.AddRange(QueryStoreComposeStamp.PartialColumnMap.Where(c => c.SqlType == "bigint")
            .Select(c => (c.Column, c.Column == "wide_rows" ? "bigint NOT NULL" : "bigint")));
        expected.Add(("server_id", "integer NOT NULL"));
        expected.AddRange(new[] { ("database_name", "text"), ("module_name", "text"), ("query_hash", "text") });
        expected.AddRange(QueryStoreComposeStamp.PartialColumnMap.Where(c => c.SqlType == "numeric").Select(c => (c.Column, "numeric")));

        Assert.Equal(expected, columns);
        Assert.Equal(new[] { "server_id", "database_name", "module_name", "query_hash" }, QueryStoreComposeStamp.DimensionColumns);
    }

    /// <summary>
    /// Every partial the compiler's single-scan builder asks for over a Query Store measure and an aggregate it accepts has a
    /// rollup column: the test calls <c>ComposeCompiler.TryBuildPartialValueExpr</c> itself, for each measure and each
    /// aggregate, and looks up what it added to its <c>PartialColumns</c>. A partial added to the compiler without a column
    /// here would be read through the rollup as a missing column, so the map has to follow it.
    /// </summary>
    [Fact]
    public void TheMap_CoversEveryPartialTheCompilerCanAskFor_OverEveryQueryStoreMeasure()
    {
        var method = typeof(ComposeCompiler).GetMethods(BindingFlags.NonPublic | BindingFlags.Static)
            .Single(m => m.Name == "TryBuildPartialValueExpr");
        var partialsType = typeof(ComposeCompiler).GetNestedType("PartialColumns", BindingFlags.NonPublic)!;
        var columnsProperty = partialsType.GetProperty("Columns")!;

        var measures = MeasureCatalog.Measures.Where(m => string.Equals(m.SourceTable, "query_store_stats", StringComparison.Ordinal)).ToList();
        Assert.Equal(7, measures.Count);

        var seen = new HashSet<string>(StringComparer.Ordinal);
        var produced = 0;
        foreach (var measure in measures)
        {
            foreach (var aggregate in Enum.GetValues<ComposeAggregate>())
            {
                var partials = Activator.CreateInstance(partialsType, nonPublic: true)!;
                var value = (string?)method.Invoke(null, new[] { measure, aggregate, measure.DefaultUnit, partials });
                if (value is null)
                {
                    continue;
                }

                produced++;
                foreach (var column in (IEnumerable)columnsProperty.GetValue(partials)!)
                {
                    var expression = (string)column.GetType().GetField("Item2")!.GetValue(column)!;
                    seen.Add(expression);
                    Assert.True(QueryStoreComposeStamp.ColumnFor(expression) is not null,
                        $"{measure.Key} / {aggregate} asks for the partial {expression}, which no rollup column holds");
                }
            }
        }

        Assert.True(produced >= 20, $"the walk produced only {produced} partial expressions; the compiler's shape changed");
        /* And every map entry is asked for by something (the map carries no dead column). */
        foreach (var column in QueryStoreComposeStamp.PartialColumnMap)
        {
            Assert.Contains(column.FactExpression, seen);
        }
    }

    /* ---- the SQL texts -------------------------------------------------------------------------------- */

    [Fact]
    public void TheBuilderInsert_IsGeneratedFromTheMap_AtTheStampGrain_InIndexOrder()
    {
        var sql = QueryStoreComposeStamp.BuildHourInsertSql;
        foreach (var column in QueryStoreComposeStamp.PartialColumnMap)
        {
            Assert.Contains(column.FactExpression, sql, StringComparison.Ordinal);
            Assert.Contains(column.Column, sql, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("double precision", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("::float", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("::numeric", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("GROUP BY f.collection_time, f.server_id, f.database_name, f.module_name, f.query_hash", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY f.collection_time, f.server_id", sql, StringComparison.Ordinal);
        Assert.Contains("FROM collect.query_store_interval_wide AS f", sql, StringComparison.Ordinal);
        Assert.Contains("f.collection_time >= $1", sql, StringComparison.Ordinal);
        Assert.Contains("f.collection_time < $1 + interval '1 hour'", sql, StringComparison.Ordinal);
        /* The floor is the shipped one, and there is no upper bound on first_execution_time (the wide read has none). */
        Assert.Contains("f.first_execution_time >= $1 - " + QueryStoreIntervalWide.PurgeEdgeMarginSql, sql, StringComparison.Ordinal);
        Assert.Single(Regex.Matches(sql, "first_execution_time"));
        /* The target list and the select list have the same number of columns. */
        var targets = Regex.Match(sql, @"INSERT INTO collect\.query_store_compose_stamp \(([^)]*)\)").Groups[1].Value.Split(',').Length;
        Assert.Equal(1 + QueryStoreComposeStamp.PartialColumnMap.Count + QueryStoreComposeStamp.DimensionColumns.Count, targets);
    }

    [Fact]
    public void TheBuildOrder_IsStaleHoursFirst_ThenMissingHoursNewestFirst_AfterTheLag()
    {
        var plan = QueryStoreComposeStamp.PlanSql;
        Assert.Contains("ORDER BY p.stale DESC, p.blocked, p.hour DESC", plan, StringComparison.Ordinal);
        Assert.Contains("b.built_seq IS DISTINCT FROM b.late_seq", plan, StringComparison.Ordinal);
        /* The build lag is read off the STORE's clock, the one the row trigger's WHEN uses; the service's clock is only the retention floor. */
        /* #5867: the store clock moved into the plan's clock CTE, which the failure filter reads too. */
        Assert.Contains("SELECT coalesce($3::timestamp, now() AT TIME ZONE 'UTC') AS at", plan, StringComparison.Ordinal);
        /* #7762: the lag is built from QueryStoreComposeStamp.BuildLagMinutes; the live test BuildLag_AndThePlansBoundary_Agree proves the planner's boundary. */
        Assert.Contains("date_trunc('hour', clock.at - interval '" + QueryStoreComposeStamp.BuildLagMinutes.ToString(System.Globalization.CultureInfo.InvariantCulture) + " minutes')", plan, StringComparison.Ordinal);
        Assert.DoesNotContain("$1::timestamp - interval", plan, StringComparison.Ordinal);
        Assert.Contains("greatest($1::timestamp,", plan, StringComparison.Ordinal);
        Assert.Contains("filled_since", plan, StringComparison.Ordinal);
        Assert.Contains("sv.is_enabled", plan, StringComparison.Ordinal);

        Assert.Equal(TimeSpan.FromMinutes(QueryStoreComposeStamp.BuildLagMinutes), QueryStoreComposeStamp.BuildLag);
        Assert.Equal(6, QueryStoreComposeStamp.MaxBuildsPerTick);
        Assert.Equal(60, QueryStoreComposeStamp.BuildStatementTimeoutSeconds);
        Assert.Equal(TimeSpan.FromMinutes(10), QueryStoreComposeStamp.MaxTickDuration);
        /* #5867: the timeout text is built per attempt (the normal 60 s, or the extended timeout after a statement timeout). */
        Assert.Contains("60s", typeof(QueryStoreComposeStamp).GetMethod("StatementTimeoutSql", BindingFlags.NonPublic | BindingFlags.Static)!.Invoke(null, new object[] { 60 })!.ToString(), StringComparison.Ordinal);
        Assert.Equal(240, QueryStoreComposeStamp.ExtendedBuildStatementTimeoutSeconds);
    }

    [Fact]
    public void TheBuildOrder_InTheCode_IsLockThenGuardThenReadPairsThenDeleteThenInsertThenBuiltThenHours()
    {
        var source = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "QueryStoreComposeStamp.cs");
        var body = source[source.IndexOf("public static async Task<long?> BuildHourAsync", StringComparison.Ordinal)..];
        var order = new[] { "StatementTimeoutSql", "HourLockSql", "OpenWriterSql", "ReadPairsSql", "DeleteHourSql", "BuildHourInsertSql", "SourceRowsSql", "UpsertBuiltSql", "UpsertHourSql", "CommitAsync" };
        var at = order.Select(o => body.IndexOf(o, StringComparison.Ordinal)).ToArray();
        Assert.DoesNotContain(-1, at);
        Assert.Equal(at.OrderBy(i => i), at);

        /* Step 1 is a plain read: the advisory lock serializes builders, and reading late_seq before the aggregation is what keeps it exact.
           A row lock here would make a late writer wait for the whole build. */
        Assert.DoesNotContain("FOR UPDATE", QueryStoreComposeStamp.ReadPairsSql, StringComparison.Ordinal);
        Assert.DoesNotContain("FOR ", QueryStoreComposeStamp.ReadPairsSql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY server_id", QueryStoreComposeStamp.ReadPairsSql, StringComparison.Ordinal);
        /* The pair's late_seq is never written by the build: built_seq is the value read before the aggregation. */
        Assert.DoesNotContain("late_seq =", QueryStoreComposeStamp.UpsertBuiltSql, StringComparison.Ordinal);
        Assert.Contains("built_seq = EXCLUDED.built_seq", QueryStoreComposeStamp.UpsertBuiltSql, StringComparison.Ordinal);
        Assert.Contains("COALESCE(l.late_seq, 0)", QueryStoreComposeStamp.UpsertBuiltSql, StringComparison.Ordinal);
    }

    [Fact]
    public void TheOpenWriterGuard_IsTheWritersOfTheWideTable_NotEveryTransactionWithAnXid()
    {
        var sql = QueryStoreComposeStamp.OpenWriterSql;
        /* A writer of the wide table holds a granted RowExclusiveLock on it or on a partition (#5582 review round 2, M1). */
        Assert.Contains("FROM pg_locks AS l", sql, StringComparison.Ordinal);
        Assert.Contains("JOIN pg_stat_activity AS a ON a.pid = l.pid", sql, StringComparison.Ordinal);
        Assert.Contains("l.mode = 'RowExclusiveLock'", sql, StringComparison.Ordinal);
        Assert.Contains("AND l.granted", sql, StringComparison.Ordinal);
        Assert.Contains("to_regclass('collect.query_store_interval_wide')::oid", sql, StringComparison.Ordinal);
        Assert.Contains("pg_partition_tree(to_regclass('collect.query_store_interval_wide'))", sql, StringComparison.Ordinal);
        Assert.Contains("a.datname = current_database()", sql, StringComparison.Ordinal);
        Assert.Contains("a.pid <> pg_backend_pid()", sql, StringComparison.Ordinal);
        /* Any transaction with an xid used to count: a write to another table, a temp table, a FOR UPDATE. */
        Assert.DoesNotContain("backend_xid", sql, StringComparison.Ordinal);
        /* A writer whose start is not readable counts as open (L1); a readable one counts while it began before H + 2 h. */
        Assert.Contains("w.xact_start IS NULL", sql, StringComparison.Ordinal);
        Assert.Contains("(w.xact_start AT TIME ZONE 'UTC') < $1 + " + QueryStoreComposeStamp.WriterGuardSql, sql, StringComparison.Ordinal);
        /* The log names the writer; it never reads the session's query text. */
        Assert.Contains("a.application_name, a.backend_type", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("query", QueryStoreComposeStamp.OldestWriterSql.Replace("query_store_interval_wide", string.Empty, StringComparison.Ordinal), StringComparison.OrdinalIgnoreCase);
        /* The guard is the hour plus the trigger's offset: a row of hour H is unmarked only before H + 1 h + WhenOffset, and the build (H + BuildLag) is
           later by the margin a writer transaction must outlast to defer it (#7762). */
        Assert.True(QueryStoreComposeStamp.BuildLag - (TimeSpan.FromHours(1) + QueryStoreComposeStamp.WhenOffset) >= TimeSpan.FromMinutes(30),
            "the build must start at least 30 minutes after the guard's hour, so a build defers only for a transaction open over 30 minutes");
    }

    [Fact]
    public void ThePlan_SkipsTheHoursAnOpenWriterWouldDefer_WithTheSameWriterSetAsTheGuard()
    {
        var plan = QueryStoreComposeStamp.PlanSql;
        /* One predicate for the guard and the plan: the plan embeds the guard's writer rows, so they cannot drift apart. */
        Assert.Contains("l.mode = 'RowExclusiveLock'", plan, StringComparison.Ordinal);
        Assert.Contains("pg_partition_tree(to_regclass('collect.query_store_interval_wide'))", plan, StringComparison.Ordinal);
        Assert.Contains("coalesce(w.xact_start AT TIME ZONE 'UTC', '-infinity'::timestamp)", plan, StringComparison.Ordinal);
        Assert.Contains("'infinity'::timestamp", plan, StringComparison.Ordinal);
        /* Both arms carry the bound, and it is the guard's strict comparison. */
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(plan, System.Text.RegularExpressions.Regex.Escape(QueryStoreComposeStamp.WriterGuardSql) + @" > cutoff\.since").Count);
    }

    [Fact]
    public void TheDeferralWatch_WarnsFromTheSecondTickInARow_OrAtOnceForALongWriter_AtMostOncePerTenMinutes_AndAQuietTickResetsIt()
    {
        var t0 = new DateTime(2026, 10, 8, 12, 0, 0, DateTimeKind.Utc);
        var now = t0;
        var watch = new QueryStoreComposeStamp.DeferralWatch(() => now);

        Assert.False(watch.ShouldWarn(true, TimeSpan.FromMinutes(5)));
        Assert.True(watch.ShouldWarn(true, TimeSpan.FromMinutes(5)));
        now = t0.AddMinutes(9);
        Assert.False(watch.ShouldWarn(true, TimeSpan.FromMinutes(5)));
        now = t0.AddMinutes(10);
        Assert.True(watch.ShouldWarn(true, TimeSpan.FromMinutes(5)));

        /* A quiet tick resets the count: the next held-back tick is the first again. */
        now = t0.AddHours(2);
        Assert.False(watch.ShouldWarn(false, null));
        Assert.False(watch.ShouldWarn(true, TimeSpan.FromMinutes(5)));

        /* A writer open for over an hour warns on the first tick; exactly an hour does not; an unknown age does not. */
        var fresh = new QueryStoreComposeStamp.DeferralWatch(() => now);
        Assert.False(fresh.ShouldWarn(true, TimeSpan.FromHours(1)));
        var another = new QueryStoreComposeStamp.DeferralWatch(() => now);
        Assert.False(another.ShouldWarn(true, null));
        var longWriter = new QueryStoreComposeStamp.DeferralWatch(() => now);
        Assert.True(longWriter.ShouldWarn(true, TimeSpan.FromHours(1).Add(TimeSpan.FromSeconds(1))));
        Assert.Equal(TimeSpan.FromMinutes(10), QueryStoreComposeStamp.DeferralWatch.WarnInterval);
    }

    private static QueryStoreComposeStamp.Build B(int hoursAgo, bool stale) => new(new DateTime(2026, 10, 8, 12, 0, 0).AddHours(-hoursAgo), stale);

    [Fact]
    public void ChooseBuilds_WithNeverBuiltHoursWaiting_GivesStaleHoursAtMostHalfTheTick_AndTheRestToTheNeverBuiltOnes()
    {
        var stale = Enumerable.Range(3, 10).Select(h => B(h, true));
        var missing = Enumerable.Range(20, 10).Select(h => B(h, false));
        var chosen = QueryStoreComposeStamp.ChooseBuilds(stale.Concat(missing).Reverse().ToList(), QueryStoreComposeStamp.MaxBuildsPerTick);

        Assert.Equal(QueryStoreComposeStamp.MaxBuildsPerTick, chosen.Count);
        Assert.Equal(QueryStoreComposeStamp.MaxBuildsPerTick / 2, chosen.Count(b => b.Stale));
        /* Stale first, newest first; then the never-built hours, newest first. */
        Assert.Equal(new[] { B(3, true), B(4, true), B(5, true), B(20, false), B(21, false), B(22, false) }, chosen);
    }

    /// <summary>#5867: an hour that has failed before runs after the hours that have not, whatever its kind and age, so a build that may
    /// run to its (extended) timeout again cannot spend the tick's wall-clock budget before the other hours get their turn. Which hours
    /// are chosen does not change.</summary>
    [Fact]
    public void ChooseBuilds_RunsTheHoursThatFailedBefore_AfterTheOthers_AndChoosesTheSameHours()
    {
        var failedStale = B(3, true) with { Failures = 1, Extended = true };
        var failedMissing = B(20, false) with { Failures = 2 };
        var candidates = new[] { failedStale, B(4, true), B(5, true), failedMissing, B(21, false), B(22, false), B(23, false) };

        var chosen = QueryStoreComposeStamp.ChooseBuilds(candidates, QueryStoreComposeStamp.MaxBuildsPerTick);

        Assert.Equal(new[] { B(4, true), B(5, true), B(21, false), B(22, false), failedStale, failedMissing }, chosen);
    }

    [Fact]
    public void ChooseBuilds_WithFewNeverBuiltHours_TakesThemAll_AndWithNoneWaiting_LetsStaleHoursTakeTheWholeTick()
    {
        var stale = Enumerable.Range(3, 10).Select(h => B(h, true)).ToList();

        var one = QueryStoreComposeStamp.ChooseBuilds(stale.Append(B(30, false)).ToList(), 6);
        Assert.Equal(new[] { B(3, true), B(4, true), B(5, true), B(30, false) }, one);

        var none = QueryStoreComposeStamp.ChooseBuilds(stale, 6);
        Assert.Equal(6, none.Count);
        Assert.All(none, b => Assert.True(b.Stale));
        Assert.Equal(B(3, true), none[0]);

        /* Only never-built hours: all the slots, newest first. */
        var onlyMissing = QueryStoreComposeStamp.ChooseBuilds(Enumerable.Range(10, 9).Select(h => B(h, false)).ToList(), 6);
        Assert.Equal(Enumerable.Range(10, 6).Select(h => B(h, false)), onlyMissing);
        Assert.Empty(QueryStoreComposeStamp.ChooseBuilds(Array.Empty<QueryStoreComposeStamp.Build>(), 6));
    }

    [Fact]
    public void TheTenDayHorizon_IsOneConstant_SharedByThePartitionsThePurgeTheWideReadAndTheRollupFloor()
    {
        Assert.Equal(10, QueryStoreIntervalPartitions.WideHorizonDays); /* #5809: 9 -> 10, so get_query_store_regressions' 8-day span plus the gate's 26 h purge-edge margin fits. */
        Assert.Equal(QueryStoreIntervalPartitions.WideHorizonDays, QueryStoreIntervalPartitions.Wide.HorizonDays);
        Assert.Equal(QueryStoreIntervalPartitions.WideHorizonDays, DarlingRetention.QueryStoreIntervalWideRetentionDays);

        /* Defined once: the retention constant is the storage one, not a second literal; and the rollup tick is handed that constant. */
        var retention = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "DarlingRetention.cs");
        Assert.Contains("QueryStoreIntervalWideRetentionDays = QueryStoreIntervalPartitions.WideHorizonDays;", retention, StringComparison.Ordinal);
        var partitions = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "QueryStoreIntervalPartitions.cs");
        Assert.Contains("new(\"query_store_interval_wide\", WideHorizonDays)", partitions, StringComparison.Ordinal);
        var worker = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "DarlingWorker.cs");
        var tick = worker[worker.IndexOf("await QueryStoreComposeStamp.RunTickAsync(", StringComparison.Ordinal)..];
        Assert.Contains("DarlingRetention.QueryStoreIntervalWideRetentionDays", tick[..300], StringComparison.Ordinal);
    }

    [Fact]
    public void TheCleanup_DrivesFromTheSmallTables_AndRowDeletesTheComposeRollupsByTheFloorAlone()
    {
        Assert.Contains("RETURNING hour", QueryStoreComposeStamp.GcHoursSql, StringComparison.Ordinal);
        Assert.Contains("collect.query_store_compose_stamp_hours", QueryStoreComposeStamp.GcHoursSql, StringComparison.Ordinal);
        Assert.Contains("collect.query_store_compose_stamp_built", QueryStoreComposeStamp.GcBuiltSql, StringComparison.Ordinal);

        /* Step two is the row delete that runs after the partition drop (GcAsync calls DeleteBelowFloorAsync, which builds each statement here). It names one relation,
           the table's legacy table or its DEFAULT partition, and filters by the floor on the table's own time column and by nothing else: not an hour range, so a row of
           an hour that no ledger row names still goes. A day partition is never a target (the live test of the cleanup counts its deletes). */
        var composeTables = QueryStoreRollupPartitions.InGroup(QueryStoreRollupPartitions.RollupGroup.Compose);
        Assert.Equal(
            new[] { "collect.query_store_compose_stamp", "collect.query_store_compose_fleet", "collect.query_store_top_hourly", "collect.query_store_hash_hourly" },
            composeTables.Select(table => table.Parent).ToArray());
        foreach (var table in composeTables)
        {
            foreach (var relation in new[] { table.Legacy, table.Default })
            {
                var sql = QueryStoreRollupPartitions.DeleteBelowFloorSql(relation, table.TimeColumn);
                Assert.Equal($"DELETE FROM {relation} WHERE {table.TimeColumn} < $1;", sql);
                Assert.DoesNotContain(">=", sql, StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public void TheFloor_IsTheRetentionHorizonPlusThePurgeEdgeMargin_RoundedUpToTheHour()
    {
        var now = new DateTime(2026, 10, 8, 12, 30, 0, DateTimeKind.Utc);
        var floor = QueryStoreComposeStamp.FloorHour(now, 9);
        var edge = new DateTime(2026, 9, 29, 12, 30, 0) + QueryStoreIntervalWide.PurgeEdgeMargin;
        Assert.True(floor >= edge && floor - edge < TimeSpan.FromHours(1));
        Assert.Equal(0, floor.Minute);
        Assert.Equal(DateTimeKind.Unspecified, floor.Kind);
        /* On an hour edge the floor is the edge itself. */
        var exact = new DateTime(2026, 10, 8, 12, 0, 0) - TimeSpan.FromDays(9) + QueryStoreIntervalWide.PurgeEdgeMargin;
        Assert.Equal(exact.Minute == 0 ? exact : exact.Date.AddHours(exact.Hour + 1), QueryStoreComposeStamp.FloorHour(new DateTime(2026, 10, 8, 12, 0, 0, DateTimeKind.Utc), 9));
    }

    [Fact]
    public void TheHourNumber_IsWholeHoursSince1970_TheNumberTheTriggerKeyUses()
    {
        Assert.Equal(0, QueryStoreComposeStamp.HourNumber(new DateTime(1970, 1, 1, 0, 0, 0)));
        Assert.Equal(24 * 365, QueryStoreComposeStamp.HourNumber(new DateTime(1971, 1, 1, 0, 0, 0)));
        Assert.Contains("extract(epoch FROM hn)::bigint / 3600", QueryStoreComposeStamp.CreateSql, StringComparison.Ordinal);
    }

    /* ---- the rung ------------------------------------------------------------------------------------- */

    [Fact]
    public void TheRung_IsV173_AboveV172_AndBelowTheStorageVersion()
    {
        Assert.Equal(173, QueryStoreComposeStamp.RungVersion);
        var rung = PgMigrations.Scripts.Single(s => s.Version == QueryStoreComposeStamp.RungVersion);
        Assert.Equal("query-store-compose-stamp", rung.Name);
        var below = PgMigrations.Scripts.Where(s => s.Version < rung.Version).Max(s => s.Version);
        Assert.Equal(172, below);
        Assert.Equal(PgMigrations.Scripts.Count, PgMigrations.Scripts.Select(s => s.Version).Distinct().Count());
        Assert.EndsWith(QueryStoreComposeStamp.CreateSql, rung.Sql, StringComparison.Ordinal);
        Assert.StartsWith("SET LOCAL lock_timeout", rung.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void TheRungText_HasTheTablesTheIndexTheFunctionAndBothTriggers_OnTheParent_WithTheWriterClock()
    {
        var sql = QueryStoreComposeStamp.CreateSql;
        foreach (var piece in new[]
        {
            "CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp\n",
            "CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp_built",
            "CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp_hours",
            "PRIMARY KEY (server_id, hour)",
            "PRIMARY KEY (hour)",
            "late_seq bigint NOT NULL DEFAULT 0",
            "CREATE INDEX IF NOT EXISTS ix_query_store_compose_stamp_time_server",
            "ON collect.query_store_compose_stamp (collection_time, server_id)",
            "CREATE OR REPLACE FUNCTION collect.query_store_compose_stamp_mark_late() RETURNS trigger",
            "SET search_path = pg_catalog, pg_temp",
            "set_config('darling.query_store_compose_stamp_marked'",
            "AFTER INSERT ON collect.query_store_interval_wide",
            "AFTER UPDATE ON collect.query_store_interval_wide",
            "FOR EACH ROW",
        })
        {
            Assert.Contains(piece, NormalizeEol(sql), StringComparison.Ordinal);
        }

        /* No unique index on the rollup, no DELETE trigger, no SECURITY DEFINER. */
        Assert.DoesNotContain("CREATE UNIQUE", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("AFTER DELETE", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("SECURITY DEFINER", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("double precision", sql, StringComparison.OrdinalIgnoreCase);
        /* The WHEN conditions read the writer's clock, never now() (the transaction start), and the offset is the documented one. */
        var whens = Regex.Matches(sql, @"WHEN \((?<cond>.*?)\)\s*EXECUTE", RegexOptions.Singleline).Select(m => m.Groups["cond"].Value).ToList();
        Assert.Equal(2, whens.Count);
        foreach (var when in whens)
        {
            Assert.Contains("clock_timestamp() AT TIME ZONE 'UTC'", when, StringComparison.Ordinal);
            Assert.DoesNotContain("now()", when, StringComparison.Ordinal);
            /* V173's literal is frozen: it still subtracts the one-hour offset. V251 (LateMarkOffsetZeroSql) is the rung that moves it to zero. */
            Assert.Contains("- interval '1 hour'", when, StringComparison.Ordinal);
        }

        Assert.Contains("OLD.collection_time <", whens[1], StringComparison.Ordinal);
        Assert.Contains("NEW.collection_time <", whens[1], StringComparison.Ordinal);
        Assert.DoesNotContain("now()", sql.Replace("transaction start", string.Empty, StringComparison.Ordinal)[sql.IndexOf("DECLARE", StringComparison.Ordinal)..], StringComparison.Ordinal);
        /* V251 (#7762): the replacement rung marks from the hour of the writer's clock, with no offset, and the builder reads an hour only after it. */
        Assert.Equal(TimeSpan.Zero, QueryStoreComposeStamp.WhenOffset);
        Assert.True(TimeSpan.FromHours(1) + QueryStoreComposeStamp.WhenOffset < QueryStoreComposeStamp.BuildLag, "the trigger must mark an hour before the builder reads it");
        var rung = NormalizeEol(QueryStoreComposeStamp.LateMarkOffsetZeroSql);
        var rungWhens = Regex.Matches(rung, @"WHEN \((?<cond>.*?)\)\s*EXECUTE", RegexOptions.Singleline).Select(m => m.Groups["cond"].Value).ToList();
        Assert.Equal(2, rungWhens.Count);
        foreach (var rungWhen in rungWhens)
        {
            Assert.Contains(QueryStoreComposeStamp.LateMarkThresholdSql, rungWhen, StringComparison.Ordinal);
            Assert.DoesNotContain("- interval", rungWhen, StringComparison.Ordinal);
        }
    }

    private static string NormalizeEol(string value) => value.Replace("\r\n", "\n", StringComparison.Ordinal);

    /* ---- the sentinel, the version map, the tick ---------------------------------------------------- */

    private static QueryStoreComposeStamp.Build Backlog(int hoursAgo) => B(hoursAgo, true) with { Backlog = true };

    /// <summary>#6865: hours that are stale only for the hash table do not take the never-built half. The never-built hours build first,
    /// and the backlog fills the rest of the tick; a real late-write stale hour still takes its half.</summary>
    [Fact]
    public void ChooseBuilds_GivesBacklogHoursNoShareOfTheNeverBuiltHalf_AndLetsThemFillWhatIsLeft()
    {
        var backlog = Enumerable.Range(10, 40).Select(Backlog).ToList();

        /* One never-built hour waiting: it builds, and the backlog gets the other five slots (the old rule gave it three). */
        var one = QueryStoreComposeStamp.ChooseBuilds(backlog.Append(B(3, false)).ToList(), 6);
        Assert.Equal(new[] { B(3, false), Backlog(10), Backlog(11), Backlog(12), Backlog(13), Backlog(14) }, one);

        /* Late-write stale hours keep the protection: stale takes half, the never-built hours take the rest, and the backlog gets none. */
        var late = Enumerable.Range(3, 10).Select(h => B(h, true));
        var missing = Enumerable.Range(20, 10).Select(h => B(h, false));
        var mixed = QueryStoreComposeStamp.ChooseBuilds(late.Concat(missing).Concat(backlog).ToList(), 6);
        Assert.Equal(new[] { B(3, true), B(4, true), B(5, true), B(20, false), B(21, false), B(22, false) }, mixed);

        /* Late-write stale hours with no never-built hour waiting take the whole tick before the backlog does. */
        var noMissing = QueryStoreComposeStamp.ChooseBuilds(late.Concat(backlog).ToList(), 6);
        Assert.Equal(Enumerable.Range(3, 6).Select(h => B(h, true)), noMissing);
    }

    [Fact]
    public void ChooseExtraBacklog_TakesTheBacklogHoursTheTickDidNotChoose_NewestFirst_AtMostTheCap_AndNeverAFailedOrLateWriteHour()
    {
        var candidates = Enumerable.Range(10, 40).Select(Backlog).ToList();
        candidates.Add(B(4, true));
        candidates.Add(B(5, false));
        candidates.Add(Backlog(6) with { Failures = 2 });
        var chosen = QueryStoreComposeStamp.ChooseBuilds(candidates, 6);

        var extra = QueryStoreComposeStamp.ChooseExtraBacklog(candidates, chosen, QueryStoreComposeStamp.MaxExtraBacklogBuilds);

        Assert.Equal(24, extra.Count);
        Assert.All(extra, b => Assert.True(b.Backlog && b.Failures == 0));
        Assert.DoesNotContain(extra, b => chosen.Any(c => c.Hour == b.Hour));
        /* The normal builds took the late-write hour (4), the never-built hour (5), the failed backlog hour (6) and backlog 10, 11, 12; the extras are 13 on, newest first. */
        Assert.Equal(extra.OrderByDescending(b => b.Hour).Select(b => b.Hour), extra.Select(b => b.Hour));
        Assert.Equal(B(13, true).Hour, extra[0].Hour);
        Assert.Equal(B(36, true).Hour, extra[^1].Hour);
        Assert.Empty(QueryStoreComposeStamp.ChooseExtraBacklog(candidates, chosen, 0));
        Assert.Empty(QueryStoreComposeStamp.ChooseExtraBacklog(Array.Empty<QueryStoreComposeStamp.Build>(), Array.Empty<QueryStoreComposeStamp.Build>(), 24));
    }
}
