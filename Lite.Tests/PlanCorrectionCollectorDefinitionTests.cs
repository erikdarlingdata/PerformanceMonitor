/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins the parity contract of the plan_correction definition (#1952): the 2017+ gate on both the
/// static and the server-side path, the enumeration shape it shares with database_scoped_config,
/// the Azure per-database branch, and the details-JSON shredding — including the two things that
/// were decided against MS Learn on live metal and would silently rot if nothing asserted them.
/// </summary>
public sealed class PlanCorrectionCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static readonly DateTime s_collectionTime = new(2026, 8, 1, 12, 0, 0, DateTimeKind.Utc);

    private static CollectorContext Context(
        int sqlMajorVersion = 16,
        bool isAzureSqlDb = false,
        bool isAzureManagedInstance = false,
        IReadOnlyDictionary<string, string>? state = null) =>
        new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = s_collectionTime,
            Deltas = s_deltas,
            State = state ?? new Dictionary<string, string>(),
            Target = new CollectorTargetInfo
            {
                SqlMajorVersion = sqlMajorVersion,
                IsAzureSqlDb = isAzureSqlDb,
                IsAzureManagedInstance = isAzureManagedInstance,
            },
        };

    [Theory]
    /* 2016 is the product's floor and predates automatic plan correction entirely. */
    [InlineData(13, false, false, false)]
    [InlineData(14, false, false, true)]
    [InlineData(17, false, false, true)]
    /* Version unknown = assume newest, the house convention; the enumeration re-checks on the server. */
    [InlineData(0, false, false, true)]
    /* Azure SQL DB and Managed Instance both carry FORCE_LAST_GOOD_PLAN and are never version-gated. */
    [InlineData(0, true, false, true)]
    [InlineData(0, false, true, true)]
    public void AppliesTo_Gates2017AndAzure(int major, bool azureDb, bool azureMi, bool expected) =>
        Assert.Equal(expected, PlanCorrectionCollector.Instance.AppliesTo(
            new CollectorTargetInfo { SqlMajorVersion = major, IsAzureSqlDb = azureDb, IsAzureManagedInstance = azureMi }));

    [Fact]
    public void EnumerationQuery_OnPrem_GatesOnProductVersion_AndMirrorsTheSharedDatabaseFilters()
    {
        var plan = PlanCorrectionCollector.Instance.BuildEnumerationQuery(new CollectorContext
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = DateTime.UtcNow,
            Deltas = s_deltas,
            ExcludedDatabases = new[] { "SO" },
        });

        Assert.NotNull(plan);

        /* The server-side half of the version gate. It rides in the WHERE clause rather than an IF so
           the batch always returns a result set — the enumeration contract's first result set must
           exist even on an instance that enumerates nothing. */
        Assert.Contains("SERVERPROPERTY('PRODUCTVERSION')", plan!.Text, StringComparison.Ordinal);
        Assert.Contains("@product_major >= 14", plan.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("IF @product_major", plan.Text, StringComparison.Ordinal);

        Assert.Contains("sys.dm_hadr_database_replica_states", plan.Text, StringComparison.Ordinal);
        Assert.Contains("is_primary_replica = 1", plan.Text, StringComparison.Ordinal);
        Assert.Contains("s.has_access = 1", plan.Text, StringComparison.Ordinal);
        Assert.Contains("AND d.name NOT IN (@excl_db_0)", plan.Text, StringComparison.Ordinal);
        Assert.Equal("SO", Assert.Single(plan.Parameters).Value);
    }

    [Fact]
    public void EnumerationQuery_DoesNotFilterToQueryStoreEnabledDatabases()
    {
        /* The interesting diagnostic is the database where someone asked for FORCE_LAST_GOOD_PLAN and
           did NOT get it — desired ON / actual OFF, reason QUERY_STORE_OFF. Screening the enumeration
           on Query Store the way query_store does would drop exactly those rows, so this collector
           deliberately enumerates every online user database and lets the engine's own reason_desc
           answer the question. */
        var plan = PlanCorrectionCollector.Instance.BuildEnumerationQuery(Context());

        Assert.NotNull(plan);
        Assert.DoesNotContain("database_query_store_options", plan!.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("is_query_store_on", plan.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void Azure_TakesThePerDatabaseConnectionBranch_InsteadOfEnumerating()
    {
        var azure = Context(isAzureSqlDb: true);

        Assert.True(PlanCorrectionCollector.Instance.RunsPerDatabase(azure.Target));
        Assert.Null(PlanCorrectionCollector.Instance.BuildEnumerationQuery(azure));

        /* Already connected to the database, so the payload body runs bare — no three-part name,
           which Azure SQL DB rejects. */
        var plan = PlanCorrectionCollector.Instance.BuildQuery(azure);
        Assert.Contains("sys.dm_db_tuning_recommendations", plan.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("sp_executesql", plan.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void OnPrem_BuildQueryThrows_BecauseEnumerationDrivesTheCycle()
    {
        Assert.False(PlanCorrectionCollector.Instance.RunsPerDatabase(Context().Target));
        Assert.Throws<NotSupportedException>(() => PlanCorrectionCollector.Instance.BuildQuery(Context()));
    }

    [Fact]
    public void PerItemQuery_EscapesClosingBrackets_AndQuoteDoublesTheBody()
    {
        var plan = PlanCorrectionCollector.Instance.BuildPerItemQuery("we]rd db", Context());

        Assert.Contains("EXECUTE [we]]rd db].sys.sp_executesql", plan.Text, StringComparison.Ordinal);
        Assert.Contains("sys.database_automatic_tuning_options", plan.Text, StringComparison.Ordinal);
        Assert.Contains("sys.dm_db_tuning_recommendations", plan.Text, StringComparison.Ordinal);
        /* #10413: the one parameter is the fingerprint of the last full ship, and it is the only one. */
        Assert.Equal("@pm_old_fingerprint", Assert.Single(plan.Parameters).Name);

        /* Every literal in the body has to survive nesting inside N'...'. A single un-doubled quote
           terminates the string early and the batch fails at parse time on the target, which no unit
           test that only greps for object names would catch. */
        Assert.Contains("''$.planForceDetails.queryId''", plan.Text, StringComparison.Ordinal);
        Assert.Contains("''FORCE_LAST_GOOD_PLAN''", plan.Text, StringComparison.Ordinal);

        /* The negative has to be anchored on the character BEFORE the quote: a doubled '' trivially
           contains a single ', so searching for the un-doubled literal on its own always matches and
           asserts nothing. Anchoring on ", '" makes the two forms distinguishable — the escaped body
           reads ", ''$." and can never match. */
        Assert.DoesNotContain("(dtr.details, '$.", plan.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void DetailsShredding_UsesJsonValue_NotOpenJson()
    {
        /* OPENJSON is only available at database COMPATIBILITY LEVEL 130+, and a compat-100 database on
           a 2017+ instance is legal. Verified 2026-08-01 on SQL2022 against a compat-100 database:
           JSON_VALUE returned the value, OPENJSON failed to parse at all ("Incorrect syntax near
           '$.queryId'"). Microsoft's own documented shredding query uses OPENJSON and would take out
           the whole collection for such a database, so this is a deliberate divergence from the docs. */
        var text = PlanCorrectionCollector.Instance.BuildQuery(Context(isAzureSqlDb: true)).Text;

        Assert.Contains("JSON_VALUE(dtr.details", text, StringComparison.Ordinal);
        Assert.DoesNotContain("OPENJSON", text, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void DetailsShredding_ReadsBothSpellingsOfTheErrorCounts()
    {
        /* MS Learn's column table documents regressedPlanAbortedCount while every example query on the
           same page shreds regressedPlanErrorCount. Picking the wrong one binds a silent NULL rather
           than raising anything. Live capture on SQL2022 (2026-08-01) showed the engine emits
           ErrorCount — but the COALESCE stays, because reading both cannot be wrong and the docs may
           yet be describing a shape some version does emit. */
        var text = PlanCorrectionCollector.Instance.BuildQuery(Context(isAzureSqlDb: true)).Text;

        foreach (var key in new[]
        {
            "regressedPlanAbortedCount", "regressedPlanErrorCount",
            "recommendedPlanAbortedCount", "recommendedPlanErrorCount",
        })
        {
            Assert.Contains(key, text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void PayloadBody_CarriesRecompile_ForPlanCacheHygiene()
    {
        /* This body runs once per database, per server, every cycle. RECOMPILE is here to keep that
           many plans OUT of the cache — plan cache hygiene, not performance — and it is close to free:
           measured post-#2764 with SET STATISTICS TIME ON, compile is ~84ms CPU total across all five
           statements, and that figure is a ceiling (taken under emulation).

           #2760 removed both hints believing ~4,237ms of avg CPU on <host>/<database> was
           compile cost. It never was — that was the live Query Store catalog-view joins, which #2764
           fixed by staging them into temps. Pinned so nobody removes these to "save" compile time
           again. Anchored per statement rather than by bare Contains, because the enumeration query
           carries its own RECOMPILE and would mask a regression here. */
        var text = PlanCorrectionCollector.Instance.BuildQuery(Context(isAzureSqlDb: true)).Text;

        /* \s* spans the newline: the source is CRLF on disk, so a literal "\n" match would not hold. */
        Assert.Matches(@"\)\s+AS\s+PerformanceMonitorLite\s*OPTION\(RECOMPILE\);", text);
        Assert.Matches(@"ORDER\s+BY\s+r\.score\s+DESC,\s+r\.recommendation_name\s*OPTION\(RECOMPILE\);", text);

        /* The Query Store key and staging statements each carry their own RECOMPILE as well (CONTRIBUTING:
           each statement in a batch needs its own), so the anchored matches above are the check, not a
           count. */
    }

    [Fact]
    public void QueryStoreJoins_AreLeft_SoAnAgedOutPlanCannotDropTheRecommendation()
    {
        /* Microsoft's Example 3 INNER JOINs sys.query_store_plan twice, which silently drops any
           recommendation whose regressed or recommended plan has already aged out of Query Store. The
           recommendation is still live and still names a real regression, so for a monitoring tool
           that is exactly backwards — it lands with a null query_text instead of vanishing. */
        var text = PlanCorrectionCollector.Instance.BuildQuery(Context(isAzureSqlDb: true)).Text;

        /* #2764 moved these joins off the live views and onto the staged temps; the LEFT semantics
           are what this test protects, so it follows the joins to their new targets. */
        Assert.Contains("LEFT JOIN #pm_plan_correction_queries AS qsq", text, StringComparison.Ordinal);
        Assert.Contains("LEFT JOIN #pm_plan_correction_query_text AS qsqt", text, StringComparison.Ordinal);
        Assert.Contains("LEFT JOIN #pm_plan_correction_plans AS qsp", text, StringComparison.Ordinal);
        Assert.DoesNotContain("INNER JOIN", text, StringComparison.Ordinal);
    }

    [Fact]
    public void QueryStoreViews_AreStagedToTemps_NeverJoinedLive()
    {
        /* #2764, the rest of the sp_QuickieStore rule. #2673 staged sys.dm_db_tuning_recommendations
           but the shipping SELECT still LEFT JOINed sys.query_store_query / _query_text / _plan LIVE,
           which is exactly the naive-catalog-view join the pattern exists to avoid. Each view must now
           be read exactly once, into a temp keyed off the already-staged recommendation set, and the
           shipping SELECT must join the temps. This pins that a live view never appears on the JOIN
           side again — a `JOIN sys.query_store_` anywhere in the body is a regression. */
        var text = PlanCorrectionCollector.Instance.BuildQuery(Context(isAzureSqlDb: true)).Text;

        Assert.DoesNotContain("JOIN sys.query_store_query ", text, StringComparison.Ordinal);
        Assert.DoesNotContain("JOIN sys.query_store_query_text", text, StringComparison.Ordinal);
        Assert.DoesNotContain("JOIN sys.query_store_plan", text, StringComparison.Ordinal);

        /* Each view is staged from exactly one SELECT ... INTO, keyed off the recs (or the queries temp
           for the text, the plan -> query -> text chain). */
        Assert.Equal(1, Count(text, "FROM sys.query_store_plan AS qsp"));
        Assert.Equal(1, Count(text, "FROM sys.query_store_query AS qsq"));
        Assert.Equal(1, Count(text, "FROM sys.query_store_query_text AS qsqt"));
        Assert.Contains("INTO #pm_plan_correction_plans", text, StringComparison.Ordinal);
        Assert.Contains("INTO #pm_plan_correction_queries", text, StringComparison.Ordinal);
        Assert.Contains("INTO #pm_plan_correction_query_text", text, StringComparison.Ordinal);

        /* Every temp is dropped explicitly, so nothing leaks across the sp_executesql scope. */
        foreach (var temp in new[]
        {
            "#pm_plan_correction_recs",
            "#pm_plan_correction_plans",
            "#pm_plan_correction_queries",
            "#pm_plan_correction_query_text",
        })
        {
            Assert.Contains($"DROP TABLE IF EXISTS {temp};", text, StringComparison.Ordinal);
            Assert.Contains($"DROP TABLE {temp};", text, StringComparison.Ordinal);
        }
    }

    private static int Count(string haystack, string needle)
    {
        var count = 0;
        for (var i = haystack.IndexOf(needle, StringComparison.Ordinal); i >= 0;
             i = haystack.IndexOf(needle, i + needle.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    /// <summary>
    /// One row's worth of reader values in SELECT order, defaulted to the enablement-only shape a
    /// database with no recommendations produces.
    /// </summary>
    private static object[] Row(params (int Ordinal, object Value)[] overrides)
    {
        /* 38 payload ordinals, then #10413's two: the fingerprint and the unchanged flag. */
        var values = new object[40];
        Array.Fill(values, DBNull.Value);
        values[0] = "ON";
        values[1] = "ON";

        foreach (var (ordinal, value) in overrides)
        {
            values[ordinal] = value;
        }

        return values;
    }

    [Fact]
    public async Task ReadItemAsync_TagsRowsWithTheEnumeratedDatabase_AndKeepsTheEnablementOnlyShape()
    {
        var rows = new List<PlanCorrectionCollector.Row>();
        var context = Context();

        using (var reader = new FakeCollectorDataReader(Row()))
        {
            await PlanCorrectionCollector.Instance.ReadItemAsync("db1", reader, rows, context, CancellationToken.None);
        }

        using (var reader = new FakeCollectorDataReader(Row((1, "OFF"), (2, "QUERY_STORE_OFF"))))
        {
            await PlanCorrectionCollector.Instance.ReadItemAsync("db2", reader, rows, context, CancellationToken.None);
        }

        Assert.Equal(2, rows.Count);
        Assert.Equal("db1", rows[0].DbName);
        Assert.Equal("ON", rows[0].ActualState);
        Assert.Null(rows[0].StateReason);
        Assert.Null(rows[0].RecommendationName);

        /* The row the whole surface exists for: asked for it, did not get it, and the engine says why. */
        Assert.Equal("db2", rows[1].DbName);
        Assert.Equal("ON", rows[1].DesiredState);
        Assert.Equal("OFF", rows[1].ActualState);
        Assert.Equal("QUERY_STORE_OFF", rows[1].StateReason);
    }

    [Fact]
    public async Task ReadAsync_Azure_NamesRowsByTheConnectionsDatabase()
    {
        var context = Context(isAzureSqlDb: true);
        context.CurrentDatabaseName = "azure-db";

        using var reader = new FakeCollectorDataReader(Row());
        var rows = await PlanCorrectionCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal("azure-db", Assert.Single(rows).DbName);
    }

    [Fact]
    public async Task ReadItemAsync_MapsEveryOrdinal_FromALiveRecommendation()
    {
        /* Values captured verbatim from the real sys.dm_db_tuning_recommendations row provoked on
           SQL2022 on 2026-08-01 (state Verifying / LastGoodPlanForced, the engine having auto-forced
           plan 1 over regressed plan 2). An off-by-one anywhere in the 38-ordinal read shows up here as
           a value landing on the wrong property, which is the defect this shape is prone to. */
        var validSince = new DateTime(2026, 8, 1, 10, 53, 49, DateTimeKind.Utc);
        var rows = new List<PlanCorrectionCollector.Row>();

        using var reader = new FakeCollectorDataReader(Row(
            (5, "PR_1"),
            (6, "FORCE_LAST_GOOD_PLAN"),
            (7, "Verifying"),
            (8, "LastGoodPlanForced"),
            (9, "Average query CPU time changed from 0.02ms to 105.45ms"),
            (10, validSince),
            (11, validSince),
            (12, 100),
            (13, 1L),
            (14, "SELECT c = COUNT_BIG(*) FROM dbo.skew AS s WHERE s.skew_key = @skew_key"),
            (15, 2L),
            (16, 1L),
            (17, "AUTO"),
            (18, true),
            (20, 15L),
            (21, 105.4473333333333d),
            (22, 0L),
            (23, 600L),
            (24, 0.01629666666666667d),
            (25, 0L),
            (26, 64.84008754999998d),
            (27, false),
            (28, true),
            (29, "System"),
            (30, validSince),
            (31, validSince),
            (37, "exec sp_query_store_force_plan @query_id = 1, @plan_id = 1")));

        await PlanCorrectionCollector.Instance.ReadItemAsync("PlanCorrection1952", reader, rows, Context(), CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Equal("PlanCorrection1952", row.DbName);
        Assert.Equal("PR_1", row.RecommendationName);
        Assert.Equal("FORCE_LAST_GOOD_PLAN", row.RecommendationType);
        Assert.Equal("Verifying", row.RecommendationState);
        Assert.Equal("LastGoodPlanForced", row.RecommendationStateReason);
        Assert.Equal(100, row.Score);
        Assert.Equal(1L, row.QueryId);
        Assert.Contains("skew_key", row.QueryText, StringComparison.Ordinal);
        Assert.Equal(2L, row.RegressedPlanId);
        Assert.Equal(1L, row.LastGoodPlanId);
        Assert.Equal("AUTO", row.LastGoodPlanForcingType);
        Assert.True(row.LastGoodPlanIsForced);
        Assert.Null(row.LastGoodPlanForceFailureReason);
        Assert.Equal(15L, row.RegressedPlanExecutionCount);
        Assert.Equal(105.4473333333333d, row.RegressedPlanCpuTimeAverageMs);
        Assert.Equal(600L, row.LastGoodPlanExecutionCount);
        Assert.Equal(64.84008754999998d, row.EstimatedGainSeconds);
        Assert.False(row.IsExecutableAction);
        Assert.True(row.IsRevertableAction);
        Assert.Equal("System", row.ExecuteActionInitiatedBy);
        Assert.Equal(validSince, row.ExecuteActionInitiatedTime);
        Assert.Null(row.RevertActionInitiatedBy);
        Assert.Equal("exec sp_query_store_force_plan @query_id = 1, @plan_id = 1", row.ImplementationScript);
    }

    /// <summary>The state a full ship leaves for <paramref name="database"/>: the fingerprint and the time it shipped.</summary>
    private static Dictionary<string, string> Stored(string database, string fingerprint, DateTime fullShipTime) =>
        new() { [PlanCorrectionFingerprintState.KeyFor(database)] = PlanCorrectionFingerprintState.Format(fingerprint, fullShipTime) };

    /// <summary>#10413: the query's one parameter, in both branches (the enumerated database and Azure's connection).</summary>
    private static (object? PerItem, object? Azure) BoundFingerprint(string database, IReadOnlyDictionary<string, string>? state)
    {
        var perItem = PlanCorrectionCollector.Instance.BuildPerItemQuery(database, Context(state: state));

        var azureContext = Context(isAzureSqlDb: true, state: state);
        azureContext.CurrentDatabaseName = database;
        var azure = PlanCorrectionCollector.Instance.BuildQuery(azureContext);

        return (
            Assert.Single(perItem.Parameters, p => p.Name == "@pm_old_fingerprint").Value,
            Assert.Single(azure.Parameters, p => p.Name == "@pm_old_fingerprint").Value);
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(5, true)]
    [InlineData(59, true)]
    [InlineData(60, false)]
    [InlineData(61, false)]
    [InlineData(600, false)]
    public void Query_BindsTheStoredFingerprint_UntilTheFullShipIsAnHourOld(int minutesSinceFullShip, bool carries)
    {
        /* #10413: a full ship is forced once the stored time is 60 minutes old, so the carried columns are never more than an
           hour stale and a full ship stays near the heartbeats the retention and window reads depend on. Both branches. */
        var state = Stored("db1", "ABC123", s_collectionTime.AddMinutes(-minutesSinceFullShip));

        var (perItem, azure) = BoundFingerprint("db1", state);

        Assert.Equal(carries ? "ABC123" : null, perItem);
        Assert.Equal(carries ? "ABC123" : null, azure);
    }

    [Fact]
    public void Query_BindsNull_WhenThereIsNoStateForTheDatabase()
    {
        /* No state is what a first run, a restarted host and a broken store all look like, and each must ship in full. A
           sibling database's state is not this database's. */
        Assert.Equal((null, null), BoundFingerprint("db1", null));
        Assert.Equal((null, null), BoundFingerprint("db1", Stored("db2", "ABC123", s_collectionTime.AddMinutes(-5))));
        Assert.Equal((null, null), BoundFingerprint("db1", new Dictionary<string, string>
        {
            [PlanCorrectionFingerprintState.KeyFor("db1")] = "not a fingerprint",
        }));
    }

    [Fact]
    public void Query_BindsNull_WhenTheStoredFullShipIsInTheFuture()
    {
        /* A clock set back would otherwise keep carrying past the hour. */
        var state = Stored("db1", "ABC123", s_collectionTime.AddMinutes(10));

        Assert.Equal((null, null), BoundFingerprint("db1", state));
    }

    [Fact]
    public async Task ReadItemAsync_Unchanged_ShipsOneEnablementRow_CarriedFromTheFullShip_AndLeavesTheStateAlone()
    {
        /* #10413: the query returns the unchanged flag with the one enablement row. The row points at the full ship it carries
           and nothing is staged, so the stored time stays the full ship's and the hour bound still counts from it. */
        var fullShip = s_collectionTime.AddMinutes(-25);
        var context = Context(state: Stored("db1", "ABC123", fullShip));
        var rows = new List<PlanCorrectionCollector.Row>();

        using (var reader = new FakeCollectorDataReader(Row((1, "OFF"), (2, "QUERY_STORE_OFF"), (38, "ABC123"), (39, true))))
        {
            await PlanCorrectionCollector.Instance.ReadItemAsync("db1", reader, rows, context, CancellationToken.None);
        }

        var row = Assert.Single(rows);
        Assert.Equal("db1", row.DbName);
        Assert.Null(row.RecommendationName);
        Assert.Equal("OFF", row.ActualState);
        Assert.Equal("QUERY_STORE_OFF", row.StateReason);
        Assert.Equal(DateTime.SpecifyKind(fullShip, DateTimeKind.Unspecified), row.CarriedFrom);
        Assert.Empty(context.StagedItemState);
        Assert.Empty(context.PendingState);
    }

    [Fact]
    public async Task ReadItemAsync_FullShip_StagesTheNewFingerprint_WithThisRunsCollectionTime()
    {
        /* #10413: a changed set and a forced full ship both come back unchanged = 0 (a forced one binds NULL, which never equals
           the hash). The new fingerprint is staged per item with this run's collection_time, so the host saves it only after
           the database's rows are written, and no row claims to be carried. */
        var context = Context(state: Stored("db1", "OLD", s_collectionTime.AddMinutes(-90)));
        var rows = new List<PlanCorrectionCollector.Row>();

        using (var reader = new FakeCollectorDataReader(
                   Row((5, "PR_1"), (7, "Verifying"), (38, "NEW1"), (39, false)),
                   Row((5, "PR_2"), (7, "Active"), (38, "NEW1"), (39, false))))
        {
            await PlanCorrectionCollector.Instance.ReadItemAsync("db1", reader, rows, context, CancellationToken.None);
        }

        Assert.Equal(2, rows.Count);
        Assert.All(rows, row => Assert.Null(row.CarriedFrom));

        var staged = Assert.Single(context.StagedItemState);
        Assert.Equal(PlanCorrectionFingerprintState.KeyFor("db1"), staged.Key);
        Assert.Equal(PlanCorrectionFingerprintState.Format("NEW1", s_collectionTime), staged.Value);
        Assert.True(PlanCorrectionFingerprintState.TryParse(staged.Value, out var fingerprint, out var shipped));
        Assert.Equal("NEW1", fingerprint);
        Assert.Equal(DateTime.SpecifyKind(s_collectionTime, DateTimeKind.Unspecified), shipped);
        Assert.Empty(context.PendingState);
    }

    [Fact]
    public async Task ReadItemAsync_EmptySet_ShipsTodaysEnablementOnlyRow_NotCarried_AndRefreshesTheState()
    {
        /* #10413: an empty set is never skipped, so its row is the enablement-only row of today with no carry, whatever the
           stored fingerprint was. It stages its fingerprint like any full ship, so a set that appears afterwards differs. */
        var context = Context(state: Stored("db1", "EMPTYHASH", s_collectionTime.AddMinutes(-10)));
        var rows = new List<PlanCorrectionCollector.Row>();

        using (var reader = new FakeCollectorDataReader(Row((38, "EMPTYHASH"), (39, false))))
        {
            await PlanCorrectionCollector.Instance.ReadItemAsync("db1", reader, rows, context, CancellationToken.None);
        }

        var row = Assert.Single(rows);
        Assert.Null(row.RecommendationName);
        Assert.Null(row.CarriedFrom);
        Assert.Equal(
            PlanCorrectionFingerprintState.Format("EMPTYHASH", s_collectionTime),
            Assert.Single(context.StagedItemState).Value);
    }

    [Fact]
    public async Task ReadAsync_Azure_StagesAndCarriesUnderTheConnectionsDatabase()
    {
        var fullShip = s_collectionTime.AddMinutes(-20);

        var changed = Context(isAzureSqlDb: true);
        changed.CurrentDatabaseName = "azure-db";
        using (var reader = new FakeCollectorDataReader(Row((5, "PR_1"), (38, "NEW1"), (39, false))))
        {
            await PlanCorrectionCollector.Instance.ReadAsync(reader, changed, CancellationToken.None);
        }

        Assert.Equal(
            PlanCorrectionFingerprintState.Format("NEW1", s_collectionTime),
            changed.StagedItemState[PlanCorrectionFingerprintState.KeyFor("azure-db")]);

        var unchanged = Context(isAzureSqlDb: true, state: Stored("azure-db", "NEW1", fullShip));
        unchanged.CurrentDatabaseName = "azure-db";
        using var unchangedReader = new FakeCollectorDataReader(Row((38, "NEW1"), (39, true)));
        var rows = await PlanCorrectionCollector.Instance.ReadAsync(unchangedReader, unchanged, CancellationToken.None);

        Assert.Equal(DateTime.SpecifyKind(fullShip, DateTimeKind.Unspecified), Assert.Single(rows).CarriedFrom);
        Assert.Empty(unchanged.StagedItemState);
    }

    [Fact]
    public async Task ReadItemAsync_ReadableSecondary_StagesNothing()
    {
        /* The readable-secondary early RETURN gives the reader no row, so there is nothing to carry and nothing to stage. */
        var context = Context(state: Stored("db1", "ABC123", s_collectionTime.AddMinutes(-5)));
        var rows = new List<PlanCorrectionCollector.Row>();

        using (var reader = new FakeCollectorDataReader())
        {
            await PlanCorrectionCollector.Instance.ReadItemAsync("db1", reader, rows, context, CancellationToken.None);
        }

        Assert.Empty(rows);
        Assert.Empty(context.StagedItemState);
    }

    [Fact]
    public void TheDefinitionDeclaresTheFingerprintKey_SoBothHostsLoadItsState()
    {
        /* The hosts load state only for a definition that declares a key. Without one the state is always empty and every run
           ships in full. */
        Assert.NotEmpty(PlanCorrectionCollector.Instance.StateKeys);
    }

    [Fact]
    public void PayloadColumns_MatchWriteOrder_AndTheReadersOrdinalCount()
    {
        var names = PlanCorrectionCollector.Instance.PayloadColumns.Select(c => c.Name).ToArray();

        Assert.Equal("database_name", names[0]);
        Assert.Equal("query_text", names[15]);
        Assert.Equal("implementation_script", names[^2]);
        Assert.Equal("carried_from", names[^1]);

        var writer = new RecordingCollectorRowWriter();
        PlanCorrectionCollector.Instance.WritePayload(
            new PlanCorrectionCollector.Row { DbName = "db1", DesiredState = "ON", ActualState = "OFF" },
            writer,
            Context());

        /* WritePayload must emit exactly one value per declared column, in the same order — the
           positional appender in both stores depends on it. */
        Assert.Equal(names.Length, writer.Values.Count);
        Assert.Equal("db1", writer.Values[0]);
        Assert.Equal("ON", writer.Values[1]);
        Assert.Equal("OFF", writer.Values[2]);
        Assert.Null(writer.Values[3]);

        /* #10413: carried_from is the last column, and the per-database SELECT does not return it, so a row read from the
           target carries NULL there. */
        Assert.Null(writer.Values[^1]);
    }

    [Fact]
    public void WritePayload_PutsCarriedFromLast_WhenARowNamesTheShipItContinues()
    {
        var carriedFrom = new DateTime(2026, 12, 4, 7, 0, 0, DateTimeKind.Unspecified);
        var writer = new RecordingCollectorRowWriter();

        PlanCorrectionCollector.Instance.WritePayload(
            new PlanCorrectionCollector.Row { DbName = "db1", CarriedFrom = carriedFrom },
            writer,
            Context());

        Assert.Equal(PlanCorrectionCollector.Instance.PayloadColumns.Count, writer.Values.Count);
        Assert.Equal(carriedFrom, writer.Values[^1]);
        Assert.Equal("db1", writer.Values[0]);
    }

    [Fact]
    public void Schedule_SitsOnTheFiveMinuteTier_BesideTheOtherPerDatabaseEnumerator()
    {
        /* Not the on-load (0) tier the sibling per-database CONFIG snapshots use, deliberately:
           sys.dm_db_tuning_recommendations does not survive a restart, so an on-load-only collector
           would capture a database once and miss every Active/Verifying recommendation afterwards —
           rows that exist nowhere else once the engine drops them. */
        Assert.Equal(5, CollectorScheduleDefaults.All["plan_correction"].FrequencyMinutes);
        Assert.Equal(
            CollectorScheduleDefaults.All["query_store"].FrequencyMinutes,
            CollectorScheduleDefaults.All["plan_correction"].FrequencyMinutes);
        Assert.True(CollectorScheduleDefaults.All["plan_correction"].DefaultEnabled);
    }
}
