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
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: a scratch database made through ScratchPostgres. */

/// <summary>
/// #12137: <c>PG_DUPLICATE_INDEX</c> and <c>PG_FK_WITHOUT_INDEX</c>, scored from the stored <c>pg_index_gaps</c> capture with the table write rates and lock waits the store holds.
/// </summary>
public sealed class PgIndexGapsFindingTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
    private const long Mb = 1024 * 1024;

    private static DarlingPgIndexGapsReader.PgIndexGapRow Dup(
        string index, string covering, long bytes, long? scans, bool droppable = true, string kind = PgIndexGapsCollector.KindDuplicate, string table = "orders", DateTime? reset = null) =>
        new("app", "public", table, kind, index, covering, "customer_id", "customer_id", null, null, null, bytes, bytes, 2048 * Mb, false, !droppable, droppable,
            s_now, scans, null, 4_321, null, reset);

    private static DarlingPgIndexGapsReader.PgIndexGapRow Fk(string table, string parent, long tableBytes, string columns = "customer_id") =>
        new("app", "public", table, PgIndexGapsCollector.KindForeignKey, null, null, columns, null, table + "_fk", "public", parent, null, null, tableBytes, null, null, null,
            s_now, null, null, null, null, null);

    private static readonly IReadOnlyDictionary<(string, string, string), PgIndexGapsFinding.TableRate> NoRates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>();
    private static readonly IReadOnlyDictionary<(string, string), PgIndexGapsFinding.LockWait> NoLocks = new Dictionary<(string, string), PgIndexGapsFinding.LockWait>();

    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };

    [Fact]
    public void OnlyADroppableIndexCounts_AndAnIndexThatBacksAConstraintOrIsTheReplicaIdentityNeverReachesAFact()
    {
        var fact = PgIndexGapsFinding.DuplicateFact(
            [Dup("orders_pkey_twin", "orders_pkey", 900 * Mb, 0, droppable: false), Dup("ix_cust_2", "ix_cust", 50 * Mb, 0)], NoRates, s_now, serverId: 7)!;

        Assert.Equal(1, fact.Value);
        Assert.Equal("public.ix_cust_2 ON orders COVERED BY ix_cust", fact.ObjectName);
        Assert.DoesNotContain(fact.Ranked, r => r.ObjectName.Contains("orders_pkey_twin", StringComparison.Ordinal));
        Assert.Null(PgIndexGapsFinding.DuplicateFact([Dup("orders_pkey_twin", "orders_pkey", 900 * Mb, 0, droppable: false)], NoRates, s_now, 7));
        Assert.Null(PgIndexGapsFinding.ForeignKeyFact([Dup("a", "b", Mb, 0)], NoRates, NoLocks, 7));
    }

    [Fact]
    public void TheDuplicateScoreRisesWithSizeAndWriteRate_AndFallsWhenTheIndexHasScans()
    {
        var rates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>
        {
            [("app", "public", "orders")] = new(Inserts: 2_000_000, Updates: 0, Deletes: 0, HotUpdates: 0, SpanSeconds: 86400),
        };
        double Score(long bytes, long? scans, bool busy) =>
            PgTargetScorer.ScoreBase(PgIndexGapsFinding.DuplicateFact([Dup("ix_2", "ix_1", bytes, scans)], busy ? rates : NoRates, s_now, 7)!);

        var small = Score(Mb, 0, busy: false);
        Assert.Equal(PgTargetScorer.DuplicateIndexBase, small);
        Assert.True(Score(2048 * Mb, 0, busy: false) > small);
        Assert.True(Score(Mb, 0, busy: true) > small);
        Assert.True(Score(2048 * Mb, 5, busy: true) < Score(2048 * Mb, 0, busy: true));
        /* An index no scan has been stored for is not called used. */
        Assert.Equal(Score(2048 * Mb, 0, busy: true), Score(2048 * Mb, null, busy: true));
        /* Size and write cost together reach the ceiling and stop there. */
        Assert.Equal(PgTargetScorer.DuplicateIndexCeiling, Score(2048 * Mb, 0, busy: true), 9);
    }

    [Fact]
    public void TheDuplicateAdviceNamesBothIndexes_AndGivesTheDropOnlyWhenNothingScansIt()
    {
        var reset = s_now.AddDays(-30);
        var fact = PgIndexGapsFinding.DuplicateFact(
            [Dup("ix_unused", "ix_keeper", 300 * Mb, 0, reset: reset), Dup("ix_used", "ix_keeper_b", 200 * Mb, 9_000, reset: reset), Dup("ix_unknown", "ix_keeper_c", 100 * Mb, null)], NoRates, s_now, 7)!;

        var advice = PgTargetAdvice.Compose(fact.Key, Lookup(fact))!;
        Assert.Contains("ix_unused", advice.Headline + advice.Investigation);
        Assert.Contains("ix_keeper (300 MB, 4,321 scans since the statistics were reset 30 days ago)", advice.Investigation);
        Assert.Contains("ix_unused ON orders (300 MB, 0 scans since the statistics were reset 30 days ago", advice.Investigation);
        Assert.Contains("In app: DROP INDEX CONCURRENTLY public.ix_unused;", advice.Remediation);
        Assert.DoesNotContain("DROP INDEX CONCURRENTLY public.ix_used", advice.Remediation);
        Assert.DoesNotContain("DROP INDEX CONCURRENTLY public.ix_unknown", advice.Remediation);
        Assert.Contains("ix_used has 9,000 scans, so queries read it: check which queries use it first", advice.Remediation);
        Assert.Contains("ix_unknown has no scan count stored", advice.Remediation);
        /* A young statistics reset is said before the DROP it qualifies (#13627). */
        var young = PgIndexGapsFinding.DuplicateFact([Dup("ix_new", "ix_keeper", 300 * Mb, 0, reset: s_now.AddDays(-3))], NoRates, s_now, 7)!;
        var youngText = PgTargetAdvice.Compose(young.Key, Lookup(young))!.Remediation;
        Assert.InRange(youngText.IndexOf("statistics were reset only", StringComparison.Ordinal), 0, youngText.IndexOf("DROP INDEX CONCURRENTLY public.ix_new", StringComparison.Ordinal));
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.DuplicateIndex));
        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.DuplicateIndex));
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.DuplicateIndex)!, r => r.Tool == "get_pg_index_gaps");
    }

    [Fact]
    public void TheForeignKeyScoreRisesWithTheChildTable_TheParentsKeyChangesAndLockWaits_AndTheAdviceKeepsKeyOrder()
    {
        var parentRates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>
        {
            [("app", "public", "customers")] = new(Inserts: 10, Updates: 50_000, Deletes: 60_000, HotUpdates: 0, SpanSeconds: 86400),
        };
        var waits = new Dictionary<(string, string), PgIndexGapsFinding.LockWait> { [("app", "orders")] = new(Captures: 12, MaxWaitMs: 4_000) };
        double Score(long bytes, bool churn, bool locks) =>
            PgTargetScorer.ScoreBase(PgIndexGapsFinding.ForeignKeyFact([Fk("orders", "customers", bytes)], churn ? parentRates : NoRates, locks ? waits : NoLocks, 7)!);

        var baseline = Score(Mb, churn: false, locks: false);
        Assert.Equal(PgTargetScorer.FkWithoutIndexBase, baseline);
        Assert.True(Score(2048 * Mb, false, false) > baseline);
        Assert.True(Score(Mb, true, false) > baseline);
        Assert.True(Score(Mb, false, true) > baseline);

        var fact = PgIndexGapsFinding.ForeignKeyFact([Fk("orders", "customers", 5000 * Mb, columns: "region_id, customer_id"), Fk("tiny", "customers", Mb)], parentRates, waits, 7)!;
        Assert.Equal(2, fact.Value);
        Assert.Equal("public.orders (region_id, customer_id) -> public.customers", fact.ObjectName);
        Assert.Equal(110_000, fact.Metadata[PgTargetAdvice.IndexGapParentChurnKey]);
        Assert.Equal(12, fact.Metadata[PgTargetAdvice.IndexGapLockWaitCapturesKey]);

        var advice = PgTargetAdvice.Compose(fact.Key, Lookup(fact))!;
        Assert.Contains("In app: CREATE INDEX CONCURRENTLY ON public.orders (region_id, customer_id);", advice.Remediation);
        Assert.Contains("lock waits on the referencing table in 12 captures, the longest 4,000 ms", advice.Investigation);
        Assert.Contains("a GiST or GIN index on those columns is not counted", advice.Investigation);
        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.FkWithoutIndex));
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.FkWithoutIndex)!, r => r.Tool == "get_pg_index_gaps");
    }

    /// <summary>#12137 review: PostgreSQL refuses CONCURRENTLY on a partitioned index and on a partitioned table, so the advice prints the plain statement and says it locks the parent.</summary>
    [Fact]
    public void ThePartitionedAdvice_PrintsNoConcurrentStatement_AndSaysItLocksTheParent()
    {
        var dup = PgIndexGapsFinding.DuplicateFact([Dup("ix_unused", "ix_keeper", 300 * Mb, 0) with { IsPartitioned = true }], NoRates, s_now, 7)!;
        var dupAdvice = PgTargetAdvice.Compose(dup.Key, Lookup(dup))!;
        Assert.Contains("In app: DROP INDEX public.ix_unused;", dupAdvice.Remediation);
        Assert.DoesNotContain("DROP INDEX CONCURRENTLY public.ix_unused", dupAdvice.Remediation);
        Assert.Contains("ACCESS EXCLUSIVE lock on the parent table", dupAdvice.Remediation);

        var fk = PgIndexGapsFinding.ForeignKeyFact([Fk("orders", "customers", 5000 * Mb) with { IsPartitioned = true }], NoRates, NoLocks, 7)!;
        var fkAdvice = PgTargetAdvice.Compose(fk.Key, Lookup(fk))!;
        Assert.Contains("In app: CREATE INDEX ON public.orders (customer_id);", fkAdvice.Remediation);
        Assert.DoesNotContain("CREATE INDEX CONCURRENTLY ON public.orders", fkAdvice.Remediation);
        Assert.Contains("blocks writes to the parent table", fkAdvice.Remediation);
    }

    /// <summary>
    /// #12137 review: a partitioned parent on PostgreSQL 11 or older is stored with a NULL size (the tree cannot be walked there). The fact leaves the figure out, so the advice says the size
    /// is unknown and the reclaimable total is not stated, where it used to print "0 bytes" and a total that counted the index as zero.
    /// </summary>
    [Fact]
    public void ANullSizeIsLeftOutOfTheFact_AndTheAdviceSaysUnknown_NeverZero()
    {
        var unsized = Dup("ix_unused", "ix_keeper", 300 * Mb, 0) with { IndexBytes = null, CoveringBytes = null };
        var dup = PgIndexGapsFinding.DuplicateFact([unsized, Dup("ix_other", "ix_keeper", 50 * Mb, 0)], NoRates, s_now, 7)!;
        Assert.DoesNotContain(PgTargetAdvice.IndexGapReclaimableBytesKey, dup.Metadata.Keys);
        var unsizedRow = Assert.Single(dup.Ranked, r => r.ObjectName.Contains("ix_unused", StringComparison.Ordinal));
        Assert.DoesNotContain(PgTargetAdvice.IndexGapIndexBytesKey, unsizedRow.Figures!.Keys);
        var dupAdvice = PgTargetAdvice.Compose(dup.Key, Lookup(dup))!;
        Assert.Contains("ix_unused ON orders (size unknown", dupAdvice.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain(" in all)", dupAdvice.Headline, StringComparison.Ordinal);

        var fk = PgIndexGapsFinding.ForeignKeyFact([Fk("orders", "customers", 0) with { TableBytes = null, IsPartitioned = true }], NoRates, NoLocks, 7)!;
        Assert.DoesNotContain(PgTargetAdvice.IndexGapTableBytesKey, fk.Metadata.Keys);
        Assert.DoesNotContain(PgTargetAdvice.IndexGapTableBytesKey, fk.Ranked[0].Figures!.Keys);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object?[] args)
    {
        await using var cmd = new NpgsqlCommand(sql, connection);
        foreach (var a in args)
            cmd.Parameters.Add(new NpgsqlParameter { Value = a ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task Collector_FiresOnASeededStore_AndNotOnACleanOne_AndTheOlderCaptureDoesNotCount()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live index gaps finding pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string seeded = "darling-pg-index-gaps-seeded";
            const string clean = "darling-pg-index-gaps-clean";
            var seededId = ServerIdHelper.GetDeterministicHashCode(seeded);
            var cleanId = ServerIdHelper.GetDeterministicHashCode(clean);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, seededId, seeded, MonitoredEngineKind.Postgres, 17, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, cleanId, clean, MonitoredEngineKind.Postgres, 17, ct);

            var windowEnd = DateTime.UtcNow.AddMinutes(-1);
            windowEnd = new DateTime(windowEnd.Year, windowEnd.Month, windowEnd.Day, windowEnd.Hour, windowEnd.Minute, 0, DateTimeKind.Utc);
            var end = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);

            /* The collector stores a row only for a finding, one capture a day: an older capture lists a finding since fixed, and the newest one is what counts. */
            async Task GapAsync(DateTime at, string kind, string? index, string? covering, string? constraint, string table, string? refTable, long? indexBytes, long tableBytes, bool? droppable, string cols = "customer_id") =>
                await ExecAsync(connection, ct, @"
INSERT INTO pg_index_gaps
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind, index_name, covering_index_name, index_columns,
     covering_columns, constraint_name, referenced_schema, referenced_table, index_bytes, covering_bytes, table_bytes, index_is_unique, index_backs_constraint, droppable)
VALUES ($1, $2, $3, $4, 'app', 'public', $5, $6, $7, $8, $9, $9, $10, 'public', $11, $12, $12, $13, false, false, $14)",
                    CollectionIdGenerator.Next(), at, seededId, seeded, table, kind, index, covering, cols, constraint, refTable, indexBytes, tableBytes, droppable);
            await GapAsync(end.AddHours(-30), PgIndexGapsCollector.KindDuplicate, "ix_orders_gone", "ix_orders_cust", null, "orders", null, 800 * Mb, 2048 * Mb, true);
            await GapAsync(end.AddHours(-6), PgIndexGapsCollector.KindDuplicate, "ix_orders_cust_2", "ix_orders_cust", null, "orders", null, 800 * Mb, 2048 * Mb, true);
            await GapAsync(end.AddHours(-6), PgIndexGapsCollector.KindDuplicate, "orders_pkey_twin", "orders_pkey", null, "orders", null, 4000 * Mb, 2048 * Mb, false);
            await GapAsync(end.AddHours(-6), PgIndexGapsCollector.KindForeignKey, null, null, "orders_customer_fk", "orders", "customers", null, 2048 * Mb, null);
            await ExecAsync(connection, ct, @"
INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset)
VALUES ($1, $2, $3, $4, 'app', 'public', 'orders', 'ix_orders_cust_2', 0, 0, 0, 0, 0, 800000000, 2000000000, false, false, true, true,
        false, false, false, false, 'btree', 1, 'CREATE INDEX x ON public.orders USING btree (customer_id)', NULL)",
                CollectionIdGenerator.Next(), end.AddHours(-5), seededId, seeded);

            /* Hourly table counters on every row after V367, none before it (a NULL counter row must not start the series). Orders takes 24000 inserts a day and customers 2400 key changes. */
            async Task CountersAsync(string table, DateTime at, long? ins, long? upd, long? del) =>
                await ExecAsync(connection, ct, @"
INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, heap_bytes, heap_pages, toast_bytes,
     index_bytes, live_tuples, dead_tuples, mods_since_analyze, last_analyzed, estimated_tuple_bytes, estimated_heap_pages, fillfactor,
     bloat_bytes_estimate, bloat_pct_estimate, estimate_unavailable, alignment_bytes, pgstattuple_available, n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd)
VALUES ($1, $2, $3, $4, 'app', 'public', $5, 1000000000, 122070, 0, 0, 1000, 0, 0, $2, 100, 100, 100, 1000000, 50.00, false, 8, false, $6, $7, $8, 0)",
                    CollectionIdGenerator.Next(), at, seededId, seeded, table, ins, upd, del);
            await CountersAsync("orders", end.AddDays(-3), null, null, null);
            await CountersAsync("orders", end.AddDays(-2), 1_000, 0, 0);
            await CountersAsync("orders", end.AddDays(-1), 25_000, 0, 0);
            await CountersAsync("orders", end, 49_000, 0, 0);
            await CountersAsync("customers", end.AddDays(-2), 0, 100, 100);
            await CountersAsync("customers", end, 0, 2_500, 2_500);
            await ExecAsync(connection, ct, @"
INSERT INTO pg_lock_stats (collection_id, collection_time, server_id, server_name, database_name, lock_type, mode, granted, relation_name, backend_count, oldest_wait_ms)
VALUES ($1, $2, $3, $4, 'app', 'relation', 'AccessShareLock', false, 'orders', 2, 1500)", CollectionIdGenerator.Next(), end.AddHours(-2), seededId, seeded);

            /* The clean server has run its collector (a clean run stores no finding) and has nothing else. */
            await ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, $3, 'pg_index_gaps', $4, 12, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), cleanId, clean, end.AddHours(-3));

            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (postgres)
            {
                var collector = new PgTargetFactCollector(postgres);
                AnalysisContext Context(int id, string name) => new()
                {
                    ServerId = id, ServerName = name, TimeRangeStart = windowEnd.AddHours(-4), TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
                };

                var facts = await collector.CollectFactsAsync(Context(seededId, seeded));
                var duplicate = Assert.Single(facts, f => f.Key == PgTargetFactKeys.DuplicateIndex);
                Assert.Equal(1, duplicate.Value);
                Assert.Equal("public.ix_orders_cust_2 ON orders COVERED BY ix_orders_cust", duplicate.ObjectName);
                Assert.Equal(0, duplicate.Metadata[PgTargetAdvice.IndexGapScansKey]);
                Assert.Equal(24_000, duplicate.Metadata[PgTargetAdvice.IndexGapWritesPerDayKey], 3);
                Assert.Equal(800d * Mb, duplicate.Metadata[PgTargetAdvice.IndexGapReclaimableBytesKey]);

                var foreignKey = Assert.Single(facts, f => f.Key == PgTargetFactKeys.FkWithoutIndex);
                Assert.Equal("public.orders (customer_id) -> public.customers", foreignKey.ObjectName);
                Assert.Equal(2_400, foreignKey.Metadata[PgTargetAdvice.IndexGapParentChurnKey], 3);
                Assert.Equal(1, foreignKey.Metadata[PgTargetAdvice.IndexGapLockWaitCapturesKey]);

                var cleanFacts = await collector.CollectFactsAsync(Context(cleanId, clean));
                Assert.DoesNotContain(cleanFacts, f => f.Key is PgTargetFactKeys.DuplicateIndex or PgTargetFactKeys.FkWithoutIndex);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
