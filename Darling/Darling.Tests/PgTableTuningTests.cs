/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the composer performance-tuning statements (covering indexes + per-table autovacuum-insert override,
/// Erik's EXPLAIN-backed field fix) so the tested SQL can never silently drift. These are applied as idempotent
/// RUNTIME setup (<see cref="PgTableTuning"/>), NOT a versioned migration, so they do not bump StorageVersion or
/// gate the Viewer — the reason there is no schema-version change to pin here. The #3573 alerting-read covering
/// index rides the same list for the same reason: results-invariant, so the Viewer's connect gate must not
/// learn about it.
/// </summary>
public sealed class PgTableTuningTests
{
    [Fact]
    public void Statements_AreTheCoveringComposerIndexes_TheLookupIndexes_AndTheAutovacuumOverride()
    {
        var sql = string.Join("\n", PgTableTuning.Statements);

        /* #4247: the three composer covering indexes and two of the three single-row lookup indexes are now
           guarded DROPs, not CREATEs — measured near-zero reads against ~25% of two production stores' WAL,
           and each drop's own-reader deadline headroom is documented on the statement in PgTableTuning.cs. */
        Assert.Contains("BEGIN; SET LOCAL lock_timeout = '5s'; DROP INDEX IF EXISTS collect.idx_procedure_stats_object_name; COMMIT;", sql, StringComparison.Ordinal);
        Assert.Contains("BEGIN; SET LOCAL lock_timeout = '5s'; DROP INDEX IF EXISTS collect.idx_procedure_stats_server_handle_time; COMMIT;", sql, StringComparison.Ordinal);
        Assert.Contains("BEGIN; SET LOCAL lock_timeout = '5s'; DROP INDEX IF EXISTS collect.idx_query_stats_server_handle_time; COMMIT;", sql, StringComparison.Ordinal);
        Assert.Contains("BEGIN; SET LOCAL lock_timeout = '5s'; DROP INDEX IF EXISTS collect.idx_query_stats_query_hash; COMMIT;", sql, StringComparison.Ordinal);
        Assert.Contains("BEGIN; SET LOCAL lock_timeout = '5s'; DROP INDEX IF EXISTS collect.idx_query_store_stats_query_hash; COMMIT;", sql, StringComparison.Ordinal);

        /* The lookup index that IS read constantly stays, plus the QS db+query+plan lookup, schema-qualified collect. */
        Assert.Contains("idx_query_stats_server_hash_time ON collect.query_stats (server_id, query_hash, collection_time DESC)", sql, StringComparison.Ordinal);
        Assert.Contains("idx_query_store_stats_server_db_query_plan_time ON collect.query_store_stats (server_id, database_name, query_id, plan_id, collection_time DESC)", sql, StringComparison.Ordinal);

        /* #3573: the alerting pass's forced-plan-failures read gets the fourth COVERING index — the read's
           (server_id, collection_time) predicate as the key and every other column it touches as INCLUDE, so
           it runs as an Index Only Scan. The plain (server_id, collection_time) composite V1 already generates
           was measured on the production store being priced out by the planner in favour of streaming the
           fleet's whole two-hour slice; covering is what removes the heap component the cost model mispriced.
           The column list is pinned against the read itself in ForcePlanFailuresAccessPathTests. */
        Assert.Contains("idx_query_store_stats_server_time_forcing ON collect.query_store_stats (server_id, collection_time DESC) INCLUDE (database_name, query_id, plan_id, force_failure_count, is_forced_plan, plan_forcing_type, last_force_failure_reason)", sql, StringComparison.Ordinal);

        /* #4972: the legacy-row check's partial index — only rows with no interval start, so it is empty on a
           field store. The statement text is exact: the predicate is what keeps it empty. */
        Assert.Contains("CREATE INDEX IF NOT EXISTS idx_query_store_stats_server_time_null_start ON collect.query_store_stats (server_id, collection_time) WHERE interval_start_time_utc IS NULL", sql, StringComparison.Ordinal);

        /* #4605: the restart-row partial indexes — only rows with sample_interval_seconds = 0, the rows the hourly
           rollups exclude. The statement text is exact: the predicate is what keeps each one small. */
        Assert.Contains("CREATE INDEX IF NOT EXISTS idx_query_stats_restart_rows_time ON collect.query_stats (collection_time) WHERE sample_interval_seconds = 0", sql, StringComparison.Ordinal);
        Assert.Contains("CREATE INDEX IF NOT EXISTS idx_procedure_stats_restart_rows_time ON collect.procedure_stats (collection_time) WHERE sample_interval_seconds = 0", sql, StringComparison.Ordinal);

        /* #3934: the store-metrics latest read's skip-scan index — the (kind, name) prefix for the loose
           index scan that walks distinct objects, the full three columns for each object's per-key
           ORDER BY metric_time DESC LIMIT 1 probe. No INCLUDE: DarlingStoreMetricsReader.StoreMetricsLatestSql
           needs every payload column, so this is a plain composite the read's LATERAL probe descends, not a
           covering index for an Index Only Scan. */
        Assert.Contains("idx_store_metrics_kind_name_time ON collect.store_metrics (object_kind, object_name, metric_time DESC)", sql, StringComparison.Ordinal);

        /* #10102: the narrow (server_id, day) index the top-queries read's per-day range arms scan. The statement text is exact: a wider key
           is the nine-column unique key again, and the index is not partial. */
        Assert.Contains("CREATE INDEX IF NOT EXISTS idx_query_store_top_daily_server_day ON collect.query_store_top_daily (server_id, day)", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("idx_query_store_top_daily_server_day ON collect.query_store_top_daily (server_id, day) WHERE", sql, StringComparison.Ordinal);

        /* Every remaining index is idempotent (no-op where a field box already hand-applied it, or a prior
           start made it); every #4247 drop is idempotent the same way (IF EXISTS no-ops once it is gone). */
        Assert.Equal(15, CountOccurrences(sql, "CREATE INDEX IF NOT EXISTS"));   /* #10177 the per-server procedure_stats restart-row index; #10102 the query_store_top_daily server and day index (the whole days of a long top-queries window); #10086 the store-metrics partial index over the rows that are not estimates; #9223 the query_store_stats server, hash and time index (the raw tail of the fleet summary); #9171 the database_states cover; #9172 the cpu window cover; #8570 the procedure name index; #7147 the plain-store wait_stats daily-summary cover; server_hash_time; server_db_query_plan_time; #3573 forced-plan covering index; #4972 legacy-row partial index; #4605 two restart-row partial indexes; #3934 store-metrics skip-scan index */
        Assert.Equal(6, CountOccurrences(sql, "DROP INDEX IF EXISTS"));         /* #9171 the narrow database_states index, dropped once the cover is valid; #4247: the two handle indexes + the three composer covering indexes */
        Assert.DoesNotContain("CREATE INDEX ON", sql, StringComparison.Ordinal);

        /* Per-table autovacuum-insert override on the FOUR high-rate insert hypertables (NOT a global GUC
           change). pg_statement_stats joined them: it is query_stats' per-minute PostgreSQL twin, same shape
           and cadence and the same pure-insert hypertable chunks, so the stock 0.2 scale factor leaves the
           day's hot chunk stale before the TimescaleDB rollover exactly as it did for the other three. */
        Assert.Contains("ALTER TABLE collect.procedure_stats SET (autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 10000)", sql, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE collect.query_stats SET (autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 10000)", sql, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE collect.query_store_stats SET (autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 10000)", sql, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE collect.pg_statement_stats SET (autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 10000)", sql, StringComparison.Ordinal);

        /* #9482: the clutter plan rollups are plain tables the hypertable sweep never reaches, read index-only newest hours first, so
           they take the insert knob by name. */
        Assert.Contains("ALTER TABLE collect.query_store_clutter_plan_hourly SET (autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 10000)", sql, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE collect.query_store_clutter_plan_daily SET (autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 10000)", sql, StringComparison.Ordinal);

        /* #2402: the plan dimension takes the DEAD-TUPLE knob, not the insert one. It is a plain table
           whose churn comes from retention DELETEs, so autovacuum_vacuum_insert_* — which governs every
           entry above — does not apply to it at all. Asserted by exact text because the two knob families
           differ by one word and the wrong one would be silently inert. */
        Assert.Contains("ALTER TABLE collect.query_plan_dim SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 10000)", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("collect.query_plan_dim SET (autovacuum_vacuum_insert_scale_factor", sql, StringComparison.Ordinal);

        Assert.Equal(50, PgTableTuning.Statements.Count);   /* #9357 added the procedure_stats hour ledger's fillfactor, 15 CREATE INDEX (#10177 added the per-server procedure_stats restart-row index, #10102 added the query_store_top_daily server and day index, #10086 added the store-metrics partial index, #9223 added the query_store_stats server, hash and time index, #9171 added the database_states cover, #4972 added the legacy-row partial index, #4605 the two restart-row ones, #7147 the plain-store wait_stats daily-summary cover, #8570 the procedure name index, #9172 the cpu window cover) + 6 DROP INDEX (the sixth drops the narrow database_states index once the cover is valid) + 28 ALTER TABLE (#8790 added the five queue-table settings, #8966 the twelve DELETE-churn tables, #9111 the four closed-day rollup tables, #9482 the two clutter plan rollups) */
    }

    /// <summary>
    /// #2405: the four literal ALTERs are a floor for a plain-PostgreSQL store, not the coverage. On a
    /// TimescaleDB store the tuning is DERIVED from the catalog, because "pure-insert append-only fact table"
    /// describes every collector target by construction while the literal list described whichever four had
    /// been the subject of an EXPLAIN investigation — 4 of 51 hypertables on the dogfood store.
    ///
    /// <para>Pinned at the SQL level: the predicate must select hypertables that lack the option (so a re-run
    /// no-ops rather than re-ALTERing all 51), must read the TimescaleDB catalog, and must quote the
    /// identifier it hands back, since that string is interpolated into the ALTER.</para>
    /// </summary>
    [Fact]
    public void TheHypertableSweep_SelectsOnlyUntunedHypertables_AndQuotesTheIdentifier()
    {
        var sql = PgTableTuning.UntunedHypertablesSql;

        Assert.Contains("timescaledb_information.hypertables", sql, StringComparison.Ordinal);
        Assert.Contains("format('%I.%I'", sql, StringComparison.Ordinal);

        /* Idempotence lives in the predicate, not in a guard at the call site. */
        Assert.Contains("NOT LIKE '%insert_scale_factor%'", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The literal statements and the derived sweep must set the SAME options, or a store would be tuned two
    /// different ways depending on which path reached the table first — and the derived sweep's predicate
    /// (which matches on <c>insert_scale_factor</c>) would still consider the other spelling "tuned", making
    /// the divergence permanent and invisible.
    /// </summary>
    [Fact]
    public void TheLiteralStatementsAndTheDerivedSweep_ShareOneSpellingOfTheOptions()
    {
        Assert.Equal(
            "autovacuum_vacuum_insert_scale_factor = 0.02, autovacuum_vacuum_insert_threshold = 10000",
            PgTableTuning.InsertTuningOptions);

        var literals = PgTableTuning.Statements
            .Where(s => s.Contains("autovacuum_vacuum_insert_scale_factor", StringComparison.Ordinal))
            .ToList();

        Assert.Equal(6, literals.Count);   /* the four high-rate insert hypertables and #9482's two clutter plan rollups */
        Assert.All(literals, s =>
            Assert.Contains("(" + PgTableTuning.InsertTuningOptions + ")", s, StringComparison.Ordinal));
    }

    private static int CountOccurrences(string haystack, string needle)
    {
        int count = 0, i = 0;
        while ((i = haystack.IndexOf(needle, i, StringComparison.Ordinal)) >= 0)
        {
            count++;
            i += needle.Length;
        }

        return count;
    }
}
