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
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #2894: the rung census that <c>PgMigrations.MigrationLockWaitTimeoutSeconds</c> is derived from,
/// pinned so it cannot be spent silently.
///
/// <para><b>What the constant rests on.</b> <c>MigrateAsync</c> takes the advisory lock ONCE and holds
/// it while <c>MigrateLockedAsync</c> applies EVERY pending rung in the same session, so the acquire's
/// budget has to cover a whole multi-rung upgrade rather than one statement. It is sized from a census
/// (#2888): of the rungs in <c>PgMigrations.Scripts</c>, only a handful touch data an EARLIER rung created,
/// the applier wraps each rung's whole SQL in ONE <c>NpgsqlCommand</c> (so a rung's command timeout is a
/// per-RUNG bound, not a per-statement one), and six of those rungs target objects large enough to spend
/// it (V293, #9277, is the sixth). Each runs under the default <c>MigrationCommandTimeoutSeconds</c> unless
/// <c>PgMigrations.DeclaredRungCommandTimeoutSeconds</c> gives it a longer bound (#9089). The budget is the larger of every
/// floor-setting rung at the default plus one default of margin, and the longest declared bound plus one
/// default of margin.</para>
///
/// <para><b>Why a pin rather than a comment.</b> That derivation is a snapshot. Nothing in the build
/// notices when another data-moving rung lands, so the constant stops covering the ladder without
/// anything going red — #2894's first residual, and the reason option 3 there was called worth doing
/// regardless of which mechanism eventually wins. This scans every rung's SHIPPED SQL (the real
/// <c>Scripts</c> strings, including the generator-built rungs, not a transcription) for data-moving
/// shapes and requires the result to equal <see cref="s_declared"/>. A new one fails here, in the
/// author's own test run, with the constant named.</para>
///
/// <para><b>The census is NOT frozen at a count.</b> A pin asserting "there are exactly four" would
/// fail on every legitimate new rung and be suppressed within a release. What is asserted is the SET,
/// with each member carrying why it is there and whether it moves the floor — so a new rung is a
/// two-line declaration plus, if it sets the floor, a re-derivation of the constant. The bounded ones
/// are declared too: they are real DML against pre-existing rows and belong in the register even though
/// their targets are small.</para>
///
/// <para><b>The subtle case is <c>CREATE INDEX</c>, and it is why this scans targets rather than
/// keywords.</b> An index on a table the SAME rung creates is free — the table is empty, and 130 of the
/// ladder's 134 <c>CREATE INDEX</c> statements are that shape. An index on a table an EARLIER rung created
/// is a btree over whatever has been collected since, which on this store is gigabytes. A pin that
/// flagged both would be turned off, so every targeted shape resolves its table and is dropped when
/// that table is created by the rung itself. An <c>INSERT INTO ... SELECT</c> is resolved a second time,
/// by the tables it READS: a rung that creates a table and fills it from an earlier rung's table is free
/// by its target and a full pass by its source (V281's backfill is that shape). Identity is the BARE table name, deliberately: V1 creates
/// the collector tables unqualified in <c>public</c> and V8 moves them to <c>collect</c>, so
/// <c>collect.query_stats</c> and <c>query_stats</c> are the same table and 37 bare names are created
/// under both spellings.</para>
///
/// <para><b>Known blind spots, stated rather than implied.</b> Dynamic SQL
/// (<c>EXECUTE format(...)</c>) is invisible to a text scan — the ladder contains none today, and
/// <see cref="TheLadderStillContainsNoDynamicSql"/> keeps it that way rather than letting the scan
/// quietly stop covering the file. A DML statement inside a <c>CREATE FUNCTION</c> body is treated as
/// if the rung executed it, which is the conservative direction (a trigger function defined in one rung
/// can fire during a later rung's DML) but can be a false positive; the answer is a declaration with
/// that as the reason, not a looser scan. Spans stop at the first <c>;</c>, including one inside a
/// dollar-quoted body, which can only ever cause the scan to see LESS of a statement.</para>
/// </summary>
public sealed class MigrationDataMovingRungCensusPins
{
    /// <summary>
    /// The census, as a register rather than a count. <c>SetsTheFloor</c> is the load-bearing field:
    /// it is what <c>MigrationLockWaitTimeoutSeconds</c> is derived from, checked by
    /// <see cref="TheLockWaitBudget_CoversEveryFloorSettingRungAtTheDefault_AndTheLongestDeclaredBound"/>. Sizes are from
    /// #2894's measurements on a local PostgreSQL 17.11 / TimescaleDB 2.29.2 store and from the live
    /// 42-server store.
    /// </summary>
    private static readonly DeclaredRung[] s_declared =
    [
        new(
            22,
            SetsTheFloor: true,
            "CREATE INDEX over every existing chunk of the populated collect.index_object_stats "
            + "hypertable - 1.29 s over 907 MB / 90 chunks locally, 2.72 GB on the live store"),
        new(
            23,
            SetsTheFloor: true,
            "create_hypertable(..., migrate_data => true) rewrites collect.collection_log's existing "
            + "rows into chunks - 9.37 s over a 608 MB heap locally, 0.69 GB on the live store"),
        new(
            39,
            SetsTheFloor: true,
            "two partial indexes over the populated query_stats and procedure_stats hypertables, the "
            + "store's largest fact tables - 1.44 s over 1.26 GB locally, 24.5 GB on the live store. "
            + "Two statements but ONE rung, so one multiple: the applier gives the rung's whole SQL a "
            + "single NpgsqlCommand and therefore a single MigrationCommandTimeoutSeconds"),
        new(
            62,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_service validates every existing row, so it does "
            + "touch pre-existing data - but config_service is the single-row control-plane table, so the "
            + "scan it forces is over one row and spends none of the budget"),
        new(
            77,
            SetsTheFloor: false,
            "two narrow-predicate DELETEs of watermark keys from collect.collector_state (created V44). "
            + "Real DML on pre-existing rows, but collector_state holds a few rows per server per "
            + "collector, not a hypertable's worth"),
        new(
            104,
            SetsTheFloor: true,
            "CREATE INDEX over the populated collect.pg_deadlocks hypertable - index-only rung, so a "
            + "store that sat on V103 for a release pays the whole build here"),
        new(
            113,
            SetsTheFloor: false,
            "CREATE INDEX on collect.plan_force_actions (created V107), for the actor-filtered "
            + "pending-review read. Real DML shape on a pre-existing table, but the table's SIZE is "
            + "bounded by construction and the bound is small: one row per force/unforce decision per "
            + "server, capped by the bot's per-query cooldown and per-server daily budget (3), and purged "
            + "at 365 days - so its ceiling across a 42-server fleet is ~46k rows, and it is EMPTY on "
            + "every store today because the bot ships off. An index build at that scale is milliseconds, "
            + "which is the opposite of V104's case: that one is a hypertable carrying a real collected "
            + "series. The two ADD COLUMNs in the same rung are not findings and that was measured rather "
            + "than assumed - the volatile-DEFAULT shape needs DEFAULT <fn>( and this rung's default is "
            + "the literal 'bot', and ALTER COLUMN ... DROP DEFAULT is catalog-only"),
        new(
            114,
            SetsTheFloor: false,
            "one narrow-predicate DELETE of the retired rotation cursor keys from "
            + "collect.collector_state (created V44), the same shape and the same table as V77's pair. "
            + "#3234 replaced the pgstatindex census with a statistics estimate that covers every index "
            + "in one statement, so pg_index_bloat declares no StateKeys and the per-database prune no "
            + "longer owns the 'rotate:' prefix - which is why the rows need retiring here rather than "
            + "being left for a prune that will never visit them. Bounded for V77's reason: "
            + "collector_state holds a few rows per server per collector, and this predicate matches at "
            + "most one row per DATABASE per server. The eight ADD COLUMNs in the same rung are not "
            + "findings and that is structural rather than measured - none of them carries a DEFAULT at "
            + "all, volatile or literal, so each is a catalog-only entry that rewrites no row"),
        new(
            137,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_alert_settings (created V17) validates every "
            + "existing row, so it does touch pre-existing data - but config_alert_settings is the "
            + "SINGLETON alert-settings row (id = 1, CHECK (id = 1)), so the scan it forces is over one row "
            + "and spends none of the budget: V62's shape on the sibling control-plane singleton, for the "
            + "same reason (an enumeration column whose only clamp is the constraint). The eight ADD COLUMNs "
            + "in the same rung are not findings and that is structural rather than measured - none carries "
            + "a DEFAULT, so each is a catalog-only entry that rewrites no row, on a compressed hypertable "
            + "(query_store_health) and two plain tables alike; and the CREATE OR REPLACE VIEW is a catalog "
            + "write over no rows"),
        new(
            142,
            SetsTheFloor: false,
            "CREATE INDEX (server_id, collection_time DESC) over the populated collect.index_object_stats "
            + "hypertable (#4196) - V104's shape (index-only rung over a real collected series) rather than "
            + "V113's (a small bounded control table), but costed rather than assumed like V113 was: measured "
            + "on a rig seeded at real fleet-daily scale (43 servers, ~12,000 rows each in the busiest chunk, "
            + "matching the issue's own measured rows/server/day), the build took 228 ms end to end across "
            + "three chunks, one compressed. index_object_stats is the DAILY object-stats collector - "
            + "roughly half a million rows/day fleet-wide per the issue's own measurement, against "
            + "pg_deadlocks' event-driven-but-unbounded series - and CompressAfterDays leaves only about one "
            + "day's chunk uncompressed at migration time, with every older chunk's decompressed relation an "
            + "empty shell (a compressed chunk's CREATE INDEX cost is one 8 KB page, not the rows inside it - "
            + "PgTableTuning's ForcePlanFailuresIndexName finding measured the same property). A store many "
            + "times today's size would still build in low seconds, nowhere near a MigrationCommandTimeoutSeconds "
            + "window, so this rung does not move the multiple"),
        new(
            147,
            SetsTheFloor: false,
            "ALTER COLUMN ... SET DEFAULT plus a narrow-predicate UPDATE on config.config_service (#4442) - "
            + "V62's and V137's shape on the same control-plane singleton (id = 1, CHECK (id = 1)), so the "
            + "UPDATE's WHERE compose_statement_timeout_seconds = 15 touches at most one row and spends none "
            + "of the budget"),
        new(
            150,
            SetsTheFloor: false,
            "two CREATE INDEXes over populated hypertables (#4469, #4477): idx_collection_log_watermark on "
            + "collect.collection_log (created V2) and idx_job_history_server_run on collect.job_history "
            + "(created V1/V24). V104's and V142's case rather than V22's/V23's/V39's: real collected series, "
            + "but costed rather than assumed. Measured on a rig shaped like the field (43 servers, ~40 "
            + "collectors, 15M collection_log rows, 9 of 11 chunks compressed): the collection_log index built "
            + "in ~0.94 s. A separate rig for job_history (43 servers, ~2.7M rows over 4 days, 3 of 5 chunks "
            + "compressed) built its index in well under a second too. CompressAfterDays leaves only the "
            + "newest day or two of either table uncompressed at migration time, with every older chunk's "
            + "decompressed relation an empty shell (one 8 KB page per compressed chunk, V142's own measured "
            + "property) - so a store many times today's size would still build both in low seconds, nowhere "
            + "near a MigrationCommandTimeoutSeconds window, and this rung does not move the multiple"),
        new(
            153,
            SetsTheFloor: false,
            "CREATE INDEX over the populated collect.query_store_interval_latest table (created V143) "
            + "(#4608, split into its own rung #4615) - real collected series, V104's/V142's/V150's shape "
            + "rather than a same-rung freebie, but a plain (uncompressed) heap rather than a compressed "
            + "hypertable, so every row is a real page rather than V142's/V150's empty-shell compressed "
            + "chunks. Measured on a rig seeded at generate_series scale with the same maintenance_work_mem "
            + "(2047 MB) and max_parallel_maintenance_workers (2) the field store runs: the index built in "
            + "1.41 s at 5M rows, 3.61 s at 10M, and 8.13 s at 20M rows (near-linear, ~0.28-0.41 ms/row) with "
            + "max_parallel_maintenance_workers = 2, versus roughly 2.3x slower serial (0 workers) on the same "
            + "20M-row seed. query_store_interval_latest is kept to 15 days by the purge this rung speeds up, "
            + "and the field store measured 18.3M rows at that horizon on 2026-09-28 - a full-horizon store "
            + "(roughly 6-7x today's rows, ~110M) projects to roughly 20-25 s with parallel workers, nowhere "
            + "near the 280 s MigrationCommandTimeoutSeconds window this rung's own SET LOCAL lock_timeout "
            + "leaves. V143 is new in 3.9.0 (v3.8.0 was schema 125), so every store upgrading from a released "
            + "version creates the table EMPTY in this same migrate run and builds the index instantly; only "
            + "a nightly-build store already holds rows, and only for the few days since it picked up V143 - "
            + "nowhere near the horizon in practice"),
        new(
            154,
            SetsTheFloor: false,
            "CREATE INDEX over the populated collect.query_store_interval_wide table (created V145) (#4608, "
            + "split into its own rung #4615) - V153's twin, same shape and same measurement basis, on the "
            + "table this rung purges/reads instead: the index built in 3.52 s at 9M rows with "
            + "max_parallel_maintenance_workers = 2. query_store_interval_wide was kept to 9 days then (10 "
            + "since #5809), and the field store measured 9.3M rows at that horizon on 2026-09-28 - a full-horizon store (roughly "
            + "6-7x today's rows, ~65M) projects to roughly 25-30 s with parallel workers, nowhere near the "
            + "280 s MigrationCommandTimeoutSeconds window this rung's own SET LOCAL lock_timeout leaves. "
            + "V145 is new in 3.9.0 (v3.8.0 was schema 125), so every store upgrading from a released version "
            + "creates the table EMPTY in this same migrate run and builds the index instantly; only a "
            + "nightly-build store already holds rows, and only for the few days since it picked up V145 - "
            + "nowhere near the horizon in practice"),
        new(
            167,
            SetsTheFloor: false,
            "INSERT ... SELECT into the new config.legacy_secret_pin_candidate (#5456) that reads config.config_monitored_servers "
            + "twice and config.config_notification once (both created V17), and config.legacy_secret_pin_marker (created V165). "
            + "The server registry holds one row per monitored server, and the other two hold one row each, so the read is a few "
            + "hundred rows at most. It reads no collected data and spends none of the lock-wait budget, so the multiple does not move."),
        new(
            169,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_monitored_servers (#5452) validates every existing row, and the "
            + "stored generated aws_external_id_set column is filled for every existing row. Both scans are over the "
            + "monitored-server registry, one row per configured server (about a hundred rows on the largest known "
            + "store, and every aws_* value NULL at this rung), so each is instant and neither touches data an earlier "
            + "rung created beyond that table. It does not move the lock-wait floor."),
        new(
            181,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_notification_routes (#5750, created V131): the one-scope CHECK is "
            + "validated against every stored route, and the metric-match CHECK is NOT VALID so it scans nothing. The "
            + "routes table holds a handful of operator-written rows (zero is the ordinary state), so the scan is "
            + "instant and touches no data an earlier rung created beyond that table. It does not move the lock-wait floor."),
        new(
            182,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... PRIMARY KEY on collect.read_latency (#5506, created V148) builds the new five-column key "
            + "over the stored rows. The table holds one row per hour per surface, route and outcome that was read, kept "
            + "90 days: at most a few hundred thousand narrow rows, so the build takes about a second. The three ADD "
            + "COLUMNs carry constant defaults and rewrite nothing. It does not move the lock-wait floor."),
        new(
            184,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_notification_routes (#5632, created V131): the agent CHECK is "
            + "validated against every stored route, whose five new columns are NULL or their constant defaults at this "
            + "rung. The routes table holds a handful of operator-written rows, so the scan is instant and touches no data "
            + "an earlier rung created beyond that table. The six investigation tables are created empty. It does not move "
            + "the lock-wait floor."),
        new(
            191,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_notification_routes (#5909, created V131) and on "
            + "config.investigation_requests (created V184): each level CHECK is replaced by a wider one and validated against "
            + "every stored row. The routes table holds a handful of operator-written rows, and the requests table holds at "
            + "most a year of investigation requests (one per server, alert family and 30-minute window, retention "
            + "InvestigationRetentionDays), narrow rows with no payload read, so each scan is milliseconds. Each replacement "
            + "runs only when the stored definition does not already name level 2. The ADD COLUMNs carry a constant default "
            + "or none and rewrite nothing; the two new tables are created empty. It does not move the lock-wait floor."),
        new(
            193,
            SetsTheFloor: false,
            "ADD COLUMN event_id uuid NOT NULL DEFAULT gen_random_uuid() on config.investigation_journal (#5997, created V184) "
            + "is a volatile default, so it rewrites the table once and fills every stored row, and the unique index on it "
            + "builds over the same rows. The journal is a plain table of narrow rows kept InvestigationRetentionDays (a year): "
            + "a few events per investigation request, so the rewrite and the build are milliseconds. The ADD CONSTRAINT ... "
            + "CHECK on config.investigation_reports (created V184) validates the stored reports, whose new queries_run is NULL "
            + "at this rung, one row per answered request; the family_of foreign key scans the same rows. The routes "
            + "CHECK validates a handful of operator-written rows. The other ADD COLUMNs are nullable with no default or "
            + "a constant default and rewrite nothing; the three new tables are created empty. It does not move the lock-wait floor."),
        new(
            194,
            SetsTheFloor: false,
            "CREATE UNIQUE INDEX on collect.query_tag_sightings (#5985, created V192): the same key plus the database, built over the "
            + "stored sightings, then the V192 index is dropped. The table holds one row per distinct key and caller a collector has "
            + "sighted since V192 shipped, which is far smaller than a collector table and is pruned by retention, and nothing wrote "
            + "to it before this build, so at this rung it is empty on nearly every store and a build over it is milliseconds. It does "
            + "not move the lock-wait floor."),
        new(
            196,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_notification_routes (#5632, created V131) and on "
            + "config.investigation_requests (created V184): each level CHECK is replaced by one that also allows level 3 and "
            + "validated against every stored row, as V191 did. The routes table holds a handful of operator-written rows, and the "
            + "requests table holds at most a year of investigation requests, narrow rows with no payload read, so each scan is "
            + "milliseconds. Each replacement runs only when the stored definition does not already name level 3. The new "
            + "config.config_server_actions table is created empty, and the migration inserts no row. It does not move the "
            + "lock-wait floor."),
        new(
            218,
            SetsTheFloor: false,
            "ADD CONSTRAINT ... CHECK on config.config_server_actions (#6569, created V196): the action CHECK is replaced by one that also allows recompile_module, create_plan_guide and drop_plan_guide and validated against every stored row. The table holds at most one row per server and action, so the scan is microseconds, and the replacement runs only when the stored definition does not already name the action. It does not move the lock-wait floor."),
        new(
            197,
            SetsTheFloor: false,
            "CREATE UNIQUE INDEX on config.investigation_requests (#5632, created V184): a partial index over the two columns this rung "
            + "adds (force_check_of, force_check_no), which are null on every stored row, so the index holds no entry and the build reads "
            + "the requests table once, a narrow table of at most a year of investigation requests with no payload read. Both ADD COLUMNs "
            + "are nullable with no default and rewrite nothing, and the CHECK is validated against rows that are all null in both "
            + "columns. It does not move the lock-wait floor."),
        new(
            175,
            SetsTheFloor: false,
            "an UPDATE of late_seq on every row of collect.plan_regression_daily_built (created V168), in the same "
            + "guarded block as the ADD COLUMN rowcount_sum on collect.plan_regression_daily (#5631). The built table "
            + "holds one row per server per closed day and the hourly cleanup keeps about 17 days of them, so a fleet of "
            + "a hundred servers is a few thousand rows and the UPDATE is milliseconds. The ADD COLUMN is nullable "
            + "with no DEFAULT, so it is catalog-only and rewrites no row. It does not move the lock-wait floor."),
        new(
            204,
            SetsTheFloor: false,
            "two partial unique indexes and two CHECK constraints on config.custom_views (created V31), whose new constraints are validated "
            + "over the rows already there. custom_views is the user-authored view list, one row per saved dashboard or notebook: dozens "
            + "on a busy store, hundreds at the very most, so each build and each validation is milliseconds and spends none of the "
            + "budget. The rung's DO block also drops V31's UNIQUE (name) under the name it carries, found by its column; a DROP "
            + "CONSTRAINT is catalog-only"),
        new(
            206,
            SetsTheFloor: false,
            "a DELETE, three UPDATEs and three ADD CONSTRAINT ... NOT VALID on config.config_collector_schedules (created V17), which tidy "
            + "the stored rows before the new name and value limits bind (#6227). The table is sparse: a row exists only where somebody "
            + "overrode one collector for one server or the fleet, so a store holds dozens of rows and a very large one a few thousand. Each "
            + "statement reads the table once, and NOT VALID adds a constraint without scanning it. The rung's trigger function on "
            + "config.config_monitored_servers only runs for later INSERTs. It does not move the lock-wait floor."),
        new(
            207,
            SetsTheFloor: false,
            "one partial unique index on config.investigation_requests (created V184), WHERE trigger_kind = 'change_watch'. The column "
            + "is added by the same rung with DEFAULT 'alert', so no existing row matches the predicate and the build indexes nothing: "
            + "it reads the table once (a request is one row per incident, about a hundred a day at the route limits, kept for a few "
            + "weeks) and is milliseconds. The rung also builds one partial index on collect.query_store_forced_plans, WHERE plan_id IS NULL "
            + "(the marker rows, one per captured database per pass): a read of that plain table once, a few seconds on a store that keeps "
            + "30 days of captures. It does not move the lock-wait floor."),
        new(
            220,
            SetsTheFloor: false,
            "CREATE INDEX over the populated collect.job_history hypertable (#6798, created V1/V24), a partial index on the successful "
            + "job outcomes (step_id = 0 AND run_status = 1). V150's case on the same table: a real collected series, costed rather than "
            + "assumed. Measured on a rig shaped like one production store (42 servers, 9.8M rows in 101 twelve-hour chunks, 98 "
            + "compressed): the build took 0.18 s, because a compressed chunk's index is an empty shell and only the uncompressed newest "
            + "day or so holds rows, and the partial predicate keeps about 23% of those. A store many times that size still builds in "
            + "seconds, nowhere near a MigrationCommandTimeoutSeconds window, so this rung does not move the multiple"),
        new(
            215,
            SetsTheFloor: false,
            "six CREATE INDEX IF NOT EXISTS over config.investigation_requests and config.investigation_reports (both created V184), "
            + "five of them partial. Real index builds over rows an earlier rung created, so the scan counts it, but both tables are "
            + "narrow control-plane tables: a request is one row per incident (about a hundred a day at the route limits), kept "
            + "InvestigationRetentionDays (a year), and a report is at most one row per request. The rung's own measurement loaded a year "
            + "of requests at a production store's rate (73,000 rows) and a production store holds hundreds today, so each build "
            + "reads the table once and takes milliseconds. A different class from V104's collected hypertable. It does not move the "
            + "lock-wait floor, so the multiple does not move."),
        new(
            216,
            SetsTheFloor: false,
            "ALTER COLUMN ... SET DEFAULT plus a narrow-predicate UPDATE on config.config_alert_settings (created V17), the one-row settings "
            + "singleton (id = 1): turns the Client Timeouts alert on by default (#5736). V147's shape on the same kind of table. The "
            + "UPDATE's WHERE client_timeouts_enabled = FALSE touches at most one row, the SET DEFAULT is catalog-only, and neither reads "
            + "any collected data, so the rung spends none of the lock-wait budget and the multiple does not move."),
        new(
            227,
            SetsTheFloor: false,
            "one CREATE UNIQUE INDEX and two ADD CONSTRAINT ... CHECK on config.config_threshold_overrides (#6926, created V191), "
            + "which hold the new tag scope. The table is an operator-written config table: one row per threshold somebody chose to "
            + "override for a server, so a store holds a handful of rows and a very large one a few hundred. The CHECKs are validated "
            + "against every stored row and the partial index (WHERE scope_tag_id IS NOT NULL) indexes nothing, because the column the "
            + "same rung adds is null on every stored row, so each statement reads the table once and takes milliseconds. The ADD "
            + "COLUMN is nullable with no default and the DROP NOT NULL on server_id is catalog-only, so neither rewrites a row. It does "
            + "not move the lock-wait floor, so the multiple does not move."),
        new(
            229,
            SetsTheFloor: false,
            "ADD COLUMN IF NOT EXISTS severities text NOT NULL DEFAULT 'both' plus ADD CONSTRAINT ... CHECK on config.config_notification_routes "
            + "(created V131), the notification routes registry (#6928). The ADD COLUMN with a constant default is catalog-only. The CHECK "
            + "reads the table once to validate it, and the table is a hand-edited registry of at most a few hundred rows (one per route "
            + "an operator made), so the scan takes milliseconds. It reads no collected data and spends none of the lock-wait budget, so "
            + "the multiple does not move."),
        new(
            231,
            SetsTheFloor: false,
            "Four nullable ADD COLUMNs plus one ADD CONSTRAINT ... CHECK on config.config_mute_rules (created V3, #7040). The columns carry "
            + "no default, so they are catalog-only. The CHECK reads the table once to validate it, and the table is a hand-edited registry "
            + "of mute rules (a store holds a handful, a very large one a few hundred), so the scan takes milliseconds. It reads no collected "
            + "data and spends none of the lock-wait budget, so the multiple does not move."),
        new(
            233,
            SetsTheFloor: false,
            "ADD COLUMN IF NOT EXISTS report_notice text NOT NULL DEFAULT 'off' plus ADD CONSTRAINT ... CHECK on config.config_notification_routes "
            + "(created V131), the notification routes registry (#6979). The ADD COLUMN with a constant default is catalog-only. The CHECK "
            + "reads the table once to validate it, and the table is a hand-edited registry of at most a few hundred rows (one per route "
            + "an operator made), so the scan takes milliseconds. It reads no collected data and spends none of the lock-wait budget, so "
            + "the multiple does not move."),
        new(
            235,
            SetsTheFloor: false,
            "Three SET DEFAULT statements plus one UPDATE on config.config_alert_settings (created V17), the one-row alert settings "
            + "singleton (#7083). The SET DEFAULT is catalog-only. The UPDATE touches at most that one row. It reads no collected data and "
            + "spends none of the lock-wait budget, so the multiple does not move."),
        new(
            236,
            SetsTheFloor: false,
            "ADD COLUMN IF NOT EXISTS action text NOT NULL DEFAULT 'mute' plus ADD CONSTRAINT ... CHECK on config.config_mute_rules (created V3, "
            + "#7083). The ADD COLUMN with a constant default is catalog-only. The CHECK reads the table once to validate it, and the table is a "
            + "hand-edited registry of mute rules (a store holds a handful, a very large one a few hundred), so the scan takes milliseconds. It reads "
            + "no collected data and spends none of the lock-wait budget, so the multiple does not move."),
        new(
            238,
            SetsTheFloor: false,
            "ADD COLUMN action_approval text NOT NULL DEFAULT 'required' with its CHECK, then one UPDATE of the rows at agent_level 3, plus ADD "
            + "COLUMN IF NOT EXISTS approval_single_person on config.config_notification_routes (created V131, #7109). The ADD COLUMNs with a "
            + "constant default are catalog-only. The CHECK and the UPDATE each read the table once, and the table is a hand-edited registry of at "
            + "most a few hundred routes, so both take milliseconds. The new proposals table starts empty. It reads no collected data and spends "
            + "none of the lock-wait budget, so the multiple does not move."),
        new(
            248,
            SetsTheFloor: false,
            "Replaces the key trigger function and creates both triggers again, then one DELETE FROM collect.query_store_self_keys_state "
            + "(created V219, #7730): the state row the background backfill reads, a single row. The trigger function body names a DELETE on "
            + "collect.query_store_self_keys, which is the function text and not a statement the rung runs. The rung scans no table and "
            + "rewrites no collected row (the backfill runs in the background after start), so it spends none of the lock-wait budget "
            + "and the multiple does not move."),
        new(
            251,
            SetsTheFloor: false,
            "Replaces the compose-stamp trigger function and creates both row triggers again (#7762), with the threshold moved to the hour of the "
            + "writer's clock. The function body names an INSERT ... SELECT into collect.query_store_compose_stamp_built (created V173), which is the "
            + "function text and not a statement the rung runs. The rung is a function replace and two trigger creates: catalog work on the partitioned "
            + "parent, cloned onto each leaf without a scan, and it reads and rewrites no row. It spends none of the lock-wait budget, so the multiple does not move."),
        new(
            254,
            SetsTheFloor: false,
            "Two CREATE INDEX statements over tables earlier rungs created (#7659): a partial index on config.investigation_requests (created V184) over "
            + "chat_thread_of, a column the same rung adds, so every existing row is NULL and the partial index holds no entry; and an index on "
            + "config.investigation_request_threads (created V252) over its two text columns, a table of one row per request thread that the Slack bot "
            + "posted, at most the request count (tens of thousands on the largest store) and empty on a store that never posted. Both scans are "
            + "sub-second, so the rung spends none of the lock-wait budget and the multiple does not move."),
        new(
            257,
            SetsTheFloor: false,
            "#8464: one CREATE INDEX IF NOT EXISTS over the populated collect.collection_log hypertable (created V2), V150's shape: "
            + "idx_collection_log_status_time (server_id, status, collection_time DESC), the index every last-collected read's newest-SUCCESS "
            + "descent takes. Measured on a 900,000-row store with 61 one-day chunks, 59 of them compressed: under a second, 1,160 kB in all, "
            + "because a compressed chunk's B-tree holds only its uncompressed rows and the cost is the day or two of rows not yet compressed. "
            + "Not CONCURRENTLY (TimescaleDB refuses it on a hypertable), inside the ladder's transaction like V150. Does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple."),
        new(
            258,
            SetsTheFloor: false,
            "#8567: one CREATE INDEX IF NOT EXISTS over the populated collect.oversized_plan_backlog (created V121), a plain table: "
            + "idx_oversized_plan_backlog_dropped (server_id, expired_at), partial to the rows dropped unfetched, the rows the sweep's purge "
            + "deletes. The build reads the heap once and keeps the rows its predicate admits, which is none on a store whose sweep has not "
            + "dropped a row yet. Measured on a 2,000,000-row, 401 MB table holding 100,000 dropped rows: 58 ms, 704 kB. Not CONCURRENTLY, "
            + "inside the ladder's transaction. Does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            260,
            SetsTheFloor: false,
            "#8570: two CREATE INDEX IF NOT EXISTS over the populated collect.oversized_plan_backlog (created V121), a plain table: "
            + "idx_oversized_plan_backlog_server_bytes (server_id, observed_bytes) and idx_oversized_plan_backlog_collector_bytes "
            + "(collector_name, observed_bytes), the two narrow columns the median reads walk. Each build reads the heap once. Measured on a 3,000,000-row, 827 MB table: 7.2 s and 10.8 s on a busy laptop, 90 MB and 115 MB of index, one rung well inside one command timeout. "
            + "Not CONCURRENTLY, inside the ladder's transaction. Does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            261,
            SetsTheFloor: false,
            "#7988: the Viewer-managed web access groups. The three UPDATE statements the scan sees are all on the control-plane singleton "
            + "config.config_service (id = 1, created V17), V62's and V137's shape, and each sits inside a function body (manage_web_access_group, "
            + "activate_web_access_group and the web_access_tag_deleted trigger) that runs only when an administrator changes a group later; the "
            + "rung itself executes none of them, so it reads and rewrites no row at migration time. What it does run is catalog work: three empty "
            + "tables, their owner-guard triggers and functions, one trigger on config.server_tags, and the hardening function's grant and revoke "
            + "statements, all under the lock_timeout the rung opens with. Does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            267,
            SetsTheFloor: false,
            "#8570: one CREATE INDEX IF NOT EXISTS over the populated collect.plan_regression_daily (created V168), a plain table: "
            + "ix_plan_regression_daily_server_day (server_id, day), the two narrow columns the day-driven reads of the per-day plan totals "
            + "filter on. The build reads the heap once. Measured on a 3,072,000-row table (462 MB heap, 529 MB unique key): 0.4 s, 20 MB of "
            + "index. Not CONCURRENTLY, inside the ladder's transaction. Does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            280,
            SetsTheFloor: false,
            "#8570: CREATE INDEX over the populated collect.plan_correction hypertable (created V1), a partial index on the rows that carry a "
            + "recommendation (idx_plan_correction_server_db_query_time). V150's and V220's case: compression leaves only the newest day or two "
            + "uncompressed at migration time, and a compressed chunk's index is an empty shell, so the build reads only the uncompressed chunks. "
            + "Measured on a rig of 10 servers, 31 daily chunks (28 compressed), about 3.3M rows: the build took 3.3 s and the index is 56 MB. "
            + "A store many times that size still builds in seconds, far inside a MigrationCommandTimeoutSeconds window, so it does not move the multiple."),
        new(
            281,
            SetsTheFloor: true,
            "#9043: INSERT ... SELECT that reads every row of the populated collect.query_store_text (created V74) into the new "
            + "collect.query_store_text_seen, then builds that table's primary key and validates its foreign key against the text table. "
            + "The rung also puts a statement trigger on the text table; its function body names an INSERT into the seen table from the "
            + "trigger's transition table, which is the function text and not a statement the rung runs. "
            + "Measured on PostgreSQL 18.6 against 6.9M text rows (a 4.2 GB main heap, 8.8 GB with TOAST and indexes): the backfill is one "
            + "sequential pass of the main heap, 3.7 s and 0.6 GB of WAL; the key builds in 2.3-2.4 s (243 MB); the foreign key validates in "
            + "4.8-4.9 s; about 11 s in all, warm and on local NVMe. The time follows the text heap, which is one of the largest plain tables "
            + "of a store that collects Query Store and is read cold at start, so it sets the floor as V22's and V39's index builds do. "
            + "Loading before the constraints is what keeps it at about 11 s (51-55 s with the key in place first)."),
        new(
            288,
            SetsTheFloor: false,
            "#9151: CREATE INDEX over the populated collect.collection_log hypertable (created V2), V150's shape with INCLUDE (rows_collected): "
            + "the covering index is built under idx_collection_log_watermark_new, the narrow idx_collection_log_watermark is dropped and the new one "
            + "renamed to the old name, in the ladder's transaction. V257's case: compression leaves only the newest chunks uncompressed at migration "
            + "time, and a compressed chunk's index is an empty shell, so the build reads only the uncompressed chunks. Measured on a seeded store of "
            + "5 uncompressed six-hour chunks holding 1,700,000 rows (40 servers, 40 collector names) plus 135 compressed chunks: 3.2 to 3.3 s for "
            + "the whole rung on PostgreSQL 18.7, every one of the 140 chunks ending with one covering index. Far inside one command timeout, so it "
            + "does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            293,
            SetsTheFloor: true,
            "#9277: CREATE INDEX (partial, WHERE event_kind = 'count') over collect.attention_events (created V1). On a hypertable the build reads "
            + "only the uncompressed chunks and is short. On a store without TimescaleDB, or one whose V277 swap has not taken its lock, the table "
            + "is one plain heap of about 0.7 GB a day for 30 days, and the build reads all of it in one statement, so it sets the floor as V22's "
            + "and V39's index builds do. It runs under V293CommandTimeoutSeconds, equal to V281's, so the lock-wait budget is unchanged."),
        new(
            294,
            SetsTheFloor: false,
            "#9284: CREATE INDEX on collect.aggregate_compression_order_history (created V279), the rung's sentinel and a read of one aggregate's "
            + "latest outcome. The table gets one row per rung run that reached an ALTER and is never purged, so it holds a handful of rows on any "
            + "store and the build is instant. The rung's other statement is a catalog-only ALTER of the corrected daily rollup's compression "
            + "settings (no chunk is rewritten) and an INSERT of one history row. Far inside one command timeout, so it does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple."),
        new(
            298,
            SetsTheFloor: true,
            "#9304: for each of collect.query_text_dim and collect.query_plan_dim (created by the payload dimension rung), an INSERT ... SELECT "
            + "that reads every row of the populated dimension into the new collect.{dimension}_seen, then builds that table's primary key, "
            + "validates its foreign key against the dimension and builds its last_seen index, and last drops the dimension's own last_seen "
            + "index. V281's shape for the same kind of table (a backfill of a narrow table from every row of a wide one, loaded before the "
            + "constraints), so the rung also puts a statement trigger on each dimension and its function body names an INSERT into the seen "
            + "table from the transition table, which is the function text and not a statement the rung runs. The backfill reads the "
            + "dimension's main heap only, never its TOAST. It runs under V298CommandTimeoutSeconds (1,800 s, equal to V281's), because it is silent and reads about 18 GB of main heap on "
            + "the largest store, so the lock-wait budget is unchanged. The rung's own timing is measured separately and is not part of this declaration."),
        new(
            302,
            SetsTheFloor: false,
            "#8570: CREATE INDEX over the populated collect.job_history hypertable (created V1/V24), a partial index on the failed job outcomes "
            + "(step_id = 0 AND run_status = 0). V220's case on the same table, the failed-outcome twin of its success index: a compressed "
            + "chunk's index is an empty shell, only the uncompressed newest chunks hold rows, and failure rows are rare, so the partial predicate "
            + "keeps a small share of those. The build takes seconds on a large store, nowhere near a MigrationCommandTimeoutSeconds window, so "
            + "this rung does not move the multiple"),
        new(
            310,
            SetsTheFloor: false,
            "#9452: one CREATE INDEX IF NOT EXISTS over the populated collect.oversized_plan_backlog (created V121), a plain table: "
            + "idx_oversized_plan_backlog_pending (server_id), partial to the pending rows (never captured, never expired, never tried). "
            + "The build reads the heap once and keeps the rows its predicate admits, so it is the same shape as V258's and V260's indexes "
            + "on this table, whose measured builds took 58 ms at 2,000,000 rows and 7.2 s to 10.8 s at 3,000,000 rows. Not CONCURRENTLY, "
            + "inside the ladder's transaction. Does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            315,
            SetsTheFloor: false,
            "#9434: CREATE UNIQUE INDEX on collect.read_latency (created V148), the new bucket key that also names the process start, after the "
            + "primary key is dropped. V182's case on the same table: one row per hour per surface, route and outcome that was read, kept 90 days, "
            + "so at most a few hundred thousand narrow rows and a build of about a second. The new nullable column is catalog-only. It does not "
            + "move the lock-wait floor."),
        new(
            318,
            SetsTheFloor: false,
            "#9485: a partial CREATE INDEX over config.investigation_requests (created V184) on the new nullable held_window_id, which is NULL on every "
            + "existing row, so the index is empty when it is built. V215's case on the same narrow control-plane table (one row per incident, kept a "
            + "year), and cheaper, because the partial predicate keeps no existing row. The two ADD COLUMNs are nullable with no default and are "
            + "catalog-only. The new window table and its index are created empty. The rung spends none of the lock-wait budget and the multiple does not move."),
        new(
            319,
            SetsTheFloor: false,
            "#9662: the advanced web access setter that names its caller. The UPDATE on config.web_access_advanced (created V262, a single row) sits inside the "
            + "plpgsql function body of the new three argument set_web_access_advanced, which runs only when an administrator flips the switch later. The rung "
            + "itself executes none of it, so it reads and rewrites no row at migration time. What it does run is catalog work: two function definitions and the "
            + "hardening function's grant and revoke statements, all under the lock_timeout the rung opens with. Does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            324,
            SetsTheFloor: false,
            "#10007: CREATE INDEX on collect.aggregate_compression_order_history (created V279), the rung's sentinel. V294's case on the same table, "
            + "which holds a handful of rows on any store, so the build is instant. The rung's other statements are catalog-only ALTERs of the plan "
            + "cache daily rollups' compression settings (no chunk is rewritten) and an INSERT of one history row each. Far inside one command timeout, "
            + "so it does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            330,
            SetsTheFloor: false,
            "#10262: an UPDATE of rehash_due on collect.plan_regression_daily_built (created V168), V175's shape on the same table, in the same "
            + "guarded block as the ADD COLUMN query_hash on collect.plan_regression_daily. The built table holds one row per server per closed "
            + "day, and the UPDATE touches at most one row per server and day of the window (PlanRegressionDaily.WindowDays), joined to the "
            + "interval coverage claim, one row per server, so it is milliseconds. The three ADD COLUMNs are nullable with no default or carry "
            + "the constant default false, so each is catalog-only and rewrites no row. It does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            337,
            SetsTheFloor: false,
            "#10530: an UPDATE of retention_days on config.config_collector_schedules, only the server_properties rows still at 365, "
            + "one fleet row and at most one row per server on the narrow schedule table, so it is milliseconds. Where a raw CPU table is a "
            + "hypertable, the rung creates its hourly rollup WITH NO DATA, which is catalog-only and reads no row, and when it created it over "
            + "a raw table that holds rows it INSERTs one refill marker row into collect.collector_state (created V44), found by one "
            + "EXISTS (... LIMIT 1) probe that reads at most one raw row. Far inside one command timeout, so it does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple."),
        new(
            348,
            SetsTheFloor: true,
            "#11050: CREATE INDEX (partial, WHERE delta_spills > 0 AND delta_execution_count > 0) over collect.query_stats (created V1). On a "
            + "hypertable the build reads only the uncompressed chunks, and a compressed chunk's index is an empty shell. On a store without "
            + "TimescaleDB the table is one plain heap, the largest raw table of a store that collects query stats, and the build reads all of it "
            + "in one statement, so it sets the floor as V293's build does, and the lock-wait budget gains one default bound (2,700 s). It runs under "
            + "V348CommandTimeoutSeconds, equal to V293's, so the longest declared bound does not move."),
        new(
            355,
            SetsTheFloor: false,
            "#11275: CREATE UNIQUE INDEX (the existing key plus an INCLUDE list) over the per-collection summary collect.query_stats_collection (created V286), "
            + "then a DROP INDEX of the old key and a RENAME, in the rung's one transaction. The summary holds one row per database per collection, "
            + "one narrow row (four measures and the key) against the hundreds of bytes of a raw query_stats row, so the build is one pass over a table far "
            + "smaller than the raw tables the floor-setting rungs read, and one sort of its key. It does not set the floor and does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple. It runs under the default bound with V348's lock timeout."),
        new(
            371,
            SetsTheFloor: false,
            "#12050: CREATE INDEX (partial, WHERE statement_fingerprint IS NOT NULL) over collect.pg_statement_text (PgStatementText), "
            + "on the column the same rung adds. The rung moves no row: the ADD COLUMN is nullable with no default, so it is catalog-only, and there is no backfill "
            + "(the hourly text fetch fills the column for new and re-seen rows). The build is still one heap pass, because PostgreSQL reads every row to test the "
            + "predicate, but it writes no index entry (the column is NULL everywhere). The table is one plain heap with one row per distinct statement per server, "
            + "bounded by each target's pg_stat_statements.max and aged out on last_seen, not one row per collection, so it is far smaller than the raw tables "
            + "the floor-setting rungs read. The two rollup tables the rung creates are new and empty. It does not set the floor and does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple."),
        new(
            390,
            SetsTheFloor: false,
            "#12299: ADD CONSTRAINT ... CHECK on config.config_monitored_servers (created by an earlier rung) validates every existing row, so it does touch pre-existing data - "
            + "but the table is the server registry, one row per monitored server, so the scan is over a few dozen rows and the new azure_resource_id column is NULL on "
            + "every one of them. The two ADD COLUMNs (that one and collect.pg_cpu_utilization.memory_percent) are nullable with no default, so each is catalog-only and "
            + "rewrites no row. Milliseconds, so it does not set the floor and does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            409,
            SetsTheFloor: false,
            "#12875: ADD CONSTRAINT ... CHECK on config.config_monitored_servers validates every existing row, but the table is the server registry, one row per "
            + "monitored server, and the new patroni_urls column is NULL on every one of them. The ADD COLUMN is nullable with no default, so it is catalog-only. "
            + "Milliseconds, so it does not set the floor and does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            412,
            SetsTheFloor: false,
            "#13196: DROP then ADD CONSTRAINT ... CHECK on config.config_monitored_servers validates every existing row, but the table is the server registry, one row per "
            + "monitored server, so the scan is milliseconds. It adds no column and rewrites no row. It does not set the floor and does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple."),
        new(
            416,
            SetsTheFloor: false,
            "#13243: DROP then ADD CONSTRAINT ... CHECK on config.config_monitored_servers validates every existing row, but the table is the server registry, one row per "
            + "monitored server, so the scan is milliseconds. It adds no column and rewrites no row. It does not set the floor and does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple."),
        new(
            413,
            SetsTheFloor: false,
            "#13213: ADD CONSTRAINT ... CHECK on config.config_monitored_servers validates every existing row, but the table is the server registry, one row per "
            + "monitored server, and the new google_resource_name column is NULL on every one of them. The ADD COLUMN is nullable with no default, so it is catalog-only. "
            + "Milliseconds, so it does not set the floor and does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            393,
            SetsTheFloor: false,
            "#12361: DROP then ADD CONSTRAINT ... CHECK on config.config_server_actions (created by V196) to add estimated_plans to the allowed action words. The ADD validates "
            + "every existing row, but the table is a tiny config table with at most a few rows per server, so the scan is milliseconds. The plan_source ADD COLUMN on "
            + "collect.pg_plan_capture is NOT NULL with a constant default and a CHECK in the column clause, which PostgreSQL 11 and later add without rewriting the table "
            + "and checks against the default only, so it reads no existing row. It does not set the floor and does not move the "
            + "MigrationLockWaitTimeoutSeconds multiple."),
        new(
            394,
            SetsTheFloor: false,
            "#12363: DROP then ADD CONSTRAINT ... CHECK on config.query_tag_rules (created by V192) to add comment to the allowed match fields. The ADD validates every "
            + "existing row, but the table holds the operator-written tag rules, a handful per server, so the scan is milliseconds. The two ADD COLUMNs on "
            + "collect.pg_session_states (comment_tags and comment_maybe_cut) are nullable with no default, so each is catalog-only and rewrites no row. It does not set the floor "
            + "and does not move the MigrationLockWaitTimeoutSeconds multiple."),
        new(
            420,
            SetsTheFloor: false,
            "#14048: DROP then ADD CONSTRAINT ... CHECK on config.investigation_requests (created V184) validates every stored row, but the table holds at most a year of "
            + "narrow investigation requests, so the scan is milliseconds, as for V191. It adds no column and rewrites no row. It does not move the lock-wait floor."),
    ];

    /// <summary>
    /// The census pin. Set equality in BOTH directions: an undeclared match is a new data-moving rung,
    /// and a declaration that stops matching means either the rung changed or the scan did.
    /// </summary>
    [Fact]
    public void TheDataMovingRungSet_EqualsTheDeclaredCensus()
    {
        var findings = Classify(PgMigrations.Scripts);
        var found = findings.Select(f => f.Version).Distinct().OrderBy(v => v).ToList();
        var declared = s_declared.Select(d => d.Version).OrderBy(v => v).ToList();

        var undeclared = found.Except(declared).ToList();
        var vanished = declared.Except(found).ToList();

        Assert.True(
            undeclared.Count == 0,
            "New data-moving migration rung(s) — the census "
            + "PgMigrations.MigrationLockWaitTimeoutSeconds is derived from no longer describes the "
            + "ladder.\n\n"
            + "That constant bounds the pg_advisory_lock "
            + "ACQUIRE, and the lock is taken ONCE and held while every pending rung applies in the same "
            + "session — so its floor is (rungs that touch data an earlier rung created) x "
            + "MigrationCommandTimeoutSeconds, or the longest declared rung bound if that is larger, with one "
            + "further MigrationCommandTimeoutSeconds as margin. A rung nobody costed "
            + "spends that margin silently, and the failure is not graceful: the waiter throws out of "
            + "MigrateAsync into DarlingWorker's LogCritical-and-return, which takes that instance out of "
            + "the collection loop with no retry until an operator restarts it (#2894).\n\n"
            + "Cost the rung, then declare it in s_declared with SetsTheFloor saying whether it moves "
            + "the floor. If it does, decide whether the default command timeout covers it (a longer bound goes in "
            + "PgMigrations.DeclaredRungCommandTimeoutSeconds) and re-derive MigrationLockWaitTimeoutSeconds "
            + "in the same commit.\n\n"
            + Describe(findings.Where(f => undeclared.Contains(f.Version))));

        Assert.True(
            vanished.Count == 0,
            "Rung(s) declared in the MigrationLockWaitTimeoutSeconds census no longer match any "
            + "data-moving shape. Either the rung's SQL changed (rungs are append-only, so that is "
            + "itself a finding) or the scan below stopped seeing the shapes the census is built from — "
            + "in which case this pin is guarding nothing. Fix the scan, or drop the declaration and "
            + "re-derive the constant's floor. What each declaration claimed:\n"
            + string.Join(
                "\n",
                s_declared
                    .Where(d => vanished.Contains(d.Version))
                    .Select(d =>
                        $"  V{d.Version.ToString(CultureInfo.InvariantCulture)} "
                        + $"(SetsTheFloor: {d.SetsTheFloor}): {d.Why}")));
    }

    /// <summary>
    /// The budget and the census cannot drift apart. Reads the two constants out of the compiled product by
    /// reflection, so the test follows the values the migrator runs with and not the way the source spells them (#5950).
    /// The lock-wait budget is the larger of two sums: one default command timeout per floor-setting rung plus one of
    /// margin, and the longest declared rung bound plus one default of margin (#9089). The second is asserted on its own
    /// as well, so a waiter outlasts the longest rung whatever the first sum is.
    /// </summary>
    [Fact]
    public void TheLockWaitBudget_CoversEveryFloorSettingRungAtTheDefault_AndTheLongestDeclaredBound()
    {
        const BindingFlags constantFlags = BindingFlags.NonPublic | BindingFlags.Static;
        var lockWaitField = typeof(PgMigrations).GetField("MigrationLockWaitTimeoutSeconds", constantFlags);
        var commandField = typeof(PgMigrations).GetField("MigrationCommandTimeoutSeconds", constantFlags);

        /* Positive control for the read itself: a rename makes the lookup miss, and a miss must not read as agreement. */
        Assert.True(
            lockWaitField is not null && commandField is not null,
            "PgMigrations no longer declares MigrationLockWaitTimeoutSeconds and MigrationCommandTimeoutSeconds as non-public "
            + "constants. They are the link between the lock-wait budget and the rung census (#2894); point this pin at "
            + "whatever expresses the budget now.");

        var lockWait = (int)lockWaitField!.GetRawConstantValue()!;
        var commandTimeout = (int)commandField!.GetRawConstantValue()!;
        Assert.True(
            commandTimeout > 0 && lockWait % commandTimeout == 0,
            $"MigrationLockWaitTimeoutSeconds ({lockWait}) is not a whole multiple of MigrationCommandTimeoutSeconds "
            + $"({commandTimeout}): the budget must stay a multiple of one rung bound so the census can count it.");

        var floor = s_declared.Count(d => d.SetsTheFloor);
        var everyFloorRungAtTheDefault = (floor + 1) * commandTimeout;

        /* Positive control: the declared set is the applier's own map and is not empty, so "longest" is a real bound and
           not the default standing in for an empty map. */
        var declared = PgMigrations.DeclaredRungCommandTimeoutSeconds;
        Assert.NotEmpty(declared);
        var (longestVersion, longestDeclared) = declared.OrderByDescending(d => d.Value).Select(d => (d.Key, d.Value)).First();
        var longestDeclaredAndMargin = longestDeclared + commandTimeout;

        Assert.True(
            lockWait >= longestDeclaredAndMargin,
            $"MigrationLockWaitTimeoutSeconds ({lockWait} s) does not cover the longest declared rung bound, "
            + $"V{longestVersion.ToString(CultureInfo.InvariantCulture)} at {longestDeclared} s, plus one default bound of margin "
            + $"({longestDeclaredAndMargin} s). A waiting instance would give up while that rung is still inside its own bound, "
            + "and a waiter that gives up below this build's version leaves the collection loop until it is restarted (#2894).");

        var derived = Math.Max(everyFloorRungAtTheDefault, longestDeclaredAndMargin);

        Assert.True(
            lockWait == derived,
            $"MigrationLockWaitTimeoutSeconds is {lockWait} s, but the census derives {derived} s: the larger of "
            + $"{everyFloorRungAtTheDefault} s ({floor} floor-setting rung(s), "
            + $"{string.Join(", ", s_declared.Where(d => d.SetsTheFloor).Select(d => "V" + d.Version.ToString(CultureInfo.InvariantCulture)))}"
            + $", at the {commandTimeout} s default plus one of margin) and {longestDeclaredAndMargin} s (the longest declared "
            + $"bound, V{longestVersion.ToString(CultureInfo.InvariantCulture)} at {longestDeclared} s, plus one default of margin). "
            + "The margin is one default rung bound because one new data-moving rung is the granularity this ladder grows by. "
            + "Either the constant, the SetsTheFloor flags or the declared rung timeouts are stale; #2894 and #9089 have the derivation.");
    }

    /// <summary>
    /// The scan's own positive controls. Every rung in <see cref="s_declared"/> is there because a
    /// target RESOLVED, so a silently non-matching regex would leave the census empty and this pin
    /// vacuous — the exact way a <c>DoesNotContain</c>-shaped guard passes while guarding nothing.
    /// Floors, not equalities: they catch a scan that reads nothing, not a ladder that grows.
    /// </summary>
    [Fact]
    public void TheScan_ActuallyReadsTheLadder()
    {
        var indexes = 0;
        var tables = 0;

        foreach (var rung in PgMigrations.Scripts)
        {
            var sql = StripComments(rung.Sql);
            indexes += s_createIndex.Matches(sql).Count;
            tables += s_createTable.Matches(sql).Count;
        }

        Assert.True(
            indexes >= 100,
            $"the CREATE INDEX scan matched only {indexes} statements across the ladder (134 when this "
            + "pin landed) — it is not reading the rung SQL, so every rung would resolve as clean");

        Assert.True(
            tables >= 100,
            $"the CREATE TABLE scan matched only {tables} statements across the ladder (140 when this "
            + "pin landed) — without it every CREATE INDEX looks like an index on a pre-existing table "
            + "and the census would be the whole ladder");

        /* Comment stripping is load-bearing in the other direction: V17's prose says "hold UPDATE on
           config_service" and its trigger list says "AFTER INSERT OR UPDATE OR DELETE ON ...". Both
           would be findings if prose counted. */
        const string Mixed = "a /* CREATE INDEX x ON y */ -- DELETE FROM z\n b";

        /* The fixture's own positive control: a DoesNotContain that never had the text to begin with
           passes while proving nothing, which is how this class of guard usually fails. */
        Assert.Contains("CREATE INDEX", Mixed, StringComparison.Ordinal);
        Assert.Contains("DELETE FROM", Mixed, StringComparison.Ordinal);

        var stripped = StripComments(Mixed);

        Assert.DoesNotContain("CREATE INDEX", stripped, StringComparison.Ordinal);
        Assert.DoesNotContain("DELETE FROM", stripped, StringComparison.Ordinal);
        Assert.Contains("a", stripped, StringComparison.Ordinal);
        Assert.Contains("b", stripped, StringComparison.Ordinal);
    }

    /// <summary>
    /// The <c>CREATE INDEX</c> discrimination, both sides, on a synthetic two-rung ladder — the case
    /// the whole design turns on, and one the real ladder can only demonstrate in one direction at a
    /// time.
    /// </summary>
    [Fact]
    public void AnIndexOnATableTheSameRungCreates_IsFree_AndOnAnEarlierRungsTableIsNot()
    {
        var free = Classify(
        [
            new PgMigrations.Migration(1, "creates-and-indexes", "CREATE TABLE collect.t (a int);\nCREATE INDEX ix_t ON collect.t (a);"),
        ]);

        Assert.Empty(free);

        var expensive = Classify(
        [
            new PgMigrations.Migration(1, "creates", "CREATE TABLE collect.t (a int);"),
            new PgMigrations.Migration(2, "indexes-it-later", "CREATE INDEX ix_t ON collect.t (a);"),
        ]);

        var hit = Assert.Single(expensive);
        Assert.Equal(2, hit.Version);
        Assert.Equal("CREATE INDEX", hit.Shape);
        Assert.Equal("V1", hit.CreatedBy);

        /* And the schema-insensitive identity that V1-creates-then-V8-moves forces: the same table
           spelled two ways is one table, so indexing it in the rung that created it stays free. */
        Assert.Empty(Classify(
        [
            new PgMigrations.Migration(1, "unqualified-create", "CREATE TABLE t (a int);\nCREATE INDEX ix_t ON collect.t (a);"),
        ]));
    }

    /// <summary>
    /// Every shape, detected. Most have no representative in today's ladder (there is no
    /// <c>INSERT INTO ... SELECT</c>, no <c>ALTER ... TYPE</c>, no <c>VACUUM</c>), so a typo in one of
    /// those patterns would never show up in the census pin above — it would just quietly stop covering
    /// a shape. This is that shape list's own red-first evidence, kept in the suite.
    /// </summary>
    [Theory]
    [InlineData("CREATE INDEX", "CREATE INDEX ix ON collect.old (a);")]
    [InlineData("CREATE UNIQUE INDEX", "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS ix ON ONLY collect.old (a);")]
    [InlineData("ALTER COLUMN TYPE", "ALTER TABLE collect.old ALTER COLUMN a TYPE bigint;")]
    [InlineData("ALTER COLUMN SET DATA TYPE", "ALTER TABLE IF EXISTS collect.old ALTER a SET DATA TYPE text;")]
    [InlineData("ALTER SET NOT NULL", "ALTER TABLE collect.old ALTER COLUMN a SET NOT NULL;")]
    [InlineData("ALTER ADD CONSTRAINT", "ALTER TABLE collect.old ADD CONSTRAINT ck CHECK (a > 0);")]
    [InlineData("ALTER ADD PRIMARY KEY", "ALTER TABLE collect.old ADD PRIMARY KEY (a);")]
    [InlineData("ADD COLUMN with a volatile DEFAULT", "ALTER TABLE collect.old ADD COLUMN b timestamp NOT NULL DEFAULT now();")]
    [InlineData("INSERT INTO ... SELECT", "INSERT INTO collect.old (a) SELECT a FROM collect.other;")]
    [InlineData("UPDATE", "UPDATE collect.old SET a = 1;")]
    [InlineData("DELETE FROM", "DELETE FROM collect.old WHERE a = 1;")]
    [InlineData("create_hypertable", "SELECT create_hypertable('collect.old', by_range('a'));")]
    [InlineData("migrate_data", "SELECT create_hypertable('collect.old', by_range('a'), migrate_data => true);")]
    [InlineData("refresh_continuous_aggregate", "CALL refresh_continuous_aggregate('collect.old_daily', NULL, NULL);")]
    [InlineData("VACUUM", "VACUUM (ANALYZE) collect.old;")]
    [InlineData("VACUUM bare", "VACUUM;")]
    [InlineData("CLUSTER", "CLUSTER collect.old USING ix;")]
    [InlineData("REINDEX", "REINDEX TABLE CONCURRENTLY collect.old;")]
    [InlineData("CREATE INDEX with no index name", "CREATE INDEX ON collect.old (a);")]
    [InlineData("ALTER TABLE ONLY", "ALTER TABLE ONLY collect.old ADD PRIMARY KEY (a);")]
    [InlineData("INSERT INTO ... SELECT reading an earlier table", "CREATE TABLE collect.fresh (a int);\nINSERT INTO collect.fresh (a) SELECT o.a FROM collect.old AS o;")]
    [InlineData("INSERT INTO ... SELECT joining an earlier table", "CREATE TABLE collect.fresh (a int);\nINSERT INTO collect.fresh (a) SELECT g.a FROM generate_series(1, 3) AS g(a) JOIN collect.old AS o ON o.a = g.a;")]
    public void EveryDataMovingShape_FiresOnASyntheticRung(string label, string sql)
    {
        var findings = Classify(
        [
            new PgMigrations.Migration(1, "creates-old", "CREATE TABLE collect.old (a int);"),
            new PgMigrations.Migration(2, "the-shape-under-test", sql),
        ]);

        Assert.True(
            findings.Any(f => f.Version == 2),
            $"the {label} shape is not detected — a rung using it would land silently and "
            + $"MigrationLockWaitTimeoutSeconds' census would not notice. SQL:\n{sql}");
    }

    /// <summary>
    /// The read side of an <c>INSERT INTO ... SELECT</c>, both ways. A rung that fills its own new table from an
    /// earlier rung's table is a finding, named for the table it reads, and that is the only way the scan sees it:
    /// its target is the rung's own. A rung that fills its own table from nothing an earlier rung created (a
    /// function, another table of its own, a trigger's transition table inside a function body) stays free, or the
    /// shape would flag every seed insert in the ladder.
    /// </summary>
    [Fact]
    public void AnInsertSelectIntoTheRungsOwnTable_IsResolvedByWhatItReads()
    {
        var reads = Assert.Single(Classify(
        [
            new PgMigrations.Migration(1, "creates-old", "CREATE TABLE collect.old (a int);"),
            new PgMigrations.Migration(
                2,
                "creates-and-fills",
                "CREATE TABLE collect.fresh (a int);\nINSERT INTO collect.fresh (a)\nSELECT o.a\nFROM collect.old AS o;"),
        ]));

        Assert.Equal(2, reads.Version);
        Assert.Equal(InsertSelectReadingShape, reads.Shape);
        Assert.Equal("collect.old", reads.Table);
        Assert.Equal("V1", reads.CreatedBy);

        Assert.Empty(Classify(
        [
            new PgMigrations.Migration(1, "creates-old", "CREATE TABLE collect.old (a int);"),
            new PgMigrations.Migration(
                2,
                "fills-from-nothing-collected",
                "CREATE TABLE collect.fresh (a int);\n"
                + "CREATE TABLE collect.other (a int);\n"
                + "INSERT INTO collect.fresh (a) SELECT g FROM generate_series(1, 3) AS g;\n"
                + "INSERT INTO collect.fresh (a) SELECT x.a FROM collect.other AS x;\n"
                + "CREATE FUNCTION collect.track() RETURNS trigger LANGUAGE plpgsql AS $f$\n"
                + "BEGIN INSERT INTO collect.fresh (a) SELECT n.a FROM landed AS n; RETURN NULL; END $f$;"),
        ]));

        /* The real ladder's representative, so the shape is not only proven on a synthetic rung. */
        Assert.Contains(
            Classify(PgMigrations.Scripts),
            f => f.Version == 281 && f.Shape == InsertSelectReadingShape && BareName(f.Table) == "query_store_text");
    }

    /// <summary>
    /// Optional syntax must not shift what the scan thinks the TARGET is — the two ways #2920's review
    /// found it doing so. An unnamed <c>CREATE INDEX</c> matched nothing at all, which is a silent miss;
    /// an <c>ALTER TABLE ONLY t</c> matched but reported <c>ONLY</c> as the table, which is a precise
    /// failure message that names the wrong object. The same-rung exemption has to survive both, or the
    /// fix trades a miss for false positives.
    /// </summary>
    [Fact]
    public void OptionalSyntaxDoesNotBecomeTheReportedTarget()
    {
        var unnamed = Assert.Single(Classify(
        [
            new PgMigrations.Migration(1, "creates", "CREATE TABLE collect.old (a int);"),
            new PgMigrations.Migration(2, "unnamed-index", "CREATE INDEX ON collect.old (a);"),
        ]));

        Assert.Equal("CREATE INDEX", unnamed.Shape);
        Assert.Equal("collect.old", unnamed.Table);
        Assert.Equal("V1", unnamed.CreatedBy);

        var only = Assert.Single(Classify(
        [
            new PgMigrations.Migration(1, "creates", "CREATE TABLE collect.old (a int);"),
            new PgMigrations.Migration(2, "alter-only", "ALTER TABLE ONLY collect.old ADD PRIMARY KEY (a);"),
        ]));

        Assert.Equal("collect.old", only.Table);
        Assert.Equal("V1", only.CreatedBy);

        /* Both forms still resolve to the rung's OWN table, so neither fix invents a finding. */
        Assert.Empty(Classify(
        [
            new PgMigrations.Migration(
                1,
                "creates-then-uses-both-forms",
                "CREATE TABLE collect.own (a int);\n"
                + "CREATE INDEX ON collect.own (a);\n"
                + "ALTER TABLE ONLY collect.own ADD PRIMARY KEY (a);"),
        ]));
    }

    /// <summary>
    /// The other half of the same claim: shapes named in PROSE are not findings. V17 alone would
    /// contribute three false positives without this (its ACL comment says "hold UPDATE on
    /// config_service", its trigger list says "AFTER INSERT OR UPDATE OR DELETE ON ..."), and a pin
    /// that fires on comments is a pin that gets deleted.
    /// </summary>
    [Fact]
    public void ProseAndTriggerClausesNamingTheseShapes_AreNotFindings()
    {
        Assert.Empty(Classify(
        [
            new PgMigrations.Migration(1, "creates-old", "CREATE TABLE collect.old (a int);"),
            new PgMigrations.Migration(
                2,
                "prose-only",
                "/* Both writers hold UPDATE on old, and a CREATE INDEX ON collect.old would be\n"
                + "   expensive; we DELETE FROM nothing and VACUUM nothing. */\n"
                + "-- INSERT INTO collect.old SELECT 1;\n"
                + "CREATE TRIGGER trg AFTER INSERT OR UPDATE OR DELETE ON collect.old\n"
                + "    FOR EACH STATEMENT EXECUTE FUNCTION config.bump();"),
        ]));
    }

    /// <summary>
    /// #2894 residual 2: no rung may trap its OWN cancellation. This is the one rung shape that defeats
    /// <c>PgMigrations.MigrationCommandTimeoutSeconds</c> SILENTLY, and it is one word from a shape the
    /// ladder already contains.
    ///
    /// <para><b>Why this is a defect and not a style preference, measured on PostgreSQL 17.11.</b>
    /// <c>WHEN OTHERS</c> deliberately does not match <c>query_canceled</c>, which is what makes V23's
    /// <c>DO</c> block safe: cancelled mid-<c>create_hypertable</c>, its handler does not run, 57014
    /// propagates, and the applier fails the rung and stamps nothing. Naming the condition instead
    /// reverses every part of that. A <c>DO</c> block whose handler is <c>WHEN query_canceled</c> and
    /// whose body was cancelled at its 2 s budget returned to the applier as SUCCESS; the applier
    /// committed the rung and would have stamped its version, while the body's own write never happened.
    /// So the store ends up permanently recorded at a version whose rung did nothing — which is exactly
    /// the property <c>MigrationLockWaitTimeoutSeconds</c>' expiry split rests on ("a stamp of N proves
    /// rung N and everything below it committed"), and it fails silently in the one direction nothing
    /// downstream can detect.</para>
    ///
    /// <para><b>Green here has to mean something.</b> The ladder contains zero occurrences of either
    /// spelling today, so the assertion alone would pass against a scan that had stopped scanning, or
    /// against a comment stripper that had eaten the executable text. Three controls, each failing for a
    /// different reason: the pattern fires on a rung that DOES trap the cancel; the ladder still holds a
    /// real exception handler for the scan to be looking at (V23's, and after stripping it is the
    /// handler rather than the sentence in V23's own comment describing it); and a rung carrying the
    /// token in executable text is still found when a comment sits beside it.</para>
    /// </summary>
    [Fact]
    public void NoRungTrapsItsOwnCancellation()
    {
        var offenders = PgMigrations.Scripts
            .Where(m => s_cancelTrap.IsMatch(StripComments(m.Sql)))
            .Select(m => $"V{m.Version.ToString(CultureInfo.InvariantCulture)} ({m.Name})")
            .ToList();

        Assert.True(
            offenders.Count == 0,
            "Rung(s) name their own cancellation condition: "
            + string.Join(", ", offenders)
            + ". A plpgsql handler that matches query_canceled (or SQLSTATE '57014') CATCHES the cancel "
            + "MigrationCommandTimeoutSeconds sends, unlike WHEN OTHERS, which does not match it. "
            + "Measured: the applier then sees the rung SUCCEED, commits it and stamps its version while "
            + "the rung's work never happened, leaving the store permanently stamped at a version it "
            + "never really reached — and the lock-wait expiry split reads that stamp as proof. Let the "
            + "cancel out (WHEN OTHERS, or no handler), or if a rung genuinely must observe its own "
            + "cancellation, re-raise it and re-derive both budgets in the same commit.");

        /* Control 1: the pattern fires on the shape. Without it, a pattern that matched nothing at all
           would read as a clean ladder. */
        Assert.Matches(
            s_cancelTrap,
            "DO $$ BEGIN PERFORM pg_sleep(600); EXCEPTION WHEN query_canceled THEN NULL; END $$;");

        /* Control 2: the scan is reading executable plpgsql, not an empty string. V23 is the ladder's
           only exception handler and its own comment ALSO names WHEN OTHERS, so this is asserted on the
           stripped text — which is the same delivery the assertion above uses. */
        Assert.Contains(
            PgMigrations.Scripts,
            m => s_exceptionHandler.IsMatch(StripComments(m.Sql)));

        /* Control 3: stripping comments must not blind the scan to executable text beside them. */
        Assert.Matches(
            s_cancelTrap,
            StripComments(
                "/* deliberately does not trap the cancel */\n"
                + "DO $$ BEGIN NULL; EXCEPTION WHEN SQLSTATE '57014' THEN NULL; END $$;"));

        /* Control 4: the token is bounded, so a longer digit run or a longer identifier that merely
           CONTAINS it is not a finding (#2975 review). Both halves matter: without this the pattern
           could be loosened back to a substring search and every assertion above would still pass,
           while a rung with an unrelated 57014 in it would fail the build accused of trapping a
           cancel. Each condition spelling is asserted here too, so the boundaries cannot be shown
           harmless by only ever being tested on the one shape control 1 uses. */
        foreach (var traps in new[]
                 {
                     "EXCEPTION WHEN query_canceled THEN NULL;",
                     "EXCEPTION WHEN OTHERS OR query_canceled THEN NULL;",
                     "EXCEPTION WHEN query_canceled OR OTHERS THEN NULL;",
                     "EXCEPTION WHEN SQLSTATE '57014' THEN NULL;",
                 })
        {
            Assert.Matches(s_cancelTrap, traps);
        }

        foreach (var innocent in new[]
                 {
                     "INSERT INTO collect.t (n) VALUES (5701400);",
                     "ALTER TABLE collect.t ADD COLUMN port int NOT NULL DEFAULT 157014;",
                     "UPDATE collect.t SET rows_collected = 570140 WHERE id = 1;",
                     "ALTER TABLE collect.t ADD COLUMN my_query_canceled_flag boolean;",
                 })
        {
            Assert.DoesNotMatch(s_cancelTrap, innocent);
        }
    }

    private sealed record DeclaredRung(int Version, bool SetsTheFloor, string Why);

    /// <summary>One data-moving statement: which rung, which shape, which table, and who created it.</summary>
    private sealed record Finding(int Version, string Name, string Shape, string Table, string CreatedBy);

    private const RegexOptions Opts =
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant | RegexOptions.Compiled;

    /// <summary>
    /// A possibly schema-qualified, possibly quoted SQL identifier. Dollar signs are legal in
    /// PostgreSQL identifiers after the first character, which matters because dollar-quoted bodies sit
    /// next to real identifiers throughout this ladder.
    /// </summary>
    private const string Ident = @"[A-Za-z_""][\w""$]*(?:\.[A-Za-z_""][\w""$]*)*";

    private static readonly Regex s_blockComment = new(@"/\*.*?\*/", Opts | RegexOptions.Singleline);
    private static readonly Regex s_lineComment = new(@"--[^\n]*", Opts);

    private static readonly Regex s_createTable = new(
        @"CREATE\s+(?:UNLOGGED\s+|TEMP(?:ORARY)?\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?<t>" + Ident + ")",
        Opts);

    /// <summary>
    /// The index NAME is optional — <c>CREATE INDEX ON collect.t (a)</c> is valid and PostgreSQL
    /// auto-names it — so the name group is optional too. It has to be, and this is not cosmetic: with
    /// the name mandatory, the engine consumes the literal <c>ON</c> as the name, then finds no second
    /// <c>ON</c>, and the whole statement produces NO finding. That is a silent miss of exactly the kind
    /// this file exists to prevent (#2920 review). Every rung today names its indexes, because they all
    /// want <c>IF NOT EXISTS</c>, which cannot be spelled without a name.
    /// </summary>
    private static readonly Regex s_createIndex = new(
        @"CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?:(?:IF\s+NOT\s+EXISTS\s+)?" + Ident
        + @"\s+)?ON\s+(?:ONLY\s+)?(?<t>" + Ident + ")",
        Opts);

    /// <summary>
    /// The cancel condition, by either spelling PostgreSQL accepts for it. Deliberately a TOKEN search
    /// rather than an attempt to parse a handler's condition list: a rung's executable SQL has no
    /// legitimate reason to name its own cancellation at all, so anything that does is worth a human
    /// look, and a token cannot be defeated by a condition list spelled in an order the pattern did not
    /// anticipate (<c>WHEN OTHERS OR query_canceled</c>, <c>WHEN query_canceled OR OTHERS</c>,
    /// <c>WHEN SQLSTATE '57014'</c>).
    ///
    /// <para><b>The word boundaries are load-bearing in the FALSE-POSITIVE direction</b> (#2975 review).
    /// Without them <c>57014</c> matches inside any longer digit run and <c>query_canceled</c> inside any
    /// longer identifier, so a rung carrying an unrelated numeric literal or a column named for the
    /// condition would fail the build with a message accusing it of trapping a cancel. Measured against
    /// both forms: the boundaries cost nothing on any of the five real spellings — the quotes around
    /// <c>'57014'</c> are non-word characters, so the boundary is already satisfied there — and they turn
    /// <c>5701400</c>, <c>157014</c>, <c>570140</c> and <c>my_query_canceled_flag</c> from findings into
    /// misses. A pin that fires on those is a pin that gets deleted, which is the same argument the
    /// <c>CREATE INDEX</c> same-rung exemption above rests on.</para>
    /// </summary>
    private static readonly Regex s_cancelTrap = new(@"\bquery_canceled\b|\b57014\b", Opts);

    /// <summary>Any plpgsql exception handler, used only as this scan's own liveness control.</summary>
    private static readonly Regex s_exceptionHandler = new(@"\bEXCEPTION\b[\s\S]{0,40}?\bWHEN\b", Opts);

    /// <summary>
    /// Shapes whose cost depends on WHOSE table it is: free when the rung created the table itself
    /// (empty), a full pass over collected data otherwise.
    /// </summary>
    private static readonly (string Shape, Regex Rx)[] s_targeted =
    [
        ("CREATE INDEX", s_createIndex),
        ("ALTER ... TYPE", new Regex(
            @"ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?(?<t>" + Ident + @")[^;]*?\bALTER\s+(?:COLUMN\s+)?"
            + Ident + @"\s+(?:SET\s+DATA\s+)?TYPE\b", Opts)),
        ("ALTER ... SET NOT NULL", new Regex(
            @"ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?(?<t>" + Ident + @")[^;]*?\bSET\s+NOT\s+NULL\b", Opts)),
        ("ALTER ... ADD CONSTRAINT", new Regex(
            @"ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?(?<t>" + Ident
            + @")[^;]*?\bADD\s+(?:CONSTRAINT\b|PRIMARY\s+KEY\b|UNIQUE\b|FOREIGN\s+KEY\b|CHECK\b|EXCLUDE\b)",
            Opts)),
        ("ADD COLUMN with a volatile DEFAULT", new Regex(
            @"ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?(?<t>" + Ident + @")[^;]*?\bADD\s+COLUMN\b[^;]*?\bDEFAULT\s+"
            + Ident + @"\s*\(", Opts)),
        ("INSERT INTO ... SELECT", new Regex(
            @"INSERT\s+INTO\s+(?<t>" + Ident + @")[^;]*?\bSELECT\b", Opts)),
        ("UPDATE", new Regex(
            @"(?:\A|[;\n])\s*UPDATE\s+(?:ONLY\s+)?(?<t>" + Ident + @")[^;]*?\bSET\b", Opts)),
        ("DELETE FROM", new Regex(
            @"DELETE\s+FROM\s+(?:ONLY\s+)?(?<t>" + Ident + ")", Opts)),
        ("create_hypertable", new Regex(
            @"create_hypertable\s*\(\s*'(?<t>[^']+)'", Opts)),
    ];

    /// <summary>
    /// Shapes that are data-moving wherever they appear. <c>VACUUM</c> / <c>CLUSTER</c> / <c>REINDEX</c>
    /// additionally cannot run inside the applier's per-rung transaction at all, so a rung carrying one
    /// fails outright — worth a named finding rather than a confusing runtime error.
    /// </summary>
    private static readonly (string Shape, Regex Rx)[] s_untargeted =
    [
        ("migrate_data => true", new Regex(@"\bmigrate_data\s*=>\s*true\b", Opts)),
        ("refresh_continuous_aggregate", new Regex(@"\brefresh_continuous_aggregate\s*\(", Opts)),
        ("VACUUM", new Regex(@"(?:\A|[;\n])\s*VACUUM\b", Opts)),
        ("CLUSTER", new Regex(@"(?:\A|[;\n])\s*CLUSTER\b", Opts)),
        ("REINDEX", new Regex(@"(?:\A|[;\n])\s*REINDEX\b", Opts)),
    ];

    /// <summary>
    /// An <c>INSERT INTO ... SELECT</c> as a whole statement, and the tables its <c>FROM</c> and <c>JOIN</c> clauses
    /// name. The target-resolved shape above drops the statement when the rung created the target, which is right
    /// for the write and blind to the read: a new table filled from an earlier rung's table reads everything that
    /// table has collected. A source counts only when an earlier rung created it, so a function in <c>FROM</c>, a
    /// CTE and a trigger's transition table are not findings.
    /// </summary>
    private const string InsertSelectReadingShape = "INSERT INTO ... SELECT reading";

    private static readonly Regex s_insertSelectStatement = new(
        @"INSERT\s+INTO\s+" + Ident + @"[^;]*?\bSELECT\b[^;]*", Opts);

    private static readonly Regex s_sourceTable = new(
        @"\b(?:FROM|JOIN)\s+(?:ONLY\s+)?(?:LATERAL\s+)?(?<t>" + Ident + ")", Opts);

    private static string StripComments(string sql) =>
        s_lineComment.Replace(s_blockComment.Replace(sql, " "), " ");

    /// <summary>
    /// PostgreSQL folds unquoted identifiers to lower case, and V8's schema move means the same table
    /// is spelled <c>x</c> in one rung and <c>collect.x</c> in the next — so identity is the lower-cased
    /// last dotted part, with quotes removed.
    /// </summary>
    private static string BareName(string identifier)
    {
        var unquoted = identifier.Replace("\"", string.Empty, StringComparison.Ordinal);
        var dot = unquoted.LastIndexOf('.');
        return (dot >= 0 ? unquoted[(dot + 1)..] : unquoted).ToLowerInvariant();
    }

    /// <summary>
    /// Walks the ladder in version order, remembering which rung first created each table, and reports
    /// every statement that touches a table the rung did not create itself.
    /// </summary>
    private static List<Finding> Classify(IReadOnlyList<PgMigrations.Migration> ladder)
    {
        var createdBy = new Dictionary<string, int>(StringComparer.Ordinal);
        var findings = new List<Finding>();

        foreach (var rung in ladder.OrderBy(m => m.Version))
        {
            var sql = StripComments(rung.Sql);

            var itsOwn = s_createTable.Matches(sql)
                .Select(m => BareName(m.Groups["t"].Value))
                .ToHashSet(StringComparer.Ordinal);

            foreach (var (shape, rx) in s_targeted)
            {
                foreach (Match hit in rx.Matches(sql))
                {
                    var table = hit.Groups["t"].Value;
                    var bare = BareName(table);

                    if (itsOwn.Contains(bare))
                    {
                        continue;
                    }

                    findings.Add(new Finding(
                        rung.Version,
                        rung.Name,
                        shape,
                        table,
                        createdBy.TryGetValue(bare, out var origin)
                            ? "V" + origin.ToString(CultureInfo.InvariantCulture)
                            : "(no rung creates it)"));
                }
            }

            foreach (Match statement in s_insertSelectStatement.Matches(sql))
            {
                foreach (Match source in s_sourceTable.Matches(statement.Value))
                {
                    var table = source.Groups["t"].Value;
                    var bare = BareName(table);

                    if (itsOwn.Contains(bare) || !createdBy.TryGetValue(bare, out var origin))
                    {
                        continue;
                    }

                    findings.Add(new Finding(
                        rung.Version,
                        rung.Name,
                        InsertSelectReadingShape,
                        table,
                        "V" + origin.ToString(CultureInfo.InvariantCulture)));
                }
            }

            foreach (var (shape, rx) in s_untargeted)
            {
                if (rx.IsMatch(sql))
                {
                    findings.Add(new Finding(rung.Version, rung.Name, shape, "(whole statement)", "-"));
                }
            }

            foreach (var table in itsOwn)
            {
                createdBy.TryAdd(table, rung.Version);
            }
        }

        return findings;
    }

    private static string Describe(IEnumerable<Finding> findings) =>
        string.Join(
            "\n",
            findings.Select(f =>
                $"  V{f.Version.ToString(CultureInfo.InvariantCulture)} ({f.Name}): {f.Shape} on "
                + $"{f.Table}, created by {f.CreatedBy}"));
}
