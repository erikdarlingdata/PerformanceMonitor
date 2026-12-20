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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The default per-collector cadence and retention — the shared source both SKUs schedule by,
/// so portable Lite and the Darling service collect on identical rhythms out of the box. Lite's
/// ScheduleManager carries the same table (user-editable per install) and an identity-pin test
/// asserts the two cannot drift; Darling consumes this directly (no schedule knobs until someone
/// needs them — defaults over speculative config). FrequencyMinutes 0 = collect once on server
/// load only (config snapshots).
/// </summary>
public static class CollectorScheduleDefaults
{
    /// <summary>
    /// Per-collector cadence + retention, plus the collector's default enabled state. Nearly every
    /// collector ships ENABLED (<see cref="DefaultEnabled"/> = true); a collector that must ship OFF
    /// and be opted into (long_query_completions — a completion trace is not free on a busy server,
    /// #1496) sets it false. Both SKUs consult this: Lite's ScheduleManager seeds its per-install
    /// enabled flag from it, and Darling's <c>StoreConfigProvider.ResolveSchedule</c> falls back to it
    /// when no <c>config_collector_schedules</c> override row exists — so "reset to defaults" (which
    /// deletes override rows) returns a default-off collector to OFF, not ON.
    /// </summary>
    public sealed record Entry(int FrequencyMinutes, int RetentionDays, bool DefaultEnabled = true);

    public static IReadOnlyDictionary<string, Entry> All { get; } = new Dictionary<string, Entry>(StringComparer.OrdinalIgnoreCase)
    {
        ["wait_stats"] = new(1, 30),
        ["latch_stats"] = new(1, 30),
        ["spinlock_stats"] = new(1, 30),
        ["cpu_scheduler_stats"] = new(1, 30),
        ["plan_cache_stats"] = new(5, 30),
        ["query_stats"] = new(1, 30),
        ["procedure_stats"] = new(1, 30),
        ["query_store"] = new(5, 30),
        ["query_snapshots"] = new(1, 7),
        ["cpu_utilization"] = new(1, 30),
        ["file_io_stats"] = new(1, 30),
        ["memory_stats"] = new(1, 30),
        ["memory_clerks"] = new(5, 30),
        ["memory_pressure_events"] = new(5, 30),
        ["tempdb_stats"] = new(1, 30),
        ["perfmon_stats"] = new(1, 30),
        /* #1963: the deadlocks read has a per-run cost that stays however empty its ring buffer is (field-measured at
           284 bytes of content), so cadence is a lever on its overhead. The read finds its target by the session's
           address (#9517), so the target data of the other running sessions adds nothing to that cost; the session lookup
           and the batch's round trips remain. The buffer retains events between polls and the watermark catches up, so
           a slower cadence keeps the same data - the trade is detection latency, and a deadlock is
           forensic by the time anyone reads it (the victim already rolled back). Erik ruled 2026-08-01:
           default to the 5-minute tier beside the other event-buffer readers (system_health_events,
           default_trace_events). Loss bound: a storm big enough to cycle the buffer between polls drops
           events a faster poll would have caught - the buffer's capacity bounds that either way. */
        ["deadlocks"] = new(5, 30),
        /* #11009: Darling checks server_config hourly, so a setting changed by someone else while the monitor stays connected shows
           within the hour, and it stores a capture only when a value changed or the newest capture is a day old (see
           ServerConfigChangeGate), so the hourly check does not grow the table. Lite takes its own default from its schedule
           table (ScheduleManager, collection_schedule.json), not from this entry, so this line does not move Lite's schedule. */
        ["server_config"] = new(60, 30),
        ["database_config"] = new(0, 30),
        /* Per-database state as a time series (#db-offline-alert): unlike the load-time
           database_config snapshot (frequency 0), this feeds the "database offline / unhealthy
           state" alert, so it must run on a cadence to catch a database going OFFLINE / SUSPECT /
           RESTORING after load. A few-row read against in-memory catalog metadata, so per-minute is
           cheap — matching the other health time series (wait_stats, cpu_utilization). */
        ["database_states"] = new(1, 30),
        ["memory_grant_stats"] = new(1, 30),
        ["waiting_tasks"] = new(1, 7),
        ["dmv_blocking_snapshot"] = new(1, 30),
        ["blocked_process_report"] = new(1, 30),
        /* #5640 client attentions (timeouts and cancels): one cheap counter read per minute, because the Client Timeouts alert
           is the point. The ring buffer is shredded only when the session's counters moved. 30 days, like deadlocks. */
        ["attention"] = new(1, 30),
        /* #1496 long-running query completion trace: seeded DISABLED (DefaultEnabled: false). A
           completion trace (rpc_completed/sql_batch_completed) fires per statement/batch even though
           the duration predicate discards most of them, so it is opt-in per fleet; enabling it creates
           this install's own XE session on the monitored servers (in each monitored database on Azure
           SQL Database) and disabling it DROPS that session there, unless another registration of this
           install still keeps it (#4961). Cadence + retention mirror the sibling XE collectors. */
        ["long_query_completions"] = new(1, 30, DefaultEnabled: false),
        ["database_scoped_config"] = new(0, 30),
        /* #2319: hourly, NOT the config family's on-load cadence — actual_state, readonly_reason and
           current_storage_size_mb change BY THEMSELVES (the cap-hit transition to READ_ONLY is the point
           of collecting this), and an on-load snapshot would miss the transition until the next
           reconnect. One cheap row per database per hour; 30 days to match its config siblings. */
        ["query_store_health"] = new(60, 30),
        ["trace_flags"] = new(0, 30),
        ["running_jobs"] = new(5, 7),
        ["database_size_stats"] = new(60, 90),
        ["index_object_stats"] = new(1440, 90),
        /* #10530: 396 days, the horizon of Darling's hourly CPU rollups, whose reader takes each hour's CPU count from the newest
           server_properties row at or before it. A year of CPU and the same weeks of the year before then each have a count. */
        ["server_properties"] = new(0, 396),
        ["session_stats"] = new(5, 30),
        ["session_summary_stats"] = new(5, 30),
        ["system_health_events"] = new(5, 30),
        ["default_trace_events"] = new(5, 30),
        ["job_history"] = new(5, 365),
        ["agent_status"] = new(5, 7),
        /* #991 Availability Group health. Per-minute like the other health time series (wait_stats,
           cpu_utilization): send/redo queue depth and secondary lag are exactly the signals whose
           spikes are lost at a coarser grain, and both queries are a handful of rows against
           in-memory AG metadata. On an AG-less server every cycle is a zero-row read. */
        ["ag_replica_states"] = new(1, 30),
        ["ag_database_replica_states"] = new(1, 30),
        /* #12342 distributed availability group link health, on the cadence of the ordinary AG collectors: the same DMVs, and a zero-row read on a server with no DAG. */
        ["dag_link_states"] = new(1, 30),
        ["dag_link_database_states"] = new(1, 30),
        /* #1952 automatic plan correction. Deliberately NOT the FrequencyMinutes 0 (on-load) tier the
           other per-database config snapshots use, even though half of what it reads is enablement
           state: sys.dm_db_tuning_recommendations is documented as living only until the instance
           restarts, and a restart mid-verification silently unforces the plan the engine had forced.
           An on-load-only collector would capture that database once and then miss every Active and
           Verifying recommendation the engine worked through afterwards - and those rows exist
           nowhere else once the engine drops them. The 5-minute tier is where the other enumerating
           per-database reader already sits (query_store); the read itself is a handful of rows per
           database against in-memory recommendation state, not a Query Store scan. */
        ["plan_correction"] = new(5, 30),
        /* #5632 forced-plan state. The query_store collector reads only plans that RAN since its last pass, so a force the
           engine ignores, or that never runs, never reaches the store. This reads sys.query_store_plan for the forced
           plans themselves, a few rows per database, so the store can say whether each force works. Five minutes is the
           query_store cadence the rows are compared against; 30 days is the retention of the rows it is compared with. */
        ["query_store_forced_plans"] = new(5, 30),
        /* #6581 Query Store hints (SQL Server 2022 and later). A hint changes a plan as a force does, so it is read on the forced-plans
           cadence and kept as long: Change Watch compares two complete captures. */
        ["query_store_hints"] = new(5, 30),
        /* #6873 last good CHECKDB and last full and log backup per database. Hours-to-days facts read from catalog views and one grouped msdb read,
           so hourly is plenty and 90 days shows a protection gap growing. */
        ["database_protection"] = new(60, 90),
        /* #6874 SQL Server Agent alert definitions and counters (SQL Server only). Tens of rows from msdb, and the counters are
           read twice a day or more to see which alert fired, so 15 minutes is fine-grained enough. The alert-setup status looks back
           24 hours and the fleet chip 2 hours; 30 days is the retention, so get_agent_alerts can be asked for a wider hours_back. */
        ["agent_alerts"] = new(15, 30),
        /* #6875 identity column capacity. A column fills over months, so a read every six hours is plenty and costs little: catalog views only,
           at most 21 rows per database. 90 days keeps enough samples for the time-to-exhaustion estimate. */
        ["identity_capacity"] = new(360, 90),
        /* #8784 the list of procedures, functions and views per database, so get_object_usage can name the modules Query Store never saw run.
           Objects are created and dropped by deployments, so daily is plenty; one catalog read per database. Only the newest capture is read,
           so 30 days is generous. */
        ["object_inventory"] = new(1440, 30),
        /* #8784 part 2 the dependency list per database (sys.sql_expression_dependencies), so get_object_usage can see a view used only
           through another view or an inline function. Changes only with deployments, like the object list, so daily; one catalog read per
           database. Every read takes only the newest capture, so 3 days keeps it and a spare or two (#8784 review): 30 kept thirty times the
           rows with no reader. The purge never deletes a database's newest capture, however old (#8784 follow-up), so a capture that fails
           for days keeps the last list; a dropped database's list goes once database_states no longer names it (DarlingRetention). */
        ["object_dependencies"] = new(1440, 3),
        /* #7643 schema tracking: table and view definitions kept as versions. Off until switched on, because the change-tracking session needs
           ALTER ANY EVENT SESSION. A pass reads the session and only the databases it names, so 15 minutes is cheap. Closed versions are kept 30 days. */
        ["schema_objects"] = new(15, 30, DefaultEnabled: false),
        /* #8798 part of schema tracking: column selectivity from the statistics density vectors. Off by default because it needs SELECT in each database.
           Optional, for the column_stats collector (column selectivity). This grant lets the monitoring login read every row of the databases listed here. Darling copies into its store only statistic and column names, densities, row and sample counts and update times; it never copies column values, and it never reads histograms or filter expressions.
           Hourly: it re-reads only the statistics whose STATS_DATE changed, so a quiet hour costs one catalog read per database. Run records are kept 30 days. */
        ["column_stats"] = new(60, 30, DefaultEnabled: false),
        /* #1951 ADR persistent version store. Cadence and retention deliberately MATCH
           database_size_stats (60/90) rather than the per-minute health tier: PVS size is the same
           kind of slow-moving disk-pressure telemetry, it is read beside database sizes, and pairing
           the two cadences is what lets a chart put "the database grew" and "its version store grew"
           on one time axis without resampling. The fast-moving leading indicators an operator would
           want per-minute — the long-running transaction itself, the snapshot scan holding cleanup
           back — are already collected per-minute by dmv_blocking_snapshot and waiting_tasks; what
           this collector adds is the slow CONSEQUENCE, and 90 days is the window that shows a PVS
           trend against the database-growth trend it explains. */
        ["pvs_stats"] = new(60, 90),
        /* #10539 Resource Governor workload group and pool counters, the PerfCast workload-group unit's CPU per group. Cumulative counters
           differenced on write, so 5 minutes keeps it inside the delta-family bound and gives 12 samples an hour. One statement over three
           in-memory DMVs and one catalog view, one row per group. 30 days covers PerfCast's 28-day lookback. */
        ["resource_governor_stats"] = new(5, 30),
        /* #1119 report server executions (SSRS / Power BI Report Server ExecutionLog3), the Report Failure alert's source. Off until switched on,
           because only a server that holds a report server catalog has anything to read, and the login needs SELECT on the view in that catalog.
           Incremental on the execution's end time, so a pass reads only what ended since the last one: 15 minutes keeps a failure's alert
           within about a quarter of an hour at the cost of one indexed read per catalog. 90 days covers the report server's own default log
           retention (60 days) with room to compare a quarter. */
        ["ssrs_execution_log"] = new(15, 90, DefaultEnabled: false),

        /* PostgreSQL. Same cadence and horizon as wait_stats, deliberately: it is the same kind of
           signal (cumulative counters, delta-on-write) read at the same resolution, and matching the
           two means a mixed-engine store shows one time axis without resampling.

           Enabled by default despite being Aurora-only, because the cost of it being wrong is
           nothing: on a SQL Server target the engine gate drops it before dispatch with no log row,
           and on non-Aurora PostgreSQL its own AppliesTo returns false. It only ever runs where
           there is something to read. */
        ["pg_wait_stats"] = new(1, 30),

        /* Same cadence and horizon as query_stats, its SQL Server counterpart. */
        ["pg_statement_stats"] = new(1, 30),

        /* Freeze headroom moves slowly — autovacuum shifts it in steps, not continuously — so a
           5-minute read is ample, and 90 days is the horizon that shows an age trend against the
           table-growth trend that usually explains it. Cheap: a handful of rows from a shared
           catalog. */
        ["pg_wraparound_stats"] = new(5, 90),

        /* Hourly, and the cadence IS the design (#2658). Configuration changes when a person changes it,
           so polling it per minute buys nothing and writes 415 rows a minute forever; an hour is inside
           anyone's window for "what changed this afternoon". 365 days because the question this answers is
           almost always asked long after the fact — "this got slow sometime last quarter" — and a config
           history shorter than the memory of the incident is no history at all. It is cheap to keep: the
           rows are small, and the changes read only ever looks at consecutive snapshots. */
        ["pg_server_config"] = new(60, 365),

        /* Every 5 minutes against the same 4 MB tail pg_plan_capture reads, of the same file, by the same
           pg_read_file call - and at a TWELFTH of its interval. The two are not on a shared cadence and
           the difference is the point: a deadlock is an EVENT rather than a level, so the cadence has to
           be short enough that a report is still inside the window when the read comes round.

           The 5 is also what makes the overlap real on the self-hosted route, and that is arithmetic
           rather than intent. The tail is a fixed 4 MB read from the END of the file, so consecutive reads
           overlap only while the log grows by less than 4 MB between them - under about 14 KB/s here.
           Past that the reads no longer touch, and the bytes between them are seen by nobody: whole
           reports lost rather than merely cut, and the loss is silent because a report nobody read looks
           exactly like a deadlock that did not happen. PgDeadlockLogParser states the condition at the
           claim it qualifies. Nothing in either collector measures the log's write rate, so neither can
           tell a quiet server from a truncated view of a busy one; an operator whose target logs harder
           than that lowers this number per server rather than relying on the default.

           90 days because deadlocks are asked about in retrospect - "we had a spike last month" - and a
           shorter horizon answers that with silence. Repeats are expected and cheap: the hash carries the
           identity and every read groups on it, so a report seen in six consecutive tails is one row to
           every consumer. */
        ["pg_deadlocks"] = new(5, 90),

        /* #3601: the classified log-event pipeline. Five minutes over the 4 MB tail, which is pg_deadlocks'
           cadence over pg_deadlocks' tail, and for its reason - errors, connections and lock waits are EVENTS, and an
           event has to still be inside the 4 MB window when the read comes round; the ~14 KB/s overlap
           arithmetic above applies unchanged, and so does the per-server remedy on a target that logs
           harder than that.

           THIRTY days of retention, not the deadlock table's ninety, and the difference is volume rather
           than value. A deadlock is rare by construction; a log event is as common as the target's
           configuration lets it be. log_connections on a pool that reconnects per statement writes
           three rows per query, a FATAL storm from a misconfigured client writes thousands an hour, and
           log_lock_waits on a contended table writes one per waiter per timeout. Ninety days of that on
           a fleet is the store's largest table for a question - "what did the log say" - that is asked
           about last night, not last quarter; the retrospective question about deadlocks ("we had a
           spike last month") does not have a log-event twin, because a spike of errors is an incident
           somebody already opened. Operator-tunable per store like every entry here; a fleet that wants
           ninety sets ninety. Repeats are expected on the self-hosted route and cheap: raw_line_hash
           carries the identity and every read dedupes on it, as the deadlock reads do on theirs. */
        ["pg_log_events"] = new(5, 30),

        /* Per-minute, unlike its wraparound sibling: an xmin holder is the FAST-moving leading
           indicator, and the thing an operator wants is the session or slot that appeared minutes
           ago, before it has cost anything. At most five rows a cycle. 30 days matches the other
           per-minute health series. */
        ["pg_xmin_horizon"] = new(1, 30),

        /* Per-minute: retained WAL on an abandoned slot grows at whatever rate the server generates
           WAL, which on a busy writer fills a volume in hours, not days. 90 days of retention because
           the question after an incident is "how long was that slot orphaned", and that answer has to
           outlive the incident. A handful of rows a cycle. */
        ["pg_replication_slots"] = new(1, 90),

        /* Hourly, unlike every other PostgreSQL collector, because this one is a per-database
           fan-out and on PostgreSQL that means one CONNECTION per database per cycle — a database
           count that is fine hourly would be a connection storm per minute. Autovacuum also works on
           the scale of minutes to hours, so a per-minute read would mostly re-record the same state.
           90 days matches database_size_stats: the useful reading is a bloat trend, not a spot check. */
        ["pg_autovacuum_stats"] = new(60, 90),

        /* Back to per-minute: pg_stat_io is cluster-wide (one connection, no fan-out) and returned
           25-37 rows per snapshot on the fleet, so the cost is the same order as pg_wait_stats. 30 days
           matches the other rate collectors — the value here is correlating an I/O shift against a
           deployment, which is a days-to-weeks question, not a quarterly one. */
        ["pg_io_stats"] = new(1, 30),

        /* Per-minute, and the cadence IS the limitation. Unlike SQL Server's blocked-process report —
           where the engine itself records an event when blocking crosses a threshold, so evidence exists
           whether or not anyone looked — PostgreSQL records nothing. This is a sample, so blocking shorter
           than one minute is simply not seen. A minute is the floor worth paying for:
           pg_blocking_pids() takes ShareLock on the lock manager partitions per call, and the whole
           point of a blocking monitor is to not become the contention it reports. 30 days matches the
           other per-minute series, and is the horizon that answers "is this the same chain every
           Monday at open" — the question that turns a one-off into a pattern. */
        ["pg_blocking"] = new(1, 30),

        /* Per-minute, and cheap enough to be uncontroversial: pg_stat_database is cluster-wide, so this is
           one query on the connection the collector already has, returning one row per database — single
           digits to low tens on every target in the fleet. No fan-out, unlike pg_autovacuum_stats.
           The cadence IS the value, not a cost to justify: a temp-file spill is what you correlate against
           a deployment or a nightly job, and at an hourly grain "the reporting database started spilling"
           loses the minute that would have named the cause. 30 days matches the other per-minute rate
           collectors — the question this answers is "did this start on Tuesday", not a quarterly trend. */
        ["pg_database_stats"] = new(1, 30),

        /* DAILY, and the cadence is inherited from index_object_stats — the SQL Server collector that
           answers the same question — rather than from the PostgreSQL fan-out sibling. "Has anything
           scanned this index" is a structural question about a schema, not a rate: an hourly sample would
           record the same catalog facts 24 times a day and cost 24x the fan-out connections to do it. The
           counters are cumulative, so a daily sample loses no total; it only coarsens WHEN a scan happened,
           and nobody drops an index on the strength of which hour it was last used.

           90 days of retention, and this is the number that actually matters. The retention window IS the
           evidence: an index can only be called unused for as long as we have been watching it, so the
           window has to outlast the slowest query that might legitimately need it. 30 days cannot clear a
           monthly report; 90 covers monthly and quarterly jobs. It still cannot clear an ANNUAL one, which
           is why the read reports the observed window rather than asserting an index is unused. */
        ["pg_index_usage_stats"] = new(1440, 90),

        /* Hourly, matching pg_autovacuum_stats deliberately rather than by copying: this collector measures
           the DAMAGE whose CAUSE that one measures, and correlating the two requires a common grain — at
           different cadences "vacuum fell behind at 14:00 and bloat grew" stops being a sentence the data
           can support. It is also the second per-database fan-out, so sharing the cadence means one
           connection-budget decision instead of two.

           90 days matches pg_autovacuum_stats and database_size_stats for the same reason: the useful
           reading of bloat is a trend — is this table's waste growing, holding, or being reclaimed — and a
           spot percentage on its own is what gets someone to run VACUUM FULL on a Tuesday. */
        ["pg_table_bloat_stats"] = new(60, 90),

        /* One minute, matching pg_blocking, and for the same reason rather than by copying it: both read
           pg_stat_activity, both are SAMPLES of a view that records nothing on its own, and the cadence IS
           the resolution — a transaction shorter than the interval is invisible no matter what else is
           tuned. This one is the cheaper of the two: it makes no pg_blocking_pids() call, takes no
           lock-manager ShareLock, and fans out to no databases, so a minute costs a single indexed scan of
           an in-memory view per cycle.

           A minute cannot see a ten-second idle-in-transaction reliably even though ten seconds is the
           storage floor, and that is accepted rather than papered over. What this collector is for is the
           CHRONIC holder — the session that has been parked for minutes or hours — which is also the only
           kind that can pin the xmin horizon long enough to starve vacuum. Sampling faster would buy
           recall on episodes that by definition cannot cause the harm.

           30 days matches pg_blocking. The question is "how often does this application park a transaction,
           and is it getting worse" — a month covers a release cycle, which is the unit at which someone can
           actually act on the answer. Longer would mean keeping per-session rows, which are the widest and
           most numerous thing here, well past the point anyone would correlate them to a deploy. */
        ["pg_session_states"] = new(1, 30),
        /* #2564 plan-capture readiness. HOURLY, not per-minute: every facet is a parameter-group setting,
           and on Aurora/RDS changing one needs a reboot - so the value cannot move between cycles the way a
           counter does. The history exists so somebody can see WHEN it changed, which an hourly grain
           answers, and a 1-minute grain would pay 60x for the same answer. Retained a year because "when
           did plan capture get turned on" is a question asked months later. */
        ["pg_plan_capture_readiness"] = new(60, 365),
        /* #2544 write side - checkpoints, background writer, WAL. PER-MINUTE and 30 days, matching
           pg_io_stats rather than the hourly readiness collector above, because these are cumulative
           COUNTERS: the value a reader wants is a rate, and a rate is only as fine-grained as the sampling
           interval that produced it. An hourly grain would smear a five-minute burst of requested
           checkpoints into nothing, which is the exact event this collects to catch. Affordable at that
           cadence for the same reason pg_io_stats is - all three source views are cluster-wide singletons,
           so a snapshot is ONE row, not one per relation. */
        ["pg_write_stats"] = new(1, 30),
        /* #2545 extension availability. DAILY, and retained a year. An extension appearing or being upgraded
           is a rare, deliberate act - nobody installs one twice an hour - so a per-minute cadence would pay
           1440x for the same answer. The year of retention is the point of keeping history at all: "when did
           pg_stat_statements get installed" and "when did this extension get upgraded" are asked months
           later, usually right after a plan changed shape and nobody can explain why. */
        /* HOURLY, not every five minutes, and the reason is the fleet rather than the collector. All
           three of these need an extension or a readable server log, and Aurora offers neither - so on a
           managed target they can only ever record a non-fatal skip, and at a five-minute cadence that
           is roughly 900 skip rows per target per day saying the same thing.

           Hourly costs nothing for the two counter readers still here: pg_stat_kcache and pg_qualstats are
           cumulative COUNTERS, so a longer interval loses no events - it only widens the window each delta
           covers. (pg_wait_sampling_profile was the third until #3604 gave that collector a sampled arm and
           its own five-minute entry below.) That is the opposite of a sampled collector like pg_blocking, where
           the cadence IS the resolution and stretching it genuinely loses sightings.

           pg_plan_capture is the fourth and it is neither. It reads a LOG, and "append-only" is not the
           property that matters - the property that matters is how much of it a read can see. Its two
           transports fail in opposite directions at this cadence, and one schedule number serves both:

             - Aurora and RDS reach the table through the log API, which is consume-once and keeps a resume
               marker per (instance, file). An hour there batches more text per call and loses nothing,
               which is the case this 60 was chosen for.
             - A self-hosted target is read with pg_read_file as a fixed 4 MB tail with NO marker, so an
               hour holds only the last 4 MB whatever was written before it - about 1.2 KB/s before the
               window stops covering the interval. That is a low bar; a server doing nothing but logging
               connections can clear it. Plans past it are not re-read later, they are never read, and
               that reads downstream as a target with no slow queries.

           Growing the tail does not fix it and is not the pending change: #2565 measured 772 MB of log in
           twenty seconds at capture-everything, so no fixed number bounds the worst case - it only moves
           the threshold. What is missing is that the collector cannot SAY it happened, and it already
           selects the file's size, so a stored previous size would make the skipped span a measurement
           instead of an absence. Until then a self-hosted operator lowers this per server. */
        /* #3604: FIVE MINUTES, split off the hourly trio above. Both halves of the hourly argument stopped
           applying to this collector when it grew its sampler arm. The skip-row half: it runs on every PostgreSQL
           target, Aurora included (#12055), and takes the sampler arm wherever the extension is absent or
           cannot load, so it records EXTENSION_MISSING on no target at all.
           The loses-nothing half is true of the extension arm's cumulative counters but false of the sampler
           arm, whose window is thirty one-second snapshots per cycle - there the cadence IS the duty cycle
           (30 s in 300 s, 10%), and an hour would make it 0.8%. Five minutes rather than one for two reasons
           the file already states elsewhere: a 30 s single run is half the 60,000 ms body budget
           SweepPressureClassifier sums single-run costs against, so it must run DETACHED from the sequential
           body (DarlingWorker, beside query_store and plan_correction), and SweepBodyDetachPolicyTests pins
           that nothing detached sits on the one-minute tier. The extension arm pays 12x the rows it did
           hourly (at most 500 per cycle, cumulative) for deltas twelve times finer. */
        ["pg_wait_sampling"] = new(5, 30),
        ["pg_kernel_stats"] = new(60, 30),
        ["pg_predicate_stats"] = new(60, 30),
        ["pg_plan_capture"] = new(60, 14),
        ["pg_extension_availability"] = new(1440, 365),
        /* #2544 lock state. PER-MINUTE and 30 days, matching pg_blocking - this is a SAMPLE of instantaneous
           state, not a counter, so the cadence IS the resolution. A lock queue that forms and clears inside
           five minutes is the interesting one, and an hourly grain would miss it entirely while reporting
           the server as quiet. Row count is bounded by CONTENTION rather than by concurrency, because the
           snapshot aggregates by (database, locktype, mode, granted, relation) - an idle server produces a
           handful of rows. */
        ["pg_lock_stats"] = new(1, 30),
        /* #2543 column statistics. DAILY and a year, because these change only when ANALYZE runs - which is
           autovacuum's cadence, not a minute's - and the question they answer is asked retrospectively:
           "n_distinct on this column moved on the day the plan changed" needs a year of history and gains
           nothing from a finer grain. This is also the widest per-row fan-out here (columns x tables x
           databases), which the 128-page floor in the query bounds. */
        ["pg_column_stats"] = new(1440, 365),
        /* #2544 replication connections. PER-MINUTE and 30 days, matching the slot collector it sits beside.
           This is instantaneous state, so the cadence IS the resolution - a standby that drifts away and
           catches up inside five minutes is a different and more worrying animal than one steadily behind,
           and only a fine grain tells them apart. Row count is the number of connected standbys, so single
           digits on any real topology. */
        ["pg_replication_stats"] = new(1, 30),
        /* #12099: the standby's own side of replication, on the cadence of pg_replication_stats. One row per cycle on a replica. */
        ["pg_standby_stats"] = new(1, 30),
        /* #12136: the SLRU caches, five minutes is enough for a share over a window of hours. */
        ["pg_slru_stats"] = new(5, 30),
        /* #2544 buffer pool contents. HOURLY, for two reasons that point the same way. The full
           pg_buffercache view is a scan of every buffer - measured at 6.1 ms for a 512 MB pool, which scales
           linearly to roughly 780 ms at 64 GB of shared_buffers - so it is affordable hourly and not per
           minute. And a server WITHOUT the pg_buffercache extension records an ObjectMissing outcome every
           cycle, which at a minute grain would be thousands of rows a day of noise on a fleet that mostly
           lacks it. What is resident in the pool is slow-moving enough that an hour is the right resolution
           anyway. */
        ["pg_buffer_usage"] = new(60, 30),
        /* #2561 index bloat. DAILY and 90 days, matching pg_index_usage_stats deliberately - the two answer
           halves of one question (is this index earning its keep, and is it wasting space doing it) and a
           read that joins them wants both grains to line up. Daily is also all the question needs: since #3234
           the collector estimates from pg_stats and the catalog and reads no index pages (it no longer calls
           pgstatindex), so one run is cheap, but bloat accumulates over days and a finer grain would pay
           repeatedly for an answer that had not moved. */
        ["pg_index_bloat"] = new(1440, 90),
        /* #12052 sequence headroom. DAILY and 90 days: a sequence moves slowly, and the days-to-exhaustion estimate compares two daily values, so a quarter of days is the history it reads. */
        ["pg_sequence_capacity"] = new(1440, 90),
        /* #12103 pg_cron job outcomes. Every 5 minutes, 30 days: a failed nightly job is read the next morning, and a run row is small. */
        ["pg_cron_job_runs"] = new(5, 30),
        /* #12137 duplicate indexes and foreign keys without an index. DAILY, like pg_sequence_capacity: both change only with DDL, the read takes the newest run, and one run per database per day is one catalog read per connection. 30 days keeps a month of runs to show when a finding appeared. */
        ["pg_index_gaps"] = new(1440, 30),
        /* #12101 logical replication subscribers. FIVE MINUTES and 90 days, the cadence of pg_replication_stats: a dead apply worker or a run of apply errors is worth minutes, not a day, and a few rows a run is nothing to store. */
        ["pg_subscription_stats"] = new(5, 90),
        /* #12133 the relations that hold the wraparound floor. HOURLY and 30 days: the oldest relation changes at the pace autovacuum freezes, not by the minute, and a few rows per database an hour is nothing to store. The server-level pg_wraparound_stats keeps its own finer cadence for the alert. */
        ["pg_wraparound_tables"] = new(60, 30),
        /* #12100 host CPU, memory, load and free disk through system_stats. FIVE MINUTES: the CPU figure is a sample of a fraction of a second, so a coarser cadence would miss a spike, and the extension's CPU read sleeps about 150 ms. One row per server per cycle. THIRTY DAYS of retention, the same as the other five-minute plain tables. */
        ["pg_host_stats"] = new(5, 30),
        /* #2719 instance CPU. FIVE MINUTES, deliberately looser than the 1-minute cadence the SQL Server
           ring-buffer route uses for cpu_utilization. That route reads a local DMV for free; this one is an
           outbound AWS Performance Insights API call per server per cycle, and a fleet of ~50 Aurora
           instances at 1-minute cadence is 72,000 GetResourceMetrics calls a day for a signal a High CPU
           alert does not need sub-minute resolution to catch. Each call still asks PI for the last several
           1-minute data points (mirroring the ring buffer's own TOP(60) resilience), so a missed cycle is
           backfilled rather than lost. 30-day retention matches cpu_utilization. */
        ["pg_cpu_utilization"] = new(5, 30),
        /* #3691 (V136) per-database size. HOURLY: a database's size moves in checkpoint- and
           autovacuum-sized steps, and the questions the series answers ("how fast is it growing", "when
           does it cross the volume") are rates over days, not minutes. A YEAR of retention — the existing
           365-day tier, beside job_history and the PostgreSQL configuration snapshots — because
           "how has this grown since last year" is what a size series is for, and the row cost is trivial:
           ~50 clusters × ~5 databases × 24 rows a day is ~6,000 rows a day fleet-wide, a rounding error
           beside any per-minute family. One read of a shared catalog per cycle, no per-database fan-out. */
        ["pg_database_size_stats"] = new(60, 365),
        /* #12056 control-plane events. FIFTEEN MINUTES, because one outbound DescribeEvents call per server per cycle is the whole cost and a
           failover or restart needs a timeline entry within the quarter hour, not within the minute. A cycle asks for what is new since the
           newest stored event, so a missed cycle is backfilled (the reader caps the window at one day). A YEAR of retention beside the
           PostgreSQL configuration snapshots: an instance reports a handful of events a day, and "when did it last fail over" is asked
           months later. */
        /* #12055 Performance Insights load by statement and wait event. FIVE MINUTES like pg_cpu_utilization, which reads the same service: Performance Insights samples every
           second, so one DescribeDimensionKeys call per cycle covers the whole window and a missed cycle is backfilled (the window reaches back at most fifteen minutes).
           FOURTEEN DAYS: up to 25 statements by a few wait events each is a few hundred rows a cycle, so a short window is a trend and not a record. */
        ["pg_wait_insights"] = new(5, 14),
        ["pg_instance_events"] = new(15, 365),
        /* #12056 CloudWatch instance signals. FIVE MINUTES, because RDS publishes most of these metrics at a one or five minute period and a
           local disk filling is a minutes-scale event, and one GetMetricData call per server per cycle is the whole cost. THIRTY DAYS of
           retention: a signal is read as the newest value, and the table holds a handful of rows per cycle, so the history is a short
           trend rather than a record. */
        ["pg_instance_metrics"] = new(5, 30),
        /* #12056 cluster shape and pending maintenance. FIFTEEN MINUTES: the members come from the answer the endpoint check already holds (up to an hour
           old, so each row carries the time AWS was asked) and one DescribePendingMaintenanceActions call per server per cycle is the whole new cost. A
           snapshot is a handful of rows and a reboot or an apply date is a day-scale matter. THIRTY DAYS of retention: the read takes the newest snapshot. */
        ["pg_instance_cluster"] = new(15, 30),
        /* #12096, #12097 WAL archiving and the disk PostgreSQL itself uses (pg_wal, temp files, the log directory, tablespaces). FIVE MINUTES: a failing archive_command
           or a stuck slot fills pg_wal in minutes to hours, and the alert compares the archiver's failed count between two snapshots. One row per server per cycle. THIRTY
           DAYS of retention: the growth fact reads a day and the read shows a short trend. */
        ["pg_disk_usage"] = new(5, 30),
        /* #12132 the autovacuum workers running now and how far each has got. ONE MINUTE, the autovacuum naptime and the cadence of pg_session_states: a worker that stays on one
           table for hours shows as the same pid and relation in every sample, and a shorter run still shows when it overlaps a sample. A few rows per server per cycle. THIRTY DAYS
           of retention: the facts read a day and the read shows the last samples. */
        ["pg_autovacuum_workers"] = new(1, 30),
    };

    /// <summary>
    /// The cadence a collector actually runs at: the per-server override, else the fleet-wide one, else the
    /// <see cref="All"/> default. An override that cannot be honoured falls through to the next level rather
    /// than drive the schedule — a negative frequency, or a delta-family cadence past
    /// <see cref="CollectorDeltaCalculator.MaxDeltaFrequencyMinutes"/> (#3532: past the gap policy every cycle
    /// re-baselines and stores a zero delta forever). 0 is honoured: on-load only.
    ///
    /// <para>One rule for two consumers that must agree (#3896): Darling's scheduler resolves the cadence it
    /// RUNS a collector at through this, and the analysis pass resolves the cadence it BOUNDS that collector's
    /// latest-value reads by through it. A pass that read a cadence the scheduler did not honour would bound
    /// a daily collector's reads to a day and lose its facts every other pass.</para>
    /// </summary>
    public static int ResolveFrequencyMinutes(string collectorName, int? perServerOverride, int? fleetOverride) =>
        HonouredFrequency(collectorName, perServerOverride)
        ?? HonouredFrequency(collectorName, fleetOverride)
        ?? All[collectorName].FrequencyMinutes;

    /// <summary>
    /// #11009: <see cref="ResolveFrequencyMinutes(string, int?, int?)"/> for a collector that may carry a run time of day.
    /// <c>server_config</c> was on-load (0, so daily) until #11009 made it hourly, and a row that set only a run time of day
    /// ran it once a day at that time. Hourly would refuse that time (a run time needs a whole number of days), so a
    /// <c>server_config</c> row that sets a run time and no frequency at either level still resolves to 0, as before.
    /// A row with an explicit frequency, and every other collector, resolves as <see cref="ResolveFrequencyMinutes(string, int?, int?)"/>.
    /// </summary>
    /// <param name="runAtSet">The run time layered for this server is a time of day (see <see cref="HasLayeredRunAt"/>).</param>
    public static int ResolveFrequencyMinutes(string collectorName, int? perServerOverride, int? fleetOverride, bool runAtSet) =>
        runAtSet
            && string.Equals(collectorName, "server_config", StringComparison.OrdinalIgnoreCase)
            && HonouredFrequency(collectorName, perServerOverride) is null
            && HonouredFrequency(collectorName, fleetOverride) is null
        ? 0
        : ResolveFrequencyMinutes(collectorName, perServerOverride, fleetOverride);

    /// <summary>
    /// #11009: <see cref="ResolveFrequencyMinutes(string, int?, int?, bool)"/> over two picked schedule rows, reading the layered
    /// run time from the rows themselves. The one place the service's scheduler and every interval read resolve the cadence of
    /// a collector that may have a run time.
    /// </summary>
    public static int ResolveScheduledFrequencyMinutes(string collectorName, IScheduleFrequencyOverride? perServer, IScheduleFrequencyOverride? fleet) =>
        ResolveFrequencyMinutes(
            collectorName, perServer?.FrequencyMinutes, fleet?.FrequencyMinutes, HasLayeredRunAt(perServer?.RunAtMinute, fleet?.RunAtMinute));

    /// <summary>
    /// #11009: true when the run time layered for a server is a time of day: the server's own when it holds a valid value (0 to
    /// 1439, or -1 for "no fixed time", which stops the fleet's), else the fleet's. A value outside that range counts as not set,
    /// as the service's schedule resolution reads it.
    /// </summary>
    public static bool HasLayeredRunAt(int? perServerRunAtMinute, int? fleetRunAtMinute) =>
        perServerRunAtMinute is >= -1 and <= 1439
            ? perServerRunAtMinute >= 0
            : fleetRunAtMinute is >= 0 and <= 1439;

    private static int? HonouredFrequency(string collectorName, int? minutes) =>
        minutes is int v
            && v >= 0
            && !(CollectorDeltaCalculator.IsDeltaFamily(collectorName) && v > CollectorDeltaCalculator.MaxDeltaFrequencyMinutes)
        ? Math.Min(v, MaxFrequencyMinutes)
        : null;

    /// <summary>
    /// #4999: picks the override rows that apply to one collector on one server: the row for that server and the
    /// fleet-wide one (<see cref="IScheduleFrequencyOverride.ServerId"/> null), matched on the collector name without
    /// regard to case, as the store's schedule table is. A row for another server never applies, and when a level has
    /// more than one row for the collector the last one wins. This is the ONE place the rows are picked: the worker's
    /// <c>StoreConfigProvider.ResolveSchedule</c> picks its per-server and fleet rows through it, and so does every
    /// collection-health surface, so none of them can pick a different row.
    /// </summary>
    /// <param name="collectorName">The collector.</param>
    /// <param name="serverId">The server the cadence is wanted for, or null for no server: only the fleet-wide row applies.</param>
    /// <param name="overrides">The override rows to pick from, or null for none.</param>
    public static (T? PerServer, T? Fleet) SelectScheduleOverrides<T>(string collectorName, int? serverId, IEnumerable<T>? overrides)
        where T : class, IScheduleFrequencyOverride
    {
        T? perServer = null;
        T? fleet = null;
        if (overrides is not null)
        {
            foreach (var o in overrides)
            {
                if (!string.Equals(o.CollectorName, collectorName, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (o.ServerId is null)
                {
                    fleet = o;
                }
                else if (o.ServerId == serverId)
                {
                    perServer = o;
                }
            }
        }

        return (perServer, fleet);
    }

    /// <summary>
    /// #4999: the interval, in minutes, a collector is scheduled at on one server, which is the interval every
    /// collection-health surface judges it against: the per-server override, else the fleet-wide one, else the shipped
    /// default (<see cref="ResolveFrequencyMinutes"/>, with an override that cannot be honoured falling through),
    /// then <see cref="EffectiveRecurringIntervalMinutes"/>, so an on-load collector reads as its daily recapture
    /// exactly as the worker's dispatch schedules it. Null for a name the catalog does not know, which has no
    /// shipped interval to fall back to and keeps the classifier's floor thresholds.
    /// <para>It lives here, in the project the service and the viewer both reference, because the viewer cannot
    /// reach the service's <c>StoreConfigProvider</c>. The service's own resolution is the same two steps over the same
    /// picked rows (<see cref="SelectScheduleOverrides{T}"/>, <see cref="ResolveFrequencyMinutes"/>).</para>
    /// </summary>
    /// <param name="collectorName">The collector.</param>
    /// <param name="serverId">The server the cadence is wanted for, or null for no server: only the fleet-wide row applies.</param>
    /// <param name="overrides">The override rows to resolve from, or null for none.</param>
    public static int? ResolveEffectiveIntervalMinutes<T>(string collectorName, int? serverId, IEnumerable<T>? overrides)
        where T : class, IScheduleFrequencyOverride
    {
        if (!All.ContainsKey(collectorName))
        {
            return null;
        }

        var (perServer, fleet) = SelectScheduleOverrides(collectorName, serverId, overrides);
        return EffectiveRecurringIntervalMinutes(ResolveScheduledFrequencyMinutes(collectorName, perServer, fleet));
    }

    /// <summary>
    /// #3929/#3930 (Erik, ruled 2026-09-23): an on-load collector (<see cref="ResolveFrequencyMinutes"/> = 0 -
    /// server_config, database_config, database_scoped_config, trace_flags, server_properties) captures on
    /// every connect, but nothing re-ran it on a long, healthy connection. A server connected 30+ days lost its
    /// config snapshot to retention entirely (#3930), and a state that clears — a trace flag turned off — had
    /// no later row to overwrite the stale ON one until the next reconnect (#3929). Both SKUs now ALSO re-run
    /// every on-load collector on this cadence, in addition to on connect.
    /// </summary>
    public const int OnLoadRecaptureMinutes = 1440;

    /// <summary>
    /// #9270: a <c>database_config</c> capture that holds a database in a transitional state (RESTORING, RECOVERING or
    /// RECOVERY_PENDING, the minutes after a restart or failover) is taken again after this many minutes, not after
    /// <see cref="OnLoadRecaptureMinutes"/>, so a database that has since come back is captured settled within minutes.
    /// Defined in <see cref="TransitionalDatabaseRuns"/>, beside <see cref="TransitionalDatabaseRuns.StuckAfter"/> that the change diff uses.
    /// </summary>
    public const int TransitionalRecaptureMinutes = TransitionalDatabaseRuns.RecaptureMinutes;

    /// <summary>
    /// #9270: how many times in a row a transitional <c>database_config</c> capture is retaken after
    /// <see cref="TransitionalRecaptureMinutes"/>. After that the collector keeps its normal interval, so a database that stays
    /// restoring for good (a log-shipping standby) does not hold a recapture every ten minutes.
    /// </summary>
    public const int MaxTransitionalRecaptures = TransitionalDatabaseRuns.MaxRecaptures;

    /// <summary>
    /// How far back the newest CPU reading may be and still count as current (#7196, #3267), in minutes. One value for
    /// both SKUs: Darling's fleet card, Overview card, <c>get_server_summary</c> and PostgreSQL CPU alert read, and
    /// Lite's Overview card and <c>get_server_summary</c>. A SQL Server reading is current when newer than the larger of
    /// this and twice its collector's own interval, so a collector scheduled slower than this is not read as stopped.
    /// </summary>
    public const int CpuReadingFreshnessFloorMinutes = 15;

    /// <summary>
    /// The one place "on-load" (frequency 0) becomes a concrete periodic interval (#3929/#3930):
    /// <paramref name="frequencyMinutes"/> itself, or <see cref="OnLoadRecaptureMinutes"/> when it resolved to
    /// 0. Both Darling's worker (the connect seed, the reload recompute, and the due-collector sweep) and
    /// Lite's <c>ScheduleManager</c> call this instead of special-casing the five on-load collectors by name,
    /// so an operator's own override (any frequency &gt; 0) still wins — this only substitutes for the
    /// unscheduled "0" default, never an explicit choice. The analysis pass uses it too, to bound the
    /// TRACE_FLAGS read the same way (see <c>PgLatestValueBounds</c> / Lite's <c>LatestValueBounds</c>).
    /// </summary>
    public static int EffectiveRecurringIntervalMinutes(int frequencyMinutes) =>
        frequencyMinutes == 0 ? OnLoadRecaptureMinutes : Math.Min(frequencyMinutes, MaxFrequencyMinutes);

    /// <summary>The two collectors that sample blocking: the blocked-process-report read and the DMV blocking snapshot.</summary>
    public static readonly IReadOnlyList<string> BlockingCollectors = new[] { "dmv_blocking_snapshot", "blocked_process_report" };

    /// <summary>
    /// How often, in minutes, a server's blocking collectors sample: the slower of the two EFFECTIVE schedules.
    /// <paramref name="resolvedFrequencyMinutes"/> answers a collector's resolved frequency (an operator's
    /// override applied, or the shipped default). The BLOCKING_CHAIN fact's "still open at the window end" test is
    /// measured in this; the stamped value and the unstamped fallback both come through here, so they cannot differ.
    /// </summary>
    public static int EffectiveBlockingIntervalMinutes(Func<string, int> resolvedFrequencyMinutes) =>
        BlockingCollectors.Max(name => EffectiveRecurringIntervalMinutes(resolvedFrequencyMinutes(name)));

    /// <summary>The blocking collectors' interval with no override on either: what the fact uses before a pass stamps one.</summary>
    public static int DefaultBlockingIntervalMinutes =>
        EffectiveBlockingIntervalMinutes(name => All[name].FrequencyMinutes);

    /// <summary>The longest frequency a collector's schedule accepts, in minutes: one year (#6227). A stored value above it (a row
    /// written another way, or before the cap) is read as this, because a longer one overflows the time arithmetic the analysis
    /// look-backs and the retention floors do with it. No shipped default comes near it (the longest is a day).</summary>
    public const int MaxFrequencyMinutes = 525_600;

    /// <summary>The longest retention a collector's schedule accepts, in days: ten years (#6227). A stored value above it is read as
    /// this, because a longer one makes the purge cutoff (now minus the days) fall before the earliest date a timestamp can hold.
    /// The longest shipped default is a year.</summary>
    public const int MaxRetentionDays = 3650;
}
