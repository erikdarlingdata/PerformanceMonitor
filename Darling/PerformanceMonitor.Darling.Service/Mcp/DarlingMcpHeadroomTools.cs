/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10524 (PerfCast v1, #10523): <c>get_headroom_projection</c>, how much CPU headroom a server has over the lookahead. A STORED read
/// of one server's minute CPU, CPU counts and hourly Batch Requests/sec through <see cref="DarlingHeadroomReader"/>, projected by the
/// pure <see cref="CpuHeadroomEngine"/>. The storage section (#10525) reads each data file's daily size history through <see cref="DarlingPerfCastStorageReader"/>
/// and projects it with <see cref="StorageHeadroomProjection"/>. The limits section (#10526) is <see cref="DarlingMcpHeadroomLimits"/>'s.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpHeadroomTools
{
    /// <summary>The longest lookback in days, and the default: the raw minute CPU the store keeps.</summary>
    internal const int MaxLookbackDays = CpuHeadroomEngine.MaxLookbackDays;

    /// <summary>The longest lookahead in days, and the default.</summary>
    internal const int MaxLookaheadDays = CpuHeadroomEngine.MaxLookaheadDays;

    /// <summary>The highest queries multiplier a caller may ask for. The engine applies at most what the server offers.</summary>
    internal const double MaxQueriesMultiplier = CpuHeadroomEngine.MaxQueriesMultiplier;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    private static string Snake(string name) => JsonNamingPolicy.SnakeCaseLower.ConvertName(name);

    /// <summary>#11073: <see cref="CpuHeadroomEngine.ShownMultiplier"/> as the tenants sentences write it, with at least two decimals
    /// (1.50, 0.004).</summary>
    internal static string ShownMultiplierText(double multiplier) =>
        CpuHeadroomEngine.ShownMultiplierText(multiplier, 2);

    /// <summary>A headroom state as the answers spell it, e.g. reached_at_today.</summary>
    internal static string StateWord(PerfCastHeadroomState state) => Snake(state.ToString());

    /// <summary>The CPU headroom as <c>get_headroom_projection</c> answers it in cpu.headroom, and <c>save_perfcast_projection</c> with it.</summary>
    internal static object HeadroomNode(PerfCastHeadroom headroom) => new
    {
        state = StateWord(headroom.State),
        growth_unit = headroom.GrowthUnit,
        reached_at_multiplier = headroom.ReachedAtMultiplier,
        highest_multiplier_offered = headroom.HighestMultiplierOffered,
        reached_at_utc = Format(headroom.ReachedAtUtc),
        sentence = headroom.Sentence,
    };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_headroom_projection"), Description(
        "PerfCast's projection read of CPU, storage, SQL Server limit and maintenance window headroom over the coming weeks: the hourly CPU projection with its band, the CPU limit, and the queries multiplier at which the projected weekly peak reaches it, each data file's projected used size against its first limit, nearest first, the SQL Server and edition limits (worker threads, file and database sizes, cores, memory, identity columns), and the data growth at which each tagged maintenance job stops finishing inside its window. <<GUIDE>> " +
        "A projection, not a forecast of plan changes: it assumes the workload keeps its weekly shape and scales only by the queries multiplier asked. " +
        "Reads cpu_utilization_stats minute samples, cpu_scheduler_stats CPU counts and perfmon_stats hourly Batch Requests/sec over lookback_days ending at as_of, never a monitored server. " +
        "An hour counts at 30 or more distinct sampled minutes, each placed by sample_time_utc (collection time on older rows), so a ring-buffer catch-up lands in the hours it sampled and Azure SQL Database 15 second rows count once per minute. Only rows collected before as_of are read (load from collections inside the window too), so an as_of replay reads no row collected later. A window off the hour has partial first and last hours of its own minutes only, counted alike. Each hour's CPU percent becomes cores used at that hour's CPU count (the last sampled before it ends, else the first), shown as a percent of today's (the last sampled before as_of, so a change after the last counted hour still sets it). Count changes are applied, listed in cpu.cpu_count_changes and stated in cpu.cpu_count_sentence, never read as workload changes. " +
        "The CPU count is the stored cpu_count, one per collection, except on an Azure SQL Database, where it is its service objective's vcore_count (the stored cpu_count counts its schedulers, overstating the box), a DTU objective or elastic pool has none, so CPU percent is used as sampled, and the server_properties captures are the count samples: a vCore scale is a count change whenever captured, and a newest capture naming no vCores (DTU or an elastic pool) applies none. Elsewhere, with no cpu_scheduler_stats row in the window, the server_properties cpu_count captures are the samples. cpu.cpu_count_source says which: cpu_count, vcore_count, server_properties, or null. " +
        "Each hour of the week's 95th percentile and mean are that hour's medians over the lookback weeks, falling back to the hour of the day, then every hour. No trend line: a trend needs 8 weeks and this read uses at most 4. " +
        "The band is around the hourly 95th percentile: each lookback week is predicted from the others, the residuals' 10th and 90th percentiles give the 80% band and the 2.5th and 97.5th the 95% band, widened for week k ahead of n lookback weeks by the square root of 1 + k/n, a starting rule. cpu.guardrail trips when 3 or more of the last 5 cpu_p95 hours checked, as known at as_of (checks written by then of hours ended by then), over the server's saved projections with a decision and a measured band (each hour once, missed when any check of it missed), fell outside their 80% band by more than perfCast.guardrailToleranceCpuPoints (default 2), judged from actual and saved band at the tolerance in force now (a zero-width measured band can miss). Tripped, guardrail.tripped and low_confidence are true and the hours carry only the 95% band (lower_80 and upper_80 null, as guardrail.band_shown says), or none when cpu.band_measured is false (band_shown none, its sentence saying so). Under 5 checks it is not tripped, its sentence giving the count. It never hides the projection. Under 2 lookback weeks, under 14 days of 12 or more used hours, or used hours in under 20 of the 24 hours of the day give no band: cpu.band_measured false, band fields null, low confidence. History whose last counted hour ends over 1 day before as_of (a stopped collector) is low confidence too, the stale_history assumption naming the gap. Hours of the week and of the day, and days, are the server's local clock when its UTC offset was captured, else UTC, where a daylight saving change in the lookback can flatten a daily peak by up to half its height (the utc_hours assumption). On the local clock each hour takes the offset in effect at it, so a daylight saving change keeps a daily peak in its local hour (the local_hours assumption counts the hours on each clock source when only some fall under a capture whose time zone resolves, and names any projected hour under an older capture on the other source). Hours are whole UTC hours, so after a part-hour offset change (a 30-minute daylight saving) each hour on one side spans two local hours and a local peak can split (the part_hour_offset_change assumption). " +
        "A level step is a window of 5 or more days, after 5 or more baseline days, whose weekday-adjusted daily level differs from the rest by at least 5 points and 25% of the rest's level, with no CPU count change within a day of its edges. By default every week is used and an unresolved step makes the answer low confidence, keeping its hours. level_shift since_step refits from the step's start (its end once it has ended), exclude leaves its window out, and keep_both uses every week and widens the band to cover both levels. " +
        "The queries multiplier is checked per server on hours with both CPU and Batch Requests/sec (at least 24): CPU fitted against load on the quieter 80% of hours by load must predict the busiest 20% within 1.5 times its in-sample error (floored at 0.25 points). A failing server is not offered it, the answer saying why, a passing one up to its highest hourly load over its typical weekly peak load (the measured_load_only assumption), no hour projected past it, a higher ask clamped to it (an assumption says so). The hourly mean moves along that fit, the hourly 95th percentile along its own fit against load, or the larger slope of the two when its own fit fails the same check (the queries_multiplier assumption). multiplier_check carries slope (the mean's), p95_slope (moving the 95th percentile, its band and headroom), p95_fit_holds, p95_fit_failure (slope, busiest_hours or both: the part that failed, null when it holds or was not checked), and in_sample_fit_error_points and busy_hour_fit_error_points (the fit's mean miss in CPU points on each set). With p95_fit_holds false the 95th percentile, band and peak move by p95_slope above 1x and stay at today's below it (drop not known), with no reach with growth, its date or quiet answer past today's queries (a quiet answer then needs no multiplier over 1x applied), and the sentence says why. Where the mean's line crosses the 95th percentile's at a multiplier, the mean is held at it, and an hour whose own mean is over its 95th percentile keeps it. Load hours whose collections carry no sample interval are skipped and those with no finite Batch Requests/sec left out, each counted in an assumption (non_finite_load_hours for the second). " +
        "The limit is 80% of today's CPUs. With lookahead_days under 7, the peak, state, reached_at_multiplier, reached_at_utc and quiet answer are judged on the days asked only, the sentence naming the peak within them, not a weekly peak. reached_at_today: the projected weekly peak at today's queries is at or over the limit (the only state with reached_at_multiplier 1.0), reached_at_utc its first such hour. reached_with_growth: the peak reaches the limit at reached_at_multiplier (1.01 or more), within what the server offers, reached_at_utc the first hour over the limit at the multiplier applied, null while that is under reached_at_multiplier. cpu.headroom.state, reached_at_utc and the sentence agree, judged on the same unrounded projection, and not_reached and quiet carry no date. The sentence gives the date as MM-dd HH:mm UTC and any peak at the multiplier applied, as projected_weekly_peak_percent is. A quiet server (outer band under half the limit at every multiplier offered) gets one plain sentence and no hours, but never on a low confidence answer or with cpu.guardrail tripped. " +
        "today_use_percent is the highest hourly 95th percentile of the counted hours in the 24 hours before as_of, null with an assumption when there are none. " +
        "cpu.days lists each projected day's peak hour in date order, days cut at the server's local midnight. days, then hours, are one sequence cut to the response budget: cpu.days_total and cpu.hours_total count them, and when truncated is true next_offset and budget_note give the call that reads the rest. A page past offset 0 holds only that sequence, the paging fields, note, sections_note and cpu's state, band_measured, low_confidence, today_cpu_count and guardrail tripped and band_shown: every other section is on offset 0. " +
        "storage projects each data file over lookahead_days from 60 days of database_size_stats rows ending at as_of, one sample per UTC day (the last with a used size), along least-squares lines over the last 14 and 60 days. The projection (projected_used_mb) starts at the latest used size and follows the 14-day slope, held at 0 MB like the fitted value (fitted_used_mb), which its 80% and 95% bands center on: the 14-day line's prediction interval (t quantile at n - 2 degrees of freedom times the residual standard error, widened with days ahead). A file's limit is the first reached of its allocated size when it cannot grow (max size 0 or autogrow off), its max size, the 16 TB data file cap (boxed SQL Server only) and its allocated size plus its volume's free space, read from its newest row (a later failed used-space probe included, rows with one stamp ordered by collection), as are file_name and, when that row read the volume's free space, volume. A file with none is left out (no_limit). A date (reached_at_utc on reached_at_today) needs 7 or more samples in the 14-day line and the 60-day fitted line inside the 14-day one's 95% band, or within 1% of the room left, at the day the projection reaches the limit or the lookahead's end, else the state is no_date. A slope under 0.000001 MB a day is not growing. The state is judged at today's data. reached_at_multiplier is the data multiplier (scaling used size and growth together) at which the projection reaches the limit by the lookahead's end, rounded up to the hundredth: at or below 1 on reached_at_today, 1.01 to 1000 on reached_with_growth (reached_at_utc null), null on not_reached (over 1000) and no_date. headroom_multiplier is every file's limit over today's used size, with no growth, rounded to the nearest hundredth (reached_at_multiplier counts the growth and rounds up, so on a file barely growing it can read 0.01 above headroom_multiplier), and a file not growing reaches its limit at the unrounded ratio (500 MB used of a 617 MB limit shows 1.23 and reaches it at 1.234), so it is reached_with_growth up to 1000 and not_reached above. Each file is judged as the only one growing on its volume, so headrooms on one volume must not be summed. storage.files lists every file reaching its limit inside the lookahead, by date, up to 25, else 10: those first, then growing or undatable files by headroom, then files not growing by headroom. storage.low_confidence is the nearest file's, or true when no listed file reaches its limit and any listed file is low confidence. storage.left_out gives each reason's count and first 5 files (fewer for every reason past 6,144 bytes of names, as storage.files_note says, every count kept): log files, tempdb, FILESTREAM, full-text and unknown types, no used size, no sample in the 3 days before as_of (a dropped database), and missing from its own database's latest size collection, read in the same statement as the samples. " +
        "limits reads the newest server_properties row at or before as_of, cpu_scheduler_stats worker threads and memory_stats over the lookback, each database's latest database_size_stats collection in the 7 days before as_of (less any missing from the newest database_states snapshot unless collected after it, and any over 3 days older than the newest of those left), that snapshot for databases per instance (without one the count is a lower bound, with no verdict) and the identity columns get_identity_capacity reads over the same 7 days (with today's exclusions, on an as_of answer too). It checks worker threads against max_workers_count, each file's size against its max size or the engine's file cap, each database's data size (on an Azure SQL Database, against the lower of its own MaxSizeInBytes and its objective's max data size, both read in the same run as its files, the finding naming which bound it. A database whose newest run lacks either gets its objective's row only if the server_properties row was read in it: the whole objective's where the reference table has one, as for every General Purpose and Business Critical Gen5 objective under 24 vCores (serverless too for General Purpose) and DC-series under its largest size, else the most its hardware allows on scale-up. Any other such database on the logical server is named in database_size_other_databases, not checked), the cores, sockets and buffer pool memory the edition or tier can use, databases per instance, and identity columns. Edition, tier and engine caps come from a hand-written reference table, each finding with its source_url and checked_on (none on a file's own max size, max_workers_count or the identity projection), and limits.edition is the edition or tier row matched (null when none is). The cores needed are CPU's projected weekly 95th percentile peak at the multiplier applied, as a share of today's CPU count. Only worker threads and the cores needed move with the multiplier applied, and either one crossed at today's queries too is reached_at_today, its used today's, its sentence giving today's finding, that today's queries already reach the limit, then the finding at the multiplier applied. used null and state no_data mark a file that cannot grow with no used space collected and a file that may be another database's, with limit.value null (ranked after measured files, so the cap of 10 cuts them first), and cores needed, in logical CPUs, above a limit in cores they do not convert to (the store has no logical CPU count, fewer logical CPUs than cores, or no socket and core count). A file with no max size off boxed SQL Server has no file size finding (file_cap_not_applicable). On an Azure SQL Database, state no_date with used kept and crossed false is no verdict: a database size against a service objective read before the database now under that name was created, or read before its files were sized, which the files neither confirm nor replace with one objective of their own that the reference table has a row for, at any size. A database whose files all name another objective with a row is judged against that objective's cap, the finding naming it. The cores needed against an objective read before that create date, or before the files were sized and not confirmed by them, are used null and state no_data, because the need is counted from that objective's vCores. Other findings are reached_at_today (crossed at today's queries, or with no multiplier to move it), reached_with_growth (crossed only at the multiplier applied, reached_at_multiplier) or not_reached, with untested beside the state: true for worker threads, and for a crossing at growth until the CPU check passes with p95_fit_holds true. Files, databases and identity columns list crossed first, then nearest their limit, at most 10, 5 and 5, and findings_total, findings_crossed and findings_note count every finding. database_name narrows those three, not the server limits. limits_status is ok, not_collected (a PostgreSQL target, or an engine edition the reference does not cover), unavailable (no server_properties row with an engine edition at or before as_of) or failed. A worker threads finding's used is the whole count its sentence shows, and cpu.queries_multiplier_applied is shown as the sentences show it, to the hundredth, or to two significant digits for a positive one under 0.005, so applied load never reads as 0. " +
        "maintenance projects the Agent jobs tagged with set_maintenance_job (the tags as stored now) over the CPU section's lookback_days, at today's data, as get_maintenance_jobs does: a run counts by its start, (start, as_of], from job history collected by as_of. Each job has job_name, kind, must_finish_by, status (crosses_window, fits_up_to, past_window_today, not_growing_with_size, weak_fit, no_growth_number, too_few_runs or no_size_spread), crossing_growth, crossing_beyond_measured_size, fitted_runs, r_squared (2 decimals, null with no fit), fit_quality and summary, and the section has assumptions and untested, true until a lab window scores the duration fit. It lists at most 5 jobs (past the window today, then crossing it by lowest growth, then fitting up to 10x, then by name), in at most 5,120 bytes (fewer past that), jobs_total and jobs_note counting the rest. maintenance_status is ok, empty (no job tagged), not_collected (no Agent job history on the engine, as on an Azure SQL Database, tagged or not) or failed (20 s deadline). " +
        "storage and limits together take at most 20,480 bytes, less while a page of one day beside the other sections would pass the reply budget: over their share, the larger drops its file, database or identity column farthest from its limit, one at a time, and once storage lists no file, storage.left_out names one fewer file per reason, down to none, storage.files_note and limits.findings_note counting the rest. Only when both list nothing and the page still passes the reply budget does ceilings list fewer consumers, down to none. " +
        "ceilings says which work is behind a CPU crossing and the most removing it could buy, on the hours cpu.headroom judged (ceilings.crossing_utc is cpu.headroom.reached_at_utc): query_stats CPU by query hash and procedure_stats CPU by database.schema.name in the lookback's UTC hours at the crossing hours of the week (the projection's clock) holding a cpu_utilization_stats sample, the 25 of each kind with the most CPU there by name, the rest of each kind counted. A consumer's share is of its kind's CPU (query CPU holds statements inside procedures). A listed consumer's crossing_utc is the first hour still at or over the limit with its share of each crossing hour removed, a proportional scenario, not a bound, null when it clears (clears true). At most 10 listed (clearing first, then latest crossing, then most CPU), consumers_left_off counting the rest. ceilings.split is SQL Server's and other processes' mean percent of the box in those hours, context only (split.cpu_scope box, or database_quota on Azure SQL Database: of its CPU quota, no other-process CPU), the sentence saying the box is busier than projected when other processes hold 25% or more. ceilings.state is ceilings, nothing_to_recommend (no hour reaches the limit, no store read), consumers_not_collected (no consumer CPU in those hours), consumers_measured_zero (collected, all zero), projection_unavailable, not_collected or failed (15 s deadline), all with the same fields. Over 6,144 bytes the section lists fewer consumers, consumers_note counting each left off, the sentence giving no count. attribution_unknown_hours_of_week counts crossing hours of the week no consumer CPU above zero explains, which no ceiling lowers. Each listed consumer's links names its query hash's findings in the lookback (forced_plan and plan_correction by query_id, spill as QUERY_SPILLS counts one, by query_hash, missing_index its newest plan's top request per database, no DDL), as source, change_class (plan_force, spill query_change, missing_index index), tool and args (on as_of, missing_index: tool_note), at most 3, each source keeping its newest, newest first, links_left_off counting the rest: empty when none is in reach (always for a procedure, links_note naming a shorter spill reach and counting queries with no stored plan), null with links_note on a failed or timed-out read. ranked_lower: listed last, every link's class far_below (class_rank_note). " +
        "resize: the newest CPU count change's before and after, else gap in cores at its queries_multiplier (a best case), or only today_gap at 1x on cannot_be_sized. Never a cost. " +
        "plan_risk is in docs/mcp-server.md. A query's spills is the 8 KB pages spilled (query_stats delta_spills) summed over its spilling rows in the spill reach, not a count of spill events, and executions_in_spill_intervals the executions of those rows. spills_read is false when its read passed its deadline or the spill floor is at or after as_of (no spill row in reach), and a section that would say nothing_flagged says spills_not_read. database_name has the most of a hash's CPU, other_databases the rest with CPU, and with no sample in the hash's newest 100 no plan is judged (plans_missing). " +
        "A problem is a limit crossed or projected to be crossed inside the lookahead at today's queries. CPU raises cpu:crossed on reached_at_today, and each listed data file at or projected to reach its limit raises storage:database:file (its database and logical file name, escaped as mark_perfcast_problem_resolved takes them), unless either name was collected empty. The key holds no date or number, so a problem keeps its key on every read. cpu.problem_key and each file's problem_key name it (null where nothing is raised), and highlighted is false while its mark of resolved is hidden or dismissed_again, true when it came back or has no mark, null with no problem. mark carries mark_id, state (as of as_of, now by default), text (for came_back, marked resolved on MM-DD, still in the data since MM-DD), marked_at, marked_by and the reason's first 80 characters (whole in get_saved_perfcast_projections). With as_of each mark is taken as it stood then, with or without a counted CPU hour: a mark made after as_of is no mark (the problem is highlighted), a sighting or second dismissal after it does not count, and a mark removed since is not shown. When the reasons would make the reply list fewer files, left_out names, limits findings, ceilings consumers or resize's older CPU count changes, or pass its budget, the reasons are left out and marks_note says so. A mark never changes a figure. When the marks read fails or times out every problem is highlighted, mark is null and marks_note says why. The SQL Server limits raise no problem yet. " +
        "tenants_to_add (1 to 10,000) adds that many databases like the server's, and tenant_template names the one they look like, else the median database by the CPU tied to it. tenants_to_add with a queries_multiplier other than 1 is refused, as is a template matching no tenant database. CPU takes the tenants only when the tenant check and CPU's own multiplier check pass, else it stays at today's queries and the tenants_not_applied assumption says why, while storage takes them either way. IO is not projected per tenant. tenants_status is null when tenants_to_add is not asked, else ok, not_collected, empty (no tenant database), unavailable (all workload_group runs denied) or failed, every section at today's queries on the last four. tenant_unit schema adds schemas instead: a schema's CPU is the module CPU procedure stats place in it, CPU is offered only when that is at least 50% of the statement CPU and the check passes, dbo is a tenant unless excluded, and the added size grows the host database's data files (the template's database, else database_name, else the median schema's). For workload_group, attributed_share.user_groups_share_percent is the tenant groups' part. An include matching no unit, or a template the lists leave out, is refused naming both. The tenants section takes at most 6,144 bytes, name lists cut first (names_note). docs/mcp-server.md has the full tenants section. " +
        "Sections stand alone: storage is null with storage_note saying why when there are no file size rows, every database with rows was dropped, or its read fails, limits, maintenance and, when asked, tenants are null with their limits_note, maintenance_note or tenants_note saying why on every status but ok, and the rest still returns. " +
        "Status words: unavailable (no counted CPU hour in the window: no cpu or limits section and maintenance not read, but storage and storage_note still return with their problem keys and marks, cut the same way at 20,480 bytes alone), not_collected (the engine has no such data, as on a PostgreSQL target), failed (a section's read threw or passed its deadline).")]
    public static async Task<string> GetHeadroomProjection(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Database name. Narrows storage to its files and limits to its file, database size and identity column findings. CPU headroom and the maintenance section are server-wide.")] string? database_name = null,
        [Description("Days of history ending at as_of (default and most 28).")] int lookback_days = MaxLookbackDays,
        [Description("Days to project ahead (default and most 28).")] int lookahead_days = MaxLookaheadDays,
        [Description("Queries multiplier (default 1). Applied only on a server whose check passes, and at most the highest it offers.")] double queries_multiplier = 1.0,
        [Description("How a level step is treated: since_step, exclude or keep_both. Omit to use every week and flag low confidence.")] string? level_shift = null,
        [Description("Include every projected hour, not only each day's peak hour. Default false.")] bool include_hours = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Where the page of days, then hours, starts (default 0). A cut answer gives next_offset.")] int offset = 0,
        [Description("Databases to add, like the ones the server has (a whole number, 1 or more). Omit for none. Refused with a queries_multiplier other than 1.")] int? tenants_to_add = null,
        [Description("The database every added tenant looks like. Needs tenants_to_add. Omit for the median database, with the busiest tenth as the band's upper edge. For tenant_unit schema, database.schema, or the schema alone with database_name.")] string? tenant_template = null,
        [Description("What a tenant is: database (default), schema or workload_group (a Resource Governor workload group, CPU only). Needs tenants_to_add.")] string? tenant_unit = null,
        [Description("Comma-separated names or LIKE patterns (% and _, case-insensitive) a tenant or template must match: database, database.schema or workload group names, by tenant_unit. At most 50 entries of 257 characters. Needs tenants_to_add.")] string? tenant_include = null,
        [Description("Comma-separated names or LIKE patterns no tenant or template may match, as tenant_include takes them. At most 50 entries of 257 characters. Needs tenants_to_add.")] string? tenant_exclude = null,
        PerfCastGuardrailSetting? guardrailSetting = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        await ProjectAsync(postgres, server_name, database_name, lookback_days, lookahead_days, queries_multiplier, level_shift, include_hours, as_of, offset,
            tenants_to_add, tenant_template, tenant_unit, tenant_include, tenant_exclude, TimeSpan.FromSeconds(DarlingMcpHeadroomTenants.ReadSeconds), guardrailSetting, logger, cancellationToken);

    /// <summary><c>get_headroom_projection</c>'s answer, with the tenant read's deadline as an argument (#10528) and the tenant unit and
    /// lists as asked (#10539).</summary>
    internal static async Task<string> ProjectAsync(
        NpgsqlDataSource postgres, string? server_name, string? database_name, int lookback_days, int lookahead_days, double queries_multiplier,
        string? level_shift, bool include_hours, string? as_of, int offset, int? tenants_to_add, string? tenant_template,
        string? tenant_unit, string? tenant_include, string? tenant_exclude, TimeSpan tenantReadDeadline,
        PerfCastGuardrailSetting? guardrailSetting, ILogger? logger, CancellationToken cancellationToken)
    {
        if (offset < 0)
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0 or more: where the page of days, then hours, starts.");
        if (tenants_to_add is { } asked && (asked < 1 || asked > TenantGrowthEngine.MaxTenantsToAdd))
            return McpHelpers.Refusal("tenants_to_add", string.Create(CultureInfo.InvariantCulture, $"Invalid tenants_to_add value '{asked}'. Must be a whole number from 1 to {TenantGrowthEngine.MaxTenantsToAdd}."));
        if (tenants_to_add is not null && queries_multiplier != 1.0)
            return McpHelpers.Refusal("tenants_to_add", string.Create(CultureInfo.InvariantCulture, $"tenants_to_add and queries_multiplier ({queries_multiplier:0.##}) cannot be asked together: the tenants set the CPU growth. Ask tenants_to_add with queries_multiplier 1, or queries_multiplier alone."));
        if (!string.IsNullOrWhiteSpace(tenant_template) && tenants_to_add is null)
            return McpHelpers.Refusal("tenant_template", "tenant_template needs tenants_to_add: it names the database the added tenants look like.");
        // #10539: a template is one unit name, as long as a list entry at most (database.schema), and is echoed trimmed.
        tenant_template = string.IsNullOrWhiteSpace(tenant_template) ? null : tenant_template.Trim();
        if (tenant_template is { Length: > TenantGrowthEngine.MaxListEntryLength })
            return McpHelpers.Refusal("tenant_template", string.Create(CultureInfo.InvariantCulture, $"Invalid tenant_template value: it has {tenant_template.Length} characters, and the most it takes is {TenantGrowthEngine.MaxListEntryLength} (database.schema)."));

        // #10539: the tenant unit and the include and exclude lists, each refused without tenants_to_add.
        var unit = TenantUnitKind.Database;
        if (!string.IsNullOrWhiteSpace(tenant_unit))
        {
            var word = tenant_unit.Trim();
            if (string.Equals(word, TenantUnitSchema, StringComparison.OrdinalIgnoreCase))
                unit = TenantUnitKind.Schema;
            else if (string.Equals(word, TenantUnitWorkloadGroup, StringComparison.OrdinalIgnoreCase))
                unit = TenantUnitKind.WorkloadGroup;
            else if (!string.Equals(word, TenantUnitDatabase, StringComparison.OrdinalIgnoreCase))
                return McpHelpers.Refusal("tenant_unit", $"Invalid tenant_unit value '{word}'. Must be {TenantUnitDatabase}, {TenantUnitSchema} or {TenantUnitWorkloadGroup}.");
            if (tenants_to_add is null)
                return McpHelpers.Refusal("tenant_unit", "tenant_unit needs tenants_to_add: it says what the added tenants are.");
        }
        if (!string.IsNullOrWhiteSpace(tenant_include) && tenants_to_add is null)
            return McpHelpers.Refusal("tenant_include", "tenant_include needs tenants_to_add: it limits which units the added tenants look like.");
        if (!string.IsNullOrWhiteSpace(tenant_exclude) && tenants_to_add is null)
            return McpHelpers.Refusal("tenant_exclude", "tenant_exclude needs tenants_to_add: it limits which units the added tenants look like.");
        var include = TenantList("tenant_include", tenant_include);
        if (include.Refusal is { } includeRefusal)
            return includeRefusal;
        var exclude = TenantList("tenant_exclude", tenant_exclude);
        if (exclude.Refusal is { } excludeRefusal)
            return excludeRefusal;
        var tenantAsk = new DarlingMcpHeadroomTenants.TenantAsk(unit, include.Entries, exclude.Entries, database_name);

        /* #11404: the sections and reads that start before the fan-out share this source with the fan-out's sections. Every way out of the
           call, a refusal, the storage-only answer, a tenants refusal or a throw, ends them first (the finally below), so no command of
           theirs runs past the call. The storage read starts with the call when no tenants are asked: with tenants_to_add the database it
           reads depends on the tenants read, so that call reads storage at the fan-out. */
        using var together = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var sources = new SectionSources();
        using var early = new EarlySections(postgres, lookback_days, together, sources, logger, cancellationToken,
            startStorage: tenants_to_add is null, storageDatabaseName: database_name);
        /* #11642: a page past offset 0 carries the CPU days and hours and what places them, so none of the sections that start beside the
           CPU read (the engine kind, plan_risk, storage, resize and the coverage probe) is started for it. */
        bool laterPage = offset > 0;
        try
        {
            var answer = await ComputeAsync(postgres, server_name, lookback_days, lookahead_days, queries_multiplier, level_shift, as_of, NameClash.StoredNameWins, forSave: false, guardrailSetting, cancellationToken, laterPage ? null : early);
            var (computed, refusal) = answer;
            if (computed is null)
                await early.StopAsync();
            if (answer.NoCountedCpuHour is { } noCpu)
                return await StorageOnlyAsync(postgres, noCpu, database_name, lookback_days, lookahead_days, tenants_to_add, tenant_template, tenantAsk, tenantReadDeadline, !string.IsNullOrWhiteSpace(as_of), logger, cancellationToken);
            if (computed is null) return refusal!;

            /* #10528: the tenants, read under their own deadline. CPU takes them only when both the tenant check and the CPU engine's own
               check on the CPU tied to databases pass, else it stays at today's queries with the reason in its assumptions. Storage takes
               them whenever the engine answered. A read that does not finish leaves every section at today's queries. */
            DarlingMcpHeadroomTenants.TenantAnswer? tenants = null;
            DarlingMcpHeadroomTenants.TenantCpuApplied? tenantCpu = null;
            string? tenantCpuNotOffered = null;
            if (tenants_to_add is { } tenantCount)
            {
                tenants = await DarlingMcpHeadroomTenants.ReadAsync(postgres, computed.Server.ServerId, computed.Server.DisplayName, computed.Read, computed.WindowEnd,
                    lookback_days, tenantCount, tenant_template, tenantAsk, tenantReadDeadline, logger, cancellationToken);
                if (tenants.Refusal is { } tenantRefusal)
                    return tenantRefusal;
                if (tenants.Result is { } tenantResult)
                {
                    (tenantCpu, tenantCpuNotOffered) = DarlingMcpHeadroomTenants.ApplyCpu(tenantResult, computed.Request, tenantCount, tenants.Unit);
                    if (tenantCpu is not null)
                        computed = computed with { Projection = tenantCpu.Projection, Request = tenantCpu.Request };
                }
            }

            /* #11642: the tenants read above is kept for a page past offset 0, since the CPU projection takes the tenants it applies, and
               so is the guardrail read, which sets the hours' bands. Every other section is left off the page and not read. */
            if (laterPage)
                return LaterPage(computed, include_hours, offset, database_name, lookback_days, lookahead_days);

            var (resolved, windowEnd, read, projection) = computed;
            /* #11212: the engine kind is the one thing the sections take from the limits read, so it is read first and the limits facts
               read beside the sections. A kind read that fails leaves limits failed and the sections reading the kind themselves.
               #11404: it was started when the server resolved (EarlySections), so it is in by now. */
            var kind = await early.KindAsync(resolved.ServerId);
            var engineKind = kind.Kind;

            /* #11048: the limits facts and the sections need nothing from each other, so they read together, each on its own pooled
               connection, every section under its own deadline, armed when it starts. A section that throws cancels the others and the
               limits read, and every one is awaited before the call returns or throws. A store open a section stops waiting for
               (StoreReadDeadline) is left to its connection Timeout. At most 8 store connections are open at once for one call: one each
               for limits, ceilings, resize, storage and maintenance, and three in plan_risk (its spills, plan and semaphore reads).
               #11404: plan_risk is running by here, started with the call from the hour list, and the resize read, started when the CPU
               hours came in, so the fan-out starts only the sections not yet started (EarlySections.StartPlanRisk and StartResize return
               the running ones). Storage is running too when no tenants were asked, started with the call, and the fan-out only joins
               its read and projects it. */
            var boxed = BoxedSqlServer(read);
            var tenantStorage = tenants?.Result?.Storage;
            var sectionsToken = together.Token;
            var limitsTask = DarlingMcpHeadroomLimits.ReadFactsAsync(kind, postgres, resolved.ServerId, resolved.DisplayName, windowEnd, lookback_days, computed.Request, projection, database_name, logger, sectionsToken);
            // #10677: the ceilings take the engine kind read above, and the CPU counts the projection converted its hours at.
            var ceilingsTask = TogetherAsync(together, sources, "ceilings", () => DarlingMcpHeadroomCeilings.ReadSectionAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, lookback_days, lookahead_days, projection, DarlingMcpHeadroomCeilings.ReadSeconds, logger, sectionsToken, read.EngineEdition, resolved.ServerName,
                engineKind, computed.Request.CpuCounts, replay: !string.IsNullOrWhiteSpace(as_of)));
            /* #10534: the resize section reuses the live projection: nothing the adapter reads is removed by a quiet answer, so a quiet
               server still gets it. A tripped #10531 guardrail, read with the projection, makes it low confidence as it makes the CPU answer.
               #11048: it takes the engine kind read above. #11404: its store read runs on the CPU hours alone and is already running, and
               the section is built here, from the projection and the guardrail, once its read is in. */
            var resizeTask = early.StartResize(resolved, windowEnd);
            early.ReleaseResize(computed.Request, projection, computed.Guardrail?.Tripped == true);
            /* #10535: the plan risks of the top queries by CPU under data growth, read on every answer (quiet servers included) under the
               section's own deadline, with the engine kind read above. #11048: its ranking takes the hours holding a CPU sample over the
               same window, the CPU read's hours. #11404: it needs only those hours, which a statement of their own lists beside the CPU
               hours read, so it is already running. */
            var planRiskTask = early.StartPlanRisk(resolved, windowEnd, read.CpuHours.Select(h => h.HourUtc).ToList());
            /* #10525: the storage section, read after the CPU projection so a storage failure never costs the CPU answer. #11404: with no
               tenants asked its store read is already running, started with the call, and what is left here is the projection over the
               series it read, on the engine edition the CPU read found and with no tenant additions. */
            var storageTask = early.StorageRead is { } storageRead
                ? ProjectStorageAsync(storageRead, resolved.ServerId, lookahead_days, boxed, logger)
                : TogetherAsync(together, sources, "storage", () => StorageProjectAsync(postgres, resolved.ServerId, DarlingMcpHeadroomTenants.StorageDatabaseName(database_name, tenantStorage), windowEnd, lookahead_days, boxed, cpuAnswered: true, logger, sectionsToken,
                    DarlingMcpHeadroomTenants.Addition(tenantStorage), DarlingMcpHeadroomTenants.UpperAddition(tenantStorage),
                    DarlingMcpHeadroomTenants.DatabaseAddition(tenantStorage), DarlingMcpHeadroomTenants.UpperDatabaseAddition(tenantStorage)));
            var maintenanceTask = TogetherAsync(together, sources, "maintenance", () => DarlingMcpHeadroomMaintenance.ReadAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, lookback_days, logger, sectionsToken));
            try
            {
                await AllSectionsAsync(cancellationToken, ceilingsTask, resizeTask, planRiskTask, storageTask, maintenanceTask, limitsTask);
            }
            finally
            {
                // #11137: every section has ended here (AllSectionsAsync waits for each first), so each has added its note.
                sources.NoteLastEnded();
            }
            var limits = await limitsTask;
            var ceilingsSection = await ceilingsTask;
            var ceilingsNode = ceilingsSection.Node;
            var resizeSection = await resizeTask;
            var resizeNode = resizeSection.Node;
            var planRiskSection = await planRiskTask;
            var planRiskNode = planRiskSection.Node;
            var (storageResult, storageNote, storageUpper) = await storageTask;
            var maintenance = await maintenanceTask;

            /* #10531: the guardrail over the server's saved projection checks, read as of the window's end before the projection. Tripped, the
               answer is low confidence, never quiet, and shows its hours with the 95% band only, or with no band when the band was not
               measured, which the guardrail's sentence and band_shown then say (#10653). */
            var guardrail = computed.Guardrail!;
            bool band = projection.BandMeasured;
            var (days, hourNodes) = CpuPageRows(computed, include_hours);

            var orderedFiles = storageResult is null ? [] : OrderedFiles(storageResult);
            // #10942: the tenant assumptions follow the storage projection, which says whether any host file took the added schemas.
            var assumptions = AssumptionsOf(computed)
                .Concat(DarlingMcpHeadroomTenants.CpuAssumptions(tenants, tenantCpu, tenantCpuNotOffered, DarlingMcpHeadroomTenants.AddsStorage(tenantStorage) ? storageResult : null, tenants_to_add ?? 0))
                .Select(a => new { key = a.Key, sentence = a.Sentence }).ToList();
            // storage.applied in the section is true only when the tenants added a size or growth to a projection that was made.
            var tenantsNode = DarlingMcpHeadroomTenants.Node(tenants, tenants_to_add ?? 0, tenant_template, tenantCpu, tenantCpuNotOffered,
                DarlingMcpHeadroomTenants.AddsStorage(tenantStorage) ? storageResult : null, storageUpper);

            /* #10531: the server's marks of the problems this answer raises, joined by key. A mark changes only the highlight: every number
               stays. A marks read that fails or times out leaves every problem highlighted and marks_note says so. Each mark's state is as of
               the answer's anchor (as_of, now by default). #10690: an anchored read takes each mark as it stood at as_of
               (PerfCastProblemMark.AsOf), so a mark made after it is no mark and a sighting or second dismissal after it does not count. The
               read sees only the marks that still exist, so a mark removed after the anchor is not replayed. The storage-only answer does the
               same. */
            var cpuKey = CpuProblemKey(projection);
            var raisedKeys = orderedFiles.Take(ListedFiles(orderedFiles)).Select(StorageProblemKey).Prepend(cpuKey).OfType<string>().ToList();
            var (storedMarks, marksNote) = await ReadMarksAsync(postgres, resolved.ServerId, raisedKeys, logger, cancellationToken);
            var marksNow = windowEnd;
            var marks = string.IsNullOrWhiteSpace(as_of) ? storedMarks : AnchoredMarks(storedMarks, marksNow);
            PerfCastProblemMark? MarkOf(string? key) => key is not null && marks.TryGetValue(key, out var m) ? m : null;
            var cpuMark = MarkOf(cpuKey);
            bool withReasons = true;
            bool reasonsLeftOut = false;
            var storage = StorageSectionOf(storageResult, storageNote, orderedFiles, MarkOf, marksNow, withReasons);
            object? storageNode = null;
            object? limitsNode = null;

            /* days[], then hours[] when include_hours is true, are one sequence cut to the response budget from offset. */
            int daysTotal = days.Count;
            int hoursTotal = hourNodes?.Count ?? 0;
            int first = Math.Min(offset, daysTotal + hoursTotal);
            int left = daysTotal + hoursTotal - first;

            var summary = projection.Summary;
            var headroom = summary.Headroom;
            var check = projection.Multiplier;
            var step = projection.LevelStep;
            string Reply(int n)
            {
                int end = first + n;
                var (dayFrom, dayTo, hourFrom, hourTo) = PageSlice(first, n, daysTotal);
                bool cut = n < left;
                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    database = string.IsNullOrWhiteSpace(database_name) ? null : database_name.Trim(),
                    as_of = Format(windowEnd),
                    lookback_days,
                    lookahead_days,
                    cpu = new
                    {
                        state = Snake(headroom.State.ToString()),
                        sentence = headroom.Sentence,
                        quiet_sentence = guardrail.Tripped ? null : summary.QuietSentence,
                        low_confidence = summary.LowConfidence || guardrail.Tripped,
                        guardrail = DarlingMcpPerfCastGuardrail.Node(guardrail, band),
                        band_measured = band,
                        today_use_percent = summary.TodayUse,
                        today_cpu_count = projection.TodayCpuCount,
                        cpu_count_source = read.CpuCountSource,
                        limit = new { resource = summary.Limit.Resource, value = summary.Limit.Value, unit = summary.Limit.Unit, basis = summary.Limit.Basis },
                        headroom = HeadroomNode(headroom),
                        problem_key = cpuKey,
                        highlighted = cpuKey is null ? (bool?)null : Highlighted(cpuMark, marksNow),
                        mark = ProblemMarkNode(cpuMark, marksNow, withReasons),
                        queries_multiplier_requested = queries_multiplier,
                        // As the sentences show it (ShownMultiplier). The saved projection keeps the unrounded value (#11073).
                        queries_multiplier_applied = CpuHeadroomEngine.ShownMultiplier(projection.QueriesMultiplierApplied),
                        projected_weekly_peak_percent = projection.ProjectedWeeklyPeak,
                        lookback_weeks_used = projection.LookbackWeeksUsed,
                        counted_hours = read.CpuHours.Count(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes),
                        cpu_count_changes = projection.CpuCountChanges.Select(c => new { changed_at_utc = Format(c.ChangedAtUtc), from = c.From, to = c.To }),
                        cpu_count_changes_left_out = projection.CpuCountChangesLeftOut,
                        cpu_count_sentence = projection.CpuCountSentence,
                        level_step = step is null ? null : new
                        {
                            start_utc = Format(step.StartUtc),
                            end_utc = Format(step.EndUtc),
                            level_outside = step.LevelOutside,
                            level_inside = step.LevelInside,
                            treatment = step.Treatment == LevelShiftChoice.Unresolved ? "unresolved" : Snake(step.Treatment.ToString()),
                            sentence = step.Sentence,
                            choices = new[] { "since_step", "exclude", "keep_both" },
                        },
                        multiplier_check = check is null ? null : new
                        {
                            passed = check.Passed,
                            hours = check.Hours,
                            slope = Math.Round(check.Slope, 4),
                            // The slope that moves the projected 95th percentile and headroom, and whether its own fit holds.
                            p95_slope = Math.Round(check.P95Slope, 4),
                            p95_fit_holds = check.P95FitHolds,
                            // The part of that fit's check that failed (#10852): slope, busiest_hours or both, null when it holds or was not run.
                            p95_fit_failure = check.P95FitFailure == P95FitFailure.None ? null : Snake(check.P95FitFailure.ToString()),
                            // The fit's mean miss in CPU points, numbers and never error text.
                            in_sample_fit_error_points = Math.Round(check.InSampleError, 2),
                            busy_hour_fit_error_points = Math.Round(check.BusyHourError, 2),
                            highest_load = Math.Round(check.HighestLoad, 1),
                            highest_multiplier = check.HighestMultiplier,
                            sentence = check.Sentence,
                        },
                        assumptions,
                        days_total = daysTotal,
                        hours_total = include_hours ? hoursTotal : (int?)null,
                        days = days.Skip(dayFrom).Take(dayTo - dayFrom).ToList(),
                        hours = hourNodes?.Skip(hourFrom).Take(hourTo - hourFrom).ToList(),
                    },
                    storage = storageNode,
                    storage_note = storage.Note,
                    marks_note = reasonsLeftOut ? ReasonsLeftOutNote : marksNote,
                    limits_status = limits.Status,
                    limits = limitsNode,
                    limits_note = limits.Note,
                    maintenance_status = maintenance.Status,
                    maintenance = maintenance.Maintenance,
                    maintenance_note = maintenance.Note,
                    ceilings = ceilingsNode,
                    tenants_status = tenants?.Status,
                    tenants = tenantsNode,
                    tenants_note = tenants?.Note,
                    resize = resizeNode,
                    plan_risk = planRiskNode,
                    offset = first,
                    truncated = cut,
                    next_offset = cut ? end : (int?)null,
                    budget_note = cut ? PageCutNote(left, n, end, windowEnd) : null,
                    note = AnswerNote,
                }, McpHelpers.JsonOptions);
            }

            /* The page at offset 0 carries the storage, limits, maintenance, ceilings, resize and plan_risk sections and the CPU node
               without its days (a page past offset 0 carries none of them, #11642). Storage and limits are cut to SectionsBytes together, then, while the page of one day or hour passes the reply budget beside
               the maintenance, ceilings and resize sections as measured, cut again to their bytes less what the page passes (#10686), down
               to no file, database, identity column or left_out name (#10677). Only then does the ceilings section list fewer consumers,
               down to none, and after it the resize section fewer older CPU count changes, down to none (#10534). A page lists fewer days
               before storage and limits list fewer. */
            int sectionsBytes = SectionsBytes;
            int storageShown = storage.Shown;
            int shortest = Math.Min(1, left);
            void FitToReply(int replyBytes)
            {
                sectionsBytes = SectionsBytes;
                ceilingsNode = ceilingsSection.Node;
                resizeNode = resizeSection.Node;
                planRiskNode = planRiskSection.Node;
                (storageNode, limitsNode, storageShown) = FitSections(storage, limits, sectionsBytes);
                for (int over = Encoding.UTF8.GetByteCount(Reply(shortest)) - replyBytes; over > 0;
                     over = Encoding.UTF8.GetByteCount(Reply(shortest)) - replyBytes)
                {
                    int before = Bytes(storageNode) + Bytes(limitsNode);
                    sectionsBytes = before - over;
                    (storageNode, limitsNode, storageShown) = FitSections(storage, limits, sectionsBytes);
                    if (Bytes(storageNode) + Bytes(limitsNode) < before)
                    {
                        continue;
                    }

                    int ceilingsBefore = Bytes(ceilingsNode);
                    if (ceilingsSection.Result is { } ceilingsResult)
                    {
                        ceilingsNode = DarlingMcpHeadroomCeilings.Fitted(ceilingsResult, ceilingsBefore - over, floor: 0);
                        if (Bytes(ceilingsNode) < ceilingsBefore)
                        {
                            continue;
                        }
                    }

                    int resizeBefore = Bytes(resizeNode);
                    if (resizeSection.Result is { } resizeResult)
                    {
                        resizeNode = DarlingMcpHeadroomResizeSection.Fitted(resizeResult, resizeSection.GapAskedAt, resizeBefore - over);
                        if (Bytes(resizeNode) < resizeBefore)
                        {
                            continue;
                        }
                    }

                    /* #10535: plan_risk is cut last, one listed query at a time, down to none. */
                    int planRiskBefore = Bytes(planRiskNode);
                    if (planRiskSection.Result is not { } planRiskResult)
                    {
                        break;
                    }

                    planRiskNode = DarlingMcpHeadroomPlanRisk.Fitted(planRiskResult, planRiskBefore - over);
                    if (Bytes(planRiskNode) >= planRiskBefore)
                    {
                        break;
                    }
                }
            }

            /* What the fitted reply lists: the storage cut's step (its files, then its left_out names) and the limits, ceilings and resize
               nodes, which carry no reason, so the same text is the same findings, consumers and older CPU count changes. */
            string Listed() => string.Create(CultureInfo.InvariantCulture,
                $"{storageShown}|{JsonSerializer.Serialize(limitsNode, McpHelpers.JsonOptions)}|{JsonSerializer.Serialize(ceilingsNode, McpHelpers.JsonOptions)}|{JsonSerializer.Serialize(resizeNode, McpHelpers.JsonOptions)}|{JsonSerializer.Serialize(planRiskNode, McpHelpers.JsonOptions)}");

            /* #10531: a reason shows up to MarkReasonShown characters, and a non-ASCII one serializes at up to 6 bytes a character. The reply
               is fitted with every mark's reason and again without them, and the reasons stay only when both fits list the same files,
               left_out names, limits findings, ceilings consumers and older CPU count changes and the answer with them fits its budget at its
               shortest page. Otherwise they are left out and marks_note says so, so a reason, on cpu:crossed or on a listed file, never costs
               a listed problem, and one that frees nothing stays (#10690, #10677). #10836: a reply with any mark keeps room for that note,
               whether or not a mark has a reason. noteRoom is what the note adds to the reply, measured from Reply. Every fit with the plain
               marks_note runs at the reply budget less noteRoom and the fit with the note at the whole budget, so the two pass their budgets
               by the same bytes at every step, and the reply with the note lists what the plain fit lists and the reply for the same marks
               with no reason lists. */
            int noteRoom = 0;
            if (marks.Count > 0)
            {
                reasonsLeftOut = true;
                int withNote = Encoding.UTF8.GetByteCount(Reply(shortest));
                reasonsLeftOut = false;
                noteRoom = withNote - Encoding.UTF8.GetByteCount(Reply(shortest));
            }

            int plainBytes = McpResponseBudget.DefaultBytes - Math.Max(noteRoom, 0);
            FitToReply(plainBytes);
            var fit = McpResponseBudget.FitPrefix(left, Reply, plainBytes);
            if (marks.Values.Any(m => !string.IsNullOrEmpty(m.Reason)))
            {
                var fitWith = fit;
                string listedWith = Listed();
                withReasons = false;
                storage = StorageSectionOf(storageResult, storageNote, orderedFiles, MarkOf, marksNow, withReasons: false);
                FitToReply(plainBytes);
                bool reasonsCost = !string.Equals(Listed(), listedWith, StringComparison.Ordinal)
                    || Encoding.UTF8.GetByteCount(fitWith.Json) > plainBytes;
                if (reasonsCost)
                {
                    reasonsLeftOut = true;
                    FitToReply(plainBytes + noteRoom);
                    fit = McpResponseBudget.FitPrefix(left, Reply, plainBytes + noteRoom);
                }
            }

            return fit.Json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_headroom_projection", ex);
        }
        finally
        {
            await early.StopAsync();
        }
    }

    /// <summary>The <c>note</c> every page of the answer carries.</summary>
    private const string AnswerNote = "A projection, not a forecast of plan changes: plan_risk names risks, never the plan that will be chosen. Times are UTC. CPU figures are percent of today's CPU count. days[] lists each projected day's peak hour in date order, and days[].day is the server's local date, cut at its local midnight (the UTC date when no offset was captured). include_hours true adds every hour. Band fields are null when band_measured is false.";

    /// <summary>Why a page past offset 0 has no sections: they are answered once, on the page at offset 0 (#11642).</summary>
    private const string SectionsNote = "The sections that do not page (the rest of cpu, storage, limits, maintenance, ceilings, tenants, resize and plan_risk) are on the page at offset 0 with the same arguments.";

    /// <summary>The CPU projection's days and hours as a page lists them. A day is its peak hour, the days are the server's, cut at its
    /// local midnight on the clock the projection keys its hours on, and listed in date order before paging: an offset change that moves
    /// the clock back over midnight lists a date after its next one has begun (#10629). The hours, with <paramref name="includeHours"/>,
    /// are every projected hour. An hour carries the 80% band unless the guardrail tripped, and the 95% band when one was measured.</summary>
    private static (List<object> Days, List<object>? Hours) CpuPageRows(HeadroomComputation computed, bool includeHours)
    {
        var projection = computed.Projection;
        var guardrail = computed.Guardrail!;
        bool band = projection.BandMeasured;
        object HourNode(CpuProjectionHour h) => new
        {
            hour_utc = Format(h.HourUtc),
            projected_p95 = h.ProjectedP95,
            projected_mean = h.ProjectedMean,
            lower_80 = band && !guardrail.Tripped ? h.Lower80 : (double?)null,
            upper_80 = band && !guardrail.Tripped ? h.Upper80 : (double?)null,
            lower_95 = band ? h.Lower95 : (double?)null,
            upper_95 = band ? h.Upper95 : (double?)null,
        };

        var serverClock = CpuHeadroomEngine.ServerClock(computed.Request.ClockCaptures);
        var days = projection.Hours
            .GroupBy(h => serverClock(h.HourUtc).Date)
            .OrderBy(g => g.Key)
            .Select(g =>
            {
                var peak = g.OrderByDescending(h => h.ProjectedP95).ThenBy(h => h.HourUtc).First();
                return (object)new
                {
                    day = g.Key.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                    peak = HourNode(peak),
                };
            })
            .ToList();
        return (days, includeHours ? projection.Hours.Select(HourNode).ToList() : null);
    }

    /// <summary>The days, then the hours, of a page of <paramref name="count"/> entries from <paramref name="first"/> in the sequence of
    /// <paramref name="daysTotal"/> days followed by the hours: each part's start and end.</summary>
    private static (int DayFrom, int DayTo, int HourFrom, int HourTo) PageSlice(int first, int count, int daysTotal)
    {
        int end = first + count;
        return (Math.Min(first, daysTotal), Math.Min(end, daysTotal), Math.Max(first - daysTotal, 0), Math.Max(end - daysTotal, 0));
    }

    /// <summary>The <c>budget_note</c> of a page cut after <paramref name="shown"/> of the <paramref name="left"/> entries from its
    /// offset, naming the call that reads the rest from <paramref name="next"/>.</summary>
    private static string PageCutNote(int left, int shown, int next, DateTime windowEnd) =>
        McpResponseBudget.PageCutNote(left, shown, "days by date, then hours by hour", "days and hours",
            string.Create(CultureInfo.InvariantCulture,
                $"Call get_headroom_projection with the same arguments, as_of {Format(windowEnd)} and offset {next} to read the rest."));

    /// <summary>
    /// #11642: a page past offset 0. It carries the paging fields, the days and hours from <paramref name="offset"/>, the note, what
    /// places those hours (the server, database, as_of, lookback and lookahead, and in cpu its state, whether the band was measured,
    /// low confidence, today's CPU count and the guardrail's tripped and band_shown) and <see cref="SectionsNote"/>. Every other section
    /// is on the page at offset 0, so the fixed part of the page is small and the budget cut keeps more hours. The page is cut to the
    /// same reply budget, from the same sequence in the same order, as the page at offset 0.
    /// </summary>
    private static string LaterPage(HeadroomComputation computed, bool includeHours, int offset, string? databaseName, int lookbackDays, int lookaheadDays)
    {
        var projection = computed.Projection;
        var guardrail = computed.Guardrail!;
        var summary = projection.Summary;
        bool band = projection.BandMeasured;
        var (days, hourNodes) = CpuPageRows(computed, includeHours);
        int daysTotal = days.Count;
        int hoursTotal = hourNodes?.Count ?? 0;
        int first = Math.Min(offset, daysTotal + hoursTotal);
        int left = daysTotal + hoursTotal - first;
        string Reply(int n)
        {
            int end = first + n;
            var (dayFrom, dayTo, hourFrom, hourTo) = PageSlice(first, n, daysTotal);
            bool cut = n < left;
            return JsonSerializer.Serialize(new
            {
                server = computed.Server.DisplayName,
                database = string.IsNullOrWhiteSpace(databaseName) ? null : databaseName.Trim(),
                as_of = Format(computed.WindowEnd),
                lookback_days = lookbackDays,
                lookahead_days = lookaheadDays,
                cpu = new
                {
                    state = Snake(summary.Headroom.State.ToString()),
                    low_confidence = summary.LowConfidence || guardrail.Tripped,
                    guardrail = DarlingMcpPerfCastGuardrail.PageNode(guardrail, band),
                    band_measured = band,
                    today_cpu_count = projection.TodayCpuCount,
                    days_total = daysTotal,
                    hours_total = includeHours ? hoursTotal : (int?)null,
                    days = days.Skip(dayFrom).Take(dayTo - dayFrom).ToList(),
                    hours = hourNodes?.Skip(hourFrom).Take(hourTo - hourFrom).ToList(),
                },
                offset = first,
                truncated = cut,
                next_offset = cut ? end : (int?)null,
                budget_note = cut ? PageCutNote(left, n, end, computed.WindowEnd) : null,
                sections_note = SectionsNote,
                note = AnswerNote,
            }, McpHelpers.JsonOptions);
        }

        return McpResponseBudget.FitPrefix(left, Reply).Json;
    }

    /// <summary><c>get_headroom_projection</c>'s answer, with the tenant read's deadline as an argument (#10528), for the database unit with
    /// no include or exclude list.</summary>
    internal static Task<string> ProjectAsync(
        NpgsqlDataSource postgres, string? server_name, string? database_name, int lookback_days, int lookahead_days, double queries_multiplier,
        string? level_shift, bool include_hours, string? as_of, int offset, int? tenants_to_add, string? tenant_template, TimeSpan tenantReadDeadline,
        PerfCastGuardrailSetting? guardrailSetting, ILogger? logger, CancellationToken cancellationToken) =>
        ProjectAsync(postgres, server_name, database_name, lookback_days, lookahead_days, queries_multiplier, level_shift, include_hours, as_of, offset,
            tenants_to_add, tenant_template, null, null, null, tenantReadDeadline, guardrailSetting, logger, cancellationToken);

    /// <summary>The unit words <c>tenant_unit</c> takes (#10539).</summary>
    internal const string TenantUnitDatabase = "database";
    internal const string TenantUnitSchema = "schema";
    internal const string TenantUnitWorkloadGroup = "workload_group";

    /// <summary>#10539: a tenant_include or tenant_exclude value as its entries, trimmed, empty entries dropped, or the refusal when it has
    /// more than <see cref="TenantGrowthEngine.MaxListEntries"/> entries or one longer than <see cref="TenantGrowthEngine.MaxListEntryLength"/>
    /// characters. Null entries with no refusal when the value is not asked.</summary>
    internal static (IReadOnlyList<string>? Entries, string? Refusal) TenantList(string param, string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return (null, null);
        var entries = value.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        if (entries.Length > TenantGrowthEngine.MaxListEntries)
            return (null, McpHelpers.Refusal(param, string.Create(CultureInfo.InvariantCulture, $"Invalid {param} value: it has {entries.Length} entries, and the most it takes is {TenantGrowthEngine.MaxListEntries}.")));
        if (entries.FirstOrDefault(e => e.Length > TenantGrowthEngine.MaxListEntryLength) is { } tooLong)
            return (null, McpHelpers.Refusal(param, string.Create(CultureInfo.InvariantCulture, $"Invalid {param} value: an entry has {tooLong.Length} characters, and the most an entry takes is {TenantGrowthEngine.MaxListEntryLength} (database.schema).")));
        return (entries.Length == 0 ? null : entries, null);
    }

    /// <summary>Files listed in the storage section when few reach a limit. Every file that reaches one inside the
    /// lookahead is listed, up to <see cref="StorageFilesShownMost"/>, so the section stays bounded on every page.</summary>
    internal const int StorageFilesShown = 10;

    /// <summary>The most files the storage section lists, nearest their limit first.</summary>
    internal const int StorageFilesShownMost = 25;

    /// <summary>
    /// The most the storage and limits sections take together, in bytes. Both are on the page at offset 0 only, and so are the maintenance
    /// section, which takes at most <see cref="DarlingMcpHeadroomMaintenance.SectionBytes"/>, the ceilings section, which takes at most
    /// <see cref="DarlingMcpHeadroomCeilings.SectionBytes"/>, the resize section, which takes at most
    /// <see cref="DarlingMcpHeadroomResizeSection.SectionBytes"/>, the plan_risk section, which takes at most
    /// <see cref="DarlingMcpHeadroomPlanRisk.SectionBytes"/>, and the CPU node without its days. The four at their caps take 19,456
    /// bytes, so beside them this share (20,480 + 19,456 = 39,936) passes the 32,768-byte reply budget (less the room a reply with a mark
    /// keeps for the marks_note that says reasons are left out, #10836), and get_headroom_projection cuts
    /// storage and limits further, by what the page of one day or hour passes it, down to no entry, until that page fits: the fixed caps
    /// leave 13,312 bytes for the CPU node, the tenants section, storage and limits at their floor and one day. The tenants section takes
    /// at most <see cref="DarlingMcpHeadroomTenants.SectionBytes"/> (6,144) of them, which leaves 7,168 bytes for the CPU node, storage
    /// and limits at their floor and one day. The CPU days and hours page in what is left.
    /// </summary>
    internal const int SectionsBytes = McpResponseBudget.DefaultBytes - (12 * 1024);

    /// <summary>
    /// The most storage.left_out takes, in bytes, inside <see cref="SectionsBytes"/> (#10643). The sections' cut shortens the files
    /// list first and left_out's names only once no file is listed (#10677), so its names have their own share, under a third of the
    /// sections' budget, which leaves the files list and the limits section the rest.
    /// </summary>
    internal const int LeftOutNamesBytes = 6 * 1024;

    private static int Bytes(object? node) => node is null ? 0 : JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length;

    /// <summary>
    /// The storage and limits sections cut to <paramref name="maxBytes"/> together (<see cref="SectionsBytes"/> unless given): while they
    /// pass it, the larger gives up one step: storage lists one fewer file (the last listed, the farthest from its limit), and once it lists
    /// none, storage.left_out names one fewer file for each reason, and limits lists one fewer file, database or identity column, down to
    /// none of each (#10677). Each section's note counts what it leaves out, and every count is kept. A section that is null, or already at
    /// its floor, is left as it is. StorageShown is the storage cut's step the node is at (<see cref="StorageSection.Shown"/> uncut).
    /// </summary>
    internal static (object? Storage, object? Limits, int StorageShown) FitSections(StorageSection storage, HeadroomLimitsSection limits, int maxBytes = SectionsBytes)
    {
        var storageNode = storage.Node;
        var limitsNode = limits.Limits;
        int shown = storage.Shown;
        var listing = limits.Listed;
        int storageBytes = Bytes(storageNode);
        int limitsBytes = Bytes(limitsNode);
        while (storageBytes + limitsBytes > maxBytes)
        {
            bool storageCan = storage.Relist is not null && shown > 0;
            bool limitsCan = limits.Relist is not null && (listing.Files > 0 || listing.Databases > 0 || listing.IdentityColumns > 0);
            if (storageCan && (storageBytes >= limitsBytes || !limitsCan))
            {
                shown--;
                storageNode = storage.Relist!(shown);
                storageBytes = Bytes(storageNode);
            }
            else if (limitsCan)
            {
                // The group listing the most gives one up first: files, then databases, then identity columns on a tie.
                var (f, d, i) = (listing.Files, listing.Databases, listing.IdentityColumns);
                int most = Math.Max(f, Math.Max(d, i));
                listing = f == most ? listing with { Files = f - 1 }
                    : d == most ? listing with { Databases = d - 1 }
                    : listing with { IdentityColumns = i - 1 };
                limitsNode = limits.Relist!(listing);
                limitsBytes = Bytes(limitsNode);
            }
            else
            {
                break;
            }
        }

        return (storageNode, limitsNode, shown);
    }

    /// <summary>storage.files_note: null when every file is listed, else how the <paramref name="shown"/> files listed were chosen.
    /// <paramref name="storageOnly"/> is the reply with no counted CPU hour, which has no limits section, so its budget cut names the storage
    /// section alone (#10677).</summary>
    internal static string? StorageFilesNote(int shown, int total, bool budgetCut, bool storageOnly = false) => shown < total
        ? string.Create(CultureInfo.InvariantCulture, $"{(shown == 0 ? "No file is listed" : shown == 1 ? "The 1 file nearest its limit is listed" : $"The {shown} files nearest their limit are listed")}: every file that reaches its limit inside the lookahead, up to {StorageFilesShownMost}, else {StorageFilesShown}, growing or undated files by headroom before files that are not growing{(budgetCut ? $", and fewer here, because {BudgetCutReason(storageOnly)}" : "")}. database_name narrows the list to one database.")
        : null;

    /// <summary>Why a budget cut listed fewer: the storage and limits sections' shared share, or on the storage-only reply the storage section's own.</summary>
    internal static string BudgetCutReason(bool storageOnly) => storageOnly
        ? string.Create(CultureInfo.InvariantCulture, $"the storage section would pass its share of the reply, at most {SectionsBytes:N0} bytes")
        : string.Create(CultureInfo.InvariantCulture, $"the storage and limits sections together would pass their share of the reply, at most {SectionsBytes:N0} bytes and less beside long cpu, maintenance, ceilings and resize sections");

    /// <summary>The storage section: the node or null, the note when it is null, the cut steps the node takes (each listed file, then each
    /// name storage.left_out gives per reason, #10677), and the node at fewer steps.</summary>
    internal sealed record StorageSection(object? Node, string? Note, int Shown, Func<int, object>? Relist);

    private static double? Round(double? value, int digits) => value is { } v && double.IsFinite(v) ? Math.Round(v, digits) : null;

    private static bool ReachesLimit(StorageFileProjection f) =>
        f.Status is StorageProjectionStatus.AtLimit or StorageProjectionStatus.FullBy;

    /// <summary>#10531: the problem key of the CPU section, <c>cpu:crossed</c>, when the projected peak at today's queries reaches the limit
    /// inside the lookahead (reached_at_today), else null. The key holds no date or number, so the same problem has the same key on every read.
    /// A reach that needs a queries multiplier over today's is a what-if, not a problem. The read and the rule pass both ask this.</summary>
    internal static string? CpuProblemKey(CpuProjection projection) =>
        projection.Summary.Headroom.State == PerfCastHeadroomState.ReachedAtToday ? CpuCrossedKey : null;

    /// <summary>#10531: the one key the CPU rule raises, <c>cpu:crossed</c>.</summary>
    internal static readonly string CpuCrossedKey = PerfCastProblemKinds.Key(PerfCastProblemKinds.Cpu, "crossed");

    /// <summary>#10531: the problem key of one data file, <c>storage:database:file</c> by its database and logical file name, when the file is
    /// at its limit or projected to reach it inside the lookahead, else null. Which limit it reaches first is not in the key, so a key does not
    /// move when the volume's free space changes. A file whose database or logical file name was collected empty (the reader reads a NULL
    /// name as empty) raises no key, since a key part is never empty, so one such row never fails the read or the pass. The read and the rule
    /// pass both ask this. A projection with added databases (#10528) is judged without them: a limit only the what-if reaches is not a problem,
    /// so it raises no key and joins no mark.</summary>
    internal static string? StorageProblemKey(StorageFileProjection file) =>
        ReachesLimit(file.WithoutAddition ?? file) ? StorageFileKey(file) : null;

    /// <summary>#10531: the key one projected data file has whatever its status, the key <see cref="StorageProblemKey"/> raises when the file
    /// reaches its limit, or null when its database or logical file name was collected empty.</summary>
    private static string? StorageFileKey(StorageFileProjection file) =>
        file.DatabaseName.Length > 0 && file.FileName.Length > 0
            ? PerfCastProblemKinds.Key(PerfCastProblemKinds.Storage, file.DatabaseName, file.FileName)
            : null;

    /// <summary>EngineEdition 5 is Azure SQL Database and 8 a managed instance, where the 16 TB data file cap is not the limit.</summary>
    private static bool BoxedSqlServer(HeadroomCpuRead read) => read.EngineEdition is not (5 or 8);

    /// <summary>#10531: the most characters of a mark's reason the projection shows. get_saved_perfcast_projections shows it whole. An answer
    /// still over its budget with every reason, at its shortest page, leaves the reasons out and says so in marks_note.</summary>
    internal const int MarkReasonShown = 80;

    /// <summary>#10531: false while a problem's mark hides it (hidden or dismissed_again), true when it came back or has no mark. The state is
    /// <see cref="PerfCastProblemMark.StateAt"/>, the rule the marks list uses.</summary>
    internal static bool Highlighted(PerfCastProblemMark? mark, DateTime now) =>
        mark is null || mark.StateAt(now) == PerfCastMarkState.CameBack;

    /// <summary>#10531: what marks_note says when every mark's reason is left out to keep the answer within its budget.</summary>
    internal const string ReasonsLeftOutNote =
        "Each mark's reason is left out to keep this answer within its response budget. get_saved_perfcast_projections shows every reason whole.";

    /// <summary>#10531: a problem's mark as the projection shows it, or null with no mark. <paramref name="withReason"/> false leaves the
    /// reason out, for an answer that is over its budget with every reason.</summary>
    internal static object? ProblemMarkNode(PerfCastProblemMark? mark, DateTime now, bool withReason) => mark is null ? null : new
    {
        mark_id = mark.MarkId,
        state = DarlingMcpPerfCastSavedTools.StateWord(mark.StateAt(now)),
        text = mark.CameBackText(now),
        marked_at = Format(mark.MarkedAt),
        marked_by = mark.MarkedBy,
        reason = withReason ? ShownReason(mark.Reason) : null,
    };

    /// <summary>A mark's reason as the projection shows it: whole up to <see cref="MarkReasonShown"/> characters, else its first ones and
    /// "...", never cut between the two halves of a surrogate pair.</summary>
    internal static string? ShownReason(string? reason)
    {
        if (reason is not { Length: > MarkReasonShown })
            return reason;
        var cut = char.IsHighSurrogate(reason[MarkReasonShown - 1]) ? MarkReasonShown - 1 : MarkReasonShown;
        return reason[..cut] + "...";
    }

    /// <summary>#10690: the marks as they stood at <paramref name="asOf"/>, by key, a mark made after it left out.</summary>
    internal static IReadOnlyDictionary<string, PerfCastProblemMark> AnchoredMarks(IReadOnlyDictionary<string, PerfCastProblemMark> marks, DateTime asOf) =>
        marks.Select(m => (m.Key, Mark: m.Value.AsOf(asOf))).Where(m => m.Mark is not null)
            .ToDictionary(m => m.Key, m => m.Mark!, StringComparer.Ordinal);

    /// <summary>#10531: one server's marks of <paramref name="keys"/>, or none with a note when the read fails or times out, so a failed marks
    /// read leaves every problem highlighted and never fails the projection.</summary>
    private static async Task<(IReadOnlyDictionary<string, PerfCastProblemMark> Marks, string? Note)> ReadMarksAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<string> keys, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            return (await PerfCastSavedProjectionStore.ReadMarksByKeysAsync(postgres, serverId, keys, McpCommandDeadlines.ReadSeconds, cancellationToken), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "[get_headroom_projection] The marks read failed for server {ServerId}: {Message}", serverId, ex.Message);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException;
            return (new Dictionary<string, PerfCastProblemMark>(), timedOut
                ? string.Create(CultureInfo.InvariantCulture, $"The marks read timed out after {McpCommandDeadlines.ReadSeconds} s, so every problem is highlighted and no mark is shown.")
                : $"The marks read failed ({ex.GetType().Name}), so every problem is highlighted and no mark is shown.");
        }
    }

    /// <summary>#11048: one of the sections that read together, started here. A section that throws cancels <paramref name="together"/>, the
    /// token the others read on, so they stop instead of reading on for an answer that will not be given. #11137: the section's source
    /// note goes to <paramref name="sources"/> with the instant it ended, so the call keeps the source of the section that ended last,
    /// not the last one noted.</summary>
    private static async Task<T> TogetherAsync<T>(CancellationTokenSource together, SectionSources sources, string name, Func<Task<T>> section)
    {
        var capture = ReadScope.CaptureSources();
        try
        {
            return await section();
        }
        catch
        {
            await together.CancelAsync();
            throw;
        }
        finally
        {
            sources.Add(name, capture);
        }
    }

    /// <summary>Test seam (#11137): the instant, in milliseconds on the call's clock, each section that reads together is taken to have
    /// ended, by section name (ceilings, resize, plan_risk, storage, maintenance), in place of the call's stopwatch. Unset in
    /// production.</summary>
    internal static readonly AsyncLocal<Func<string, double>?> TestOnlySectionClockMs = new();

    /// <summary>#11137: the source each section that reads together noted, with the instant it ended on the call's clock, which starts
    /// with the call. The call's source is the one the section that ended last noted, as that section is the one the call waited on
    /// longest, whatever order the sections noted in (#11175). Sections are ranked by the instant they ended and not by how long they
    /// ran: plan_risk and resize start before the fan-out (#11404), so they run longer than a section that starts later and ends after
    /// them. Equal instants keep the section listed first in <see cref="Order"/>.</summary>
    private sealed class SectionSources
    {
        /// <summary>The sections in the order they are started.</summary>
        internal static readonly string[] Order = ["ceilings", "resize", "plan_risk", "storage", "maintenance"];

        private readonly Func<string, double>? _clockOf = TestOnlySectionClockMs.Value;
        private readonly long _started = System.Diagnostics.Stopwatch.GetTimestamp();
        private readonly Dictionary<string, double> _ended = [];
        private readonly List<(string Name, string Source, string? Reason, double EndedMs)> _noted = [];

        private double Now(string name) => _clockOf?.Invoke(name) ?? System.Diagnostics.Stopwatch.GetElapsedTime(_started).TotalMilliseconds;

        /// <summary>Marks the instant a section's reads end, for a section whose task goes on past them: the resize section's store read
        /// ends before it waits for the projection, and that wait is not time the call spent reading. The first mark of a section
        /// stands, and <see cref="Add"/> uses it in place of the instant the task ends.</summary>
        internal void MarkEnded(string name)
        {
            var now = Now(name);
            lock (_noted)
                _ended.TryAdd(name, now);
        }

        internal void Add(string name, ReadScope.SourceCapture capture)
        {
            string? source;
            string? reason;
            lock (capture)
            {
                source = capture.Source;
                reason = capture.Reason;
            }

            if (source is null)
                return;
            double? marked;
            lock (_noted)
                marked = _ended.TryGetValue(name, out var mark) ? mark : null;
            var ended = marked ?? Now(name);
            lock (_noted)
                _noted.Add((name, source, reason, ended));
        }

        /// <summary>Notes the source of the section that ended last on the call's scope. A call whose sections noted none notes nothing,
        /// so the source the CPU read noted stays.</summary>
        internal void NoteLastEnded()
        {
            (string Name, string Source, string? Reason, double EndedMs)? last = null;
            lock (_noted)
            {
                foreach (var noted in _noted.OrderBy(n => Array.IndexOf(Order, n.Name)))
                {
                    if (last is null || noted.EndedMs > last.Value.EndedMs)
                        last = noted;
                }
            }

            if (last is { } kept)
                ReadScope.NoteSource(kept.Source, kept.Reason);
        }
    }

    /// <summary>#11048: waits for every section that reads together, whether or not one throws, so no section task is left running past
    /// the call. The caller's cancellation is thrown first, then the first section's own failure (not the cancellations it caused in the
    /// others).</summary>
    private static async Task AllSectionsAsync(CancellationToken cancellationToken, params Task[] sections)
    {
        await Task.WhenAll(sections).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        cancellationToken.ThrowIfCancellationRequested();
        if (sections.FirstOrDefault(s => s.IsFaulted && s.Exception!.InnerException is not OperationCanceledException) is { } failed)
        {
            await failed;
        }

        foreach (var section in sections)
        {
            await section;
        }
    }

    /// <summary>
    /// #11404: the reads and sections of <c>get_headroom_projection</c> that need less than the whole CPU read, started where their inputs
    /// are known instead of at the fan-out:
    /// <list type="bullet">
    /// <item>the rollup coverage probe, at the call's start (<see cref="StartCoverageProbe"/>), the shared per-store probe the sections
    /// route on, which the ceilings, plan_risk and resize reads then find cached or in flight;</item>
    /// <item>the engine kind read, plan_risk and, when no tenants are asked, the storage read, when the server resolves
    /// (<see cref="OnServerResolved"/>): plan_risk's ranking takes the server, the window, the engine kind and the hours holding a CPU
    /// sample, which <see cref="DarlingHeadroomReader.CpuSampleHoursSql"/> lists beside the CPU hours read, and the hour set is the CPU
    /// hours' by construction. A window whose CPU hours hold no counted hour ends the call without plan_risk, so the section is kept only
    /// when one is counted and <see cref="StopAsync"/> ends it otherwise. The storage read takes the server, the database filter and the
    /// window's end, and the call joins its series at the fan-out, where the engine edition and the projection are known;</item>
    /// <item>the resize read, when the CPU hours are in and one is counted (<see cref="OnCpuHours"/>): it takes the server, the window and
    /// the kind. The resize section is built, with the projection and the guardrail, once <see cref="ReleaseResize"/> hands them over, so
    /// the reply holds the same sections with the same values in the same order.</item>
    /// </list>
    /// Store connections stay at 8 or fewer at any moment. The CPU read starts its hours read (1), its counts read and properties read
    /// (2, and the series read takes the properties read's place when that ends, so its statements are 2 at once at most) and its load
    /// read (1), which is 4, and the clock seed read (1) takes the counts and properties reads' place when they have ended. Beside them:
    /// the kind read (1), the hour list (1, then the ranking in its place), the probe (1, which the ranking and resize wait on without a
    /// connection) and the storage read (1, its three statements one after another), so at most 8 while the kind read, the hour list and
    /// the probe are open: the CPU read's 4, those 3 and storage. The ranking starts once the kind read and the probe have ended, so
    /// then the CPU read's 4, the ranking or, once it has answered, plan_risk's three (spills, plans, semaphores), and storage are at most
    /// 8, and with the resize read (1) once the CPU hours are in, which ends the hours read, 3 + 3 + 1 + 1, 8. The tenants read runs
    /// after the CPU read has ended and is awaited before the fan-out, and a call that asks tenants starts no storage read before it: its
    /// widest unit, the schema unit's procedure, statement, size and runs reads, is 4 at once beside plan_risk (3) and resize (1), which
    /// is 8, and a probe still running then holds back every reader of it, so the probe (1) and the tenants read (4) are 5. At the fan-out
    /// the kind read has been awaited and the CPU and tenants reads have ended: limits, ceilings, storage and maintenance (4) beside
    /// plan_risk (3) and resize (1) are 8, and a probe still running then holds back every reader of it, so none of plan_risk's three
    /// is open beside it. <see cref="StopAsync"/> ends every task that is still running, on the token they read on, and awaits it, so no
    /// command of theirs outlives the call, apart from a probe another read shares, which a caller's token only stops waiting for
    /// (<see cref="ComposeStoreAvailability.GetRollupsAsync(NpgsqlDataSource, CancellationToken)"/>).
    /// </summary>
    private sealed class EarlySections : IDisposable
    {
        private readonly NpgsqlDataSource _postgres;
        private readonly int _lookbackDays;
        private readonly CancellationTokenSource _together;
        private readonly SectionSources _sources;
        private readonly ILogger? _logger;
        /* The probe wait and the kind read end on StopAsync or the caller's cancel, not on a section's failure: a section that throws
           cancels the sections' token, and the kind read the fan-out takes must not be one of the things it ends. */
        private readonly CancellationTokenSource _own;
        private readonly bool _startStorage;
        private readonly string? _storageDatabaseName;
        private readonly TaskCompletionSource<(CpuProjectionRequest Request, CpuProjection Projection, bool GuardrailTripped)> _resizeInputs =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        /* The hours the CPU read found, once one is counted: plan_risk's ranking takes them when the hour list read fails. */
        private readonly TaskCompletionSource<IReadOnlyList<DateTime>> _cpuHours = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private Task? _probe;
        private Task<DarlingMcpHeadroomLimits.KindStep>? _kind;
        private Task<DarlingMcpHeadroomPlanRisk.PlanRiskSection>? _planRisk;
        private Task<DarlingMcpHeadroomResizeSection.ResizeSection>? _resize;
        private Task<StorageReadStep>? _storage;

        internal EarlySections(
            NpgsqlDataSource postgres, int lookbackDays, CancellationTokenSource together, SectionSources sources, ILogger? logger,
            CancellationToken cancellationToken, bool startStorage = false, string? storageDatabaseName = null)
        {
            _postgres = postgres;
            _lookbackDays = lookbackDays;
            _together = together;
            _sources = sources;
            _logger = logger;
            _own = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            _startStorage = startStorage;
            _storageDatabaseName = storageDatabaseName;
        }

        /// <summary>The storage section's store read, started with the call, or null when the call reads storage at the fan-out.</summary>
        internal Task<StorageReadStep>? StorageRead => _storage;

        /// <summary>Warms the store's shared rollup coverage. A test that substitutes the coverage the sections route on leaves the store's
        /// alone.</summary>
        internal void StartCoverageProbe()
        {
            if (_probe is not null || DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value is not null)
            {
                return;
            }

            _probe = ComposeStoreAvailability.GetRollupsAsync(_postgres, _own.Token).AsTask();
        }

        /// <summary>Starts what needs only the server and the window: the engine kind read, plan_risk from the hour list and, when no
        /// tenants are asked, the storage read.</summary>
        internal void OnServerResolved((int ServerId, string ServerName, string DisplayName) server, DateTime windowEnd)
        {
            _ = KindAsync(server.ServerId);
            StartPlanRiskFromHourList(server, windowEnd);
            if (_startStorage)
            {
                StartStorage(server.ServerId, windowEnd);
            }
        }

        /// <summary>The engine kind step, started once.</summary>
        internal Task<DarlingMcpHeadroomLimits.KindStep> KindAsync(int serverId) =>
            _kind ??= DarlingMcpHeadroomLimits.ReadKindAsync(_postgres, serverId, _own.Token);

        /// <summary>Starts the resize read when <paramref name="hours"/> hold a counted hour, the test <c>ComputeResolvedAsync</c> makes
        /// before it projects, and starts plan_risk from those hours when it is not running yet. A window with none starts neither: the
        /// plan_risk section started with the call is then ended by <see cref="StopAsync"/> and never reaches the reply.</summary>
        internal void OnCpuHours(
            (int ServerId, string ServerName, string DisplayName) server, DateTime windowEnd, IReadOnlyList<CpuHourSample> hours)
        {
            if (!hours.Any(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes))
            {
                return;
            }

            var cpuHours = hours.Select(h => h.HourUtc).ToList();
            _cpuHours.TrySetResult(cpuHours);
            StartPlanRisk(server, windowEnd, cpuHours);
            StartResize(server, windowEnd);
        }

        /// <summary>The plan_risk section, started here when it is not running yet.</summary>
        internal Task<DarlingMcpHeadroomPlanRisk.PlanRiskSection> StartPlanRisk(
            (int ServerId, string ServerName, string DisplayName) server, DateTime windowEnd, IReadOnlyCollection<DateTime> cpuSampleHours) =>
            _planRisk ??= TogetherAsync(_together, _sources, "plan_risk", async () =>
            {
                var kind = await KindAsync(server.ServerId);
                return await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(_postgres, server.ServerId, server.DisplayName, "get_headroom_projection", windowEnd,
                    _lookbackDays, DarlingMcpHeadroomPlanRisk.ReadSeconds, _logger, _together.Token, kind.Kind, cpuSampleHours, lineBesidePlans: true);
            });

        /// <summary>The plan_risk section, started with the call from the hour list: the hours of the window that hold a CPU sample,
        /// read by a statement of their own beside the CPU hours read. A list that cannot be read leaves the ranking to wait for the CPU
        /// read's hours, which are the same set. The call keeps the section only when the CPU hours hold a counted hour.</summary>
        private void StartPlanRiskFromHourList((int ServerId, string ServerName, string DisplayName) server, DateTime windowEnd) =>
            _planRisk ??= TogetherAsync(_together, _sources, "plan_risk", async () =>
            {
                var kindTask = KindAsync(server.ServerId);
                IReadOnlyCollection<DateTime> hours;
                try
                {
                    using var deadline = CancellationTokenSource.CreateLinkedTokenSource(_together.Token);
                    deadline.CancelAfter(TimeSpan.FromSeconds(DarlingMcpHeadroomPlanRisk.ReadSeconds));
                    hours = await DarlingHeadroomReader.ReadCpuSampleHoursAsync(_postgres, server.ServerId, windowEnd.AddDays(-_lookbackDays), windowEnd,
                        McpCommandDeadlines.ReadSeconds, deadline.Token);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !_together.Token.IsCancellationRequested)
                {
                    _logger?.LogWarning(ex, "[get_headroom_projection] The CPU hour list read failed for server {ServerId}: {Message}", server.ServerId, ex.Message);
                    hours = await _cpuHours.Task.WaitAsync(_together.Token);
                }

                var kind = await kindTask;
                return await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(_postgres, server.ServerId, server.DisplayName, "get_headroom_projection", windowEnd,
                    _lookbackDays, DarlingMcpHeadroomPlanRisk.ReadSeconds, _logger, _together.Token, kind.Kind, hours, lineBesidePlans: true);
            });

        /// <summary>The storage section's store read, started once. Its own failure is the read step's note, so it never costs the CPU
        /// answer. A throw out of the section (a test seam) cancels the others, as every section that reads together does.</summary>
        private void StartStorage(int serverId, DateTime windowEnd) =>
            _storage ??= TogetherAsync(_together, _sources, "storage", () =>
                StorageReadStepAsync(_postgres, serverId, _storageDatabaseName, windowEnd, cpuAnswered: true, _logger, _together.Token));

        /// <summary>The resize section: its store read, started here when it is not running yet, then its build from the inputs
        /// <see cref="ReleaseResize"/> gives.</summary>
        internal Task<DarlingMcpHeadroomResizeSection.ResizeSection> StartResize((int ServerId, string ServerName, string DisplayName) server, DateTime windowEnd) =>
            _resize ??= TogetherAsync(_together, _sources, "resize", async () =>
            {
                var kind = await KindAsync(server.ServerId);
                var step = await DarlingMcpHeadroomResizeSection.ReadStepAsync(_postgres, server.ServerId, server.DisplayName, windowEnd, _lookbackDays,
                    DarlingMcpHeadroomResizeSection.ReadSeconds, _logger, _together.Token, kind.Kind);
                _sources.MarkEnded("resize");
                var (request, projection, tripped) = await _resizeInputs.Task.WaitAsync(_together.Token);
                return DarlingMcpHeadroomResizeSection.Complete(step, request, projection, DarlingMcpHeadroomResizeSection.ReadSeconds, server.ServerId, _logger, tripped);
            });

        /// <summary>Hands the resize section the projection it is built on and the guardrail's verdict.</summary>
        internal void ReleaseResize(CpuProjectionRequest request, CpuProjection projection, bool guardrailTripped) =>
            _resizeInputs.TrySetResult((request, projection, guardrailTripped));

        /// <summary>Ends whatever is still running on the call's behalf and awaits it, so no command outlives the call. What has ended is
        /// only awaited, so no failure goes unobserved.</summary>
        internal async Task StopAsync()
        {
            var started = new Task?[] { _probe, _kind, _planRisk, _resize, _storage }.OfType<Task>().ToList();
            if (started.Exists(t => !t.IsCompleted))
            {
                await _own.CancelAsync();
                await _together.CancelAsync();
            }

            await Task.WhenAll(started).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        public void Dispose() => _own.Dispose();
    }

    /// <summary>Test seam (#11048): runs at the start of the storage section, before its catch, on the token the section reads on, so a
    /// test can hold the section or make it throw out of the call. Unset in production.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeStorageRead = new();

    /// <summary>#10525: the storage projection of <c>get_headroom_projection</c>, or null with a note saying why. A read that
    /// throws or times out gives null and a note naming that, never the whole call's error. <paramref name="cpuAnswered"/> is
    /// whether the reply carries a CPU answer: only then does the note say the CPU answer is complete (#10630). With
    /// <paramref name="added"/> the projection takes the tenants' room on each volume (#10528), and <paramref name="upperAdded"/> gives the
    /// band's upper edge as its own projection, null without it. With <paramref name="addedToDatabase"/> added schemas grow their host
    /// database's data files (#10539), and <paramref name="upperAddedToDatabase"/> is their upper edge.</summary>
    internal static async Task<(StorageHeadroomResult? Result, string? Note, StorageHeadroomResult? Upper)> StorageProjectAsync(
        NpgsqlDataSource postgres, int serverId, string? databaseName, DateTime windowEnd, int lookaheadDays, bool boxedSqlServer, bool cpuAnswered,
        ILogger? logger, CancellationToken cancellationToken, StorageVolumeAddition? added = null, StorageVolumeAddition? upperAdded = null,
        StorageDatabaseAddition? addedToDatabase = null, StorageDatabaseAddition? upperAddedToDatabase = null)
    {
        var step = await StorageReadStepAsync(postgres, serverId, databaseName, windowEnd, cpuAnswered, logger, cancellationToken);
        return ProjectStorageStep(step, serverId, lookaheadDays, boxedSqlServer, cpuAnswered, logger, added, upperAdded, addedToDatabase, upperAddedToDatabase);
    }

    /// <summary>#11404: the storage section's store read (<see cref="StorageProjectAsync"/> splits at it), which needs only the server, the
    /// database filter and the window's end, so a call that asks no tenants starts it with the call. <see cref="StorageReadStep.Note"/> is
    /// the failure note when the read threw or timed out. The test seam runs before the read and outside the catch.</summary>
    internal static async Task<StorageReadStep> StorageReadStepAsync(
        NpgsqlDataSource postgres, int serverId, string? databaseName, DateTime windowEnd, bool cpuAnswered, ILogger? logger,
        CancellationToken cancellationToken)
    {
        var database = string.IsNullOrWhiteSpace(databaseName) ? null : databaseName.Trim();
        var asOf = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
        if (TestOnlyBeforeStorageRead.Value is { } hook)
        {
            await hook(cancellationToken);
        }

        try
        {
            return new(database, asOf, await DarlingPerfCastStorageReader.ReadFileSeriesAsync(postgres, serverId, database, asOf, McpCommandDeadlines.ReadSeconds, cancellationToken, logger), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return new(database, asOf, null, StorageFailureNote(ex, serverId, cpuAnswered, logger));
        }
    }

    /// <summary>The storage read of <see cref="StorageReadStepAsync"/>: its series, or the note saying why it has none.</summary>
    internal sealed record StorageReadStep(string? Database, DateTime AsOf, DarlingPerfCastStorageReader.FileSeriesRead? Read, string? Note);

    /// <summary>The storage projection over a read step: the same answer <see cref="StorageProjectAsync"/> gives, with the tenants' additions
    /// when asked.</summary>
    internal static (StorageHeadroomResult? Result, string? Note, StorageHeadroomResult? Upper) ProjectStorageStep(
        StorageReadStep step, int serverId, int lookaheadDays, bool boxedSqlServer, bool cpuAnswered, ILogger? logger,
        StorageVolumeAddition? added = null, StorageVolumeAddition? upperAdded = null,
        StorageDatabaseAddition? addedToDatabase = null, StorageDatabaseAddition? upperAddedToDatabase = null)
    {
        if (step.Read is not { } read)
        {
            return (null, step.Note, null);
        }

        try
        {
            if (read.Series.Count == 0)
            {
                return (null, EmptyStorageNote(step.Database, read.DroppedDatabases.Count, step.AsOf), null);
            }
            var upper = upperAdded is null && upperAddedToDatabase is null
                ? null
                : StorageHeadroomProjection.Project(read.Series, step.AsOf, lookaheadDays, 1m, boxedSqlServer, upperAdded, upperAddedToDatabase);
            return (StorageHeadroomProjection.Project(read.Series, step.AsOf, lookaheadDays, 1m, boxedSqlServer, added, addedToDatabase), null, upper);
        }
        catch (Exception ex)
        {
            return (null, StorageFailureNote(ex, serverId, cpuAnswered, logger), null);
        }
    }

    /// <summary>#11404: the storage section when its read was started with the call: the projection over what that read found, with
    /// no tenant additions (a call that asks none is the one that starts it early). A throw out of the read, a test seam's, is the
    /// section's own failure.</summary>
    private static async Task<(StorageHeadroomResult? Result, string? Note, StorageHeadroomResult? Upper)> ProjectStorageAsync(
        Task<StorageReadStep> running, int serverId, int lookaheadDays, bool boxedSqlServer, ILogger? logger) =>
        ProjectStorageStep(await running, serverId, lookaheadDays, boxedSqlServer, cpuAnswered: true, logger);

    private static string StorageFailureNote(Exception ex, int serverId, bool cpuAnswered, ILogger? logger)
    {
        logger?.LogWarning(ex, "[get_headroom_projection] The storage read failed for server {ServerId}: {Message}", serverId, ex.Message);
        var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException;
        var cpu = cpuAnswered ? " The CPU answer is complete." : "";
        return timedOut
            ? string.Create(CultureInfo.InvariantCulture, $"The storage read timed out after {McpCommandDeadlines.ReadSeconds} s, so storage is not shown.{cpu}")
            : $"The storage read failed ({ex.GetType().Name}), so storage is not shown.{cpu}";
    }

    /// <summary>#10651: why the storage read kept no file. <paramref name="droppedCount"/> databases had file size rows and the newest
    /// database states snapshot no longer lists them, so the read left them out as dropped: the note says that, never that no rows were
    /// collected. With none left out, no rows were read in the window.</summary>
    internal static string EmptyStorageNote(string? database, int droppedCount, DateTime asOf)
    {
        var days = StorageHeadroomProjection.LongLineDays;
        if (droppedCount > 0)
        {
            var snapshot = $"The newest database states snapshot at or before {Format(asOf)}";
            return database is not null
                ? $"{snapshot} no longer lists database {database}, so its file size rows are left out as a dropped database's and storage is not projected."
                : droppedCount == 1
                    ? $"{snapshot} no longer lists the one database with file size rows in the {days} days before it, so its rows are left out as a dropped database's and storage is not projected."
                    : string.Create(CultureInfo.InvariantCulture, $"{snapshot} lists none of the {droppedCount:N0} databases with file size rows in the {days} days before it, so their rows are left out as dropped databases' and storage is not projected.");
        }

        return database is null
            ? $"No database file size rows in the {days} days before {Format(asOf)}, so storage is not projected. The database_size_stats collector has not run in them."
            : $"No file size rows for database {database} in the {days} days before {Format(asOf)}, so storage is not projected.";
    }

    /// <summary>#10525: the files in the order the storage section lists them. Files reaching a limit first, by date. Then every file that
    /// grows or cannot be dated, by headroom, and files that are not growing last, so a small static file never pushes a growing one off the list.</summary>
    internal static List<StorageFileProjection> OrderedFiles(StorageHeadroomResult result) => result.Files
        .OrderBy(f => ReachesLimit(f) ? 0 : f.Status == StorageProjectionStatus.NotGrowing ? 2 : 1)
        .ThenBy(f => f.Status == StorageProjectionStatus.AtLimit ? DateTime.MinValue : f.FullByUtc ?? DateTime.MaxValue)
        .ThenBy(f => f.HeadroomMb)
        .ThenBy(f => f.DatabaseName, StringComparer.Ordinal)
        .ThenBy(f => f.FileId)
        .ToList();

    /// <summary>How many of <paramref name="ordered"/> the storage section lists before any budget cut: every file that reaches its limit,
    /// up to <see cref="StorageFilesShownMost"/>, else <see cref="StorageFilesShown"/>.</summary>
    private static int ListedFiles(List<StorageFileProjection> ordered) =>
        Math.Min(Math.Min(Math.Max(StorageFilesShown, ordered.Count(ReachesLimit)), StorageFilesShownMost), ordered.Count);

    /// <summary>#10525: the storage section of <c>get_headroom_projection</c> over <paramref name="ordered"/>, or null with
    /// <paramref name="note"/> when there is no projection. Each file that reaches its limit carries its problem key and its mark (#10531),
    /// the reason left out when <paramref name="withReasons"/> is false.</summary>
    internal static StorageSection StorageSectionOf(
        StorageHeadroomResult? result, string? note, List<StorageFileProjection> ordered, Func<string?, PerfCastProblemMark?> markOf,
        DateTime marksNow, bool withReasons, bool storageOnly = false)
    {
        if (result is null)
            return new StorageSection(null, note, 0, null);

        int reaching = ordered.Count(ReachesLimit);
        int listed = ListedFiles(ordered);
        var listedFiles = ordered.Take(listed).ToList();

        /* #10643: left_out names files outside the files list the sections' cut shortens, so its names get their own share
           of the section budget. While they would pass it, every reason names one fewer file, and every count is kept. */
        List<object> LeftOut(int perReason) => result.LeftOut.Select(l => (object)new
        {
            kind = Snake(l.Kind.ToString()),
            reason = l.Reason,
            count = l.Count,
            first_files = l.FirstFiles.Take(perReason).Select(f => new { database = f.DatabaseName, file_id = f.FileId, file_name = f.FileName }).ToList(),
        }).ToList();
        int names = StorageHeadroomProjection.LeftOutNamesPerReason;
        while (names > 0 && Bytes(LeftOut(names)) > LeftOutNamesBytes)
        {
            names--;
        }

        string? NamesNote(int perReason) => !result.LeftOut.Any(l => l.FirstFiles.Count > perReason)
            ? null
            : perReason < names
                ? string.Create(CultureInfo.InvariantCulture, $"left_out names {(perReason == 1 ? "1 file" : $"{perReason} files")} for each reason, not {StorageHeadroomProjection.LeftOutNamesPerReason}, because {BudgetCutReason(storageOnly)}. Every count is kept.")
                : string.Create(CultureInfo.InvariantCulture, $"left_out names {(perReason == 1 ? "1 file" : $"{perReason} files")} for each reason, not {StorageHeadroomProjection.LeftOutNamesPerReason}, because the names would pass {LeftOutNamesBytes:N0} bytes of the section. Every count is kept.");

        /* #10677: the budget cut's steps. Each listed file is one, cut from the last, and once no file is listed each name left_out gives
           per reason is one, so the cut can take the section to no file and no name, and every count is kept. */
        object Node(int step)
        {
            int files = Math.Clamp(step - names, 0, listed);
            int perReason = Math.Clamp(step, 0, names);
            return Render(ordered.Take(files).ToList(), files < listed, perReason);
        }

        object Render(List<StorageFileProjection> shown, bool budgetCut, int perReason)
        {
            /* A cut to no file keeps the state and low_confidence of the files it would list, and its sentence names the budget. */
            var judged = shown.Count == 0 && budgetCut ? listedFiles : shown;
            var nearest = judged.FirstOrDefault();
            return new
            {
                state = Snake((nearest?.Headroom.State ?? PerfCastHeadroomState.NoData).ToString()),
                sentence = nearest is null
                    ? "No data file is projected: every file is left out, as left_out says."
                    : shown.Count == 0
                        ? $"No data file is listed here, because {BudgetCutReason(storageOnly)}. files_total and files_reaching_limit count them, and a call with database_name lists one database's."
                        : $"Nearest: {nearest.DatabaseName} file {nearest.FileName}. {nearest.Summary}",
                /* The nearest file's, or true when no listed file reaches its limit and any listed file is low confidence. */
                low_confidence = nearest is null || nearest.LowConfidence || (reaching == 0 && judged.Any(f => f.LowConfidence)),
                files_total = result.Files.Count,
                files_reaching_limit = reaching,
                files_shown = shown.Count,
                files_note = StorageFilesNote(shown.Count, result.Files.Count, budgetCut, storageOnly) is { } filesNote
                    ? NamesNote(perReason) is { } namesNote ? $"{filesNote} {namesNote}" : filesNote
                    : NamesNote(perReason),
                files = shown.Select(f =>
                {
                    var key = StorageProblemKey(f);
                    var mark = markOf(key);
                    return new
                    {
                        problem_key = key,
                        highlighted = key is null ? (bool?)null : Highlighted(mark, marksNow),
                        mark = ProblemMarkNode(mark, marksNow, withReasons),
                        database = f.DatabaseName,
                        file_id = f.FileId,
                        file_name = f.FileName,
                        volume = f.VolumeMountPoint,
                        status = Snake(f.Status.ToString()),
                        state = Snake(f.Headroom.State.ToString()),
                        low_confidence = f.LowConfidence,
                        used_mb = Math.Round(f.CurrentUsedMb, 1),
                        limit = new
                        {
                            kind = Snake(f.FirstLimit.Kind.ToString()),
                            resource = f.Limit.Resource,
                            value = Math.Round(f.Limit.Value, 1),
                            unit = f.Limit.Unit,
                            basis = f.Limit.Basis,
                        },
                        headroom_mb = Math.Round(f.HeadroomMb, 1),
                        headroom_multiplier = f.HeadroomMultiplier,
                        reached_at_multiplier = f.Headroom.ReachedAtMultiplier,
                        reached_at_utc = Format(f.Headroom.ReachedAtUtc),
                        slope_14d_mb_per_day = Round(f.Slope14dMbPerDay, 2),
                        slope_60d_mb_per_day = Round(f.Slope60dMbPerDay, 2),
                        projected_used_mb = Round(f.ProjectedUsedMbAtLookahead, 1),
                        fitted_used_mb = Round(f.FittedUsedMbAtLookahead, 1),
                        band_80_mb = Round(f.Band80MbAtLookahead, 1),
                        band_95_mb = Round(f.Band95MbAtLookahead, 1),
                        sentence = f.Summary,
                    };
                }).ToList(),
                left_out = LeftOut(perReason),
                assumptions = result.Assumptions.Select(a => new { key = a.Key, sentence = a.Sentence }).ToList(),
            };
        }

        return new StorageSection(Node(listed + names), null, listed + names, Node);
    }

    /// <summary>
    /// #10630: the answer for a window with no counted CPU hour. The status is unavailable, as for the CPU section, and the storage
    /// section, which reads no CPU, is read and returned on its own, cut to <see cref="SectionsBytes"/> as on a full answer. The limits
    /// section needs the CPU projection's cores, so it is not read. Each listed file carries its problem key and mark as on a full answer
    /// (#10531), the reasons left out when the section with them would pass its budget. With <paramref name="tenantsToAdd"/> the tenants
    /// are read as on a full answer and storage takes them, CPU is not offered them, and tenants_status is answered (#10528).
    /// With <paramref name="anchored"/> (as_of given) each mark is taken as it stood at the window's end, as on a full answer (#10690).
    /// </summary>
    private static async Task<string> StorageOnlyAsync(
        NpgsqlDataSource postgres, NoCpuHourAnswer noCpu, string? databaseName, int lookbackDays, int lookaheadDays, int? tenantsToAdd,
        string? tenantTemplate, DarlingMcpHeadroomTenants.TenantAsk tenantAsk, TimeSpan tenantReadDeadline, bool anchored, ILogger? logger, CancellationToken cancellationToken)
    {
        DarlingMcpHeadroomTenants.TenantAnswer? tenants = null;
        if (tenantsToAdd is { } tenantCount)
        {
            tenants = await DarlingMcpHeadroomTenants.ReadAsync(postgres, noCpu.Server.ServerId, noCpu.Server.DisplayName, noCpu.Read, noCpu.WindowEnd,
                lookbackDays, tenantCount, tenantTemplate, tenantAsk, tenantReadDeadline, logger, cancellationToken);
            if (tenants.Refusal is { } tenantRefusal)
                return tenantRefusal;
        }

        var tenantStorage = tenants?.Result?.Storage;
        var (storageResult, storageNote, storageUpper) = await StorageProjectAsync(
            postgres, noCpu.Server.ServerId, DarlingMcpHeadroomTenants.StorageDatabaseName(databaseName, tenantStorage), noCpu.WindowEnd, lookaheadDays, BoxedSqlServer(noCpu.Read), cpuAnswered: false, logger, cancellationToken,
            DarlingMcpHeadroomTenants.Addition(tenantStorage), DarlingMcpHeadroomTenants.UpperAddition(tenantStorage),
            DarlingMcpHeadroomTenants.DatabaseAddition(tenantStorage), DarlingMcpHeadroomTenants.UpperDatabaseAddition(tenantStorage));
        var tenantsNode = DarlingMcpHeadroomTenants.Node(tenants, tenantsToAdd ?? 0, tenantTemplate, null, NoCpuHourTenantsReason(tenantsToAdd ?? 0),
            DarlingMcpHeadroomTenants.AddsStorage(tenantStorage) ? storageResult : null, storageUpper);
        var orderedFiles = storageResult is null ? [] : OrderedFiles(storageResult);
        var raisedKeys = orderedFiles.Take(ListedFiles(orderedFiles)).Select(StorageProblemKey).OfType<string>().ToList();
        var (storedMarks, marksNote) = await ReadMarksAsync(postgres, noCpu.Server.ServerId, raisedKeys, logger, cancellationToken);
        var marks = anchored ? AnchoredMarks(storedMarks, noCpu.WindowEnd) : storedMarks;
        PerfCastProblemMark? MarkOf(string? key) => key is not null && marks.TryGetValue(key, out var m) ? m : null;
        var storage = StorageSectionOf(storageResult, storageNote, orderedFiles, MarkOf, noCpu.WindowEnd, withReasons: true, storageOnly: true);
        if (marks.Values.Any(m => !string.IsNullOrEmpty(m.Reason)) && Bytes(storage.Node) > SectionsBytes)
        {
            storage = StorageSectionOf(storageResult, storageNote, orderedFiles, MarkOf, noCpu.WindowEnd, withReasons: false, storageOnly: true);
            marksNote ??= ReasonsLeftOutNote;
        }

        var storageNode = storage.Node;
        for (int shown = storage.Shown; storage.Relist is not null && shown > 0 && Bytes(storageNode) > SectionsBytes;)
        {
            shown--;
            storageNode = storage.Relist(shown);
        }
        return JsonSerializer.Serialize(new
        {
            status = "unavailable",
            message = $"{noCpu.Message} The storage section reads no CPU, so it is answered on its own. The CPU and limits sections are not.",
            server = noCpu.Server.DisplayName,
            database = string.IsNullOrWhiteSpace(databaseName) ? null : databaseName.Trim(),
            as_of = Format(noCpu.WindowEnd),
            lookback_days = lookbackDays,
            lookahead_days = lookaheadDays,
            storage = storageNode,
            storage_note = storage.Note,
            marks_note = marksNote,
            tenants_status = tenants?.Status,
            tenants = tenantsNode,
            tenants_note = tenants?.Note,
        }, McpHelpers.JsonOptions);
    }

    /// <summary>#10528: why the tenants section offers no CPU on an answer with no counted CPU hour. Its subject follows
    /// <paramref name="tenants"/>, tenants_to_add (#11040).</summary>
    internal static string NoCpuHourTenantsReason(int tenants) =>
        $"{(tenants == 1 ? "The tenant is" : "The tenants are")} not offered for CPU: the window has no counted CPU hour, so CPU is not projected.";

    /// <summary>One CPU projection as <c>get_headroom_projection</c> computes it (#10531): the server, the window's end, the store read and
    /// the engine's projection. <c>save_perfcast_projection</c> saves the same one.</summary>
    internal sealed record HeadroomComputation(
        (int ServerId, string ServerName, string DisplayName) Server, DateTime WindowEnd, HeadroomCpuRead Read, CpuProjection Projection)
    {
        /// <summary>get_headroom_projection's guardrail, read as of <see cref="WindowEnd"/> before the projection. Null for the save, which never
        /// reads it.</summary>
        public PerfCastGuardrailResult? Guardrail { get; init; }

        /// <summary>The request <see cref="Projection"/> was projected from. get_headroom_projection's limits section re-projects it at today's
        /// queries (#10526).</summary>
        public required CpuProjectionRequest Request { get; init; }
    }

    /// <summary>A computation, or null with the refusal or status the tool answers instead.</summary>
    internal sealed record HeadroomComputeAnswer(HeadroomComputation? Computation, string? Refusal)
    {
        /// <summary>Set when the server resolved and the window held no counted CPU hour (#10630): what
        /// <c>get_headroom_projection</c> needs to read the storage section on its own. Null on every other refusal.</summary>
        public NoCpuHourAnswer? NoCountedCpuHour { get; init; }
    }

    /// <summary>The server, the window's end, the store read and the unavailable sentence of a window with no counted CPU hour.</summary>
    internal sealed record NoCpuHourAnswer(
        (int ServerId, string ServerName, string DisplayName) Server, DateTime WindowEnd, HeadroomCpuRead Read, string Message);

    /// <summary>The computation <c>save_perfcast_projection</c> saves (#10531): <see cref="ComputeAsync"/>, the path
    /// <c>get_headroom_projection</c> answers from, never quiet, so a quiet server's projection is saved with every hour, and with no guardrail
    /// read.</summary>
    internal static Task<HeadroomComputeAnswer> ComputeProjectionAsync(
        NpgsqlDataSource postgres, string? server_name, int lookback_days, int lookahead_days, double queries_multiplier, string? level_shift,
        string? as_of, NameClash nameClash, CancellationToken cancellationToken) =>
        ComputeAsync(postgres, server_name, lookback_days, lookahead_days, queries_multiplier, level_shift, as_of, nameClash, forSave: true, null, cancellationToken);

    /// <summary>The arguments' checks, the server, the store read and the projection both <c>get_headroom_projection</c> and
    /// <c>save_perfcast_projection</c> answer from (#10531).
    /// <paramref name="nameClash"/> is how a name that fits more than one server is treated: a write refuses it. With <paramref name="forSave"/>
    /// false (the read) the guardrail is read as of the window's end before the projection, and a tripped one turns the quiet answer off, so a
    /// tripped answer carries its hours with the 95% band. With it true (the save) the guardrail is not read and the answer is never quiet.</summary>
    private static async Task<HeadroomComputeAnswer> ComputeAsync(
        NpgsqlDataSource postgres, string? server_name, int lookback_days, int lookahead_days, double queries_multiplier, string? level_shift,
        string? as_of, NameClash nameClash, bool forSave, PerfCastGuardrailSetting? guardrailSetting, CancellationToken cancellationToken,
        EarlySections? early = null)
    {
        if (lookback_days < 1 || lookback_days > MaxLookbackDays)
            return new(null, McpHelpers.Refusal("lookback_days", $"Invalid lookback_days value '{lookback_days}'. Must be 1-{MaxLookbackDays}."));
        if (lookahead_days < 1 || lookahead_days > MaxLookaheadDays)
            return new(null, McpHelpers.Refusal("lookahead_days", $"Invalid lookahead_days value '{lookahead_days}'. Must be 1-{MaxLookaheadDays}."));
        if (!double.IsFinite(queries_multiplier) || queries_multiplier <= 0 || queries_multiplier > MaxQueriesMultiplier)
            return new(null, McpHelpers.Refusal("queries_multiplier", string.Create(CultureInfo.InvariantCulture, $"Invalid queries_multiplier value '{queries_multiplier}'. Must be above 0 and at most {MaxQueriesMultiplier:0}.")));
        LevelShiftChoice choice;
        switch (level_shift?.Trim().ToLowerInvariant())
        {
            case null or "":
                choice = LevelShiftChoice.Unresolved;
                break;
            case "since_step":
                choice = LevelShiftChoice.SinceStep;
                break;
            case "exclude":
                choice = LevelShiftChoice.Exclude;
                break;
            case "keep_both":
                choice = LevelShiftChoice.KeepBoth;
                break;
            default:
                return new(null, McpHelpers.Refusal("level_shift", $"Invalid level_shift value '{level_shift}'. Must be since_step, exclude or keep_both."));
        }

        /* #11404: the rollup coverage the sections route on is probed from here, beside the server resolve and the CPU read. */
        early?.StartCoverageProbe();
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, nameClash);
        if (error != null) return new(null, error);
        var validation = DarlingReadWindow.Validate(lookback_days * 24, as_of, MaxLookbackDays * 24, out var windowEnd);
        if (validation != null) return new(null, validation);

        /* #11404: the engine kind read, the plan_risk section (from the hour list) and the storage read start as soon as the server is
           known, beside the CPU read. */
        early?.OnServerResolved(resolved, windowEnd);
        return await ComputeResolvedAsync(postgres, resolved, lookback_days, lookahead_days, queries_multiplier, choice, windowEnd, forSave, guardrailSetting, readGuardrail: true, cancellationToken, early);
    }

    /// <summary>#10531: what the rule that raised each kind sees in one server's data as of <paramref name="nowUtc"/>, through the read's own path
    /// with the read's default inputs (28 days back and ahead, today's queries, every week used, every database): the problem keys raised,
    /// and the keys the rules evaluated. The CPU rule evaluates <c>cpu:crossed</c> when the CPU section is computed with a verdict (not no_data,
    /// no_date or untested) and a counted CPU hour falls in the <see cref="StorageHeadroomProjection.RecentSampleDays"/> days before now, the
    /// storage rule's own freshness rule. The storage rule evaluates the key of every data file the projection projects with a verdict (not
    /// no_date, as on too little history or uneven growth). A file left out of the projection (no sample in the 3 days before, missing from
    /// its database's latest collection, no limit, not a data file), a file whose name was collected empty, a section with no data, a server
    /// whose engine edition is not read (so the 16 TB cap rule is unknown), a storage read that fails and a key no rule makes are not
    /// evaluated, so their marks are neither seen nor checked and a gap in collection never reads as a resolution. A storage read that fails
    /// keeps the CPU verdict and names the failure in <see cref="PerfCastRaisedProblems.StorageFailure"/>. A CPU read that throws is the
    /// caller's to catch. <paramref name="logger"/> takes the warning when the storage read's database states snapshot read fails open.</summary>
    internal static async Task<PerfCastRaisedProblems> RaisedProblemsAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) server, DateTime nowUtc, CancellationToken cancellationToken,
        ILogger? logger = null)
    {
        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc);
        var keys = new HashSet<string>(StringComparer.Ordinal);
        var evaluated = new HashSet<string>(StringComparer.Ordinal);
        /* The guardrail turns only the quiet answer and the band off, never the CPU state cpu:crossed is raised from, so the pass does
           not read it (#10690). */
        var computed = await ComputeResolvedAsync(
            postgres, server, MaxLookbackDays, MaxLookaheadDays, 1.0, LevelShiftChoice.Unresolved, now, forSave: false, null, readGuardrail: false, cancellationToken);
        var recentFrom = now.AddDays(-StorageHeadroomProjection.RecentSampleDays);
        if (computed.Computation is { } c && HasVerdict(c.Projection.Summary.Headroom.State)
            && c.Read.CpuHours.Any(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes && h.HourUtc >= recentFrom))
        {
            evaluated.Add(CpuCrossedKey);
            if (CpuProblemKey(c.Projection) is { } cpuKey)
                keys.Add(cpuKey);
        }

        /* The read's 16 TB cap rule needs the engine edition, read with the CPU samples whether or not an hour counted. */
        if ((computed.Computation?.Read ?? computed.NoCountedCpuHour?.Read) is not { } editionRead)
            return new PerfCastRaisedProblems(keys, evaluated);

        List<StorageFileSeries> series;
        try
        {
            series = await DarlingPerfCastStorageReader.GetFileSeriesAsync(postgres, server.ServerId, null, now, McpCommandDeadlines.ReadSeconds, cancellationToken, logger);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            /* As in the read, a storage failure never costs the CPU verdict: the storage keys are not evaluated this pass. */
            return new PerfCastRaisedProblems(keys, evaluated) { StorageFailure = $"{ex.GetType().Name}: {ex.Message}" };
        }

        if (series.Count > 0)
        {
            foreach (var file in StorageHeadroomProjection.Project(series, now, MaxLookaheadDays, 1m, BoxedSqlServer(editionRead)).Files)
            {
                if (StorageFileKey(file) is not { } key || !HasVerdict(file.Headroom.State))
                    continue;
                evaluated.Add(key);
                if (StorageProblemKey(file) is not null)
                    keys.Add(key);
            }
        }

        return new PerfCastRaisedProblems(keys, evaluated);
    }

    /// <summary>#10531: false for a state that gives no verdict on the limit (no data, no date, untested), so its key is not evaluated.</summary>
    private static bool HasVerdict(PerfCastHeadroomState state) =>
        state is not (PerfCastHeadroomState.NoData or PerfCastHeadroomState.NoDate or PerfCastHeadroomState.Untested);

    private static async Task<HeadroomComputeAnswer> ComputeResolvedAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int lookback_days, int lookahead_days,
        double queries_multiplier, LevelShiftChoice choice, DateTime windowEnd, bool forSave, PerfCastGuardrailSetting? guardrailSetting,
        bool readGuardrail, CancellationToken cancellationToken, EarlySections? early = null)
    {
        var start = windowEnd.AddDays(-lookback_days);

        /* #11404: the CPU counts and load reads start with the CPU hours read. The resize read needs only the CPU hours, so it starts the
           moment those are in, when one is counted (the test below), and runs beside the counts, load and guardrail reads. plan_risk is
           already running from the hour list, and stays only when one is counted. */
        var read = await DarlingHeadroomReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, McpCommandDeadlines.ReadSeconds,
            early is null ? null : hours => early.OnCpuHours(resolved, windowEnd, hours), cancellationToken);
        ReadScope.NoteSource(ReadScope.SourceRaw);

        if (!read.CpuHours.Any(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes))
        {
            var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "cpu_utilization", cancellationToken);
            if (unmet is not null) return new(null, unmet);
            var message = read.CpuHours.Count == 0
                ? $"No CPU sample in the {lookback_days}-day window ending {Format(windowEnd)}, so there is nothing to project from. The cpu_utilization collector has not run in it."
                : string.Create(CultureInfo.InvariantCulture, $"No counted CPU hour in the {lookback_days}-day window ending {Format(windowEnd)}: {read.CpuHours.Count} hours hold CPU samples, but none has {CpuHeadroomEngine.MinimumSampledMinutes} sampled minutes, so there is nothing to project from.");
            return new(null, McpHelpers.Status("unavailable", message)) { NoCountedCpuHour = new(resolved, windowEnd, read, message) };
        }

        var guardrail = forSave || !readGuardrail ? null : await DarlingMcpPerfCastGuardrail.ReadAsync(postgres, resolved.ServerId, windowEnd, guardrailSetting, cancellationToken);
        var request = new CpuProjectionRequest(
            read.CpuHours, read.CpuCounts, read.LoadHours, windowEnd, lookahead_days, queries_multiplier, choice,
            CpuHeadroomEngine.DefaultLimitPercent, resolved.DisplayName, lookback_days, read.ClockCaptures,
            AllowQuiet: !forSave && guardrail?.Tripped != true);
        var projection = CpuHeadroomEngine.Project(request);
        return new(new HeadroomComputation(resolved, windowEnd, read, projection) { Guardrail = guardrail, Request = request }, null);
    }

    /// <summary>The assumptions a computation states: the engine's, then the store read's (the CPU count source, load collections with no
    /// interval, no load source) through <see cref="HeadroomCpuRead.ReadAssumptions"/>, the same list the Viewer's PerfCast tab shows
    /// (#10529).</summary>
    internal static List<PerfCastAssumption> AssumptionsOf(HeadroomComputation computed)
    {
        var (_, _, read, projection) = computed;
        return projection.Summary.Assumptions.Concat(read.ReadAssumptions()).ToList();
    }
}

/// <summary>#10531: the problem keys <c>get_headroom_projection</c>'s rules raise for one server as of a moment (<see cref="Keys"/>), and every
/// key they evaluated (<see cref="Evaluated"/>, which holds every raised key). A mark whose key was not evaluated is neither seen nor
/// checked.</summary>
internal sealed record PerfCastRaisedProblems(IReadOnlySet<string> Keys, IReadOnlySet<string> Evaluated)
{
    /// <summary>The storage read's failure when it threw, so no storage key was evaluated, else null. The CPU verdict stands.</summary>
    public string? StorageFailure { get; init; }

    /// <summary>Nothing raised and nothing evaluated: a server no longer registered.</summary>
    public static PerfCastRaisedProblems None { get; } = new(new HashSet<string>(), new HashSet<string>());

    /// <summary>True when a rule evaluated <paramref name="problemKey"/> in this read, so the key's absence from <see cref="Keys"/> means the
    /// rule looked at that problem and did not raise it.</summary>
    public bool Checks(string problemKey) => Evaluated.Contains(problemKey);
}
