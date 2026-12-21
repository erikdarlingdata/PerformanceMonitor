/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// One row of the <c>analysis_muted</c> registry, as the viewer's Recommendations tab needs it to mark a displayed finding muted and to offer
/// the unmute (it needs the <c>mute_id</c>, which <see cref="PgFindingStore.GetMutedHashesSql"/> omits). <c>ServerId</c> is nullable because a
/// mute can be global (<c>server_id IS NULL</c>).
/// </summary>
public sealed record MutedStory(
    long MuteId,
    int? ServerId,
    string StoryPathHash,
    string StoryPath,
    DateTime MutedDate,
    string? Reason);

/// <summary>
/// What one <see cref="PgFindingStore.MuteStoryAsync"/> call did to the registry (#3653 A15/A16). Three outcomes, because the caller acts
/// differently on each: a new row means the pattern was live until this call, an existing row means nothing changed, a failure means nothing
/// is muted. The Lite twin (<c>FindingStore.MuteStoryAsync</c>) returns the same type by name and never returns <see cref="Failed"/>, because
/// its store throws instead of swallowing.
/// </summary>
public enum MuteRegistration
{
    /// <summary>A new registry row was written: this (scope, hash) was not muted before the call.</summary>
    Registered,

    /// <summary>
    /// No row was written because the registry already held this (scope, hash). The mute was in force before
    /// the call and still is; a caller that wanted to change its reason has nothing to change it on.
    /// </summary>
    AlreadyMuted,

    /// <summary>The INSERT failed (logged, as every read-back surface here logs); the registry is as it was.</summary>
    Failed,
}

/// <summary>
/// The result of <see cref="PgFindingStore.MuteStoryAsync"/>: what happened and, when a row was written, the <c>story_path</c> it carries, or
/// <c>null</c> when the store could not learn the path and stored the hash in its place (the column cannot be NULL without a rung).
/// <c>StoryPath</c> is <c>null</c> for <see cref="MuteRegistration.AlreadyMuted"/> and <see cref="MuteRegistration.Failed"/> too.
/// </summary>
public sealed record MuteWriteResult(MuteRegistration Registration, string? StoryPath);

/// <summary>
/// What one <c>unmute_analysis_finding</c> call did (#6383): the registry rows it removed (each with the story path, reason and date the
/// mute carried, so the answer can say what was undone and rebuild the mute call) and how many deletes the store refused or failed. A failure
/// is counted, not thrown, because the store's writes log and swallow.
/// </summary>
public sealed record UnmuteWriteResult(IReadOnlyList<MutedStory> Removed, int Failed);

/// <summary>
/// Persists analysis findings to Darling's Postgres store (the V4 <c>analysis_findings</c> / <c>analysis_muted</c> tables) and checks for
/// muted story hashes, the write side of the analysis pipeline, with the DASHBOARD twin's method surface and semantics
/// (SqlServerFindingStore): the two-phase <see cref="FilterMutedFindingsAsync"/> then <see cref="InsertFindingsAsync"/> write (survivors are
/// enriched and get their RemediationAction BUILT between the phases, so the action is persisted as <c>remediation_action_json</c> via the
/// shared <see cref="AlertContextSerializer"/>), plus Lite's single-pass <see cref="SaveFindingsAsync"/>, the composition of the two phases.
///
/// <para>
/// Postgres discipline (see PgCollectorRowWriter/PgAlertHistoryStore): every timestamp is written naive-UTC Kind-Unspecified (Npgsql 6+
/// rejects Kind-Utc against <c>timestamp</c>) and tagged Utc on read. "now" is always a bound parameter, never a bare <c>now()</c>
/// (timestamptz would compare in the PG server's time zone). Finding/mute ids come from the shared <see cref="CollectionIdGenerator"/>. The
/// schema is migration-owned (V4), so there is no EnsureTablesExist: the service migrates on startup.
/// </para>
///
/// <para>
/// Deliberate reconciliations with the twins, toward the richer behavior: <see cref="FilterMutedFindingsAsync"/> copies
/// <c>story.DatabaseName</c> onto the finding (Lite does, the Dashboard twin persists NULL), and <see cref="GetLatestFindingsSql"/> selects
/// <c>remediation_action_json</c> too (the Dashboard twin omits it from that read and guards its reader by field count). Both reads share one
/// column list.
/// </para>
///
/// <para>
/// Error discipline mirrors the Dashboard twin: reads log and return empty, and the mute-hash read fails OPEN (an unreadable mute registry
/// lets findings through rather than suppressing them). <see cref="InsertFindingsAsync"/> is the ONE exception (#2448): the batch is
/// all-or-nothing, so there is nothing to degrade to between "all persisted" and "none persisted". Swallowing it would let
/// <c>DarlingAnalysisService</c> set LastAnalysisTime, fire AnalysisCompleted and log "Analysis complete" over a store holding none of the
/// findings. So it logs the detail only it knows and rethrows, and the pass reports itself failed, as the Lite twin does by never catching.
/// </para>
/// </summary>
public sealed class PgFindingStore
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;

    /* #4737: resolves the target's clock over the prior-weeks read window; the once-per-process notes (a zone id
       this host cannot resolve) go to the same log as the store's own lines. */
    private readonly BaselineLocalClock _localClock;

    public PgFindingStore(NpgsqlDataSource postgres, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
        _localClock = new BaselineLocalClock(message => _logger?.LogInformation("{Message}", message));
    }

    /* SQL is exposed const so Darling.Tests can pin the dialect ungated ($N positional
       parameters, no bare now(), no N'' literals) — the DarlingAlertReadAdapter pattern. */

    public const string InsertFindingSql = @"
INSERT INTO analysis_findings
    (finding_id, analysis_time, server_id, server_name, database_name,
     time_range_start, time_range_end, severity, confidence, category,
     story_path, story_path_hash, story_text,
     root_fact_key, root_fact_value, leaf_fact_key, leaf_fact_value, fact_count,
     incident_id, remediation_action_json, drill_down_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)";

    /*
        #2506: the UPPER bound ($3). Without it an as_of anchor could only move the window's start EARLIER, and every anchored read still
        returned everything up to now, so the anchor validated while the answer was unchanged. It binds ONLY when the caller anchored.
        Unanchored, $3 is NoUpperBound and the read is the half-open window. See that field for why "now" is the wrong default.
    */
    public const string GetRecentFindingsSql = @"
SELECT finding_id, analysis_time, server_id, server_name, database_name,
       time_range_start, time_range_end, severity, confidence, category,
       story_path, story_path_hash, story_text,
       root_fact_key, root_fact_value, leaf_fact_key, leaf_fact_value, fact_count,
       incident_id, remediation_action_json, drill_down_json
FROM analysis_findings
WHERE server_id = $1
AND   analysis_time > $2
AND   analysis_time <= $3
ORDER BY analysis_time DESC, severity DESC
LIMIT $4";

    /*
        #3467: the latest-batch read excludes SAME_STATEMENT_PILEUP rows from DEFINING the batch, and overlays the ones NEWER than it. The
        MAX(analysis_time) contract (#2448) is that the newest batch is one indivisible statement about the server: the complete output of one
        analysis pass. Pileup findings are written per collection sweep, one or two rows at a time, so letting one claim the MAX would replace
        the last complete pass with a single-row "analysis" and make the server read HEALTHIER mid-incident. The overlay is self-limiting: a
        pileup row is visible from its firing until the next scheduled pass completes (at most the analysis interval), then ages out of
        "latest" while remaining in the windowed reads and its incident's occurrence trail. The epoch COALESCE keeps pileup rows visible where
        no scheduled batch exists to anchor on: a young install whose pileup fired before the 24-hour data-span gate let a first batch exist,
        or an install where analysis was toggled off after pileup rows landed (the pileup sweep rides the same analysis-enabled gate).
        Lite's FindingStore carries the identical shape, pinned by
        SameStatementPileupSourceCensusTests.BothFindingStores_CarveThePileupRowsOutOfTheLatestBatch_Identically.
    */
    public const string GetLatestFindingsSql = @"
SELECT finding_id, analysis_time, server_id, server_name, database_name,
       time_range_start, time_range_end, severity, confidence, category,
       story_path, story_path_hash, story_text,
       root_fact_key, root_fact_value, leaf_fact_key, leaf_fact_value, fact_count,
       incident_id, remediation_action_json, drill_down_json
FROM analysis_findings
WHERE server_id = $1
AND   (
    analysis_time = (
        SELECT MAX(analysis_time) FROM analysis_findings
        WHERE server_id = $1 AND root_fact_key <> 'SAME_STATEMENT_PILEUP'
    )
    OR (
        root_fact_key = 'SAME_STATEMENT_PILEUP'
        AND analysis_time > COALESCE((
            SELECT MAX(analysis_time) FROM analysis_findings
            WHERE server_id = $1 AND root_fact_key <> 'SAME_STATEMENT_PILEUP'
        ), TIMESTAMP '1970-01-01')
    )
)
ORDER BY severity DESC";

    /* server_id = 0 rows are legacy all-servers mutes written by the pre-fix MCP tool path
       (no real server has id 0); honor them as global, alongside the canonical NULL. */
    public const string GetMutedHashesSql = @"
SELECT story_path_hash FROM analysis_muted
WHERE server_id = $1 OR server_id IS NULL OR server_id = 0";

    /* Same per-server + global span as GetMutedHashesSql (NULL, plus legacy server_id = 0 all-servers
       rows), but carries mute_id/story_path so the viewer can mark a finding muted and delete the exact
       registry row on unmute. */
    public const string GetMutedStoriesSql = @"
SELECT mute_id, server_id, story_path_hash, story_path, muted_date, reason
FROM analysis_muted
WHERE server_id = $1 OR server_id IS NULL OR server_id = 0";

    /* #3653 A15/A16: one statement does three things, and the reasons live on MuteStoryAsync. (1) story_path is the caller's when it has one
       ($4), else the newest retained finding's path for the hash (the hash is a function of the path alone, InferenceEngine.ComputeHash, so
       any row carrying it names the same path), else the hash itself, because the column is NOT NULL and the viewer's own mute button writes
       the hash as the placeholder for an empty path. (2) NOT EXISTS makes the write idempotent per (scope, hash): a scope is one server_id,
       with NULL and the legacy 0 both meaning "every server" (COALESCE folds them, as every reader here does). analysis_muted has no unique
       key over the pair and adding one is a rung, so this is a guarded INSERT: two callers muting the same pattern in the same instant can
       both land, a duplicate the readers tolerate (hash-set semantics, and the viewer unmutes the smallest mute_id). (3) RETURNING tells the
       caller whether a row was written and its path: zero rows back is "already muted", not a failure. The hash predicate rides
       idx_analysis_muted_hash and the path subquery idx_analysis_findings_hash. */
    public const string MuteStorySql = @"
INSERT INTO analysis_muted (mute_id, server_id, story_path_hash, story_path, muted_date, reason)
SELECT $1, $2, $3,
       COALESCE(
           $4,
           (SELECT f.story_path FROM analysis_findings f
            WHERE f.story_path_hash = $3
            ORDER BY f.analysis_time DESC
            LIMIT 1),
           $3),
       $5, $6
WHERE NOT EXISTS (
    SELECT 1 FROM analysis_muted m
    WHERE m.story_path_hash = $3
      AND COALESCE(m.server_id, 0) = COALESCE($2, 0))
RETURNING story_path";

    public const string UnmuteStorySql = "DELETE FROM analysis_muted WHERE mute_id = $1";

    /* #3541 A14: how many STORED findings a mute's story_path_hash matches right now, so the mute verb can
       report what it matched rather than only that it wrote. Two statements rather than one with a nullable
       parameter, so the all-servers form is a plain equality on the hash index (idx_analysis_findings_hash)
       and the scoped form is that plus server_id, both sub-second by shape on the retained population. */
    public const string CountFindingsWithHashSql = @"
SELECT count(*) FROM analysis_findings
WHERE story_path_hash = $1";

    public const string CountFindingsWithHashForServerSql = @"
SELECT count(*) FROM analysis_findings
WHERE story_path_hash = $1 AND server_id = $2";

    public const string CleanupOldFindingsSql = "DELETE FROM analysis_findings WHERE analysis_time < $1";

    /* #8012: the distinct story paths one server has stored under one root, across the findings retention, for the
       analysis page hold's wider-path seed. Four columns and no drill-down. server_id rides the leading column of
       idx_analysis_findings_time (a bitmap index scan on a fleet-sized table); root_fact_key filters the rows it
       admits, and the DISTINCT folds a root's thirty days of runs to its handful of paths. */
    public const string GetStoryPathsSql = @"
SELECT DISTINCT story_path_hash, story_path, category, fact_count
FROM analysis_findings
WHERE server_id = $1
AND   root_fact_key = $2";

    /* #3653 item 3 (Q3): the prior weeks, for RecurrenceLabeler, in ONE statement per analysis pass, not one per story. $1 server, $2 the
       lower bound (RecurrenceLabeler.ReadLowerBoundUtc: three weeks and an hour of slack), $3 the pass's reference instant, the exclusive
       upper bound: this pass has not persisted yet, and earlier passes inside this hour are this week, not a prior one.

       The slot is on the TARGET's clock (#4737). analysis_time is naive UTC, so each row is shifted by BaselineLocalClock.LocalAnalysisTimeSql
       (the offset in force AT THAT ROW) before the hour and weekday are taken: $4 is the instant the offset changed (the window's end when it
       did not), $5 the offset in minutes before it, $6 from it on, the same three numbers the baseline statements bind, resolved by the caller
       over [$2, $3) from the zone id when the server has one. $7 and $8 are the reference's own local hour and weekday (0 = Sunday), taken by
       the caller from that same clock, so the rows and the slot cannot sit on different offsets. One offset for all 21 days would leave every
       row older than a clock change an hour off the slot.

       The zone id is filled only on SQL Server 2022 and later and on Azure. A server without one (SQL Server before 2022) has only its offset,
       so the caller binds it with $5 = $6 (wrong by an hour across a clock change, no worse). A server with no offset row (a PostgreSQL
       target) binds 0/0, which is UTC. The caller keeps the raw offset (NULL when there is none) to tell the labeler which wording to write.

       Two row families come back from one scan of idx_analysis_findings_time: every chain that fired in the SAME slot (the recurrence arm),
       and every RUNNING_JOBS-rooted card in ANY slot (the moved-window arm: a job that slid is in a different slot). Rows collapse to one per
       (chain, root key, local hour bucket), because the engine re-persists every story every cycle (FindingOccurrences: 27.9x mean) and "fired
       in that hour" is one fact however many passes ran. story_text is read for the job rows ONLY, through the CASE, because the frozen job
       card is the one place a prior week's job NAME survives (Fact.ObjectName is not a finding-row column). MAX over the hour is a
       deterministic pick when two passes named different jobs, and the labeler compares the recovered name against this pass's, so a wrong
       pick labels nothing.

       #7450: chain_fired_hours is the number of distinct local hours of the window the chain has a saved row in, and chain_span_hours the
       hours from its first saved row to its last, both ends counted. A chain that fires in more than half its own span fires nearly all the
       time, and its same-slot weeks say nothing about a schedule, where a weekly job fires in a handful of hours across hundreds. The span is
       the chain's own, so no record of "the server was analysed in that hour" is needed (a pass that saved nothing leaves no row). Both come
       off local_rows, the one scan, which feeds the chain_hours CTE and the final select. Buckets are local hours, so a clock change moves the
       counts by at most one hour.

       Identical to Lite's FindingStore.GetPriorOccurrencesSql: the server's clock is a separate one-row read (PgBaselineProvider.ServerClockSql
       here, BaselineProvider.ServerClockSql there), so nothing here names a table the two products spell differently. A source pin in
       Darling.Tests holds the two equal. */
    public const string GetPriorOccurrencesSql = @"
WITH local_rows AS
(
    SELECT
        f.story_path_hash,
        f.root_fact_key,
        f.story_text,
        date_trunc('hour', " + BaselineLocalClock.LocalAnalysisTimeSql + @") AS local_bucket
    FROM analysis_findings AS f
    WHERE f.server_id = $1
    AND   f.analysis_time >= $2
    AND   f.analysis_time <  $3
),
chain_hours AS
(
    SELECT
        story_path_hash AS chain_hash,
        COUNT(DISTINCT local_bucket) AS chain_fired_hours,
        CAST(EXTRACT(EPOCH FROM (MAX(local_bucket) - MIN(local_bucket))) / 3600 AS INTEGER) + 1 AS chain_span_hours
    FROM local_rows
    GROUP BY story_path_hash
)
SELECT
    story_path_hash,
    root_fact_key,
    local_bucket,
    MAX(CASE WHEN root_fact_key = 'RUNNING_JOBS' THEN story_text END) AS job_story_text,
    MAX(chain_fired_hours) AS chain_fired_hours,
    MAX(chain_span_hours) AS chain_span_hours
FROM local_rows
JOIN chain_hours ON chain_hash = story_path_hash
WHERE (EXTRACT(HOUR FROM local_bucket) = $7 AND EXTRACT(DOW FROM local_bucket) = $8)
OR    root_fact_key = 'RUNNING_JOBS'
GROUP BY story_path_hash, root_fact_key, local_bucket
ORDER BY local_bucket, story_path_hash";

    /// <summary>
    /// Mute-filters the stories and materializes the SURVIVING findings, WITHOUT inserting them (the Dashboard twin's D2/P2 reorder). The
    /// orchestrator then enriches the survivors and builds and attaches each finding's RemediationAction before
    /// <see cref="InsertFindingsAsync"/>, so the BUILT action is persisted on the row. Absolution stories (severity 0) and muted hashes are
    /// dropped here and never enriched. The context window is persisted as it arrives: Darling's window is already the naive UTC the store
    /// keeps, and <c>AnalysisContext.ServerUtcOffset</c> stays zero here (#4737).
    /// </summary>
    public async Task<List<AnalysisFinding>> FilterMutedFindingsAsync(
        List<AnalysisStory> stories, AnalysisContext context)
    {
        if (stories is null)
        {
            throw new ArgumentNullException(nameof(stories));
        }
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        return FilterMuted(stories, context, await ReadMutedHashesAsync(context));
    }

    /// <summary>
    /// #12014: the mute rules read of <see cref="FilterMutedFindingsAsync"/>, on its own so an on-demand pass can start it beside its
    /// opening reads. A store that cannot open a connection logs and answers null, which <see cref="FilterMuted"/> turns into no findings. An
    /// unreadable rule table fails open inside <see cref="GetMutedHashesAsync"/>: the hashes read so far. An abandonment is not swallowed.
    /// </summary>
    public async Task<HashSet<string>?> ReadMutedHashesAsync(AnalysisContext context)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken);
            return await GetMutedHashesAsync(connection, context.ServerId, context.CancellationToken);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgFindingStore] FilterMutedFindingsAsync failed: {Message}", ex.Message);
            return null;
        }
    }

    /// <summary>The in-memory half of <see cref="FilterMutedFindingsAsync"/>: drops absolution stories and muted hashes. Null hashes (the read failed) leaves nothing.</summary>
    public List<AnalysisFinding> FilterMuted(List<AnalysisStory> stories, AnalysisContext context, HashSet<string>? mutedHashes)
    {
        ArgumentNullException.ThrowIfNull(stories);
        ArgumentNullException.ThrowIfNull(context);

        var analysisTime = NaiveUtcNow();
        var survivors = new List<AnalysisFinding>();
        if (mutedHashes is null)
        {
            return survivors;
        }

        try
        {
            foreach (var story in stories)
            {
                /* Skip absolution stories (severity 0) — they confirm health, not problems. */
                if (story.Severity <= 0)
                {
                    continue;
                }

                if (mutedHashes.Contains(story.StoryPathHash))
                {
                    continue;
                }

                survivors.Add(new AnalysisFinding
                {
                    FindingId = CollectionIdGenerator.Next(),
                    AnalysisTime = analysisTime,
                    ServerId = context.ServerId,
                    ServerName = context.ServerName,
                    DatabaseName = story.DatabaseName,
                    TimeRangeStart = context.TimeRangeStart,
                    TimeRangeEnd = context.TimeRangeEnd,
                    Severity = story.Severity,
                    Confidence = story.Confidence,
                    Category = story.Category,
                    StoryPath = story.StoryPath,
                    StoryPathHash = story.StoryPathHash,
                    IncidentId = story.IncidentId,
                    StoryText = story.StoryText,
                    RootFactKey = story.RootFactKey,
                    RootFactValue = story.RootFactValue,
                    LeafFactKey = story.LeafFactKey,
                    LeafFactValue = story.LeafFactValue,
                    FactCount = story.FactCount,
                    /* #3712: the corroboration components the notification layer routes on — in memory
                       only, like the root metadata below. */
                    MatchedAmplifiers = story.MatchedAmplifiers,
                    DefinedAmplifiers = story.DefinedAmplifiers,
                    /* #3691: the config levers the greedy walk skipped, so analyze_server can render their cards
                       beside this chain. In memory only, like the two above. */
                    SideLeafKeys = story.SideLeafKeys,
                    /* #3859: the typed chain beside the levers, in memory only like them — the drill-down
                       collectors and next_tools read THIS instead of splitting the rendered StoryPath on the
                       arrow, which is the six-site corruption surface the issue names. StoryPath is unchanged. */
                    PathKeys = story.Path,
                    /* Carried in-memory only; no analysis_findings column for it. */
                    RootFactMetadata = story.RootFactMetadata,
                    PageEvidence = story.PageEvidence,
                    /* #3691 lane 43: the root fact's ranked objects, in memory only like the metadata above —
                       analyze_server's root_fact renders them; a read-back finding has none. */
                    RootFactRanked = story.RootFactRanked
                });
            }
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] FilterMutedFindingsAsync failed: {Message}", ex.Message);
        }

        return survivors;
    }

    /// <summary>
    /// Inserts the (already mute-filtered, enriched, and action-attached) findings in one batched pass on a single connection, inside ONE
    /// transaction. Each row persists its BUILT <see cref="AnalysisFinding.Remediation"/> as <c>remediation_action_json</c> via the shared
    /// <see cref="AlertContextSerializer"/>, so a Darling finding's persisted action round-trips identically to a Dashboard one. Returns the
    /// same list for caller convenience, and the in-memory findings are unchanged.
    ///
    /// <para>#2448: a finding set is one indivisible statement about a server. Every row shares one <c>analysis_time</c> and
    /// <see cref="PgFindingStore.GetLatestFindingsSql"/> keys on <c>MAX(analysis_time)</c>, so a batch that lands four of forty rows before the
    /// store faults reads as a complete analysis that found four problems, and the server looks HEALTHIER. Rolling the batch back leaves the
    /// PREVIOUS pass as the newest complete set: stale, stamped with its own older <c>analysis_time</c>, and incapable of misleading anyone.</para>
    ///
    /// <para>There is no per-row failure isolation. PostgreSQL refuses every later statement in a transaction once one fails (25P02) and only
    /// <c>SAVEPOINT</c> escapes that, which DuckDB 1.5.5 does not parse, so keeping it here alone would drift Lite and Darling apart. A batch
    /// that drops row 5 and commits the other 39 is the same defect at row granularity. One failure ends the batch and costs ONE log line
    /// naming the count (#2299's shape).</para>
    ///
    /// <para>The batch is small: a busy production server persists ~10 rows per pass, as small INSERTs against the LOCAL managed store on
    /// loopback. <c>CommitAsync</c> on an already-aborted transaction RETURNS NORMALLY on both Npgsql and DuckDB.NET while committing nothing,
    /// so reaching the commit is not evidence that anything was written. That is the other reason the row write must not swallow.</para>
    ///
    /// <para>It is the one write here that THROWS, against the class's no-throw discipline, because a swallowed rollback returns the same list
    /// a full success returns, and the caller would announce a complete analysis for a set the store does not have. The single ERROR line
    /// carries the part only this method knows (which row, or that it was the commit), and the pass adds its own outcome line and reports
    /// itself failed.</para>
    ///
    /// <para>#2443: the connection open is the LAST cancellation point on this pass. Past it the batch runs to completion, and cancelling
    /// before the first row costs this cycle's findings and says so in the line the pass already logs (the call <c>DarlingAnalysisService</c>
    /// made in #2299: the post-enrichment tail carries no check).</para>
    /// </summary>
    public async Task<List<AnalysisFinding>> InsertFindingsAsync(
        List<AnalysisFinding> findings, AnalysisContext context)
    {
        if (findings is null)
        {
            throw new ArgumentNullException(nameof(findings));
        }

        if (findings.Count == 0)
        {
            return findings;
        }

        var row = 0;
        var everyRowAccepted = false;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken);

            /* #2448: one transaction for the whole set — the batch commits complete or not at all.
               No token check between rows: see the note above. */
            await using var transaction = await connection.BeginTransactionAsync();

            foreach (var finding in findings)
            {
                row++;
                await InsertFindingAsync(connection, transaction, finding);
            }

            everyRowAccepted = true;
            await transaction.CommitAsync();
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* The ONE line the batch is allowed to cost. It states the loss (nothing was persisted, deliberately) and names the row, which lets
               the log answer how often this happens (#2448). The commit gets its OWN line: after the loop `row` sits at findings.Count, so a
               fault in CommitAsync (a blip, a deadlock at commit, a full disk) would report "failed at row N of N" and name the last finding
               as the bad one when every row was accepted. */
            if (everyRowAccepted)
            {
                _logger?.LogError(
                    "[PgFindingStore] InsertFindingsAsync had all {Count} row(s) accepted and then failed to COMMIT them, so the batch was rolled back, this analysis persisted NO findings, deliberately: a partial set would have read as a complete analysis that found fewer problems. {Message}",
                    findings.Count, ex.Message);
            }
            else
            {
                _logger?.LogError(
                    "[PgFindingStore] InsertFindingsAsync failed at row {Row} of {Count} and the batch was rolled back, this analysis persisted NO findings, deliberately: a partial set would have read as a complete analysis that found fewer problems. {Message}",
                    row, findings.Count, ex.Message);
            }

            /* And it must not be swallowed: see the note above. The caller announces a completed
               analysis on the strength of this returning, so eating a total rollback would move the
               #2448 misreading up a layer instead of removing it. */
            throw;
        }

        return findings;
    }

    /// <summary>
    /// Saves analysis stories as findings in one pass, Lite's FindingStore surface (its AnalysisService calls this shape):
    /// <see cref="FilterMutedFindingsAsync"/> + <see cref="InsertFindingsAsync"/>. NOTE: a caller that wants remediation_action_json persisted
    /// must use the two-phase shape and attach actions between the phases. This single pass inserts the findings exactly as filtered
    /// (Remediation is null unless the caller pre-set it, which Lite's pipeline does not).
    /// </summary>
    public async Task<List<AnalysisFinding>> SaveFindingsAsync(
        List<AnalysisStory> stories, AnalysisContext context)
    {
        var survivors = await FilterMutedFindingsAsync(stories, context);
        return await InsertFindingsAsync(survivors, context);
    }

    /// <summary>
    /// #3653 item 3 (Q3): the prior three weeks' occurrences the <see cref="RecurrenceLabeler"/> labels this pass's stories from, in one
    /// statement (<see cref="GetPriorOccurrencesSql"/>) on the pass token. It returns every chain that fired in the reference instant's
    /// hour x weekday slot on the target's clock plus every <c>RUNNING_JOBS</c>-rooted card in any slot, collapsed to one row per hour, the
    /// reference instant on that same clock, and the UTC offset the server reports (null when the store had none and the read fell back to
    /// UTC). Each row is shifted by the offset in force at its own <c>analysis_time</c> (#4737).
    /// <paramref name="referenceUtc"/> is the pass's window end (<see cref="AnalysisContext.TimeRangeEnd"/>).
    ///
    /// <para>Reads log and return <see cref="PriorOccurrenceRead.Empty"/>: the label is presentation, so a history the store could not read
    /// must not cost the pass its findings, and a pass that labels nothing this cycle labels correctly next cycle. An abandonment (#2443) is
    /// not swallowed. The returned buckets are the target's LOCAL hours and stay Kind-Unspecified, since tagging them Utc would be wrong.</para>
    /// </summary>
    public async Task<PriorOccurrenceRead> GetPriorOccurrencesAsync(AnalysisContext context, DateTime referenceUtc)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, context.CancellationToken);

            /* #4737: the target's clock over the read window, resolved as the baselines resolve theirs: the zone id when the server reports one
               (SQL Server 2022 and later, Azure), else its one offset for every row (before 2022 there is no zone id), else UTC (no
               server_properties row, as for a PostgreSQL target). Read on this connection inside this try: a store that cannot answer the
               one-row clock read cannot answer the history read either, and one catch says "no labels this pass". */
            var (utcOffsetMinutes, timeZoneId) = await ReadServerClockAsync(connection, context.ServerId, context.CancellationToken);
            var lowerBoundUtc = RecurrenceLabeler.ReadLowerBoundUtc(referenceUtc);
            var clock = _localClock.Resolve(timeZoneId, utcOffsetMinutes, lowerBoundUtc, referenceUtc);
            var referenceLocal = clock.ToLocal(referenceUtc);

            using var command = new NpgsqlCommand(GetPriorOccurrencesSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(context.ServerId);
            command.Parameters.AddWithValue(AsNaive(lowerBoundUtc));
            command.Parameters.AddWithValue(AsNaive(referenceUtc));
            /* $4..$6: the clock BaselineLocalClock.LocalAnalysisTimeSql shifts each row by. $7, $8: the reference's
               local hour and weekday, from the same clock. */
            command.Parameters.AddWithValue(clock.TransitionAtUtc);
            command.Parameters.AddWithValue(clock.OffsetBeforeMinutes);
            command.Parameters.AddWithValue(clock.OffsetAfterMinutes);
            command.Parameters.AddWithValue(referenceLocal.Hour);
            command.Parameters.AddWithValue((int)referenceLocal.DayOfWeek);

            var occurrences = new List<PriorOccurrence>();
            using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                occurrences.Add(new PriorOccurrence(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetDateTime(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture),
                    Convert.ToInt32(reader.GetValue(5), CultureInfo.InvariantCulture)));
            }

            return new PriorOccurrenceRead(utcOffsetMinutes, referenceLocal, occurrences);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgFindingStore] GetPriorOccurrencesAsync failed, this pass's findings are persisted unlabelled and the next pass reads the same history: {Message}", ex.Message);
            return PriorOccurrenceRead.Empty;
        }
    }

    /// <summary>
    /// The newest <c>server_properties</c> row that carries an offset (<see cref="PgBaselineProvider.ServerClockSql"/>, the read the baselines
    /// make): the offset in force at the snapshot and, on SQL Server 2022 and later and on Azure, the zone id. No row (a PostgreSQL target has
    /// none) reads (null, null), which <see cref="BaselineLocalClock.Resolve"/> turns into UTC.
    /// </summary>
    private static async Task<(int? UtcOffsetMinutes, string? TimeZoneId)> ReadServerClockAsync(
        NpgsqlConnection connection, int serverId, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(PgBaselineProvider.ServerClockSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null);
        }

        return (reader.IsDBNull(0) ? null : Convert.ToInt32(reader.GetValue(0)),
                reader.IsDBNull(1) ? null : reader.GetString(1));
    }

    /// <summary>
    /// Returns the most recent findings for a server within the given time range, newest and
    /// most severe first, including each finding's persisted remediation action.
    /// </summary>
    public async Task<List<AnalysisFinding>> GetRecentFindingsAsync(
        int serverId, int hoursBack = 24, int limit = 100, DateTime? asOfUtc = null, CancellationToken cancellationToken = default)
    {
        var findings = new List<AnalysisFinding>();

        try
        {
            /* #2506: the window's END, from which the START is measured. Null is "now" — the pre-#2506
               read exactly. Made naive-UTC like every other bound here, because analysis_time is a
               naive-UTC column and a Kind=Utc parameter would be inferred as timestamptz and silently
               zone-shifted. */
            var windowEnd = DateTime.SpecifyKind(asOfUtc ?? DateTime.UtcNow, DateTimeKind.Unspecified);

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);
            using var command = new NpgsqlCommand(GetRecentFindingsSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(windowEnd.AddHours(-hoursBack));
            command.Parameters.AddWithValue(asOfUtc is null ? NoUpperBound : windowEnd);
            command.Parameters.AddWithValue(limit);

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                findings.Add(ReadFinding(reader));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogError("[PgFindingStore] GetRecentFindingsAsync failed: {Message}", ex.Message);
        }

        return findings;
    }

    /// <summary>
    /// The distinct story paths this server has stored under one root fact key, across the findings retention (#8012): what the analysis
    /// page hold reads, when a story's path has got shorter, to find the wider path of the same story that was already paged. Rare (a
    /// page-band member with no bucket and no page row of its own) and small in answer. A failed read answers empty, logged, and the story
    /// pages. Matches the Lite twin's FindingStore.
    ///
    /// <para>#2443 exempt: off the analysis pass. The notifier's restart seed has no per-pass budget and no wedged analysis to abandon, so
    /// its store calls take no pass token.</para>
    /// </summary>
    public async Task<IReadOnlyList<StoredStoryPath>> GetStoryPathsAsync(int serverId, string rootFactKey)
    {
        var paths = new List<StoredStoryPath>();

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, CancellationToken.None);
            using var command = new NpgsqlCommand(GetStoryPathsSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(rootFactKey);

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                paths.Add(new StoredStoryPath(reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetInt32(3)));
            }
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] GetStoryPathsAsync failed: {Message}", ex.Message);
        }

        return paths;
    }

    /// <summary>
    /// Returns the latest analysis run's findings for a server (most recent analysis_time), most severe first. Unlike the Dashboard twin
    /// this read also returns remediation_action_json: both reads share one column list and one reader.
    ///
    /// <para>Off the analysis pass: the viewer, the MCP and the retention sweep have no per-pass budget and no wedged analysis to abandon,
    /// so it passes no pass token and swallows a failure into an empty list (#12291: <see cref="ReadLatestFindingsAsync"/> is the read that
    /// throws, and it takes a token).</para>
    /// </summary>
    public async Task<List<AnalysisFinding>> GetLatestFindingsAsync(int serverId)
    {
        try
        {
            return await ReadLatestFindingsAsync(serverId, CancellationToken.None);
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] GetLatestFindingsAsync failed: {Message}", ex.Message);
            return [];
        }
    }

    /// <summary>
    /// #12291: <see cref="GetLatestFindingsAsync"/> without the swallow, and with a token. A failure throws, so a caller that must tell an
    /// unreadable store from a pass that raised nothing (the single-query read) does not take an empty list for an all-clear.
    /// </summary>
    public async Task<List<AnalysisFinding>> ReadLatestFindingsAsync(int serverId, CancellationToken cancellationToken)
    {
        var findings = new List<AnalysisFinding>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);
        using var command = new NpgsqlCommand(GetLatestFindingsSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            findings.Add(ReadFinding(reader));
        }

        return findings;
    }

    /// <summary>
    /// Mutes a story pattern so it won't appear in future analysis runs, and reports what the write did:
    /// <see cref="MuteRegistration.Registered"/> when a new row landed, <see cref="MuteRegistration.AlreadyMuted"/> when the registry already
    /// held this (scope, hash) and nothing was written, <see cref="MuteRegistration.Failed"/> when the INSERT failed (logged).
    ///
    /// <para>The three-way answer exists because the MCP mute verb must not report <c>status: "muted"</c> whether or not a row exists
    /// (#3541 A14), and because muting the same hash twice must not register two rows and report success twice (#3653 A15/A16). The readers
    /// fold by hash and the viewer unmutes the smallest <c>mute_id</c>, but the caller needs "registered" to mean a write that changed
    /// something.</para>
    ///
    /// <para><paramref name="storyPath"/> is nullable: pass the path when you hold the finding (the viewer does), <c>null</c> when you hold
    /// only the hash (the MCP does), and <see cref="MuteStorySql"/> resolves it from the newest retained finding carrying the hash. When no
    /// retained finding carries it (history purged, or a mistyped hash) the hash goes into the column as a placeholder, as the viewer's own
    /// mute button does for an empty path, because the column is NOT NULL and relaxing it is a rung. The result's
    /// <see cref="MuteWriteResult.StoryPath"/> is <c>null</c> then, so the caller does not echo the checksum as a path.</para>
    ///
    /// <para>Idempotence is a guarded INSERT, not a constraint (see the SQL note): two callers muting the same pattern in the same instant can
    /// both land, and that duplicate is harmless by the readers' contract. A unique index would be a rung.</para>
    ///
    /// <para>#2443 exempt: off the analysis pass. The viewer, the MCP and the retention sweep have no per-pass budget, so its store calls
    /// take no pass token.</para>
    /// </summary>
    public async Task<MuteWriteResult> MuteStoryAsync(int serverId, string storyPathHash, string? storyPath, string? reason = null)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, CancellationToken.None);
            using var command = new NpgsqlCommand(MuteStorySql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(CollectionIdGenerator.Next());
            // serverId 0 is the MCP "mute across all servers" sentinel; persist it as NULL, the
            // canonical global marker every reader filters on (legacy 0 rows are still honored).
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId == 0 ? (object)DBNull.Value : serverId });
            command.Parameters.AddWithValue(storyPathHash);
            // An empty path is "unknown" too: AnalysisFinding.StoryPath defaults to empty, and the viewer's
            // pre-#3653 fallback wrote the hash for exactly that case.
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = string.IsNullOrEmpty(storyPath) ? DBNull.Value : storyPath });
            command.Parameters.AddWithValue(NaiveUtcNow());
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)reason ?? DBNull.Value });

            /* RETURNING yields one row when the guarded INSERT wrote, none when the registry already held the
               pair — ExecuteScalar reads that as null. A written path equal to the hash is the NOT NULL
               placeholder, reported as "no path known" rather than as a path. */
            var written = await command.ExecuteScalarAsync();
            if (written is not string storedPath)
            {
                return new MuteWriteResult(MuteRegistration.AlreadyMuted, null);
            }

            return new MuteWriteResult(
                MuteRegistration.Registered,
                string.Equals(storedPath, storyPathHash, StringComparison.Ordinal) ? null : storedPath);
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] MuteStoryAsync failed: {Message}", ex.Message);
            return new MuteWriteResult(MuteRegistration.Failed, null);
        }
    }

    /// <summary>
    /// How many STORED findings currently carry <paramref name="storyPathHash"/>, for one server or across the fleet when
    /// <paramref name="serverId"/> is null or the all-servers sentinel 0, so a mute can say what it matched when registered (#3541 A14).
    ///
    /// <para><b>This is a disclosure, not a gate.</b> The mute registry is a PATTERN registry: nothing in it references a finding row, and
    /// <see cref="FilterMutedFindingsAsync"/> consults it by hash on every future pass. A hash that matches nothing today is a legitimate
    /// registration (the pattern may return after retention purged its history) AND the likeliest shape of a mistyped hash, so the count is
    /// reported beside the write and does not refuse it. Throws on a store failure: the MCP caller owns the error envelope, and a count that
    /// read as 0 would be the zero-vs-unknown confusion the payload contract forbids.</para>
    /// </summary>
    public async Task<long> CountStoredFindingsAsync(int? serverId, string storyPathHash, CancellationToken cancellationToken = default)
    {
        /* Scoped unless null or the all-servers sentinel 0 — and ONLY those two: a server_id is an FNV hash cast
           to int, so roughly half of all real ids are negative and a `> 0` test here would silently count half the
           fleet's scoped mutes fleet-wide. */
        var scoped = serverId is not (null or 0);
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);
        using var command = new NpgsqlCommand(scoped ? CountFindingsWithHashForServerSql : CountFindingsWithHashSql, connection)
        {
            CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds,
        };
        command.Parameters.AddWithValue(storyPathHash);
        if (scoped)
        {
            command.Parameters.AddWithValue(serverId!.Value);
        }

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is long count ? count : Convert.ToInt64(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Unmutes a story pattern (Dashboard-twin surface).
    ///
    /// <para>#2443 exempt: off the analysis pass. The viewer, the MCP and the retention sweep have no per-pass budget, so its store calls
    /// take no pass token.</para>
    ///
    /// <para>Returns <c>false</c> when the delete failed (logged, not thrown, like the store's other writes), so the MCP
    /// <c>unmute_analysis_finding</c> tool (#6383) can say the mute is still in force instead of reporting a removal.</para>
    /// </summary>
    public async Task<bool> UnmuteStoryAsync(long muteId)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, CancellationToken.None);
            using var command = new NpgsqlCommand(UnmuteStorySql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(muteId);
            await command.ExecuteNonQueryAsync();
            return true;
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] UnmuteStoryAsync failed: {Message}", ex.Message);
            return false;
        }
    }

    /// <summary>
    /// Reads the muted-story registry rows visible to a server (its own plus the global <c>server_id IS NULL</c> rows, the span
    /// <see cref="GetMutedHashesSql"/> filters), with each row's <c>mute_id</c> so the viewer can offer an unmute. Reads log and degrade to
    /// an empty list like the store's other reads. The MCP "mute across all servers" path persists <c>server_id = NULL</c>, and legacy
    /// <c>server_id = 0</c> rows are honored as global too (<see cref="GetMutedStoriesSql"/> filters both). A global row here is flagged
    /// muted but left un-unmutable from the per-server viewer, since deleting it would unmute the pattern everywhere.
    ///
    /// <para>#2443 exempt: off the analysis pass. The viewer, the MCP and the retention sweep have no per-pass budget, so its store calls
    /// take no pass token.</para>
    /// </summary>
    public async Task<List<MutedStory>> GetMutedStoriesAsync(int serverId)
    {
        var stories = new List<MutedStory>();

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, CancellationToken.None);
            using var command = new NpgsqlCommand(GetMutedStoriesSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                stories.Add(new MutedStory(
                    reader.GetInt64(0),
                    reader.IsDBNull(1) ? null : reader.GetInt32(1),
                    reader.GetString(2),
                    reader.GetString(3),
                    AsUtc(reader.GetDateTime(4)),
                    reader.IsDBNull(5) ? null : reader.GetString(5)));
            }
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] GetMutedStoriesAsync failed: {Message}", ex.Message);
        }

        return stories;
    }

    /// <summary>
    /// Cleans up old findings beyond the retention period.
    ///
    /// <para>#2443 exempt: off the analysis pass. The viewer, the MCP and the retention sweep have no per-pass budget, so its store calls
    /// take no pass token.</para>
    ///
    /// <para>The default names <see cref="AnalysisRetentionDefaults.FindingsRetentionDays"/> rather than repeating its value, so it cannot
    /// drift from the horizon the worker's daily sweep passes in.</para>
    /// </summary>
    public async Task CleanupOldFindingsAsync(int retentionDays = AnalysisRetentionDefaults.FindingsRetentionDays)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, CancellationToken.None);
            using var command = new NpgsqlCommand(CleanupOldFindingsSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(NaiveUtcNow().AddDays(-retentionDays));
            await command.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] CleanupOldFindingsAsync failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// #3916 PR B: the muted story hashes for one server on a connection of its own, the read the shared
    /// <c>AnalysisNotificationService</c> re-checks at its hold-back flush so a mute applied inside the window drops the queued page. Fails
    /// OPEN (an empty set, logged): the finding already passed the queue-time mute filter, so an unreadable registry means "not muted".
    /// </summary>
    public async Task<IReadOnlySet<string>> GetMutedStoryHashesAsync(int serverId, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFindings, cancellationToken);
            return await GetMutedHashesAsync(connection, serverId, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger?.LogError("[PgFindingStore] GetMutedStoryHashesAsync failed (treated as not muted): {Message}", ex.Message);
            return new HashSet<string>();
        }
    }

    /// <summary>
    /// Reads muted story hashes for a server on an already-open connection (the caller owns it, so the mute-filter read reuses the filter
    /// call's connection). Fails OPEN like both twins: an unreadable mute registry returns the hashes read so far (usually empty) and
    /// findings flow through unfiltered.
    /// </summary>
    private async Task<HashSet<string>> GetMutedHashesAsync(
        NpgsqlConnection connection, int serverId, CancellationToken cancellationToken)
    {
        var hashes = new HashSet<string>();

        try
        {
            using var command = new NpgsqlCommand(GetMutedHashesSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                hashes.Add(reader.GetString(0));
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, cancellationToken))
        {
            /* #2443: fail-open is right for an unreadable registry, but NOT for an abandonment —
               "the mutes could not be read" and "we stopped reading" are different answers, and
               swallowing the second would let the pass go on to enrich and persist an unfiltered
               finding set under a token that has already fired. */
            _logger?.LogError("[PgFindingStore] GetMutedHashesAsync failed: {Message}", ex.Message);
        }

        return hashes;
    }

    /// <summary>
    /// Inserts one finding on an already-open connection, enlisted in the batch's transaction (the caller owns both).
    ///
    /// <para>#2448: this throws rather than logging and continuing, the reverse of the Dashboard twin's per-row isolation. Once one row has
    /// failed, PostgreSQL refuses every later statement in the transaction (25P02), so "continue" would mean more ERROR lines for one event
    /// and a <c>CommitAsync</c> that returns normally having written nothing. Letting it out gives <see cref="InsertFindingsAsync"/> the
    /// single line and the rollback. The table has no primary key, CHECK or foreign key, and every NOT NULL column maps to a non-nullable
    /// property with a default, so the realistic per-row fault is a data-shape failure such as a NUL byte in a text column (22021), where
    /// publishing the other nine rows of ten as a complete analysis is wrong.</para>
    ///
    /// <para>#2443 exempt: this write takes no token. Cancelling inside a single-row INSERT buys nothing (milliseconds on loopback) and costs a
    /// definite answer about whether it committed, since Npgsql's cancel is a request to the server and a cancelled
    /// <c>ExecuteNonQueryAsync</c> can leave a row that did land. <see cref="InsertFindingsAsync"/> carries the abandonment point.</para>
    /// </summary>
    private async Task InsertFindingAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, AnalysisFinding finding)
    {
        using var command = new NpgsqlCommand(InsertFindingSql, connection, transaction) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
        command.Parameters.AddWithValue(finding.FindingId);
        command.Parameters.AddWithValue(AsNaive(finding.AnalysisTime));
        command.Parameters.AddWithValue(finding.ServerId);
        command.Parameters.AddWithValue(finding.ServerName);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)finding.DatabaseName ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = finding.TimeRangeStart is { } rangeStart ? AsNaive(rangeStart) : (object)DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = finding.TimeRangeEnd is { } rangeEnd ? AsNaive(rangeEnd) : (object)DBNull.Value });
        command.Parameters.AddWithValue(finding.Severity);
        command.Parameters.AddWithValue(finding.Confidence);
        command.Parameters.AddWithValue(finding.Category);
        command.Parameters.AddWithValue(finding.StoryPath);
        command.Parameters.AddWithValue(finding.StoryPathHash);
        /* #4348/#5320 Layer 0b: the story is judged where it is written, because the rows it was built from may
           predate the collection-time filter. Clean text is the same instance, so the stored row is unchanged. */
        command.Parameters.AddWithValue(DerivedStoreScrub.Text(finding.StoryText));
        command.Parameters.AddWithValue(finding.RootFactKey);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (object?)finding.RootFactValue ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)finding.LeafFactKey ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (object?)finding.LeafFactValue ?? DBNull.Value });
        command.Parameters.AddWithValue(finding.FactCount);
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            Value = string.IsNullOrEmpty(finding.IncidentId) ? (object)DBNull.Value : finding.IncidentId
        });
        /* D2: persist the BUILT action (mirrors the alert path's ContextJson) so the
           Recommendations reader can drive Apply + consent from a stored finding. */
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            Value = (object?)AlertContextSerializer.SerializeAction(finding.Remediation) ?? DBNull.Value
        });
        /* #2060: persist the CAPPED drill-down beside the built action — same D2 rationale
           (the evidence rows exist only on the write path), same degrade-to-NULL discipline. */
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            /* #4348/#5320 Layer 0b: the evidence rows quote statement text from the source rows. */
            Value = (object?)DerivedStoreScrub.Json(DrillDownSerializer.Serialize(finding.DrillDown)) ?? DBNull.Value
        });

        await command.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// Reads a single AnalysisFinding from a data reader row. Ordinals match the shared column list of both SELECTs. Timestamps are stored
    /// naive-UTC and tagged Utc here (the PgAlertHistoryStore read discipline).
    /// </summary>
    private static AnalysisFinding ReadFinding(NpgsqlDataReader reader)
    {
        var finding = new AnalysisFinding
        {
            FindingId = reader.GetInt64(0),
            AnalysisTime = AsUtc(reader.GetDateTime(1)),
            ServerId = reader.GetInt32(2),
            ServerName = reader.GetString(3),
            DatabaseName = reader.IsDBNull(4) ? null : reader.GetString(4),
            TimeRangeStart = reader.IsDBNull(5) ? null : AsUtc(reader.GetDateTime(5)),
            TimeRangeEnd = reader.IsDBNull(6) ? null : AsUtc(reader.GetDateTime(6)),
            Severity = reader.GetDouble(7),
            Confidence = reader.GetDouble(8),
            Category = reader.GetString(9),
            StoryPath = reader.GetString(10),
            StoryPathHash = reader.GetString(11),
            StoryText = reader.GetString(12),
            RootFactKey = reader.GetString(13),
            RootFactValue = reader.IsDBNull(14) ? null : reader.GetDouble(14),
            LeafFactKey = reader.IsDBNull(15) ? null : reader.GetString(15),
            LeafFactValue = reader.IsDBNull(16) ? null : reader.GetDouble(16),
            FactCount = reader.GetInt32(17),
            IncidentId = reader.IsDBNull(18) ? string.Empty : reader.GetString(18),
            /* D2: the BUILT action deserialized via the SAME serializer the alert path uses;
               null/garbage degrades to "no Apply affordance" inside DeserializeAction. */
            Remediation = reader.IsDBNull(19) ? null : AlertContextSerializer.DeserializeAction(reader.GetString(19)),
            /* #2060: the capped drill-down survives read-back; null/garbage degrades to
               "no drill-down" inside the serializer, mirroring the action's discipline. */
            DrillDown = reader.IsDBNull(20) ? null : DrillDownSerializer.Deserialize(reader.GetString(20))
        };

        /* #4005: a deadlock exemplar stored before its SQL was normalized comes back normalized, and names its
           report by timestamp and pid rather than by a hash that may be over the raw graph. Restamped: a section an
           earlier build stamped holds a victim statement that build normalized alone, so it is derived from its graph
           here until the repair rewrites it; a section written under these rules says so and is left as it is. */
        PgTargetDrillDownCollector.NormalizeStoredDeadlockExemplars(finding, restamped: true);
        return finding;
    }

    /// <summary>Naive-UTC now, Kind-Unspecified — the product's PG timestamp discipline.</summary>
    private static DateTime NaiveUtcNow() =>
        DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

    /// <summary>
    /// What <see cref="GetRecentFindingsSql"/>'s upper bound is when the caller did NOT anchor: an instant no row can reach, i.e. no bound.
    ///
    /// <para><b>Why not "now".</b> First, #2495 promises a caller sending only <c>hours_back</c> the half-open window this read always had.
    /// Second, <c>analysis_time</c> is stamped by the WRITER's clock and would be filtered by the READER's. If they ever differ, a bounded
    /// default read would intermittently drop the newest run, with nothing to point at a clock. An anchored read has a caller-supplied end.</para>
    /// </summary>
    private static readonly DateTime NoUpperBound =
        new(9999, 12, 31, 23, 59, 59, DateTimeKind.Unspecified);

    /// <summary>Kind-Unspecified for writes — Npgsql 6+ rejects Kind-Utc against <c>timestamp</c>.</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>Columns are written as naive UTC; tag them Utc on read so the kind is explicit.</summary>
    private static DateTime AsUtc(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Utc);
}
