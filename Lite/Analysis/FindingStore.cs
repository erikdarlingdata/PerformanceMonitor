using System;
using System.Globalization;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// What one <see cref="FindingStore.MuteStoryAsync"/> call did to the registry (#3653 A15/A16): a new row means the
/// pattern was live until this call, an existing row means nothing changed, a failure means nothing is muted.
/// Twin-local by name with Darling's <c>PerformanceMonitor.Darling.Analysis.MuteRegistration</c>. This store never returns
/// <see cref="Failed"/> because it throws, and the member exists so both SKUs' callers switch on one shape.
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

    /// <summary>The INSERT failed; the registry is as it was. Darling's store returns this; Lite's throws.</summary>
    Failed,
}

/// <summary>
/// The result of <see cref="FindingStore.MuteStoryAsync"/>: what happened and the <c>story_path</c> written, or <c>null</c>
/// when the store could not learn the path and stored the hash instead, or when nothing was written
/// (<see cref="MuteRegistration.AlreadyMuted"/>). Matches the Darling twin.
/// </summary>
public sealed record MuteWriteResult(MuteRegistration Registration, string? StoryPath);

/// <summary>A mute row an unmute removed (#6403): what the unmute answer reports as <c>previous</c> and what its undo mute carries.</summary>
public sealed record RemovedMute(long MuteId, string StoryPath, DateTime MutedDate, string? Reason);

/// <summary>
/// Persists analysis findings to DuckDB and filters out muted story hashes.
///
/// <para>
/// The write is two-phase (mirrors Darling's <c>PgFindingStore</c>): <see cref="FilterMutedFindingsAsync"/> materializes the
/// survivors without inserting, the orchestrator enriches them and builds each <see cref="AnalysisFinding.Remediation"/>, then
/// <see cref="InsertFindingsAsync"/> persists the rows with the action serialized as <c>remediation_action_json</c>
/// via <see cref="AlertContextSerializer"/>. <see cref="SaveFindingsAsync"/> is the single-pass wrapper with no action.
/// </para>
///
/// <para>
/// The read lock around the WRITES is deliberate (#2455). <see cref="InsertFindingsAsync"/>, <see cref="MuteStoryAsync"/>
/// and <see cref="CleanupOldFindingsAsync"/> hold <c>DuckDbInitializer.AcquireReadLock</c>, which coordinates against
/// MAINTENANCE (CHECKPOINT, archive DELETEs, compaction) that takes the exclusive write lock. Writer-to-writer concurrency
/// is DuckDB's job: concurrent inserts and a retention DELETE on disjoint rows succeed (measured on DuckDB.NET 1.5.5, inside
/// transactions). The write lock would serialize every batch against every UI read and make the pass block archival (#2443).
/// A shared lock cannot protect a read-modify-write, which is why the ids use <see cref="CollectionIdGenerator"/>.
/// </para>
///
/// <para>
/// <c>DuckDbAlertHistoryStore</c> and <c>DuckDbMuteRuleStore</c> take the WRITE lock because the lock is chosen by what a
/// statement must EXCLUDE (#2463, rule on <c>DuckDbInitializer.s_dbLock</c>). These three only append or delete disjoint rows,
/// and nothing else writes these tables.
/// </para>
/// </summary>
public class FindingStore
{
    private readonly DuckDbInitializer _duckDb;

    /* #4737: resolves the target's clock over the prior-weeks read window; the once-per-process notes (a zone id
       this host cannot resolve) go to the application log, as the baseline provider's do. */
    private readonly BaselineLocalClock _localClock = new(message => AppLogger.Info("FindingStore", message));

    /// <summary>
    /// <see cref="GetRecentFindingsAsync"/>'s upper bound when the caller did NOT anchor: an instant no row can reach.
    /// Matches the Darling twin's PgFindingStore.
    ///
    /// <para>Not "now", because #2495 promises an <c>hours_back</c>-only caller the same half-open window as before, and
    /// <c>analysis_time</c> is stamped by the WRITER's clock but would be filtered by the READER's, so a bounded default read
    /// could drop the newest run once they are different processes. An anchored read has a caller-supplied end.</para>
    /// </summary>
    private static readonly DateTime NoUpperBound = new(9999, 12, 31, 23, 59, 59);

    public FindingStore(DuckDbInitializer duckDb)
    {
        _duckDb = duckDb;
    }

    /// <summary>
    /// The read-time forcing and automatic-plan-correction state of the findings' force-plan targets (#8542) for a reader
    /// that renders a finding's copy-paste command. Returns a null reason on success and null states with the reason on failure.
    /// </summary>
    public Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)> TryGetForcePlanTargetStatesAsync(
        int serverId, IEnumerable<AnalysisFinding> findings, CancellationToken cancellationToken = default) =>
        AnalysisService.ReadForcePlanTargetStatesAsync(_duckDb, serverId, findings, cancellationToken);

    /// <summary>
    /// #2455: finding and mute ids come from the process-wide <see cref="CollectionIdGenerator"/>.
    /// Lite constructs TWO stores (one in <c>AnalysisService</c>, one in <c>RecommendationsTab</c>), and per-instance counters
    /// seeded from the clock hand out the same ids from two instances built in one timer tick.
    /// <c>finding_id</c> and <c>mute_id</c> are PRIMARY KEY, so a collision fails the INSERT, and since #2448 the whole batch.
    /// Darling's <c>PgFindingStore</c> uses the same generator.
    /// </summary>
    private static long NextId() => CollectionIdGenerator.Next();

    /// <summary>
    /// Mute-filters the stories and materializes the SURVIVING findings WITHOUT inserting them (mirrors Darling's
    /// <c>PgFindingStore.FilterMutedFindingsAsync</c>). The orchestrator enriches the survivors with drill-down and attaches each
    /// <see cref="AnalysisFinding.Remediation"/> before <see cref="InsertFindingsAsync"/>, because the builders need a drill-down
    /// the store read-back does not return. Absolution stories (severity 0) and muted hashes are dropped here.
    /// </summary>
    public async Task<List<AnalysisFinding>> FilterMutedFindingsAsync(
        List<AnalysisStory> stories, AnalysisContext context)
    {
        var analysisTime = DateTime.UtcNow;
        var survivors = new List<AnalysisFinding>();

        /* One read lock + one connection for the mute-filter read only. Released before the caller
           enriches + builds actions; InsertFindingsAsync then re-acquires for the batched insert.
           The lock is NoRecursion, so the helper below operates on the passed connection. */
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        var mutedHashes = await GetMutedHashesAsync(connection, context.ServerId, context.CancellationToken);

        foreach (var story in stories)
        {
            // Skip absolution stories (severity 0) — they confirm health, not problems
            if (story.Severity <= 0)
                continue;

            if (mutedHashes.Contains(story.StoryPathHash))
                continue;

            survivors.Add(new AnalysisFinding
            {
                FindingId = NextId(),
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
                /* #3712: the corroboration components ride to the notification layer in memory, like the
                   root metadata below — no analysis_findings column for them. */
                MatchedAmplifiers = story.MatchedAmplifiers,
                DefinedAmplifiers = story.DefinedAmplifiers,
                /* #3691: the config levers the greedy walk skipped, so analyze_server can render their cards
                   beside this chain. In memory only, like the two above. */
                SideLeafKeys = story.SideLeafKeys,
                /* #3859: the typed chain beside the levers, in memory only like them — the drill-down collectors
                   and next_tools read THIS instead of splitting the rendered StoryPath on the arrow, which is the
                   six-site corruption surface the issue names. StoryPath below is unchanged. */
                PathKeys = story.Path,
                RootFactMetadata = story.RootFactMetadata,
                PageEvidence = story.PageEvidence,
                /* #3691 lane 43: the root fact's ranked objects, in memory only like the metadata above —
                   analyze_server's root_fact renders them; a read-back finding has none. */
                RootFactRanked = story.RootFactRanked
            });
        }

        return survivors;
    }

    /// <summary>
    /// Inserts the already filtered, enriched and action-attached findings in one batch on a single connection. Each row
    /// persists its <see cref="AnalysisFinding.Remediation"/> as <c>remediation_action_json</c> via
    /// <see cref="AlertContextSerializer"/>. Returns the same list.
    ///
    /// <para>#2448: the transaction keeps a finding set indivisible. Every row shares one <c>analysis_time</c> and
    /// <see cref="GetLatestFindingsAsync"/> reads the newest one, so a batch that lands four of forty rows would read as a
    /// complete analysis that found four problems. A rollback leaves the previous pass as the newest set, stale but not
    /// misleading. A row that throws skips the commit and <c>DuckDBTransaction.Dispose</c> discards the batch (DuckDB.NET 1.5.5).</para>
    ///
    /// <para>Identical to the Darling twin. Once one statement in a DuckDB transaction fails, every later one is refused
    /// ("Current transaction is aborted") and 1.5.5 does not parse <c>SAVEPOINT</c>, so per-row isolation is unavailable, and a
    /// batch that drops row 5 and commits the rest is the same defect. <c>Commit</c> on an aborted transaction RETURNS NORMALLY
    /// while committing nothing, on this driver and Npgsql, so reaching the commit is no evidence of a write.</para>
    ///
    /// <para>Two passes on different servers can hold open append transactions on this table at once, because the read lock
    /// admits concurrent holders, and both commit.</para>
    ///
    /// <para>#2443: the read lock and connection open are the LAST cancellation points on this pass. Past them the batch runs
    /// to completion, as in the Darling twin and in <c>AnalysisService</c> (#2419).</para>
    /// </summary>
    public async Task<List<AnalysisFinding>> InsertFindingsAsync(
        List<AnalysisFinding> findings, AnalysisContext context)
    {
        if (findings.Count == 0)
            return findings;

        /* One read lock + one connection for the whole batch, reused for every insert. A READ lock
           around a WRITE is deliberate — it excludes compaction/archival, which is the only exclusion
           this needs; see the class note (#2455). */
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        /* #2448: one transaction for the whole set — the batch commits complete or not at all.
           No token check between rows: see the note above. */
        using var transaction = connection.BeginTransaction();

        var row = 0;
        var everyRowAccepted = false;

        try
        {
            foreach (var finding in findings)
            {
                row++;
                await InsertFindingAsync(connection, transaction, finding);
            }

            everyRowAccepted = true;
            transaction.Commit();
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* #2448: the same line the Darling twin logs, for the same reason and in the same two
               shapes. Without it a Lite operator gets only AnalysisService's generic "Analysis failed
               for {server}", which cannot answer the question the issue said should decide this —
               how often a batch actually fails partway — because it does not say a batch was even
               involved, let alone which row.

               The commit gets its own branch because `row` sits at findings.Count once the loop ends,
               so sharing one line would report "failed at row N of N" for a commit fault and name the
               last finding as the bad one when every row had in fact been accepted.

               Logged and RETHROWN, not swallowed: letting it out is what stops AnalysisService
               announcing a completed analysis for a set the store does not have, and it is the
               behaviour this store has always had. Only the diagnostic is new. */
            AppLogger.Error("AnalysisService", everyRowAccepted
                ? $"Finding batch for {context.ServerName} had all {CountText.Plural(findings.Count, "row")} accepted and then failed to COMMIT them, so the batch was rolled back, this analysis persisted NO findings, deliberately: a partial set would have read as a complete analysis that found fewer problems. {ex.Message}"
                : $"Finding batch for {context.ServerName} failed at row {row} of {findings.Count} and was rolled back, this analysis persisted NO findings, deliberately: a partial set would have read as a complete analysis that found fewer problems. {ex.Message}");
            throw;
        }

        return findings;
    }

    /// <summary>
    /// Single-pass convenience: <see cref="FilterMutedFindingsAsync"/> then <see cref="InsertFindingsAsync"/>.
    /// A caller that wants <c>remediation_action_json</c> persisted must use the two-phase shape (as <c>AnalysisService</c> does),
    /// because this inserts the findings with a null action.
    /// </summary>
    public async Task<List<AnalysisFinding>> SaveFindingsAsync(
        List<AnalysisStory> stories, AnalysisContext context)
    {
        var survivors = await FilterMutedFindingsAsync(stories, context);
        return await InsertFindingsAsync(survivors, context);
    }

    /// <summary>
    /// Returns the most recent findings for a server within the given time range.
    ///
    /// <para>#2443 exempt: this surface serves the viewer, the MCP and the retention sweep, which have no per-pass budget,
    /// so its store calls take no pass token. Matches the Darling twin's PgFindingStore.</para>
    /// </summary>
    public async Task<List<AnalysisFinding>> GetRecentFindingsAsync(
        int serverId, int hoursBack = 24, int limit = 100, DateTime? asOfUtc = null)
    {
        var findings = new List<AnalysisFinding>();

        /* #2506: the window's END, from which the START is measured. Null is "now" — the pre-#2506
           read exactly. */
        var windowEnd = asOfUtc ?? DateTime.UtcNow;

        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        using var cmd = connection.CreateCommand();

        /*
            #2506 added the UPPER bound ($3). Without it the read had a start and no end, so an as_of
            anchor could only ever move the window's start EARLIER and every anchored read would still
            return everything up to now — the anchor validated, the caller told the window had moved,
            and the answer unchanged. That is the exact defect this convention exists to prevent, so
            the bound is part of the read rather than something the caller filters afterwards.

            It binds ONLY when the caller anchored; unanchored, $3 is NoUpperBound and the read is the
            half-open window it has always been. See that field for why "now" is the wrong default.
        */
        cmd.CommandText = @"
SELECT finding_id, analysis_time, server_id, server_name, database_name,
       time_range_start, time_range_end, severity, confidence, category,
       story_path, story_path_hash, story_text,
       root_fact_key, root_fact_value, leaf_fact_key, leaf_fact_value, fact_count, incident_id,
       remediation_action_json, drill_down_json
FROM analysis_findings
WHERE server_id = $1
AND   analysis_time >= $2
AND   analysis_time <= $3
ORDER BY analysis_time DESC, severity DESC
LIMIT $4";

        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = windowEnd.AddHours(-hoursBack) });
        cmd.Parameters.Add(new DuckDBParameter { Value = asOfUtc is null ? NoUpperBound : windowEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = limit });

        using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            findings.Add(new AnalysisFinding
            {
                FindingId = reader.GetInt64(0),
                AnalysisTime = reader.GetDateTime(1),
                ServerId = reader.GetInt32(2),
                ServerName = reader.GetString(3),
                DatabaseName = reader.IsDBNull(4) ? null : reader.GetString(4),
                TimeRangeStart = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
                TimeRangeEnd = reader.IsDBNull(6) ? null : reader.GetDateTime(6),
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
                // Persisted BUILT action (the recommendations copy-paste command) deserialized via the
                // SAME shared serializer the alert path uses; null/garbage degrades to "no command".
                Remediation = reader.IsDBNull(19) ? null : AlertContextSerializer.DeserializeAction(reader.GetString(19)),
                DrillDown = reader.IsDBNull(20) ? null : DrillDownSerializer.Deserialize(reader.GetString(20))
            });
        }

        return findings;
    }

    /// <summary>
    /// The distinct story paths this server has stored under one root fact key across the findings retention (#8012), which
    /// the analysis page hold reads to find the wider path of a story whose path got shorter. Reads only the four columns
    /// the seed needs. Matches the Darling twin's PgFindingStore.
    ///
    /// <para>#2443 exempt: this surface serves the notifier's restart seed, which has no per-pass budget, so it takes no pass token.</para>
    /// </summary>
    public async Task<IReadOnlyList<StoredStoryPath>> GetStoryPathsAsync(int serverId, string rootFactKey)
    {
        var paths = new List<StoredStoryPath>();

        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT DISTINCT story_path_hash, story_path, category, fact_count
FROM analysis_findings
WHERE server_id = $1
AND   root_fact_key = $2";
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = rootFactKey });

        using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            paths.Add(new StoredStoryPath(reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetInt32(3)));
        }

        return paths;
    }

    /// <summary>
    /// Returns the latest analysis run's findings for a server (most recent analysis_time).
    ///
    /// <para>#2443 exempt: this surface serves the viewer, the MCP and the retention sweep, which have no per-pass budget,
    /// so its store calls take no pass token. Matches the Darling twin's PgFindingStore.</para>
    /// </summary>
    public async Task<List<AnalysisFinding>> GetLatestFindingsAsync(int serverId)
    {
        var findings = new List<AnalysisFinding>();

        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        /* #3467: SAME_STATEMENT_PILEUP rows never DEFINE the latest batch (they are written per
           collection sweep, not per analysis pass — letting one claim the MAX would replace the last
           complete pass with a single row and read as a healthier server mid-incident, #2448's
           misreading through the write cadence) and are OVERLAID while newer than the last scheduled
           batch, aging out of "latest" when the next pass completes. The epoch COALESCE keeps a pileup
           visible where no scheduled batch exists to anchor on — never a disabled-analysis
           deployment (the pileup sweep rides the same analysis-enabled gate, so analysis off means
           no pileup rows either), but a young install whose pileup fired before the scheduled pass's
           data-span gate let a first batch exist, or analysis toggled off after pileup rows landed
           and before any scheduled batch did. Identical shape to Darling's
           PgFindingStore.GetLatestFindingsSql; the pair is pinned against each other by
           SameStatementPileupSourceCensusTests.BothFindingStores_CarveThePileupRowsOutOfTheLatestBatch_Identically. */
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT finding_id, analysis_time, server_id, server_name, database_name,
       time_range_start, time_range_end, severity, confidence, category,
       story_path, story_path_hash, story_text,
       root_fact_key, root_fact_value, leaf_fact_key, leaf_fact_value, fact_count, incident_id,
       remediation_action_json, drill_down_json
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

        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });

        using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            findings.Add(new AnalysisFinding
            {
                FindingId = reader.GetInt64(0),
                AnalysisTime = reader.GetDateTime(1),
                ServerId = reader.GetInt32(2),
                ServerName = reader.GetString(3),
                DatabaseName = reader.IsDBNull(4) ? null : reader.GetString(4),
                TimeRangeStart = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
                TimeRangeEnd = reader.IsDBNull(6) ? null : reader.GetDateTime(6),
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
                // Persisted BUILT action (the recommendations copy-paste command) deserialized via the
                // SAME shared serializer the alert path uses; null/garbage degrades to "no command".
                Remediation = reader.IsDBNull(19) ? null : AlertContextSerializer.DeserializeAction(reader.GetString(19)),
                DrillDown = reader.IsDBNull(20) ? null : DrillDownSerializer.Deserialize(reader.GetString(20))
            });
        }

        return findings;
    }

    /* #3653 A15/A16: one statement does three things the old VALUES form did not; the reasons are on
       MuteStoryAsync. (1) story_path is the caller's when it has one ($4), else the newest retained finding's
       path for the hash (the hash is a function of the path alone — InferenceEngine.ComputeHash — so any row
       carrying it names the same chain; ORDER BY only makes the choice stable), else the hash itself, because
       the column is NOT NULL and the hash is the placeholder the MCP verb used to write unconditionally.
       (2) NOT EXISTS makes the write idempotent per (scope, hash): a scope is one server_id, with NULL and the
       legacy 0 both meaning "every server" (COALESCE folds them together, the way every reader here treats
       them). analysis_muted has no unique key over the pair, so this is a guarded INSERT, not a constraint.
       (3) RETURNING tells the caller whether a row was written at all and what path it carries — zero rows
       back is "already muted", not a failure. Byte-identical to the Darling twin's PgFindingStore.MuteStorySql:
       DuckDB and PostgreSQL both take numbered parameters reused across the statement, COALESCE over a scalar
       subquery, and RETURNING on INSERT ... SELECT. */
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

    /// <summary>
    /// Mutes a story pattern so it won't appear in future analysis runs. Reports
    /// <see cref="MuteRegistration.Registered"/> when a new row landed and <see cref="MuteRegistration.AlreadyMuted"/> when the
    /// registry already held this (scope, hash). Never <see cref="MuteRegistration.Failed"/>: this store throws on a failed
    /// INSERT where the Darling twin swallows, logs and returns it.
    ///
    /// <para>#3653 A15/A16: the MCP mute verb knows only the hash, so <paramref name="storyPath"/> may be <c>null</c> or empty
    /// and <see cref="MuteStorySql"/> resolves it from the newest retained finding carrying the hash. When none is retained
    /// the hash goes into the NOT NULL column as a placeholder and <see cref="MuteWriteResult.StoryPath"/> is <c>null</c>,
    /// so the caller does not echo a checksum as a path.</para>
    ///
    /// <para>Idempotence is a guarded INSERT under the shared read lock, not a constraint. Two callers muting one pattern in the
    /// same instant can both land. Readers fold by hash and tolerate the duplicate, so the write lock (which would serialize
    /// every mute against every UI read) is not worth it. Matches the Darling twin's PgFindingStore.</para>
    ///
    /// <para>#2443 exempt: this surface serves the viewer, the MCP and the retention sweep, which have no per-pass budget,
    /// so its store calls take no pass token.</para>
    /// </summary>
    public async Task<MuteWriteResult> MuteStoryAsync(int serverId, string storyPathHash, string? storyPath, string? reason = null)
    {
        /* Read lock around an INSERT: deliberate, see the class note (#2455). It admits concurrent
           holders, which is exactly why the mute_id below comes from the shared generator and not
           from per-instance state this lock could not have protected. The statement's NOT EXISTS guard
           (#3653 A15/A16) is a courtesy to the caller's envelope, not an invariant the lock has to defend —
           the method note says why. */
        using var readLock = _duckDb.AcquireReadLock();
        PreservedTableRestore.ThrowIfRestorePending(_duckDb.ArchivePath, "analysis_muted");
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        using var cmd = connection.CreateCommand();
        cmd.CommandText = MuteStorySql;

        cmd.Parameters.Add(new DuckDBParameter { Value = NextId() });
        // serverId 0 is the MCP "mute across all servers" sentinel; persist it as NULL, the
        // canonical global marker every reader filters on (legacy 0 rows are still honored).
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId == 0 ? (object)DBNull.Value : serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = storyPathHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = string.IsNullOrEmpty(storyPath) ? (object)DBNull.Value : storyPath });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
        cmd.Parameters.Add(new DuckDBParameter { Value = reason ?? (object)DBNull.Value });

        /* RETURNING yields one row when the guarded INSERT wrote, none when the registry already held the pair —
           ExecuteScalar reads that as null. A written path equal to the hash is the NOT NULL placeholder,
           reported as "no path known" rather than as a path. */
        var written = await cmd.ExecuteScalarAsync();
        if (written is not string storedPath)
        {
            return new MuteWriteResult(MuteRegistration.AlreadyMuted, null);
        }

        return new MuteWriteResult(
            MuteRegistration.Registered,
            string.Equals(storedPath, storyPathHash, StringComparison.Ordinal) ? null : storedPath);
    }

    /* The exact inverse of MuteStorySql's guard: one (scope, hash) pair, where a scope is one server_id and NULL and
       the legacy 0 both mean "every server". A mute registered for every server is therefore NOT removed by an
       unmute that names one server, and the reverse, the same way the mute reports already_muted per scope.
       RETURNING lets the caller count the rows removed without a second statement. */
    public const string UnmuteStorySql = @"
DELETE FROM analysis_muted
WHERE story_path_hash = $1
  AND COALESCE(server_id, 0) = COALESCE($2, 0)
RETURNING mute_id, story_path, muted_date, reason";

    /// <summary>
    /// Removes the mute registered for <paramref name="storyPathHash"/> in one scope and returns the registry rows it removed
    /// (none is not an error). <paramref name="serverId"/> 0 is the all-servers scope, as for <see cref="MuteStoryAsync"/>.
    /// Nothing comes back until the next analysis pass finds the pattern again, because muted findings were never stored.
    ///
    /// <para>Takes the WRITE lock, unlike <see cref="MuteStoryAsync"/>: a DELETE of a registry row can lose a race with a second
    /// DELETE of the same row and DuckDB fails the loser instead of queueing it (see <c>DuckDbInitializer.s_dbLock</c>, and
    /// <c>DuckDbMuteRuleStore.DeleteAsync</c>). The wait has no budget because the only caller is an MCP tool call.</para>
    ///
    /// <para>Takes the caller's token through every store call, like <see cref="CountStoredFindingsAsync"/>.</para>
    /// </summary>
    public async Task<IReadOnlyList<RemovedMute>> UnmuteStoryAsync(int serverId, string storyPathHash, CancellationToken cancellationToken = default)
    {
        using var writeLock = _duckDb.AcquireWriteLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(cancellationToken);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = UnmuteStorySql;
        cmd.Parameters.Add(new DuckDBParameter { Value = storyPathHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId == 0 ? (object)DBNull.Value : serverId });

        var removed = new List<RemovedMute>();
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            removed.Add(new RemovedMute(
                reader.GetInt64(0),
                reader.GetString(1),
                reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetString(3)));
        }

        return removed;
    }

    /// <summary>
    /// How many STORED findings carry <paramref name="storyPathHash"/>, for one server or across every server when
    /// <paramref name="serverId"/> is null or 0, so the MCP mute verb can say what it matched (#3541 A14).
    ///
    /// <para>A disclosure, not a gate: <c>analysis_muted</c> is a PATTERN registry, so a hash matching nothing is a legitimate
    /// registration (retention may have purged the history) and also the likeliest shape of a mistyped hash. Two statements
    /// rather than a nullable parameter so the all-servers form is a plain equality on <c>idx_analysis_findings_hash</c>.
    /// Matches the Darling twin's PgFindingStore.</para>
    ///
    /// <para>A READ under the read lock, which only needs exclusion against maintenance (#2455). Takes the caller's token
    /// through the lock wait and every store call.</para>
    /// </summary>
    public async Task<long> CountStoredFindingsAsync(int? serverId, string storyPathHash, CancellationToken cancellationToken = default)
    {
        /* Scoped unless null or the all-servers sentinel 0 — and ONLY those two: a server_id is an FNV hash cast
           to int, so roughly half of all real ids are negative and a `> 0` test here would silently count half the
           fleet's scoped mutes fleet-wide. */
        var scoped = serverId is not (null or 0);

        using var readLock = _duckDb.AcquireReadLock(cancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(cancellationToken);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = scoped
            ? "SELECT count(*) FROM analysis_findings WHERE story_path_hash = $1 AND server_id = $2"
            : "SELECT count(*) FROM analysis_findings WHERE story_path_hash = $1";
        cmd.Parameters.Add(new DuckDBParameter { Value = storyPathHash });
        if (scoped)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId!.Value });
        }

        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        return result is long count ? count : Convert.ToInt64(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    /* #3653 item 3 (Q3): the prior weeks, for RecurrenceLabeler — ONE statement per analysis pass, not one per
       story. $1 server, $2 the lower bound (RecurrenceLabeler.ReadLowerBoundUtc — three weeks and an hour of
       slack), $3 the pass's reference instant, which is the exclusive upper bound: this pass has not persisted
       yet, and earlier passes inside this hour are this week, not a prior one.

       The slot is on the TARGET's clock (#4737). analysis_time is host UTC, so each row is shifted by
       BaselineLocalClock.LocalAnalysisTimeSql — the offset in force AT THAT ROW — before the hour and weekday
       are taken: $4 is the instant the offset changed (the window's end when it did not), $5 the offset in
       minutes before it, $6 from it on, the same three numbers the baseline statements bind, resolved by the
       caller over [$2, $3) from the zone id when the server has one. $7 and $8 are the reference's own local
       hour and weekday (0 = Sunday), taken by the caller from that same clock, so the rows and the slot they
       are compared with cannot sit on different offsets. The read used to apply ONE utc_offset_minutes to all
       21 days, and a clock change inside them left every older row an hour off the slot: "Recurring at this
       hour" disappeared for up to three weeks, and a job that had not moved could read as moved.

       The zone id is filled only on SQL Server 2022 and later and on Azure. A server without one (SQL Server
       before 2022) has only its offset, so the caller binds that fixed offset with $5 = $6 — the behaviour
       before the zone was read, wrong by an hour across a clock change and no worse — and a server with no
       offset row at all (a PostgreSQL target) binds 0/0, which is UTC. The caller keeps the raw offset (NULL when
       there is none) to tell the labeler which wording to write.

       Two row families come back from one scan of idx_analysis_findings_time: every chain that fired in the
       SAME slot (the recurrence arm), and every RUNNING_JOBS-rooted card in ANY slot (the moved-window arm — a
       job that slid is by definition in a different slot). Rows collapse to one per (chain, root key, local
       hour bucket): the engine re-persists every story every cycle (FindingOccurrences: 27.9x mean), and
       "fired in that hour" is one fact however many passes ran inside it. story_text is read for the job rows
       ONLY — the frozen job card is the one place a prior week's job NAME survives (Fact.ObjectName is not a
       finding-row column) — through the CASE; MAX over the hour is a deterministic pick when two passes in one
       hour named different jobs, and the labeler compares the name it recovers against this pass's, so a
       wrong pick labels nothing rather than the wrong job.

       #7450: two more columns ride the same rows. chain_fired_hours is the number of distinct local hours of the
       whole window the chain has a saved row in, and chain_span_hours the number of hours from the chain's first
       saved row in the window to its last, both ends counted. A chain that fires in more than half of its own span
       fires nearly all the time, however often a pass finds it, and its same-slot weeks say nothing about a
       schedule; a weekly job fires in a handful of hours across a span of hundreds. The span is the chain's own,
       so no record of "the server was analysed in that hour" is needed (the store keeps none: a pass that saved
       nothing leaves no row, and the finding writers skip a story with no severity). Both come off local_rows,
       the one scan of the window, which feeds the chain_hours CTE and the final select; no second read of the
       range is made. Buckets are local hours, so a clock change moves the counts by at most one hour.

       Byte-identical to Darling's PgFindingStore.GetPriorOccurrencesSql: the server's clock is a separate
       one-row read (BaselineProvider.ServerClockSql here, PgBaselineProvider.ServerClockSql there), so nothing
       in this statement names a table the two products spell differently. A source pin in Darling.Tests holds
       the two equal. */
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
    /// #3653 item 3 (Q3): the prior three weeks' occurrences the <see cref="RecurrenceLabeler"/> labels this pass's stories from,
    /// in one statement (<see cref="GetPriorOccurrencesSql"/>) on the pass token. Returns every chain that fired in the reference
    /// instant's hour and weekday slot on the target's clock plus every <c>RUNNING_JOBS</c>-rooted card in any slot, collapsed
    /// to one row per hour, the reference instant on that clock, and the server's UTC offset (null falls back to UTC).
    /// Each row is shifted by the offset in force at its own <c>analysis_time</c> (#4737).
    /// <paramref name="referenceUtc"/> is the pass's window end (<see cref="AnalysisContext.TimeRangeEnd"/>).
    ///
    /// <para>The ONE read in this store that catches and degrades, because a label is presentation and a thrown history read
    /// would cost the pass every finding (the Darling twin's #2299 shape). It logs one WARN and returns
    /// <see cref="PriorOccurrenceRead.Empty"/>. An abandonment (#2443) is not swallowed. The buckets are the target's LOCAL
    /// hours and stay Kind-Unspecified, because tagging them Utc would be wrong.</para>
    /// </summary>
    public async Task<PriorOccurrenceRead> GetPriorOccurrencesAsync(AnalysisContext context, DateTime referenceUtc)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        try
        {
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            /* #4737: the target's clock over the read window, resolved the way the baselines resolve theirs — the
               zone id when the server reports one (SQL Server 2022 and later, Azure), else its one offset for every
               row (SQL Server before 2022 has no zone id), else UTC (no server_properties row). Read on this
               connection, inside this try: a store that cannot answer the one-row clock read cannot answer the
               history read either, and one catch is the right place to say "no labels this pass". */
            var (utcOffsetMinutes, timeZoneId) = await BaselineProvider.ReadServerClockAsync(connection, context.ServerId, context.CancellationToken);
            var lowerBoundUtc = RecurrenceLabeler.ReadLowerBoundUtc(referenceUtc);
            var clock = _localClock.Resolve(timeZoneId, utcOffsetMinutes, lowerBoundUtc, referenceUtc);
            var referenceLocal = clock.ToLocal(referenceUtc);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = GetPriorOccurrencesSql;
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = lowerBoundUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = referenceUtc });
            /* $4..$6: the clock BaselineLocalClock.LocalAnalysisTimeSql shifts each row by. $7, $8: the reference's
               local hour and weekday, from the same clock. DuckDB does not say when a bound parameter goes unused. */
            cmd.Parameters.Add(new DuckDBParameter { Value = clock.TransitionAtUtc });
            cmd.Parameters.Add(new DuckDBParameter { Value = clock.OffsetBeforeMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = clock.OffsetAfterMinutes });
            cmd.Parameters.Add(new DuckDBParameter { Value = referenceLocal.Hour });
            cmd.Parameters.Add(new DuckDBParameter { Value = (int)referenceLocal.DayOfWeek });

            var occurrences = new List<PriorOccurrence>();
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            AppLogger.Warn("FindingStore",
                $"GetPriorOccurrencesAsync failed, this pass's findings are persisted unlabelled and the next pass reads the same history: {ex.Message}");
            return PriorOccurrenceRead.Empty;
        }
    }

    /// <summary>
    /// Cleans up old findings beyond the retention period.
    ///
    /// <para>#2443 exempt: this surface serves the viewer, the MCP and the retention sweep, which have no per-pass budget,
    /// so its store calls take no pass token. Matches the Darling twin's PgFindingStore.</para>
    ///
    /// <para>The default is the shared <see cref="AnalysisRetentionDefaults.FindingsRetentionDays"/>, not a literal, so it
    /// cannot disagree with the window the caller above purges on.</para>
    /// </summary>
    public async Task CleanupOldFindingsAsync(int retentionDays = AnalysisRetentionDefaults.FindingsRetentionDays)
    {
        /* Read lock around a DELETE: deliberate, see the class note (#2455). The rows it removes are
           older than the retention cutoff and an insert batch only ever writes rows stamped now, so
           the sweep and a pass overlap on disjoint rows — measured, not assumed. */
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        using var cmd = connection.CreateCommand();
        cmd.CommandText = "DELETE FROM analysis_findings WHERE analysis_time < $1";
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-retentionDays) });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// #3916 PR B: the muted story hashes for one server, which <c>AnalysisNotificationService</c> re-checks at its hold-back
    /// flush so a mute applied inside the window drops the queued page. Fails OPEN (an empty set, logged), because the finding
    /// already passed the queue-time mute filter.
    /// </summary>
    public async Task<IReadOnlySet<string>> GetMutedStoryHashesAsync(int serverId, CancellationToken cancellationToken = default)
    {
        try
        {
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);
            return await GetMutedHashesAsync(connection, serverId, cancellationToken);
        }
        catch (Exception ex)
        {
            AppLogger.Warn("FindingStore", $"GetMutedStoryHashesAsync failed (treated as not muted): {ex.Message}");
            return new HashSet<string>();
        }
    }

    /// <summary>
    /// Reads muted story hashes on an already-open connection. The caller owns the read lock and connection (NoRecursion
    /// lock, do not re-acquire here).
    /// </summary>
    private static async Task<HashSet<string>> GetMutedHashesAsync(
        DuckDBConnection connection, int serverId, CancellationToken cancellationToken)
    {
        var hashes = new HashSet<string>();

        using var cmd = connection.CreateCommand();
        // server_id = 0 rows are legacy all-servers mutes written by the pre-fix MCP tool path
        // (no real server has id 0); honor them as global, alongside the canonical NULL.
        cmd.CommandText = @"
SELECT story_path_hash FROM analysis_muted
WHERE server_id = $1 OR server_id IS NULL OR server_id = 0";

        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });

        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            hashes.Add(reader.GetString(0));

        return hashes;
    }

    /// <summary>
    /// Inserts one finding on an already-open connection, enlisted in the batch's transaction. The caller owns the read lock,
    /// connection and transaction.
    ///
    /// <para>#2448: this throws rather than logging and continuing. Letting it out skips the commit and discards the batch,
    /// and DuckDB refuses every later statement once one has failed inside the transaction anyway.</para>
    ///
    /// <para>#2443 exempt: this write takes no token. Cancelling inside a single-row INSERT buys nothing and costs a definite
    /// answer about whether it landed, because DuckDB's cancel is <c>duckdb_interrupt</c> and an interrupted INSERT can leave
    /// a row that did commit. See <see cref="InsertFindingsAsync"/>.</para>
    /// </summary>
    private static async Task InsertFindingAsync(
        DuckDBConnection connection, DuckDBTransaction transaction, AnalysisFinding finding)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = @"
INSERT INTO analysis_findings
    (finding_id, analysis_time, server_id, server_name, database_name,
     time_range_start, time_range_end, severity, confidence, category,
     story_path, story_path_hash, story_text,
     root_fact_key, root_fact_value, leaf_fact_key, leaf_fact_value, fact_count, incident_id,
     remediation_action_json, drill_down_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)";

        cmd.Parameters.Add(new DuckDBParameter { Value = finding.FindingId });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.AnalysisTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.DatabaseName ?? (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.TimeRangeStart ?? (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.TimeRangeEnd ?? (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.Severity });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.Confidence });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.Category });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.StoryPath });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.StoryPathHash });
        // #4348/#5320 Layer 0b: the story is judged where it is written, because the rows it was built from may
        // predate the collection-time filter. Clean text is the same instance, so the stored row is unchanged.
        cmd.Parameters.Add(new DuckDBParameter { Value = DerivedStoreScrub.Text(finding.StoryText) });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.RootFactKey });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.RootFactValue ?? (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.LeafFactKey ?? (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.LeafFactValue ?? (object)DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.FactCount });
        cmd.Parameters.Add(new DuckDBParameter { Value = finding.IncidentId ?? string.Empty });
        // Persist the BUILT action (mirrors the alert path's ContextJson) so the Recommendations
        // reader can render the copy-paste command from a stored finding. Null when no shape applies.
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)AlertContextSerializer.SerializeAction(finding.Remediation) ?? DBNull.Value });
        // #2060: the CAPPED drill-down beside the built action — same rationale (the evidence rows
        // exist only on the write path), same degrade-to-NULL discipline.
        // #4348/#5320 Layer 0b: the evidence rows quote statement text from the source rows.
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)DerivedStoreScrub.Json(DrillDownSerializer.Serialize(finding.DrillDown)) ?? DBNull.Value });

        await cmd.ExecuteNonQueryAsync();
    }
}
