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
/// What a <see cref="FindingStore.MuteStoryAsync"/> call did (#3653 A15/A16). Twin of Darling's <c>MuteRegistration</c>.
/// This store throws instead of returning <see cref="Failed"/>, which exists so both SKUs switch on one shape.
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
/// The result of <see cref="FindingStore.MuteStoryAsync"/>. <c>StoryPath</c> is null when the path was unknown and the hash
/// was stored instead, or nothing was written (<see cref="MuteRegistration.AlreadyMuted"/>). Matches the Darling twin.
/// </summary>
public sealed record MuteWriteResult(MuteRegistration Registration, string? StoryPath);

/// <summary>A mute row an unmute removed (#6403): what the unmute answer reports as <c>previous</c> and what its undo mute carries.</summary>
public sealed record RemovedMute(long MuteId, string StoryPath, DateTime MutedDate, string? Reason);

/// <summary>
/// Persists analysis findings to DuckDB and filters out muted story hashes. The write is two-phase, as in Darling's
/// <c>PgFindingStore</c>, so survivors can be enriched before insert.
/// <para>Writes hold the READ lock on purpose (#2455): it only excludes maintenance, and DuckDB handles concurrent disjoint
/// writes. The write lock would serialize every batch against UI reads and block archival (#2443). A read-modify-write needs
/// more, so ids come from <see cref="CollectionIdGenerator"/>. Lock rule: <c>DuckDbInitializer.s_dbLock</c> (#2463).</para>
/// </summary>
public class FindingStore
{
    private readonly DuckDbInitializer _duckDb;

    /* #4737: resolves the target's clock over the prior-weeks read window; the once-per-process notes (a zone id
       this host cannot resolve) go to the application log, as the baseline provider's do. */
    private readonly BaselineLocalClock _localClock = new(message => AppLogger.Info("FindingStore", message));

    /// <summary>
    /// The upper bound of an unanchored <see cref="GetRecentFindingsAsync"/> read (#2495). Not "now": <c>analysis_time</c> is
    /// stamped by the writer's clock, so a bounded read could drop the newest run. Matches the Darling twin.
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
    /// #2455: ids come from the process-wide <see cref="CollectionIdGenerator"/>. Lite builds two stores, and per-instance clock
    /// seeded counters can hand out one PRIMARY KEY twice, failing the whole batch (#2448).
    /// </summary>
    private static long NextId() => CollectionIdGenerator.Next();

    /// <summary>
    /// Mute-filters stories and materializes survivors without inserting them, so drill-down and
    /// <see cref="AnalysisFinding.Remediation"/> can be attached first. Severity 0 stories and muted hashes are dropped.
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
    /// Inserts the findings in one batch on one connection and returns the same list.
    /// <para>#2448: one transaction, since <see cref="GetLatestFindingsAsync"/> would read a partial batch as a complete
    /// analysis. DuckDB refuses statements after a failure and has no <c>SAVEPOINT</c> (DuckDB.NET 1.5.5). <c>Commit</c> on an
    /// aborted transaction returns normally while committing nothing. #2443: no cancellation after the connection opens.</para>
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
    /// <see cref="FilterMutedFindingsAsync"/> then <see cref="InsertFindingsAsync"/>, with a null action. Use the two-phase
    /// shape to persist <c>remediation_action_json</c>.
    /// </summary>
    public async Task<List<AnalysisFinding>> SaveFindingsAsync(
        List<AnalysisStory> stories, AnalysisContext context)
    {
        var survivors = await FilterMutedFindingsAsync(stories, context);
        return await InsertFindingsAsync(survivors, context);
    }

    /// <summary>
    /// The most recent findings for a server within the time range. The caller's <see cref="ReadScope"/> can stop the read.
    /// </summary>
    public async Task<List<AnalysisFinding>> GetRecentFindingsAsync(
        int serverId, int hoursBack = 24, int limit = 100, DateTime? asOfUtc = null)
    {
        var findings = new List<AnalysisFinding>();

        /* #2506: the window's END, from which the START is measured. Null is "now" — the pre-#2506
           read exactly. */
        var windowEnd = asOfUtc ?? DateTime.UtcNow;

        var stop = ReadScope.Current;
        using var readLock = _duckDb.AcquireReadLock(stop);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(stop);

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

        using var reader = await cmd.ExecuteReaderAsync(stop);
        while (await reader.ReadAsync(stop))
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

    /// <summary>The <c>collector_state</c> name and key of the newest <c>analysis_time</c> a store reset left out. No collector has this name.</summary>
    internal const string ResetStateName = "analysis_findings_reset";

    /// <summary>See <see cref="ResetStateName"/>.</summary>
    internal const string LeftOutToKey = "left_out_to";

    /// <summary>
    /// The newest <c>analysis_time</c> of the server's findings a store reset left out, when a window from <paramref name="windowStart"/>
    /// reaches back to it, else null (#14684). Read it after the findings, so a reset between the two reads is not missed.
    /// </summary>
    public async Task<DateTime?> GetFindingsLeftOutToAsync(int serverId, DateTime windowStart)
    {
        var stop = ReadScope.Current;
        using var readLock = _duckDb.AcquireReadLock(stop);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(stop);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT CAST(state_value AS TIMESTAMP)
FROM collector_state
WHERE server_id = $1
AND   collector_name = $2
AND   state_key = $3";
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ResetStateName });
        cmd.Parameters.Add(new DuckDBParameter { Value = LeftOutToKey });

        return await cmd.ExecuteScalarAsync(stop) is DateTime leftOutTo && windowStart <= leftOutTo ? leftOutTo : null;
    }

    /// <summary>True while a database reset has not put every saved row back. The findings can be among them, so a read can miss them (#14684).</summary>
    internal bool RestorePending => PreservedTableRestore.IsRestorePendingFor(_duckDb.ArchivePath, "analysis_findings");

    /// <summary>What a reader says while <see cref="RestorePending"/>.</summary>
    internal const string RestorePendingText =
        "A reset of the local store has not put every saved row back yet, so earlier findings can be missing. Restart Lite to finish the restore.";

    /// <summary>What a reader says when <see cref="GetFindingsLeftOutToAsync"/> gives a time.</summary>
    internal static string LeftOutText(string? leftOutTo) =>
        $"A reset of the local store kept only the newest findings, so those up to {leftOutTo} may be gone.";

    /// <summary>
    /// The distinct story paths stored under one root fact key (#8012), used by the analysis page hold to find a story's wider
    /// path. #2443 exempt: the notifier's restart seed has no per-pass budget.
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

    /// <summary>The server's last pass that found nothing since the app started (#13771), or null.</summary>
    public QuietPassEntry? LastQuietPass(int serverId) => QuietPasses.For(_duckDb).Last(serverId);

    /// <summary>
    /// The latest analysis run's findings for a server.
    /// <para>#2443 exempt: viewer, MCP and retention sweep have no per-pass budget.</para>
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
    /// Mutes a story pattern. Never returns <see cref="MuteRegistration.Failed"/>: this store throws where the Darling twin logs.
    /// <para>#3653 A15/A16: with no <paramref name="storyPath"/>, <see cref="MuteStorySql"/> resolves it from the newest
    /// finding, else stores the hash as a placeholder and returns a null path.</para>
    /// <para>A guarded INSERT under the read lock, so two same-instant mutes can both land and readers fold by hash.
    /// #2443 exempt: no per-pass budget.</para>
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
    /// Removes the mute for <paramref name="storyPathHash"/> in one scope (<paramref name="serverId"/> 0 is all servers) and
    /// returns the removed rows. Takes the WRITE lock, unlike <see cref="MuteStoryAsync"/>: DuckDB fails the loser of two
    /// deletes of one row instead of queueing it (<c>DuckDbInitializer.s_dbLock</c>).
    /// </summary>
    public async Task<IReadOnlyList<RemovedMute>> UnmuteStoryAsync(int serverId, string storyPathHash, CancellationToken cancellationToken = default)
    {
        using var writeLock = _duckDb.AcquireWriteLock();
        PreservedTableRestore.ThrowIfRestorePending(_duckDb.ArchivePath, "analysis_muted");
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
    /// Counts stored findings with the hash (server null or 0 means all), so the MCP mute verb can say what it matched
    /// (#3541 A14). A disclosure, not a gate: <c>analysis_muted</c> is a pattern registry. Two statements keep the all-servers
    /// form a plain equality on <c>idx_analysis_findings_hash</c>. Read lock (#2455).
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
    /// The prior three weeks' occurrences for <see cref="RecurrenceLabeler"/> (#3653), shifted by each row's UTC offset
    /// (#4737). <paramref name="referenceUtc"/> is the pass's window end. The one read here that catches and degrades: a label
    /// is presentation (#2299), though an abandonment (#2443) is not swallowed. Buckets are local hours, Kind-Unspecified.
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
    /// Cleans up findings past retention. #2443 exempt: no per-pass budget. The default is the shared
    /// <see cref="AnalysisRetentionDefaults.FindingsRetentionDays"/> so it matches the window the caller purges on.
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
    /// #3916: muted story hashes for one server, re-checked by <c>AnalysisNotificationService</c> at its hold-back flush.
    /// Fails open (empty set, logged) because the finding already passed the queue-time mute filter.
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
    /// Inserts one finding in the batch's transaction. Throws rather than continuing, so the batch is discarded (#2448).
    /// #2443 exempt: takes no token, because an interrupted INSERT (<c>duckdb_interrupt</c>) can leave a committed row.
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
