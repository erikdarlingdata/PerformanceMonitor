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
using System.Security.Cryptography;
using System.Text;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Detects a same-statement pileup in one active-query snapshot: N concurrent sessions on one statement in one database, all
/// past an elapsed floor, at least one suspended on an IO-class wait, where the statement's recent snapshots in that database
/// show sub-second in-flight observations. That combination is the live signature of a parameterized plan flipping to an
/// IO-heavy shape: every caller shares the plan, so every tenant inherits it at once and the copies pile up on PAGEIOLATCH
/// (#3467). The database is part of the predicate because a compiled-plan cache entry is keyed per database, so "every caller
/// shares one flipped plan" holds only within one (#3474, see <see cref="Evaluate"/>).
///
/// <para><b>Why a detector and not a scheduled-analysis fact.</b> The episode self-clears in about 90 seconds, while the
/// scheduled pass runs minutes later with anomalies capped below notify_severity, and PLAN_REGRESSION keys off query_store data
/// that lands later still (#3467). This detector runs against the snapshot the collectors already wrote while the incident is
/// alive, so it is evaluated per collection sweep (Darling: the 30-second alert sweep, Lite: the one-minute collection loop).</para>
///
/// <para><b>Query Store independence is a requirement.</b> Query Store readers are deliberately disabled on some stores (#2296),
/// so anything keyed on query_store identity is blind there. The trigger, baseline, statement identity and incident fingerprint
/// come from the active-query snapshot alone (<c>query_snapshots</c>, from sys.dm_exec_requests), whose <c>query_hash</c> is the
/// DMV's own statement hash. Query-store-derived findings (PLAN_REGRESSION, the #2138 force-plan bot) stay follow-on enrichment,
/// never the trigger. <c>SameStatementPileupSourceCensusTests</c> pins this from source.</para>
///
/// <para><b>Thresholds.</b> Each constant states its derivation in the unit the gate compares (#3463), and
/// <c>SameStatementPileupDetectorTests</c> pins the calibration. The per-database grouping (#3474) partitions the earlier
/// server-wide groups and never widens them, so every gate is strictly harder to pass and the server-wide derivation stays
/// conservative.</para>
///
/// <para><b>What this cannot see: an episode whose own onset poisons its baseline.</b> If the first sample of an episode lands
/// while the sessions are between the sub-second ceiling and the elapsed floor (1 to 10 s in), that instant correctly produces
/// nothing, and its rows then sit in the lookback as multi-second priors. Every later instant of the episode fails the
/// sub-second ceiling against them, so the episode never fires. The failure is quiet (a missed page, never a false one) and
/// depends on sampling phase. Both repairs (excluding the episode's own onset rows from the baseline, pricing the pack on the
/// qualifying subset) are gate changes with edges of their own, so neither ships ahead of a measured miss. A statement whose
/// trail holds fired episodes beside snapshot-visible pileups with no finding is the shape to reopen on.
/// <c>SameStatementPileupDetectorTests</c> pins the poisoned sequence as accepted behavior.</para>
/// </summary>
public static class SameStatementPileupDetector
{
    /// <summary>
    /// One active-query snapshot row, as both SKUs' readers project it from <c>query_snapshots</c>. <paramref name="ElapsedMs"/> is
    /// the row's <c>total_elapsed_time_ms</c>, the in-flight elapsed at the snapshot instant, which both the pileup floor and the
    /// sub-second baseline compare (an observation, not a completed duration). <paramref name="PreviewText"/> (#5320) is the
    /// statement text the finding prints: the reader judged the whole statement with the sensitive-statement filter, then cut it.
    /// It is required so a reader cannot forget it. <paramref name="QueryText"/> is the reader's raw cut, only hashed (the null-hash
    /// surrogate) or searched (the sp_server_diagnostics noise filter), never shown. A null <paramref name="PreviewText"/> prints
    /// nothing: the finding fails closed.
    /// </summary>
    public sealed record SnapshotRow(
        DateTime CollectionTime,
        int SessionId,
        string? QueryHash,
        string? QueryText,
        string? DatabaseName,
        string? Status,
        string? WaitType,
        long? WaitTimeMs,
        long ElapsedMs,
        long CpuTimeMs,
        long LogicalReads,
        long PhysicalReads,
        string? PreviewText);

    /// <summary>One fired pileup: the story (severity, fingerprint, frozen advice) plus the evidence
    /// drill-down the caller attaches to the materialized finding before persisting it.</summary>
    public sealed record Detection(AnalysisStory Story, Dictionary<string, object> DrillDown);

    /// <summary>The finding's root fact key — the statement-independent family name. The latest-batch
    /// carve-out in both finding stores and the advice table key both spell this string; it is public
    /// so they reference the constant instead of drifting copies.</summary>
    public const string RootFactKey = "SAME_STATEMENT_PILEUP";

    /// <summary>
    /// Concurrent sessions on one statement at one snapshot instant before a pileup exists. Two-session groups are routine paired
    /// workloads (scheduled-job pairs, two-lane ETL, index-maintenance pairs), while three concurrent copies is where a flipped
    /// shared plan starts to show, because it drags every caller at once. A two-session pileup produces no finding at any severity.
    /// </summary>
    public const int MinConcurrentSessions = 3;

    /// <summary>
    /// Elapsed-time floor, in milliseconds, that every session in the group must have passed. The incident's victims died at the
    /// client's 30-second command timeout, so 10 s pages while they are still alive. Below it the data is noisy: routine
    /// permission-cache rebuilds show at 5 to 10 s with three sessions.
    /// </summary>
    public const long MinElapsedMs = 10_000;

    /// <summary>
    /// Sessions in the group that must currently show an IO-class wait. The mechanism gate: the pileup shape is an IO-saturating
    /// plan, so the pack piles up suspended on PAGEIOLATCH. One, not two, because page-IO waits are millisecond-scale and sessions
    /// bounce between suspended and runnable, so demanding two at once makes the gate a coin flip on sampling phase. Specificity
    /// comes from the conjunction of gates.
    /// </summary>
    public const int MinIoWaitSessions = 1;

    /// <summary>
    /// Wait types that count as IO-class for <see cref="MinIoWaitSessions"/>. PAGEIOLATCH covers data pages read under a plan doing
    /// many more reads, and the completion and log waits cover the same mechanism on other IO paths. BACKUPIO/BACKUPTHREAD are
    /// excluded: a backup convoy is not a plan flip, and long backup statements are ordinary.
    /// </summary>
    public static readonly string[] IoClassWaitPrefixes =
    {
        "PAGEIOLATCH_", "IO_COMPLETION", "ASYNC_IO_COMPLETION", "WRITELOG", "WRITE_COMPLETION",
    };

    /// <summary>
    /// How far back, in minutes, the sub-second baseline looks. Long enough to catch a fast statement in flight at the ~1-minute
    /// snapshot cadence, short enough that the window self-clears after an episode: a fired pileup leaves multi-second observations
    /// in it, so the same statement cannot re-fire until they age out. That quiet period roughly matches the analysis-notify
    /// cooldown's floor (30 minutes).
    /// </summary>
    public const int BaselineLookbackMinutes = 45;

    /// <summary>
    /// The baseline ceiling, in milliseconds of observed in-flight elapsed. Every prior observation in the lookback must sit under
    /// it: a recent multi-second observation means the statement was already slow, which is long_running_query's beat, not a flip.
    /// </summary>
    public const long SubSecondBaselineCeilingMs = 1_000;

    /// <summary>
    /// Prior in-window observations required before the baseline claim means anything. A statement never seen before the pileup has
    /// no "normally sub-second" to betray, so a never-seen batch job is excluded by this gate. One observation is thin evidence
    /// alone and is load-bearing only together with the session, elapsed and IO gates.
    /// </summary>
    public const int MinBaselineObservations = 1;

    /// <summary>
    /// Severity divisor, in session-seconds per severity point. Severity is (sessions x min-elapsed-seconds) / divisor, capped at
    /// <see cref="SeverityCap"/>: magnitude, not presence (#3462), priced in the unit the notify gate compares (0 to 2 band, gate
    /// 1.5, #3463). The measured incident (3 sessions x 27.703 s = 83.109 session-seconds) scores 2.0777 before the cap, so it
    /// clears the gate even with two sessions discounted to the 10-second floor. The minimum firing shape (3 x 10 s) scores 0.75: a
    /// persisted finding that does not page. Notify-eligibility begins at 60 session-seconds (3 x 20 s, 4 x 15 s, 6 x 10 s). Past
    /// the cap the operator response does not change. <c>SameStatementPileupDetectorTests</c> pins every point.
    /// </summary>
    public const double SessionSecondsPerSeverityPoint = 40.0;

    /// <summary>The severity band's ceiling (the shared 0–2 scale every reader bands on).</summary>
    public const double SeverityCap = 2.0;

    /// <summary>
    /// A snapshot older than this, in minutes, is not evaluated: the staleness rule of the long-running-query alert on the same
    /// table (#1812), so a collector outage cannot hold a level-triggered evaluation on frozen rows.
    /// </summary>
    public const int StaleSnapshotCutoffMinutes = 10;

    /// <summary>
    /// The row cap of one window read: a tripwire, not a working bound, set past what a busy server sustains and well short of what
    /// a runaway snapshot would cost in statement text. Both SKUs' readers bind one row more than this as the read's LIMIT, so a
    /// read that returns more than the cap was cut by it, and one of exactly the cap is a whole window. A cut read asks
    /// <see cref="ReachesBaselineFloor"/> whether its rows still cover the baseline, and drops the extra row when they do (#8157).
    /// </summary>
    public const int WindowRowCap = 50_000;

    /// <summary>
    /// Whether <paramref name="rows"/> reach back from their newest instant past the baseline floor <see cref="Evaluate"/> draws,
    /// <see cref="BaselineLookbackMinutes"/> behind it. A reader that filled its row cap asks this first (#8157): a capped read that
    /// stopped short of the floor would have the finding state a baseline it never read, so the sweep skips the evaluation. The
    /// floor is strict: a cap over newest-first rows cuts mid-snapshot, so rows whose oldest sits exactly on the floor may be a
    /// partial snapshot, and only a row past the floor proves every baseline instant was read whole. No rows reach nothing.
    /// </summary>
    public static bool ReachesBaselineFloor(IReadOnlyList<SnapshotRow> rows)
    {
        if (rows is null || rows.Count == 0)
        {
            return false;
        }

        var newest = rows.Max(r => r.CollectionTime);
        return rows.Min(r => r.CollectionTime) < newest.AddMinutes(-BaselineLookbackMinutes);
    }

    /// <summary>How much statement text the drill-down's preview carries. Bounds one finding row's
    /// payload only — it filters nothing and takes no part in identity (the readers cap the projected
    /// text well above this, and the identity key is the DMV hash).</summary>
    private const int StatementPreviewChars = 300;

    /// <summary>
    /// Evaluates the newest snapshot instant in <paramref name="rows"/> against the pileup predicate. <paramref name="rows"/> must
    /// cover the newest instant plus the baseline lookback behind it. Returns one detection per piled-up statement (almost always
    /// zero or one). Pure and clock-driven by <paramref name="utcNow"/> so tests replay incidents.
    /// <para>Rows are grouped by (database, statement identity): <see cref="DatabaseScope"/> with <see cref="StatementIdentity"/>,
    /// <c>query_hash</c> (shared across sessions running the same parameterized statement) with a text-hash surrogate for the rare
    /// null-hash row. The database is in the key because a compiled-plan cache entry is keyed per database, so identical SQL in two
    /// tenant databases shares a query_hash and no plan, and a cross-database group would count sessions that never touched the
    /// plan the finding blames (#3474).</para>
    /// <para><b>Clock basis</b>: <c>CollectionTime</c> arrives as naive UTC (both SKUs' collector runners stamp a batch with
    /// <c>DateTime.UtcNow</c> into an offset-less column) and is compared directly against <paramref name="utcNow"/>, as the
    /// long-running-query alert does. Every row in one batch carries the identical stamp, so equality on <c>CollectionTime</c>
    /// defines one snapshot instant without a tolerance window.</para>
    /// </summary>
    public static List<Detection> Evaluate(
        string serverName, IReadOnlyList<SnapshotRow> rows, DateTime utcNow)
    {
        var detections = new List<Detection>();
        if (rows is null || rows.Count == 0)
        {
            return detections;
        }

        var usable = rows.Where(r => r is not null && !IsNoise(r)).ToList();
        if (usable.Count == 0)
        {
            return detections;
        }

        var latest = usable.Max(r => r.CollectionTime);
        if (latest < utcNow.AddMinutes(-StaleSnapshotCutoffMinutes))
        {
            /* The newest snapshot predates the staleness cutoff — the collector is down or the
               server is unreachable, and a level check against frozen rows would hold a "live"
               pileup forever (#1812's rule, borrowed from the long-running alert on this table). */
            return detections;
        }

        var baselineFloor = latest.AddMinutes(-BaselineLookbackMinutes);

        /* The candidate groups: the newest instant's rows, by (database, statement identity). The
           conflation the database key closes is measured, not hypothetical: within the same hour as
           the incident, the same statement text ran 9.7 s in a DIFFERENT tenant database on the same
           server — under the server-wide key, one snapshot's timing away from joining the incident's
           pack and rewriting its severity arithmetic with a session that never touched its plan
           (#3474; the review on #3469 predicted the shape, the store's snapshots confirmed it). */
        foreach (var group in usable
            .Where(r => r.CollectionTime == latest && StatementIdentity(r) is not null)
            .GroupBy(r => (Database: DatabaseScope(r), Identity: StatementIdentity(r)!)))
        {
            var pack = group.ToList();
            var sessions = pack.Select(r => r.SessionId).Distinct().Count();
            if (sessions < MinConcurrentSessions)
            {
                continue;
            }

            /* EVERY session past the floor — the pack's minimum is the conservative magnitude: each
               concurrent caller has burned at least this long on a statement that should be done in
               milliseconds. A single long-running session with fast siblings is long_running_query's
               job, and the min-elapsed condition is what keeps it there. The trade is fresh arrivals:
               a caller that just joined the convoy resets the pack's minimum to its own near-zero
               elapsed and suppresses detection at exactly the moment the pileup is growing. The
               alternative is to require MinConcurrentSessions past the floor and price severity on
               that QUALIFYING subset, letting newcomers ride uncounted — the right shape for that
               edge, and not shipped tonight because the fleet calibration (four qualifying groups in
               four server-days) was measured under this predicate and would need re-deriving under
               that one. The class remarks' onset blind-spot paragraph names the reopen shape, and it
               covers this edge too: both surface as a measured miss on the recurrence watch. */
            var minElapsedMs = pack.Min(r => r.ElapsedMs);
            if (minElapsedMs < MinElapsedMs)
            {
                continue;
            }

            /* DISTINCT sessions on an IO-class wait, not rows: a parallel request can appear as
               several rows for one session_id, and counting rows would let one waiting session satisfy
               a floor written in sessions — the same distinctness the session gate above applies. */
            var ioWaiters = pack
                .Where(r => IsIoClassWait(r.WaitType))
                .Select(r => r.SessionId)
                .Distinct()
                .Count();
            if (ioWaiters < MinIoWaitSessions)
            {
                continue;
            }

            /* The baseline: the same statement's in-flight observations IN THE SAME DATABASE across
               the lookback, strictly BEFORE the pileup instant (the pileup's own rows are the anomaly,
               not the norm). All of them sub-second, and at least one of them present — see the two
               constants for why both halves are load-bearing. The database filter closes both
               directions of cross-database pollution (#3474): another database's fast history must
               not vouch for a statement that is new-and-slow where it actually runs — "normally
               sub-second" is a claim about THIS database's plan — and another database's unrelated
               slow occurrence must not suppress a real pileup here. The suppression direction fails
               toward quiet, and its shape was in the store: the measured 9.7-second foreign-database
               copy above sat one baseline window away from silencing the incident database's next
               episode. */
            var identity = group.Key.Identity;
            var databaseScope = group.Key.Database;
            var baseline = usable
                .Where(r => r.CollectionTime < latest
                            && r.CollectionTime >= baselineFloor
                            && DatabaseScope(r) == databaseScope
                            && StatementIdentity(r) == identity)
                .ToList();
            if (baseline.Count < MinBaselineObservations
                || baseline.Max(r => r.ElapsedMs) >= SubSecondBaselineCeilingMs)
            {
                continue;
            }

            /* The group is single-database by construction, so the finding's database is the KEY,
               not a pick. The previous shape — FirstOrDefault over the pack's rows — was
               nondeterministic for a multi-database pack (rows tie on collection_time, and row order
               is not guaranteed stable), and ComputeIncidentId folds on databaseName: a pick that
               moved between evaluations re-fingerprinted the same recurring pileup onto different
               incident ids, destabilizing exactly the occurrence folding the detector was built
               around and the stable trigger token #2138's force-plan bot wants (#3469's review named
               the instability; #3474 closes it structurally). The empty scope — rows the DMV
               reported with no database name — carries null, the same null the old pick produced for
               an all-null pack, so nothing downstream of the story changes. */
            var databaseName = databaseScope.Length == 0 ? null : databaseScope;

            detections.Add(BuildDetection(
                serverName, identity, databaseName, pack, baseline, minElapsedMs, sessions, ioWaiters, latest));
        }

        return detections;
    }

    /// <summary>
    /// The severity arithmetic, exposed for the calibration pins: sessions x the pack's minimum elapsed seconds, divided by
    /// <see cref="SessionSecondsPerSeverityPoint"/>, capped at <see cref="SeverityCap"/>. Three sessions stuck 30 seconds each is a
    /// different event from three stuck ten (#3462).
    /// </summary>
    public static double ComputeSeverity(int sessions, long minElapsedMs) =>
        Math.Min(SeverityCap, sessions * (minElapsedMs / 1000.0) / SessionSecondsPerSeverityPoint);

    /// <summary>
    /// The statement-scoped incident fingerprint: the <see cref="IncidentId"/> recipe (server | root key | database, SHA256, first
    /// 16 hex chars) extended with the statement identity, so a second episode of the same statement folds onto the first one's
    /// incident trail, and the stable trigger token #2138's force-plan bot wants. The identity is the DMV query_hash (never Query
    /// Store identity), so the fingerprint survives plan churn, restarts and QS resets.
    /// </summary>
    public static string ComputeIncidentId(string serverName, string? databaseName, string statementIdentity)
    {
        var seed = (serverName ?? string.Empty) + "|" + RootFactKey + "|" + (databaseName ?? string.Empty) + "|" + statementIdentity;
        return ShortHash(seed);
    }

    /// <summary>
    /// The database half of the group key: the row's <c>database_name</c> as the DMV reported it, trimmed, with null and whitespace
    /// folded to one empty scope (a request the DMV could not attribute still groups with its identity-mates). No case folding or
    /// aliasing beyond the trim, which would be a second spelling of the value <see cref="ComputeIncidentId"/> folds on.
    /// <para><b>The tempdb rule.</b> A row the DMV attributes to tempdb scopes to tempdb: its own (tempdb, statement) group, with its
    /// baseline drawn only from tempdb-attributed history (#3474). The DMV's database_id is the session's execution context, and
    /// joining a #temp table does not move it. Compiled-plan cache entries are keyed by the context database's dbid, so tempdb-context
    /// copies share a tempdb-keyed plan among themselves. Reattributing such a row to the tenant database whose tables it read is
    /// deliberately not attempted: it would blame a plan that is not the one convoying, and plant multi-second rows in the tenant's
    /// history, poisoning its per-database baseline and quietly suppressing that database's next real pileup. A pileup split between
    /// tempdb and tenant context fires only if one partition clears the session floor alone, and those partitions really run
    /// different plans.</para>
    /// </summary>
    public static string DatabaseScope(SnapshotRow row) =>
        string.IsNullOrWhiteSpace(row.DatabaseName) ? string.Empty : row.DatabaseName.Trim();

    /// <summary>
    /// The statement identity a pileup groups and fingerprints on: the row's <c>query_hash</c> when usable (the sys.dm_exec_requests
    /// statement hash, identical across sessions running the same parameterized statement, independent of Query Store), else a
    /// text-hash surrogate over the whitespace-normalized statement prefix. Readers cap the projected text, so two distinct giant
    /// statements sharing a prefix could collide, and the conjunction of gates (elapsed floor, IO gate, sub-second baseline) keeps
    /// that from mattering.
    /// <para>#4348 / #5711 / #5758: the rule has one definition, <c>QueryHashIdentity.Identity</c> in PerformanceMonitor.Common,
    /// which this method calls. It returns null (and <see cref="Evaluate"/> leaves the row out) for a null-hash row whose text is the
    /// withheld marker, which would pool every withheld statement into one group, and for a row with no text. An all-zero hash
    /// (<c>0x0000000000000000</c>) means the engine did not say (BACKUP, DBCC, some maintenance commands) and takes the null-hash
    /// path.</para>
    /// </summary>
    public static string? StatementIdentity(SnapshotRow row) =>
        QueryHashIdentity.Identity(row.QueryHash, row.QueryText);

    private static Detection BuildDetection(
        string serverName,
        string identity,
        string? databaseName,
        List<SnapshotRow> pack,
        List<SnapshotRow> baseline,
        long minElapsedMs,
        int sessions,
        int ioWaiters,
        DateTime snapshotTime)
    {
        var severity = ComputeSeverity(sessions, minElapsedMs);
        var baselineMaxMs = baseline.Max(r => r.ElapsedMs);
        var leader = pack.OrderByDescending(r => r.ElapsedMs).First();

        /* The wait types actually observed on the pack, named in the advice rather than described as
           "IO-class": an operator reading the e-mail should not have to open the drill-down to learn
           WHICH wait the convoy is on, and PAGEIOLATCH_SH vs WRITELOG point at different storage
           conversations. */
        var observedWaits = pack
            .Select(r => r.WaitType)
            .Where(IsIoClassWait)
            .Select(w => w!)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(w => w, StringComparer.Ordinal)
            .ToList();

        /* The story path doubles as the mute/cooldown key (its hash), so it carries the statement
           identity: muting one statement's pileup must not silence every other statement's, and the
           notification cooldown must answer this statement's question with this statement's history
           (#3459's rule).

           #3859: the arrow here joins a fact key to a STATEMENT HASH, which is not a fact key and never was —
           the one place the rendered path carries something the typed Path below deliberately does not. That is
           why the consumers had to stop splitting this string: a split reader saw a 16-hex-char "fact key" on
           every pileup finding and silently matched nothing, and the typed Path (root only) is the honest list. */
        var storyPath = RootFactKey + " → " + identity;

        var story = new AnalysisStory
        {
            RootFactKey = RootFactKey,
            /* The RAW magnitude, not the severity (the MCP root_fact.value contract): the count of
               concurrent sessions in the pack. The pack's minimum elapsed rides as the leaf value. */
            RootFactValue = sessions,
            Severity = severity,
            /* 1.0 BY CONSTRUCTION, not by the engine's formula: the convoy is observed directly — N
               concurrent sessions on one statement, each past that statement's own duration baseline —
               so there is no corroboration left to look for. Since #3538 A6 the InferenceEngine scores a
               lone symptom LOW (StoryConfidence: 0.20 uncorroborated), and StoryConfidence.DescribeBasis
               names this root key so the MCP basis string says "detector-measured" rather than reading
               this 1.0 as a legacy path-shape value. */
            Confidence = 1.0,
            Category = "queries",
            Path = [RootFactKey],
            StoryPath = storyPath,
            StoryPathHash = ShortHash(storyPath),
            StoryText = FreezeAdvice(
                sessions, minElapsedMs, ioWaiters, baselineMaxMs, baseline.Count, databaseName, observedWaits),
            LeafFactKey = "min_elapsed_ms",
            LeafFactValue = minElapsedMs,
            FactCount = 1,
            IsAbsolution = false,
            IncidentId = ComputeIncidentId(serverName, databaseName, identity),
            DatabaseName = databaseName,
            RootFactMetadata = new Dictionary<string, double>
            {
                ["concurrent_sessions"] = sessions,
                ["min_elapsed_ms"] = minElapsedMs,
                ["max_elapsed_ms"] = pack.Max(r => r.ElapsedMs),
                ["io_wait_sessions"] = ioWaiters,
                ["baseline_observations"] = baseline.Count,
                ["baseline_max_elapsed_ms"] = baselineMaxMs,
                ["session_seconds"] = sessions * (minElapsedMs / 1000.0),
            },
        };

        /* The evidence, ordered for the DrillDownSerializer's per-section head cap (it keeps the first
           rows and names anything it drops): the pack WORST-first, so the leader an operator will chase
           survives; the baseline NEWEST-first, because the freshest sub-second observation is the one
           that makes "this statement was fine minutes ago" a measurement rather than a claim. A
           frequently-executed statement can have more baseline rows in 45 minutes than the cap keeps,
           and the rows worth keeping are the recent ones. */
        var drillDown = new Dictionary<string, object>
        {
            ["pileup_sessions"] = pack
                .OrderByDescending(r => r.ElapsedMs)
                .Select(r => new
                {
                    session_id = r.SessionId,
                    status = r.Status,
                    wait_type = r.WaitType,
                    wait_time_ms = r.WaitTimeMs,
                    elapsed_ms = r.ElapsedMs,
                    cpu_time_ms = r.CpuTimeMs,
                    logical_reads = r.LogicalReads,
                    physical_reads = r.PhysicalReads,
                })
                .Cast<object>()
                .ToList(),
            ["recent_baseline"] = baseline
                .OrderByDescending(r => r.CollectionTime)
                .Select(r => new
                {
                    collection_time = r.CollectionTime,
                    session_id = r.SessionId,
                    elapsed_ms = r.ElapsedMs,
                    logical_reads = r.LogicalReads,
                })
                .Cast<object>()
                .ToList(),
            ["statement"] = new
            {
                identity,
                database_name = databaseName,
                snapshot_time = snapshotTime,
                query_text = Preview(leader.PreviewText ?? ""),
            },
        };

        return new Detection(story, drillDown);
    }

    /// <summary>
    /// Freezes the value-stated advice into StoryText, so every surface quotes the numbers the detector measured. Serialized through
    /// <see cref="FactAdvice.SerializeForStoryText"/> so it cannot drift from the {h,i,r} contract
    /// <see cref="FactAdvice.TryReadStoryText"/> reads back. The static <see cref="FactAdvice"/> block for
    /// <see cref="RootFactKey"/> is the fallback for rows persisted without it.
    /// </summary>
    private static string FreezeAdvice(
        int sessions,
        long minElapsedMs,
        int ioWaiters,
        long baselineMaxMs,
        int baselineObservations,
        string? databaseName,
        List<string> observedWaits)
    {
        var db = string.IsNullOrEmpty(databaseName) ? "one database" : databaseName;
        var waits = observedWaits.Count > 0 ? string.Join(", ", observedWaits) : "IO-class";

        return FactAdvice.SerializeForStoryText(new AdviceBlock(
            Headline:
                $"{sessions} concurrent sessions piled up on one statement in {db}: every copy past "
                + $"{minElapsedMs / 1000.0:F0} seconds on a statement observed at {baselineMaxMs} ms minutes earlier",
            Investigation:
                $"The active-query snapshot caught {sessions} sessions executing the SAME statement at one instant, "
                + $"all past {minElapsedMs / 1000.0:F1} s elapsed, {ioWaiters} suspended on {waits}, while the same "
                + $"statement's {CountText.Plural(baselineObservations, "in-flight observation")} over the prior {BaselineLookbackMinutes} minutes "
                + $"topped out at {baselineMaxMs} ms. That is the live signature of a shared parameterized plan flipping to an "
                + "IO-heavy shape: every caller inherits the flip at once, the copies convoy on page reads, and client "
                + "timeouts follow within seconds. The drill-down quotes the piled-up sessions (elapsed, waits, reads) and "
                + "the sub-second baseline rows this conclusion is computed from.",
            Remediation:
                "Confirm and clear the plan: find the statement's current plan in the plan cache and evict it "
                + "(DBCC FREEPROCCACHE with the plan handle, or sp_recompile on the object), the incident class "
                + "self-clears when the plan churns out, and eviction forces that churn now. Where Query Store is "
                + "readable on this server, the PLAN_REGRESSION finding and its force-plan drill-down will surface the "
                + "flip on the next analysis pass as confirmation and offer the durable fix (forcing the historical "
                + "plan); this finding deliberately does not wait for it (a deployment with the Query Store readers disabled has no Query Store to "
                + "read). If the pileup recurs (episodes fold onto one incident id), the statement is re-drawing its "
                + "bad plan on plan-cache churn, and the parameter-sensitivity playbook applies to the statement itself."));
    }

    /// <summary>
    /// Noise rows the pileup must never count: the system health session (sp_server_diagnostics runs for days and is always one
    /// statement), deliberate waits (WAITFOR convoys are scheduling), and backup workers (long-elapsed by design). Mirrors the
    /// long-running-query alert's opt-out filters on the same table, in shared code so both SKUs' readers stay thin.
    /// </summary>
    private static bool IsNoise(SnapshotRow row)
    {
        if (row.WaitType is { } wait)
        {
            if (wait.Contains("SP_SERVER_DIAGNOSTICS", StringComparison.OrdinalIgnoreCase)
                || wait.Equals("WAITFOR", StringComparison.OrdinalIgnoreCase)
                || wait.Equals("BROKER_RECEIVE_WAITFOR", StringComparison.OrdinalIgnoreCase)
                || wait.Equals("BACKUPTHREAD", StringComparison.OrdinalIgnoreCase)
                || wait.Equals("BACKUPIO", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return row.QueryText is { } text
            && text.Contains("sp_server_diagnostics", StringComparison.OrdinalIgnoreCase);
    }

    private static bool IsIoClassWait(string? waitType)
    {
        if (string.IsNullOrEmpty(waitType))
        {
            return false;
        }

        foreach (var prefix in IoClassWaitPrefixes)
        {
            if (waitType.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /* Display-only: the preview text. The statement IDENTITY is QueryHashIdentity.Identity in PerformanceMonitor.Common
       (#5758), not this. */
    private static string NormalizeText(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return string.Empty;
        }

        var sb = new StringBuilder(text.Length);
        var lastWasSpace = false;
        foreach (var c in text.Trim())
        {
            if (char.IsWhiteSpace(c))
            {
                if (!lastWasSpace)
                {
                    sb.Append(' ');
                    lastWasSpace = true;
                }
            }
            else
            {
                sb.Append(char.ToLowerInvariant(c));
                lastWasSpace = false;
            }
        }

        return sb.ToString();
    }

    private static string Preview(string? text)
    {
        var normalized = NormalizeText(text);
        return normalized.Length <= StatementPreviewChars ? normalized : normalized[..StatementPreviewChars];
    }

    /// <summary>SHA256 → first 16 lowercase hex chars — the same shape <see cref="IncidentId"/> and
    /// the InferenceEngine's StoryPathHash use, so this fingerprint lives in the same keyspace the
    /// mute registry and the occurrence folding already handle.</summary>
    private static string ShortHash(string seed)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(seed));
        return Convert.ToHexString(bytes).ToLowerInvariant()[..16];
    }
}
