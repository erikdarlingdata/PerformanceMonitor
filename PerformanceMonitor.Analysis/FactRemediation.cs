using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Builds copy-paste-ready T-SQL remediation snippets for findings whose
/// drill-down detail carries the data needed to construct a safe, parameterised
/// EXEC statement. Today this is PLAN_REGRESSION only — generates one
/// sp_query_store_force_plan block per top regressed query (up to 5), with a
/// header comment showing the regression factor and a commented unforce
/// statement for back-out.
///
/// <para>
/// PARAMETER_SENSITIVITY is intentionally excluded. Forcing the worst
/// sensitive plan locks in a plan that is bad for some parameter values; the
/// remediation is OPTION(RECOMPILE), OPTIMIZE FOR, plan guides, or query
/// rewrite — not plan force. The advice prose says this; this builder returns
/// null for that fact key.
/// </para>
/// </summary>
public static class FactRemediation
{
    /// <summary>
    /// Returns generated T-SQL for the finding, or null if no remediation
    /// shape applies. Inspects the finding's DrillDown for the data needed
    /// to fill in the EXEC parameters. The output is raw T-SQL with no
    /// markup — renderers wrap it as needed (Slack mrkdwn code block, HTML
    /// &lt;pre&gt;, etc.).
    /// </summary>
    public static string? GenerateForFinding(AnalysisFinding finding) =>
        GenerateForFinding(finding, states: null);

    /// <summary>
    /// <see cref="GenerateForFinding(AnalysisFinding)"/> with the read-time forcing and
    /// automatic-plan-correction state of the finding's force-plan targets (#8542). A target that state
    /// blocks (<see cref="BlockersFor"/>) is named in comments with its blockers and gets no runnable
    /// statement. A target the read holds no row for keeps its statement under a line saying its state
    /// is unknown (<see cref="StateUnknownLine"/>). A null <paramref name="states"/> withholds nothing;
    /// when the read failed, pass why in <paramref name="stateUnavailableReason"/> and the force-plan text
    /// opens by saying no target was checked (<see cref="StateNotReadPrefix"/>). With a null
    /// <paramref name="states"/> and no reason the text carries no such line: the caller made no read,
    /// and says nothing about the store.
    /// </summary>
    public static string? GenerateForFinding(
        AnalysisFinding finding,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states,
        string? stateUnavailableReason = null)
    {
        if (finding is null || string.IsNullOrEmpty(finding.RootFactKey))
            return null;

        return finding.RootFactKey switch
        {
            "PLAN_REGRESSION" => GenerateForPlanRegression(finding, states, stateUnavailableReason),
            "DB_CONFIG" => GenerateForDbConfig(finding),
            "FILE_AUTOGROWTH_PERCENT" => GenerateForFileAutogrowth(finding),
            _ => null
        };
    }

    /// <summary>
    /// Builds the structured, typed remediation action for the finding, or null
    /// if no execution shape applies. Mirrors <see cref="GenerateForFinding"/>'s
    /// switch on <see cref="AnalysisFinding.RootFactKey"/>: PLAN_REGRESSION yields
    /// a "force" action over the extracted targets (when any are valid); every
    /// other fact key — including PARAMETER_SENSITIVITY — yields null (no handler,
    /// no Apply affordance), consistent with the "do not force" advice.
    /// </summary>
    public static RemediationAction? BuildAction(AnalysisFinding finding)
    {
        if (finding is null || string.IsNullOrEmpty(finding.RootFactKey))
            return null;

        switch (finding.RootFactKey)
        {
            case "PLAN_REGRESSION":
                var targets = ExtractPlanRegressionTargets(finding);
                return targets.Count == 0
                    ? null
                    : new RemediationAction("PLAN_REGRESSION", "force", targets);
            case "DB_CONFIG":
                var dbConfigTargets = ExtractDbConfigTargets(finding);
                // Per-db RCSI targets are CARRIED on the safe DB_CONFIG action so the
                // Recommendations reader can fan per-db RCSI cards on read. They are NEVER
                // executed from here (DbConfigHandler only runs DbConfigTargets). Returning the
                // action when ONLY RCSI targets exist matters: a finding whose only issue is
                // contended RCSI-off databases would otherwise persist nothing (no safe target),
                // and the persisted action — not the ephemeral drill-down — is what the reader
                // fans from. This also lets the DB_CONFIG action win AnalysisService's
                // BuildAction ?? BuildRcsiAction chain, so the persisted action carries the
                // fan-out data (BuildRcsiAction's singular action does not carry RcsiTargets).
                var rcsiTargets = CollectRcsiTargets(finding);
                return dbConfigTargets.Count == 0 && rcsiTargets.Count == 0
                    ? null
                    : new RemediationAction("DB_CONFIG", "set", Array.Empty<ForcePlanTarget>(), dbConfigTargets,
                                            RcsiTargets: rcsiTargets);
            default:
                return null;
        }
    }

    /// <summary>
    /// Builds the percent-autogrowth action for a FILE_AUTOGROWTH_PERCENT finding, or null when
    /// no offending file is present (WS3). Parallel to <see cref="BuildAction"/> — a SEPARATE
    /// entry point so neither switch grows. The action carries FactKey "FILE_AUTOGROWTH_PERCENT"
    /// and the "set" verb: it is APPLY-able (FileAutogrowthHandler runs one
    /// <c>ALTER DATABASE … MODIFY FILE (… FILEGROWTH = N MB)</c> per offending file — a
    /// metadata-only, online, non-destructive change), AND it carries the per-file
    /// <see cref="FileGrowthTarget"/>s through the persisted-action round-trip so the
    /// Recommendations reader can also render the copy-paste MODIFY FILE statements on read (the
    /// drill-down the targets come from is ephemeral).
    /// </summary>
    public static RemediationAction? BuildFileAutogrowthAction(AnalysisFinding finding)
    {
        if (finding is null || !string.Equals(finding.RootFactKey, "FILE_AUTOGROWTH_PERCENT", StringComparison.Ordinal))
            return null;

        var fileTargets = ExtractFileGrowthTargets(finding);
        return fileTargets.Count == 0
            ? null
            : new RemediationAction("FILE_AUTOGROWTH_PERCENT", "set", Array.Empty<ForcePlanTarget>(),
                                    FileGrowthTargets: fileTargets);
    }

    /// <summary>
    /// Builds the missing-index advisory action for a MISSING_INDEX finding (WS4), or null when the
    /// drill-down carries no suggested index. Parallel to <see cref="BuildAction"/> — a SEPARATE
    /// entry point so neither switch grows. The action carries FactKey "MISSING_INDEX" and is
    /// COPY-PASTE ONLY: there is deliberately NO registered handler, so it never drives Apply
    /// (creating an index is a judgement call — over-indexing, write + storage cost — so the operator
    /// copies the suggested statement and decides). It carries the SQL Server-suggested CREATE
    /// statements through the persisted-action round-trip so the Recommendations reader can render
    /// them on read (the <c>missing_indexes</c> drill-down they come from is ephemeral). The reader
    /// surfaces them as the card's copy-paste SQL and leaves the card's Remediation null (no Apply).
    /// </summary>
    public static RemediationAction? BuildMissingIndexAction(AnalysisFinding finding)
    {
        if (finding is null || !string.Equals(finding.RootFactKey, "MISSING_INDEX", StringComparison.Ordinal))
            return null;

        var indexTargets = ExtractMissingIndexTargets(finding);
        return indexTargets.Count == 0
            ? null
            : new RemediationAction("MISSING_INDEX", "advise", Array.Empty<ForcePlanTarget>(),
                                    MissingIndexTargets: indexTargets);
    }

    // ── Server-level config constants (MAXDOP / max & min server memory) ──────────
    //
    // Shared by the CONFIG_* advice text and the collectors that emit those facts. There is no
    // server-config remediation action: the builder that read a `server_config` drill-down was
    // removed in #7220 because no Lite or Darling code ever wrote that drill-down.

    /// <summary>The MAXDOP default (0) WS3 flags as bad — unlimited parallelism.</summary>
    public const long BadMaxdopValue = 0;

    /// <summary>The "max server memory (MB)" default (~2 PB) WS3 flags as unconfigured.</summary>
    public const long UnconfiguredMaxMemoryMb = 2147483647;

    /// <summary>The MAXDOP cap Microsoft's guidance applies to a single NUMA node.</summary>
    public const long MaxdopCap = 8;

    /// <summary>
    /// The recommended MAXDOP, derived from CPU topology — NOT from edition. Microsoft's guidance is
    /// driven by logical processors per NUMA node, not the SQL Server SKU: keep MAXDOP at or under
    /// the processors in a single NUMA node, capped at 8 (only large multi-NUMA hardware with
    /// &gt; 16 logical processors per node goes higher — half the per-node count, max 16 — which we
    /// can't detect without NUMA topology). We use cores-per-socket as the best available proxy for
    /// NUMA-node size (numa_node_count isn't collected) and apply the cap: MAXDOP =
    /// min(cores-per-socket, 8). With cores unknown (0) the safe general cap of 8 stands.
    /// </summary>
    public static long RecommendedMaxdop(int coresPerSocket)
    {
        if (coresPerSocket <= 0)
            return MaxdopCap;
        return Math.Min(coresPerSocket, MaxdopCap);
    }

    /// <summary>
    /// The core count the recommended MAXDOP is taken from, and what to call it. Off an Azure SQL Database it is the
    /// SERVER_HARDWARE fact's <c>cores_per_socket</c>, the per-NUMA-node proxy. On one the fact carries no host topology (the
    /// stored <c>cores_per_socket</c> is the machine's, not the database's), so the proxy comes from its <c>vcore_count</c> instead,
    /// and every sentence that names it says "vCores", never "cores per socket". <see cref="Cores"/> is 0 when the fact carries
    /// neither (no fact, or a DTU objective or an elastic pool, which have no vCores), which leaves the safe general cap of 8.
    /// </summary>
    public readonly record struct MaxdopBasis(int Cores, bool FromVcores)
    {
        /// <summary>The parenthetical that states the figure, such as "(cores per socket 4)" or "(4 vCores)"; empty when unknown.</summary>
        public string Note => Cores <= 0 ? string.Empty : FromVcores ? $"({Cores} vCores)" : $"(cores per socket {Cores})";

        /// <summary>What the recommended MAXDOP is capped from, as a noun phrase: "this server's cores-per-socket" or "this database's vCores". The cores-per-socket figure stands in for the per-NUMA-node processor count.</summary>
        public string Source => FromVcores ? "this database's vCores" : "this server's cores-per-socket";

        /// <summary>The same figure named without "this server's" / "this database's": "the cores-per-socket" or "the database's vCores".</summary>
        public string Bare => FromVcores ? "the database's vCores" : "the cores-per-socket";
    }

    /// <summary>Reads the <see cref="MaxdopBasis"/> off the SERVER_HARDWARE fact; <c>cores_per_socket</c> when it carries one, else <c>vcore_count</c>.</summary>
    public static MaxdopBasis MaxdopBasisFrom(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue("SERVER_HARDWARE", out var hardware))
            return default;
        if (hardware.Metadata.TryGetValue("cores_per_socket", out var perSocket))
            return new MaxdopBasis((int)perSocket, FromVcores: false);
        return hardware.Metadata.TryGetValue("vcore_count", out var vcores)
            ? new MaxdopBasis((int)vcores, FromVcores: true)
            : default;
    }

    /// <summary>
    /// The fraction of max server memory at/above which min server memory is "pinned near max"
    /// (WS3): min &gt;= 80% of max. Pinning the floor that high stops SQL releasing memory back to
    /// the OS. Single source of truth so Dashboard and Lite collectors agree.
    /// </summary>
    public const double MinMaxMemoryNarrowFraction = 0.80;

    /// <summary>
    /// Builds the CONFIG_MIN_MAX_MEMORY_NARROW fact, or null when it does not apply — shared by
    /// the Dashboard and Lite collectors so the "pinned near max" rule never drifts. Emitted ONLY
    /// when max server memory is CONFIGURED (not the ~2 PB default) AND min &gt;=
    /// <see cref="MinMaxMemoryNarrowFraction"/> of max. Carries the configured min + max in
    /// metadata for the advice/disclosure. The fact's presence is itself the "bad" flag
    /// (FactScorer scores it 0.4 unconditionally).
    /// </summary>
    public static Fact? BuildNarrowMemoryFact(int serverId, double? maxMemoryMb, double? minMemoryMb)
    {
        if (maxMemoryMb is not double max || minMemoryMb is not double min)
            return null;

        // Only meaningful once max is actually configured below the 2 PB default; an unconfigured
        // max is its OWN finding (CONFIG_MAX_MEMORY_MB) and min-vs-2PB is never "narrow".
        if (max >= UnconfiguredMaxMemoryMb || max <= 0)
            return null;

        if (min < max * MinMaxMemoryNarrowFraction)
            return null;

        return new Fact
        {
            Source = "config",
            Key = "CONFIG_MIN_MAX_MEMORY_NARROW",
            Value = min,
            ServerId = serverId,
            Metadata = new Dictionary<string, double>
            {
                ["min_memory_mb"] = min,
                ["max_memory_mb"] = max
            }
        };
    }

    /// <summary>
    /// Builds the DESTRUCTIVE RCSI remediation action for a DB_CONFIG finding, or null
    /// when it does not apply (B3 Phase 3). Parallel to <see cref="BuildAction"/>, which
    /// stays EXACTLY as-is — this is a SEPARATE entry point so the singular-Remediation
    /// pipeline (one RemediationAction per detail item) is unchanged; the caller emits
    /// the RCSI action on a SECOND "Enable RCSI (advanced)" detail item (PR-B).
    ///
    /// <para>
    /// Emits ONLY when a <c>config_issues</c> row is RCSI-OFF (the JSON <c>rcsi</c> value
    /// is <c>false</c> — M2-1 boolean polarity, mirroring the rcsiOffDatabases scan in
    /// <see cref="GenerateForDbConfig"/>) AND the §3.3 enrichment is present (the
    /// <c>rcsi_blocking_events</c>/<c>rcsi_deadlocks</c>/<c>rcsi_reader_writer_pct</c>
    /// fields exist on that row). The action carries FactKey "RCSI" (a distinct handler)
    /// and reuses a single <see cref="DbConfigTarget"/> with
    /// <see cref="DbConfigSetting.ReadCommittedSnapshotOn"/> and CurrentValue "OFF".
    /// </para>
    /// </summary>
    public static RemediationAction? BuildRcsiAction(AnalysisFinding finding)
    {
        // Single source of truth for the qualifying-db scan + the real-contention gate:
        // build the alert-path action from the FIRST collected target (or null when none),
        // so the alert path and the per-db Recommendations cards apply the SAME gate.
        var rcsiTargets = CollectRcsiTargets(finding);
        if (rcsiTargets.Count == 0)
            return null;

        var first = rcsiTargets[0];
        var target = new DbConfigTarget(first.Database, DbConfigSetting.ReadCommittedSnapshotOn, "OFF");

        // The risk-of-NOT-changing figures were captured by CollectRcsiTargets (the finding
        // was available) and are carried on the persisted action, so the informed-consent
        // dialog renders the REAL numbers at apply time — when only the persisted action
        // survives (the UI apply call site passes no finding). FactRiskDisclosure reads these
        // from the action in preference to the finding.
        return new RemediationAction("RCSI", "set", Array.Empty<ForcePlanTarget>(), new[] { target }, first.Figures);
    }

    /// <summary>
    /// Collects EVERY per-database RCSI target a DB_CONFIG finding qualifies for (B3 Phase 3,
    /// recommendations rebuild). Scans <c>config_issues</c> EXACTLY like
    /// <see cref="BuildRcsiAction"/> — a row qualifies only when its <c>rcsi</c> value is
    /// <c>false</c> (M2-1 polarity: RCSI is OFF) AND the §3.3 enrichment is present
    /// (<see cref="HasRcsiEnrichment"/>) — but additionally GATES on REAL contention: a row is
    /// included only when its <c>rcsi_reader_writer_pct</c> reaches
    /// <see cref="FactRiskDisclosure.ReaderWriterMeaningfulPct"/> (null, from a store that did not
    /// measure it, never qualifies). An RCSI-off database with NO observed reader/writer blocking is
    /// NOT recommended: enabling RCSI there only adds tempdb version-store cost for no
    /// concurrency benefit. Unlike <see cref="BuildRcsiAction"/> (which stops at the first
    /// qualifying db for the singular alert action) this returns ALL qualifying databases, each
    /// carrying its own <see cref="RcsiInactionFigures"/>, so the Recommendations reader can fan
    /// one per-database RCSI card. A defensive cap of 50 mirrors the other extractors.
    /// </summary>
    public static IReadOnlyList<RcsiTarget> CollectRcsiTargets(AnalysisFinding finding)
    {
        var targets = new List<RcsiTarget>();

        if (finding is null || !string.Equals(finding.RootFactKey, "DB_CONFIG", StringComparison.Ordinal))
            return targets;

        if (finding.DrillDown is null ||
            !finding.DrillDown.TryGetValue("config_issues", out var raw) ||
            raw is null)
            return targets;

        JsonElement element;
        try
        {
            element = JsonSerializer.SerializeToElement(raw);
        }
        catch
        {
            return targets;
        }

        if (element.ValueKind != JsonValueKind.Array)
            return targets;

        foreach (var row in element.EnumerateArray())
        {
            if (targets.Count >= 50) break;
            if (row.ValueKind != JsonValueKind.Object) continue;

            var database = GetString(row, "database");
            if (string.IsNullOrEmpty(database))
                continue;

            // M2-1: rcsi == true means RCSI is ON. Collect ONLY when RCSI is OFF
            // (JsonValueKind.False) — mirrors the rcsiOffDatabases scan exactly.
            if (!row.TryGetProperty("rcsi", out var r) || r.ValueKind != JsonValueKind.False)
                continue;

            // The §3.3 enrichment must be present (these fields are emitted only for
            // RCSI-off databases). Without it the inaction side cannot be quantified
            // and no RCSI affordance should appear.
            if (!HasRcsiEnrichment(row))
                continue;

            // Reader/writer-contention gate: RCSI only relieves blocking BETWEEN readers and
            // writers (a reader's S lock waiting on a writer's X lock, or a writer waiting behind
            // a reader's S lock). Writer/writer blocking (X/IX/U) and raw deadlock counts are NOT
            // helped by RCSI — recommending it there only adds tempdb version-store overhead. So
            // gate on the reader/writer SHARE (classified from the blocked-process report's lock
            // modes in each store's DB_CONFIG drill-down, #7448, through RcsiFigureAccumulator), using the SAME threshold the consent disclosure
            // uses to say "RCSI eliminates this". An rcsi-off db whose contention is writer/writer-
            // dominant (pct below the threshold) or where too little reader/writer blocking was captured
            // to judge (pct null, under RcsiFigureAccumulator.MinReaderWriterWaits) gets NO card. The alert path and the cards share this gate (BuildRcsiAction
            // builds from this same list). The raw blocking/deadlock counts are still carried for
            // the consent dialog's magnitude context.
            var readerWriterPct = GetNullableInt(row, "rcsi_reader_writer_pct");
            if (readerWriterPct is not int pct || pct < FactRiskDisclosure.ReaderWriterMeaningfulPct)
                continue;

            targets.Add(new RcsiTarget(
                database,
                new RcsiInactionFigures(
                    BlockingEvents: GetInt(row, "rcsi_blocking_events"),
                    Deadlocks: GetInt(row, "rcsi_deadlocks"),
                    ReaderWriterPct: pct)));
        }

        return targets;
    }

    /// <summary>
    /// Renders the display-only RCSI code block for the "Enable RCSI (advanced)" detail
    /// item (B3 Phase 3, §4.3): the enabling ALTER with a "was OFF" comment, a commented
    /// back-out statement, and the test-on-a-copy note. Returns null when no RCSI action
    /// applies (RCSI on / no enrichment). The Dashboard executor builds its OWN validated
    /// + bracketed statement and never executes this rendered text.
    /// </summary>
    public static string? GenerateRcsiPreview(AnalysisFinding finding)
    {
        var action = BuildRcsiAction(finding);
        if (action?.DbConfigTargets is not { Count: > 0 } targets)
            return null;

        var db = targets[0].Database;
        var quoted = QuoteName(db);
        var sb = new StringBuilder();
        sb.AppendLine($"-- Database: {db}");
        sb.AppendLine($"ALTER DATABASE {quoted} SET READ_COMMITTED_SNAPSHOT ON;   -- was OFF");
        sb.AppendLine();
        sb.AppendLine("-- To back out (itself a destructive change. Blocking returns):");
        sb.AppendLine($"-- ALTER DATABASE {quoted} SET READ_COMMITTED_SNAPSHOT OFF;");
        sb.AppendLine();
        sb.Append("-- Test on a copy first if the application relies on default locking behavior or uses NOLOCK hints.");
        return sb.ToString();
    }

    /// <summary>
    /// True when the RCSI inaction-risk enrichment fields are present on the row (the
    /// collector emits them only for RCSI-off databases). At least one of the three
    /// structured fields must exist.
    /// </summary>
    private static bool HasRcsiEnrichment(JsonElement row) =>
        row.TryGetProperty("rcsi_blocking_events", out _) ||
        row.TryGetProperty("rcsi_deadlocks", out _) ||
        row.TryGetProperty("rcsi_reader_writer_pct", out _);

    /// <summary>
    /// The <c>replica_role</c> value that means "the replica a force-plan statement acts on by
    /// default" — <c>sys.query_store_replicas.replica_name</c> for the primary. Compared
    /// case-insensitively because the collector passes the server's own casing through verbatim
    /// ("Primary"), while hand-built and seeded drill-downs use "PRIMARY".
    /// </summary>
    private const string PrimaryReplicaRole = "Primary";

    /// <summary>
    /// A defensive bound on how many <c>regressed_queries</c> rows are examined. The producers already
    /// <c>LIMIT 5</c>, and the target cap is 5, but the replica preference below has to keep looking
    /// after the cap is reached (a primary's row can arrive AFTER a secondary's and must still be able
    /// to take the slot), so the loop no longer stops at the cap and needs its own ceiling.
    /// </summary>
    private const int MaxPlanRegressionRowsScanned = 50;

    /// <summary>True when the row was attributed to the PRIMARY replica, or when the server did not
    /// attribute replicas at all — which is every standalone server, every AG without Query Store for
    /// secondary replicas, and everything below SQL Server 2022. An unattributed row IS the primary's:
    /// the Query Store collector only ever reads from primaries.</summary>
    private static bool IsPrimaryReplicaRow(string? replicaRole) =>
        string.IsNullOrEmpty(replicaRole) ||
        string.Equals(replicaRole, PrimaryReplicaRole, StringComparison.OrdinalIgnoreCase);

    /// <summary>True when the row names a replica OTHER than the primary, i.e. the disclosure below
    /// applies. Distinct from <c>!IsPrimaryReplicaRow</c> only in intent, but the two read very
    /// differently at the call sites.</summary>
    private static bool IsNonPrimaryReplicaRow(string? replicaRole) =>
        !string.IsNullOrEmpty(replicaRole) && !IsPrimaryReplicaRow(replicaRole);

    /// <summary>
    /// Extracts the typed force-plan targets from a PLAN_REGRESSION finding's
    /// drill-down. This is the single parse: the preview renderer
    /// (<see cref="GenerateForPlanRegression"/>) renders entirely from this list,
    /// and <see cref="BuildAction"/> persists it. Applies the same guards as the
    /// renderer always has — database non-empty, query_id &gt; 0, best_plan_id
    /// &gt; 0 — and the same cap of 5 targets. Reads every value the preview
    /// renders (including the two cpu/exec numbers) so the renderer needs no
    /// second drill-down read.
    ///
    /// <para><b>Which replica's regression wins (#1882).</b> #1850 made the drill-down per-REPLICA: on
    /// an AG with Query Store for secondary replicas enabled, one query can regress on the primary AND
    /// on a secondary and arrive as two rows differing in <c>replica_role</c>, each with its own
    /// <c>best_plan_id</c>. #1850 de-duped on (database, query_id) keeping the FIRST row — which, since
    /// the SQL orders by the CPU the regression lost and then the factor (<see cref="PlanRegressionRanking"/>, #7417), is the worst regression on any replica — and
    /// deliberately left the product question open. It is answered here: <b>the primary's row wins when
    /// both exist</b>, and regression factor only breaks ties among rows of the same replica class.</para>
    ///
    /// <para>That is forced by what the emitted statement actually does, which turns out to be narrower
    /// than "forcing is per query". Per
    /// <see href="https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-query-store-force-plan-transact-sql">
    /// sp_query_store_force_plan</see>, forcing IS scopeable per replica — there is a fourth
    /// <c>@replica_group_id</c> argument, and the docs say "You can force plans on a secondary replica
    /// when Query Store for readable secondaries is enabled. Execute sp_query_store_force_plan and
    /// sp_query_store_unforce_plan on the primary replica. Using the @replica_group_id argument defaults
    /// to the primary replica". Two consequences, and the second is the defect:</para>
    /// <list type="number">
    /// <item>Every force runs ON the primary regardless of which replica it targets, so a secondary's
    /// regression does not need to be discarded — it is actionable.</item>
    /// <item>The statement this class renders omits <c>@replica_group_id</c>, so <b>it forces on the
    /// PRIMARY</b> by that documented default. Letting a secondary's regression win the de-dup therefore
    /// did not produce a secondary-scoped recommendation; it produced a primary-scoped one justified by
    /// evidence from a different replica's workload, with nothing on screen saying so. Preferring the
    /// primary's row makes the evidence match the scope the statement already had.</item>
    /// </list>
    ///
    /// <para>The omission stays deliberate rather than being filled in: <c>@replica_group_id</c> is a
    /// replica SET NUMBER from
    /// <see href="https://learn.microsoft.com/en-us/sql/relational-databases/system-catalog-views/sys-query-store-replicas">
    /// sys.query_store_replicas</see>, and the collector stores that view's <c>replica_name</c> (a ROLE
    /// — "Primary", "Secondary", "Geo Secondary") rather than the id, so there is no correct number to
    /// emit. The id would be the wrong thing to persist anyway: that catalog view accumulates one row per
    /// (replica, role) across failovers, so a group id captured at analysis time can silently re-point
    /// afterwards. A secondary-only regression is instead rendered WITH a disclosure that names the
    /// replica and tells the operator how to scope it themselves — see
    /// <see cref="GenerateForPlanRegression"/>.</para>
    ///
    /// <para>Zero effect on any server without replica attribution: <c>replica_role</c> is absent or
    /// empty on every standalone server, every non-AG server and everything below SQL Server 2022, one
    /// row per query arrives exactly as before, and the preference is a no-op.</para>
    /// </summary>
    public static IReadOnlyList<ForcePlanTarget> ExtractPlanRegressionTargets(AnalysisFinding finding)
    {
        var targets = new List<ForcePlanTarget>();
        foreach (var slot in ExtractPlanRegressionSlots(finding))
        {
            if (slot.WithheldReason is null)
                targets.Add(slot.Target);
        }

        return targets;
    }

    /// <summary>
    /// One query's slot in the force-plan list (#10260): the row that won it by the replica preference above, whether its best plan has a
    /// force target, and why not when it has none. A query whose best plan has none (<c>best_plan_forceable</c> false, the id names more
    /// than the best plan or the plan map holds another hash for it) still holds its slot, so a secondary replica's row for the same
    /// query cannot take it and put a statement on the primary's regression; the row renders its reason and no statement, and
    /// <see cref="ExtractPlanRegressionTargets"/> leaves it out. <see cref="IdShared"/> is true when another plan_id of the best hash is
    /// the id of a different plan, so the id this row names was chosen from among them.
    /// </summary>
    private sealed record PlanRegressionSlot(ForcePlanTarget Target, string? WithheldReason, bool IdShared);

    private static List<PlanRegressionSlot> ExtractPlanRegressionSlots(AnalysisFinding finding)
    {
        var targets = new List<PlanRegressionSlot>();

        if (finding?.DrillDown is null ||
            !finding.DrillDown.TryGetValue("regressed_queries", out var raw) ||
            raw is null)
            return targets;

        JsonElement element;
        try
        {
            element = JsonSerializer.SerializeToElement(raw);
        }
        catch
        {
            return targets;
        }

        if (element.ValueKind != JsonValueKind.Array)
            return targets;

        /* Insertion order is kept separately from the winners so the emitted order stays what it always
           was — worst regression first, since a query's FIRST row is its worst and the rows arrive
           ordered by the CPU the regression lost, then the factor (PlanRegressionRanking, #7417), the order
           of the PLAN_REGRESSION fact, so the first slot is the fact's lead offender. A withheld query (best_plan_forceable false)
           keeps its slot but yields no target, so when the lead is withheld the first target is the next query. Upgrading a query to its primary row changes WHICH plan is forced, never
           where the query sits in the list. */
        var order = new List<(string Database, long QueryId)>();
        var winners = new Dictionary<(string Database, long QueryId), PlanRegressionSlot>();
        var scanned = 0;

        foreach (var row in element.EnumerateArray())
        {
            if (++scanned > MaxPlanRegressionRowsScanned) break;
            if (row.ValueKind != JsonValueKind.Object) continue;

            var database = GetString(row, "database");
            var queryId = GetInt64(row, "query_id");
            var bestPlanId = GetInt64(row, "best_plan_id");
            /* #10260: a row the drill-down marks not forceable (best_plan_forceable false) has no plan_id to force, yet it is a row of its
               query like any other and takes the slot by the same rule below. A row without the field is forceable, as every row was. */
            var withheld = row.TryGetProperty("best_plan_forceable", out var forceable) && forceable.ValueKind == JsonValueKind.False;
            if (string.IsNullOrEmpty(database) || queryId <= 0 || (!withheld && bestPlanId <= 0))
                continue;

            var key = (database, queryId);
            var replicaRole = GetString(row, "replica_role");
            var isIncumbent = winners.TryGetValue(key, out var incumbent);

            /* A query already holding a slot only changes plan when the newcomer is the PRIMARY's row and
               the incumbent is not — the whole preference, in one condition. Everything else (a second
               secondary, a worse primary row, a repeat) leaves the incumbent alone, which preserves
               #1850's "first wins" among rows of equal standing. */
            if (isIncumbent && !(IsPrimaryReplicaRow(replicaRole) && !IsPrimaryReplicaRow(incumbent!.Target.ReplicaRole)))
                continue;

            /* The cap counts DISTINCT queries, as it always has. Applied only to a query that does not
               already hold a slot, so a late primary row can still upgrade one of the five. */
            if (!isIncumbent && order.Count >= 5)
                continue;

            if (!isIncumbent)
                order.Add(key);

            var bestPlanLastSeen = GetDateTime(row, "best_plan_last_seen");
            var reason = GetString(row, "best_plan_withheld_reason");
            winners[key] = new PlanRegressionSlot(
                new ForcePlanTarget(
                    Database: database,
                    QueryId: queryId,
                    PlanId: withheld ? 0 : bestPlanId,
                    BestPlanHash: GetString(row, "best_plan_hash"),
                    LatestPlanHash: GetString(row, "latest_plan_hash"),
                    LatestCpuPerExecUs: GetDouble(row, "latest_cpu_per_exec_us"),
                    BestCpuPerExecUs: GetDouble(row, "best_cpu_per_exec_us"),
                    RegressionFactor: GetDouble(row, "regression_factor"),
                    ReplicaRole: string.IsNullOrEmpty(replicaRole) ? null : replicaRole,
                    ParameterSensitivityCoFired: GetBool(row, "parameter_sensitivity_cofired"),
                    BestPlanLastSeenUtc: bestPlanLastSeen,
                    BestPlanAgeDays: bestPlanLastSeen is DateTime seen && finding.TimeRangeEnd is DateTime windowEnd
                        ? Math.Max(0.0, (windowEnd - seen).TotalDays)
                        : null),
                withheld ? (string.IsNullOrEmpty(reason) ? PlanIdReused : reason) : null,
                GetBool(row, "best_plan_id_shared"));
        }

        foreach (var key in order)
            targets.Add(winners[key]);

        return targets;
    }

    /// <summary>The reason a best plan has no force target when the id it would be forced by is also the id of another plan of the query (#10260).</summary>
    public const string PlanIdReused = "plan_id_reused";

    /// <summary>The reason a best plan has no force target when the plan map holds another hash than the best plan's for every id it has (#10260).</summary>
    public const string PlanHashMoved = "plan_hash_moved";

    /// <summary>The reason a best plan has no force target when the read found none of the best plan's own rows to pick its plan_id from (#10260): it is not offered, never guessed.</summary>
    public const string PlanIdUnconfirmed = "plan_id_unconfirmed";

    /// <summary>The card's words for a best plan that has no force target (#10260). One line, no statement follows it.</summary>
    private static string WithheldForceText(string reason) => reason switch
    {
        PlanHashMoved => "the plan map holds another plan hash for every plan_id the best plan ran under, so a force by plan_id would name a different plan",
        PlanIdUnconfirmed => "the read found none of the best plan's own rows to take its plan_id from, so no plan_id is offered for a force",
        _ => "every plan_id the best plan ran under is also the plan_id of a different plan of this query (Query Store renumbers its ids from the start after a clear or a restore), so a force by plan_id would name the wrong plan",
    };

    /// <summary>The comment above a statement whose plan_id was picked from among ids that name more than one plan (#10260). A copied statement has no other guard.</summary>
    private const string PlanIdSharedNote =
        "-- Note: another plan_id of this best plan is also the plan_id of a different plan of this query. This plan_id names the best plan only, but check it against sys.query_store_plan before running the statement.";

    /// <summary>
    /// Thin renderer over <see cref="ExtractPlanRegressionTargets"/>. The output
    /// is byte-for-byte the same preview the inline parse produced before the
    /// extract-once refactor (guarded by the render-stability golden test),
    /// including the two "(cpu/exec ... us)" comment lines.
    ///
    /// <para>#1882 adds the replica lines, and adds NOTHING when the target carries no
    /// <c>replica_role</c> — which is every standalone server, every non-AG server, everything below
    /// SQL Server 2022, and the deprecated Dashboard's drill-down, whose SQL has no replica column at
    /// all. That is what keeps the byte-for-byte golden meaningful rather than merely re-baselined:
    /// the no-replica rendering is still the one it pins.</para>
    /// </summary>
    private static string? GenerateForPlanRegression(
        AnalysisFinding finding,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states,
        string? stateUnavailableReason)
    {
        var slots = ExtractPlanRegressionSlots(finding);
        if (slots.Count == 0)
            return null;

        var sb = new StringBuilder();
        var emitted = 0;
        var eligible = 0;
        var withheldRows = 0;

        foreach (var slot in slots)
        {
            var target = slot.Target;
            if (emitted > 0)
                sb.AppendLine();

            /* #10260: a best plan with no force target is named with its reason and followed by no statement. */
            if (slot.WithheldReason is { } withheldReason)
            {
                withheldRows++;
                sb.AppendLine($"-- Database: {OneLine(target.Database)}");
                sb.AppendLine($"-- query_id = {target.QueryId}, no plan_id is offered as a force: {WithheldForceText(withheldReason)}");
                if (!string.IsNullOrEmpty(target.LatestPlanHash))
                    sb.AppendLine($"--   latest plan hash: {OneLine(target.LatestPlanHash)} (cpu/exec {target.LatestCpuPerExecUs.ToString("N0", CultureInfo.InvariantCulture)} us)");
                if (!string.IsNullOrEmpty(target.BestPlanHash))
                    sb.AppendLine($"--   best plan hash:   {OneLine(target.BestPlanHash)}   (cpu/exec {target.BestCpuPerExecUs.ToString("N0", CultureInfo.InvariantCulture)} us)");
                sb.AppendLine($"--   regression factor: {target.RegressionFactor:F1}x");
                if (!string.IsNullOrEmpty(target.ReplicaRole))
                    sb.AppendLine($"--   measured on replica: {OneLine(target.ReplicaRole)}");
                emitted++;
                continue;
            }

            /* #8542: a target the store's state blocks is described and named, never handed over as a statement. */
            var blockers = BlockersFor(target, states);

            sb.AppendLine($"-- Database: {OneLine(target.Database)}");
            sb.AppendLine(blockers.Count == 0
                ? $"-- query_id = {target.QueryId}, forcing plan_id = {target.PlanId}"
                : $"-- query_id = {target.QueryId}, best plan_id = {target.PlanId} (not offered as a force)");
            if (slot.IdShared)
                sb.AppendLine(PlanIdSharedNote);
            if (!string.IsNullOrEmpty(target.LatestPlanHash))
                sb.AppendLine($"--   latest plan hash: {OneLine(target.LatestPlanHash)} (cpu/exec {target.LatestCpuPerExecUs.ToString("N0", CultureInfo.InvariantCulture)} us)");
            if (!string.IsNullOrEmpty(target.BestPlanHash))
                sb.AppendLine($"--   best plan hash:   {OneLine(target.BestPlanHash)}   (cpu/exec {target.BestCpuPerExecUs.ToString("N0", CultureInfo.InvariantCulture)} us)");
            AppendBestPlanAge(sb, target);
            sb.AppendLine($"--   regression factor: {target.RegressionFactor:F1}x");
            if (!string.IsNullOrEmpty(target.ReplicaRole))
                sb.AppendLine($"--   measured on replica: {OneLine(target.ReplicaRole)}");
            emitted++;

            if (blockers.Count > 0)
            {
                AppendNotEligible(sb, target, blockers);
                continue;
            }

            eligible++;
            AppendSecondaryReplicaDisclosure(sb, target);
            AppendParameterSensitivityCaution(sb, target);
            if (StateUnknownLine(target, states) is { } stateUnknown)
                sb.AppendLine(stateUnknown);
            sb.AppendLine($"USE {QuoteName(target.Database)};");
            sb.AppendLine($"EXEC sys.sp_query_store_force_plan @query_id = {target.QueryId}, @plan_id = {target.PlanId};");
            sb.AppendLine();
            sb.AppendLine($"-- To back out:");
            sb.AppendLine($"-- EXEC sys.sp_query_store_unforce_plan @query_id = {target.QueryId}, @plan_id = {target.PlanId};");
            AppendUnforceScopeNote(sb, target);
        }

        var body = sb.ToString().TrimEnd();
        if (eligible == 0)
        {
            /* The head line says only what holds: withheld rows alone, state-blocked rows alone, or both kinds on one card. */
            var head = withheldRows == emitted ? NoForceTargetWithheld
                : withheldRows == 0 ? NoEligibleForceTarget
                : NoForceTargetMixed;
            body = head + Environment.NewLine + Environment.NewLine + body;
        }

        return WithStateNotRead(body, states, stateUnavailableReason);
    }

    /// <summary>The line a force-plan remediation opens with when the store's state blocks every target
    /// (#8542): the text then carries no force statement at all.</summary>
    public const string NoEligibleForceTarget =
        "-- No force statement is offered: the store's forcing state blocks every target below.";

    /// <summary>The line a force-plan remediation opens with when every query's best plan has no force target (#10260): the text then
    /// carries no force statement at all.</summary>
    public const string NoForceTargetWithheld =
        "-- No force statement is offered: no plan_id names the best plan of any query below by itself.";

    /// <summary>The line a force-plan remediation opens with when some queries' best plans have no force target (#10260) and the store's
    /// forcing state blocks the others: the text then carries no force statement at all, and each query's own lines name its reason.</summary>
    public const string NoForceTargetMixed =
        "-- No force statement is offered: for some queries below no plan_id names the best plan by itself, and the store's forcing state blocks the others.";

    /// <summary>How a force-plan remediation says the store's forcing state does not stand behind a
    /// statement (#8542): one comment line that starts with this. It opens the text when the state could
    /// not be read at all, and sits above one target's statement when the read holds no row for that
    /// target, so neither statement is taken for one the store was asked about and cleared.</summary>
    public const string StateNotReadPrefix = "-- NOT CHECKED:";

    /// <summary>What a state read that holds no row for a target observed, in the words
    /// <c>structured_remediation</c>'s <c>state_note</c> and the copy-paste text share.</summary>
    private static string NoStateRowInLookback =>
        $"no query_store_stats or plan_correction row for this target within the last {ForcePlanTargetState.Lookback.TotalHours:0} hours";

    /// <summary>The instruction every unknown-state note and line ends with.</summary>
    private const string CheckBeforeForcing = "Check get_plan_corrections and sys.query_store_plan before forcing.";

    /// <summary>
    /// The comment line a target's force statement sits under when the state read ran and holds no row
    /// for the target (#8542): the dictionary has no key for it, or its state
    /// <see cref="ForcePlanTargetState.IsEmpty"/>. The line starts with <see cref="StateNotReadPrefix"/>
    /// and says what <c>structured_remediation</c>'s <c>state_note</c> says of the same target: its state
    /// is unknown, check before forcing. The statement stays, because nothing observed is not a blocker.
    /// Null for a target with a state row, and for a null <paramref name="states"/>, where the whole
    /// read is spoken for once by <see cref="WithStateNotRead"/>.
    /// </summary>
    private static string? StateUnknownLine(
        ForcePlanTarget target,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states)
    {
        if (states is null)
            return null;

        if (states.TryGetValue(ForcePlanTargetKey.Of(target), out var found) && found is not null && !found.IsEmpty)
            return null;

        return $"{StateNotReadPrefix} unknown: {NoStateRowInLookback}. {CheckBeforeForcing}";
    }

    /// <summary>The comment line that names a target the store's state blocks (#8542) starts with this.</summary>
    public const string NotEligiblePrefix = "-- NOT ELIGIBLE:";

    /// <summary>
    /// Opens a force-plan text with the not-read line when the state read failed: no state, and a reason.
    /// The reason is flattened to one line. With a state, or with no reason, the text is returned as is.
    /// </summary>
    private static string WithStateNotRead(
        string text,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states,
        string? stateUnavailableReason)
    {
        if (states is not null || string.IsNullOrWhiteSpace(stateUnavailableReason))
            return text;

        return $"{StateNotReadPrefix} the store's forcing and automatic-plan-correction state could not be read, so no target below was checked against it. {OneLine(stateUnavailableReason.Trim())}" +
               Environment.NewLine + Environment.NewLine + text;
    }

    /// <summary>
    /// The blockers that withhold one target's statement in the copy-paste renderers (#8542). The gate
    /// (<see cref="ForcePlanBlockers(ForcePlanTarget, ForcePlanTargetState?)"/>) runs over the target's
    /// read-time state, and its whole list comes back when it holds at least one blocker read from the
    /// store's forcing or automatic-plan-correction state: <c>apc_owns_it</c>, <c>already_forced</c>,
    /// <c>forcing_failed_on_this_plan</c>, <c>apc_withdrew_it</c>, <c>apc_resolved_differently</c>.
    /// Empty otherwise. The two blockers a target carries from its own finding
    /// (<c>parameter_sensitivity_cofired</c>, <c>secondary_replica_evidence</c>) withhold nothing on
    /// their own: such a target renders its caution or disclosure WITH the statement (#1882, #2138),
    /// the decision staying with the person who reads it.
    /// </summary>
    private static IReadOnlyList<ForcePlanBlocker> BlockersFor(
        ForcePlanTarget target,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states)
    {
        ForcePlanTargetState? state = null;
        if (states is not null &&
            states.TryGetValue(ForcePlanTargetKey.Of(target), out var found) &&
            found is not null && !found.IsEmpty)
        {
            state = found;
        }

        if (state is null)
            return Array.Empty<ForcePlanBlocker>();

        var all = ForcePlanBlockers(target, state);
        foreach (var blocker in all)
        {
            if (!string.Equals(blocker.Name, ForcePlanBlockerNames.ParameterSensitivityCoFired, StringComparison.Ordinal) &&
                !string.Equals(blocker.Name, ForcePlanBlockerNames.SecondaryReplicaEvidence, StringComparison.Ordinal))
            {
                return all;
            }
        }

        return Array.Empty<ForcePlanBlocker>();
    }

    /// <summary>
    /// Names a target the store's state blocks and each of its blockers as comment lines (#8542). The
    /// evidence is flattened to one line so collected text in it stays inside the comment.
    /// </summary>
    private static void AppendNotEligible(StringBuilder sb, ForcePlanTarget target, IReadOnlyList<ForcePlanBlocker> blockers)
    {
        sb.AppendLine($"{NotEligiblePrefix} no force statement is given for {OneLine(QuoteName(target.Database))} query_id = {target.QueryId}, plan_id = {target.PlanId}.");
        foreach (var blocker in blockers)
            sb.AppendLine($"--   {blocker.Name}: {OneLine(blocker.Evidence)}");
    }

    private static string OneLine(string? text) =>
        string.IsNullOrEmpty(text)
            ? string.Empty
            : text.Replace('\r', ' ').Replace('\n', ' ').Replace('\u2028', ' ').Replace('\u2029', ' ').Replace('\u0085', ' ');

    /// <summary>
    /// #4736: one comment line saying when the target's best plan last ran and how long before the analysis
    /// window's end that was, so every target in a multi-target script carries the age the advice prose
    /// gives only for the worst offender. Emitted only for a target that has a last-seen time (a finding
    /// from before the column, or a collector that never wrote it, adds nothing, which keeps those scripts
    /// byte-for-byte what they were). Informational: an old best plan is not a blocker for a person, and
    /// the unattended bot applies its own age gate (<see cref="ForcePlanBotPolicy.MaxBestPlanAgeDays"/>).
    /// </summary>
    private static void AppendBestPlanAge(StringBuilder sb, ForcePlanTarget target)
    {
        if (target.BestPlanLastSeenUtc is not DateTime lastSeen)
            return;

        sb.AppendLine(target.BestPlanAgeDays is double ageDays
            ? $"--   best plan last ran {DescribeBestPlanAge(ageDays)} ({Stamp(lastSeen)})"
            : $"--   best plan last ran at {Stamp(lastSeen)}");
    }

    /// <summary>The age in the advice prose's words (<c>FactAdvice.ComposePlanRegression</c>): whole days,
    /// floored, or "within the past day" under one.</summary>
    private static string DescribeBestPlanAge(double ageDays)
    {
        if (ageDays < 1)
            return "within the past day";

        var days = (long)Math.Floor(ageDays);
        return days == 1 ? "1 day ago" : $"{days.ToString(CultureInfo.InvariantCulture)} days ago";
    }

    /// <summary>
    /// The #1882 disclosure, emitted only for a target whose regression was measured on a replica OTHER
    /// than the primary. The rendered <c>sp_query_store_force_plan</c> call omits
    /// <c>@replica_group_id</c>, which per
    /// <see href="https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-query-store-force-plan-transact-sql">
    /// the docs</see> "defaults to the primary replica" — so the statement is primary-scoped while its
    /// evidence is not, and an operator has no way to see that from the numbers above it. Saying so is
    /// the whole fix: the recommendation stays actionable (forcing is executed on the primary in every
    /// case, so a secondary's regression is not something to discard), it just stops being silent about
    /// what it is recommending.
    ///
    /// <para>The scoped form is described rather than spelled out as a paste-ready statement, and #1914
    /// probed the reason live rather than leaving it as the doubt #1882 recorded. <c>sp_query_store_force_plan</c>
    /// is an <c>EXTENDED_STORED_PROCEDURE</c>, so <c>sys.system_parameters</c> is EMPTY for it and its
    /// argument surface can only be established by execution. Measured on SQL Server 2022 (16.0.4255.1)
    /// and SQL Server 2025 (17.0.4045.5), each call form run from a freshly-unforced plan:</para>
    /// <list type="bullet">
    /// <item><b>The documented four-argument order does not work.</b>
    /// <c>@query_id, @plan_id, @disable_optimized_plan_forcing = 0, @replica_group_id = 1</c> fails on
    /// BOTH versions with error 12463, "Role id should be between (including) 1 and 4" — for a role id of
    /// 1, which is in that range. The same call with <c>@disable_optimized_plan_forcing = 1</c> succeeds.
    /// So the form the reference page's syntax block prescribes is the one that errors.</item>
    /// <item><b>The three-argument named call, skipping the middle argument, is the form that works</b> —
    /// on both versions. Named arguments are honored and may even be REVERSED
    /// (<c>@plan_id</c> before <c>@query_id</c> succeeds), so the doc's ordering warning does not describe
    /// named-argument behavior at all.</item>
    /// <item><b>Nothing protects a typo.</b> A misspelled <c>@replica_groupid</c> still reached the
    /// replica-group logic, and an entirely invented parameter name was accepted silently with no error.
    /// An operator hand-writing this call gets no feedback that it did something other than it says.</item>
    /// <item><b>SQL Server 2025 does not validate the group id.</b> <c>@replica_group_id = 99</c> — not a
    /// role at all — SUCCEEDED, and wrote a row into <c>sys.query_store_plan_forcing_locations</c> naming
    /// replica group 99 on a standalone server with one replica. SQL Server 2022 rejects the same call
    /// (12463). So on the version where the feature is GA, a wrong id fails silently instead of loudly.</item>
    /// </list>
    ///
    /// <para>That is why this text names the lookup and stops. Emitting a computed
    /// <c>@replica_group_id</c> would mean shipping a statement whose documented form errors, whose
    /// working form silently tolerates a wrong value on 2025, and whose correct value re-points across
    /// failovers (<c>sys.query_store_replicas</c> accumulates a row per (replica, role) — the docs' own
    /// remark). The operator reading the current group ids off the live server, at the moment they act,
    /// is the only reliable version of this. #1914 closed on that evidence.</para>
    /// </summary>
    private static void AppendSecondaryReplicaDisclosure(StringBuilder sb, ForcePlanTarget target)
    {
        if (!IsNonPrimaryReplicaRow(target.ReplicaRole))
            return;

        sb.AppendLine("--");
        sb.AppendLine($"-- HEADS UP: this regression was measured on the {OneLine(target.ReplicaRole)} replica's workload,");
        sb.AppendLine("-- but the statement below forces on the PRIMARY. sp_query_store_force_plan is executed on");
        sb.AppendLine("-- the primary in every case, and its @replica_group_id argument defaults to the primary");
        sb.AppendLine("-- when omitted -- so running this as written changes the plan the primary's WRITE workload");
        sb.AppendLine("-- gets, on the strength of what a read-only replica did. Decide that on purpose.");
        sb.AppendLine("-- To scope the force to that replica instead, read the CURRENT group ids off this server");
        sb.AppendLine("-- and add @replica_group_id as a THIRD named argument:");
        sb.AppendLine("--   SELECT replica_group_id, replica_name, role_type FROM sys.query_store_replicas;");
        sb.AppendLine($"--   EXEC sys.sp_query_store_force_plan @query_id = {target.QueryId}, @plan_id = {target.PlanId}, @replica_group_id = <id>;");
        sb.AppendLine("-- Check the id against that SELECT first. SQL Server 2025 accepts a group id that does");
        sb.AppendLine("-- not exist WITHOUT error and records the forcing against it; 2022 rejects it. Do not add");
        sb.AppendLine("-- @disable_optimized_plan_forcing to reach it -- the four-argument form the reference page");
        sb.AppendLine("-- documents fails on both versions (error 12463) unless that argument is 1.");
        sb.AppendLine("--   https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-query-store-force-plan-transact-sql");
        sb.AppendLine("--   https://learn.microsoft.com/en-us/sql/relational-databases/system-catalog-views/sys-query-store-replicas");
        sb.AppendLine("--");
    }

    /// <summary>
    /// The #2138 gap-3 caution, emitted only for a target whose query ALSO carried the
    /// PARAMETER_SENSITIVITY detector's plan-cache signature in the same analysis window (the
    /// regressed_queries drill-down computes the flag with the detector's own thresholds, so this text
    /// can never appear without the detector's evidence). Forcing under parameter sensitivity is the
    /// one case where the recommendation itself can become the regression: the "best" and "regressed"
    /// plans may each be right for DIFFERENT parameter populations, and pinning the cheap one hands the
    /// other population the wrong plan permanently — quietly, because a forced plan no longer
    /// recompiles away. So the gentler levers are named first, and the future auto-force bot treats
    /// this flag as a hard gate: a flagged target is never auto-forced, it gets an investigate verdict.
    /// Emits NOTHING when the flag is false, which keeps the render-stability golden meaningful — the
    /// unflagged rendering is still the one it pins (the #1882 replica-disclosure discipline).
    /// </summary>
    private static void AppendParameterSensitivityCaution(StringBuilder sb, ForcePlanTarget target)
    {
        if (!target.ParameterSensitivityCoFired)
            return;

        sb.AppendLine("--");
        sb.AppendLine("-- CAUTION: this query also shows the parameter-sensitivity signature in the plan cache");
        sb.AppendLine("-- (one cached plan whose per-execution cost varies >= 10x across parameter values). The");
        sb.AppendLine("-- regressed plan and the best plan may each be right for DIFFERENT parameter values, and");
        sb.AppendLine("-- forcing pins one shape for all of them -- the population that preferred the other plan");
        sb.AppendLine("-- inherits the wrong one permanently. Before forcing, consider the gentler levers first:");
        sb.AppendLine("-- update statistics on the tables involved and watch whether the plan settles, or on");
        sb.AppendLine("-- SQL Server 2022+ evaluate PSP optimization / a Query Store hint instead of a hard force.");
        sb.AppendLine("-- If you do force, re-check the per-parameter cost spread afterwards, not just the average.");
    }

    /// <summary>
    /// THE force-plan policy gate (#2138): the named reasons this target must not be force-planned
    /// without a human. Fills <see cref="StructuredForcePlanTarget.Blockers"/> on the MCP surfaces
    /// today, and is the function the Phase 1+ auto-force bot consults before acting — one
    /// implementation, so what agents inspect is what the bot enforces.
    ///
    /// <para><b>The arc (#3652).</b> This overload is the ORIGINAL gate, built only from fields the
    /// persisted target carries, on the reasoning that a gate re-deriving evidence at judgment time can
    /// disagree with the evidence the finding displayed. That reasoning was right about the finding's
    /// own evidence (regression factor, hashes, replica) and wrong about everything the finding never
    /// carried: two blockers meant <c>eligible</c> read as "not PSP, not on a secondary", and on one
    /// production store a live PLAN_REGRESSION incident handed a reader five <c>eligible: true,
    /// blockers: []</c> force statements that were five-for-five contraindicated — two plans automatic
    /// plan correction was mid-verification on (<c>forcing_type AUTO</c>, <c>last_good_plan_is_forced</c>,
    /// state <c>Verifying</c>), one a known forcing failure on that plan (<c>Reverted / ForcingFailed</c>),
    /// one the engine had withdrawn (<c>Expired / TempTableChanged</c>), one already resolved through a
    /// different plan (<c>Success</c>). The store knew all of it, one surface over: <c>query_store_stats</c>
    /// (the same <c>force_failure_count</c> the Forced Plan Failing family pages on, #2157/#3579) and
    /// <c>plan_correction</c> (#1952). So the verdict now has two halves: this one, from the target, and
    /// <see cref="ForcePlanBlockers(ForcePlanTarget, ForcePlanTargetState?)"/>, from a read-time
    /// <see cref="ForcePlanTargetState"/> — the pure function stays pure and pinnable, the caller reads the
    /// state. This overload remains as the target-carried half on its own (tests pin the two halves
    /// agree on it); nothing that acts consults it — the bot (<c>PlanForceBot</c>) reads the state once
    /// per pass and judges through <see cref="ForcePlanBotPolicy.Blockers"/>, the whole gate plus its
    /// own two, since #3654.</para>
    /// <list type="bullet">
    /// <item><b>parameter_sensitivity_cofired</b> — the query's plan-cache history shows the PSP
    /// signature (#2140); forcing pins ONE shape for every parameter value, so the "best" plan may be
    /// the wrong plan for the population that preferred the other one.</item>
    /// <item><b>secondary_replica_evidence</b> — the regression was measured on a non-primary replica,
    /// but the statement forces on the PRIMARY (#1882's disclosure, as data): acting on it changes the
    /// primary's write workload on the strength of what a read-only replica did.</item>
    /// </list>
    /// </summary>
    public static IReadOnlyList<string> ForcePlanBlockers(ForcePlanTarget target)
    {
        if (target is null)
        {
            return Array.Empty<string>();
        }

        var blockers = new List<string>();
        if (target.ParameterSensitivityCoFired)
        {
            blockers.Add(ForcePlanBlockerNames.ParameterSensitivityCoFired);
        }

        if (IsNonPrimaryReplicaRow(target.ReplicaRole))
        {
            blockers.Add(ForcePlanBlockerNames.SecondaryReplicaEvidence);
        }

        return blockers;
    }

    /// <summary>
    /// The whole gate (#3652): the two target-carried blockers above, then the five the store's forcing
    /// and automatic-plan-correction state adds, each WITH the evidence and snapshot time it was built
    /// from. Pure — the caller reads the state (<c>ForcePlanTargetStateReader</c> on Lite,
    /// <c>DarlingForcePlanTargetStateReader</c> on Darling) and passes it in; a null state yields exactly
    /// the #2138 verdict, and the projection says the state was unavailable rather than letting silence
    /// read as eligible.
    ///
    /// <para>The five, in evaluation order, with what each fires on. Every comparison is against OBSERVED
    /// values: a null <c>plan_is_forced</c> (no <c>query_store_stats</c> row for the target plan inside the
    /// lookback — the normal shape for a best plan that is not the one executing) fires nothing.</para>
    /// <list type="bullet">
    /// <item><b>apc_owns_it</b> — the target plan is forced with <c>plan_forcing_type = AUTO</c>; or the
    /// engine's recommendation names the target as <c>last_good_plan_id</c> and is <c>Verifying</c> or
    /// <c>Success</c>; or a DIFFERENT plan of the query is AUTO-forced (evidence names it). A manual force
    /// replaces AUTO forcing and removes the engine's revert path.</item>
    /// <item><b>already_forced</b> — the target plan is forced and not AUTO (nothing to do); or a different
    /// plan is forced and not AUTO (one forced plan per query — forcing the target replaces it).</item>
    /// <item><b>forcing_failed_on_this_plan</b> — <c>force_failure_count &gt; 0</c> on the target plan
    /// (reason quoted); or the recommendation on the target plan is <c>Reverted</c>, or its reason is
    /// <c>ForcingFailed</c>, or the collector recorded a <c>last_good_plan_force_failure_reason</c> on
    /// it.</item>
    /// <item><b>apc_withdrew_it</b> — the recommendation on the target plan is <c>Expired</c>; the
    /// engine's <c>state.reason</c> (<c>TempTableChanged</c>, <c>SchemaChanged</c>,
    /// <c>StatisticsChanged</c>, <c>VerificationAborted</c>, ...) is quoted verbatim. Evaluated after the
    /// failure arm so an <c>Expired / ForcingFailed</c> row is named a failure, which is what it is.</item>
    /// <item><b>apc_resolved_differently</b> — the recommendation is <c>Success</c> and its
    /// <c>last_good_plan_id</c> is a different plan; the evidence says which.</item>
    /// </list>
    /// <para>An <c>Active</c> recommendation (FORCE_LAST_GOOD_PLAN off, the engine offering the script)
    /// blocks nothing: when it names the target plan the manual force is exactly what the engine
    /// suggests, and when it names another plan the disagreement is stated in the target's guidance
    /// rather than as a blocker — the operator has two candidate plans and the evidence for both. When it
    /// names the TARGET as the regressed plan the guidance says that too (#4736), and it is still the
    /// operator's call here: only the unattended bot, which has no one to hand the decision to, gets a
    /// blocker (<see cref="ForcePlanBotPolicy.ReasonApcNamesPlanAsRegressed"/>).</para>
    /// </summary>
    public static IReadOnlyList<ForcePlanBlocker> ForcePlanBlockers(ForcePlanTarget target, ForcePlanTargetState? state)
    {
        if (target is null)
        {
            return Array.Empty<ForcePlanBlocker>();
        }

        var blockers = new List<ForcePlanBlocker>();
        if (target.ParameterSensitivityCoFired)
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ParameterSensitivityCoFired,
                "the query also carries the PARAMETER_SENSITIVITY detector's plan-cache signature in the same analysis window; forcing pins one shape for every parameter value"));
        }

        if (IsNonPrimaryReplicaRow(target.ReplicaRole))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.SecondaryReplicaEvidence,
                $"the regression was measured on the {target.ReplicaRole} replica; sp_query_store_force_plan without @replica_group_id forces on the PRIMARY"));
        }

        if (state is null || state.IsEmpty)
        {
            return blockers;
        }

        var planForcedAuto = state.PlanIsForced == true && IsAutoForcing(state.PlanForcingType);
        var planForcedManual = state.PlanIsForced == true && !IsAutoForcing(state.PlanForcingType);
        var apcOnTarget = state.ApcLastGoodPlanId is long lastGood && lastGood == target.PlanId;
        var apcOnOther = state.ApcLastGoodPlanId is long other && other != target.PlanId;
        var apcState = state.ApcState ?? string.Empty;
        var apcReason = state.ApcStateReason;

        /* apc_owns_it — three shapes, one blocker: the engine is doing this, on this plan or on this query.
           #8628: the two AUTO-forced-row shapes rest on a query_store_stats observation, and the plan_correction
           state beside it is its own, separate observation. When the plan_correction state is the NEWER one and says
           the engine has backed out (Reverted or Expired) or that the plan it named is not forced, the older AUTO row
           is stale and does not raise the blocker. When the forced-plan row is the newer (or the same age), it decides
           as before. The same predicate serves every reader of this gate, so get_plan_force_precheck cannot differ. */
        if (planForcedAuto && !ApcSupersedesForcedRow(state, state.PlanObservedAtUtc, target.PlanId))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ApcOwnsIt,
                $"query_store_stats: plan {target.PlanId} is_forced_plan = true, plan_forcing_type = {state.PlanForcingType} at {Stamp(state.PlanObservedAtUtc)}, automatic plan correction placed this force; a manual force would replace it and remove the engine's revert path"));
        }
        else if (apcOnTarget && (Is(apcState, "Verifying") || Is(apcState, "Success")))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ApcOwnsIt,
                $"plan_correction: recommendation state {apcState}{Reason(apcReason)} with last_good_plan_id = {target.PlanId}" +
                $"{ForcedClause(state.ApcLastGoodPlanIsForced, state.ApcLastGoodPlanForcingType)} at {Stamp(state.ApcObservedAtUtc)}, the engine is already forcing exactly this plan"));
        }
        else if (state.OtherForcedPlanId is long otherAuto && IsAutoForcing(state.OtherForcedPlanForcingType)
            && !ApcSupersedesForcedRow(state, state.OtherForcedPlanObservedAtUtc, otherAuto))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ApcOwnsIt,
                $"query_store_stats: plan {otherAuto} of this query is forced with plan_forcing_type = {state.OtherForcedPlanForcingType} at {Stamp(state.OtherForcedPlanObservedAtUtc)}, automatic plan correction is handling this query through a different plan; forcing {target.PlanId} would take it over"));
        }
        else if (apcOnOther && Is(apcState, "Verifying"))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ApcOwnsIt,
                $"plan_correction: recommendation state Verifying{Reason(apcReason)} with last_good_plan_id = {state.ApcLastGoodPlanId} (not {target.PlanId}) at {Stamp(state.ApcObservedAtUtc)}, the engine is mid-verification on a different plan for this query"));
        }

        /* already_forced — by hand, here or on a sibling plan. */
        if (planForcedManual)
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.AlreadyForced,
                $"query_store_stats: plan {target.PlanId} is_forced_plan = true, plan_forcing_type = {state.PlanForcingType ?? "(unknown)"} at {Stamp(state.PlanObservedAtUtc)}, this plan is already forced; there is nothing to force"));
        }
        else if (state.OtherForcedPlanId is long otherManual && !IsAutoForcing(state.OtherForcedPlanForcingType))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.AlreadyForced,
                $"query_store_stats: plan {otherManual} of this query is forced (plan_forcing_type = {state.OtherForcedPlanForcingType ?? "(unknown)"}) at {Stamp(state.OtherForcedPlanObservedAtUtc)}, SQL Server keeps one forced plan per query, so forcing {target.PlanId} silently replaces it; decide that on purpose"));
        }

        /* forcing_failed_on_this_plan — the counter the alert family pages on, and the engine's own verdict. */
        if (state.ForceFailureCount is > 0)
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ForcingFailedOnThisPlan,
                $"query_store_stats: plan {target.PlanId} force_failure_count = {state.ForceFailureCount}, last_force_failure_reason = {state.LastForceFailureReason ?? "(none recorded)"} at {Stamp(state.PlanObservedAtUtc)}, forcing this plan is already failing on this server"));
        }
        else if (apcOnTarget && (Is(apcState, "Reverted") || Is(apcReason, "ForcingFailed") || !string.IsNullOrEmpty(state.ApcLastGoodPlanForceFailureReason)))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ForcingFailedOnThisPlan,
                $"plan_correction: recommendation state {apcState}{Reason(apcReason)} on last_good_plan_id = {target.PlanId}" +
                (string.IsNullOrEmpty(state.ApcLastGoodPlanForceFailureReason) ? string.Empty : $", last_good_plan_force_failure_reason = {state.ApcLastGoodPlanForceFailureReason}") +
                $" at {Stamp(state.ApcObservedAtUtc)}, the engine already tried this plan and " +
                (Is(apcState, "Reverted") && !Is(apcReason, "ForcingFailed") ? "reverted it for no significant gain" : "could not force it")));
        }
        /* apc_withdrew_it — after the failure arm, so Expired/ForcingFailed is named a failure. */
        else if (apcOnTarget && Is(apcState, "Expired"))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ApcWithdrewIt,
                $"plan_correction: recommendation state Expired{Reason(apcReason)} on last_good_plan_id = {target.PlanId} at {Stamp(state.ApcObservedAtUtc)}, the engine recommended this plan and withdrew the recommendation for the reason quoted"));
        }

        /* apc_resolved_differently — Success through another plan. */
        if (apcOnOther && Is(apcState, "Success"))
        {
            blockers.Add(new ForcePlanBlocker(
                ForcePlanBlockerNames.ApcResolvedDifferently,
                $"plan_correction: recommendation state Success{Reason(apcReason)} with last_good_plan_id = {state.ApcLastGoodPlanId} (not {target.PlanId})" +
                $"{ForcedClause(state.ApcLastGoodPlanIsForced, state.ApcLastGoodPlanForcingType)} at {Stamp(state.ApcObservedAtUtc)}, the engine already resolved this query's regression through plan {state.ApcLastGoodPlanId}"));
        }

        return blockers;

        static bool Is(string? value, string expected) =>
            string.Equals(value, expected, StringComparison.OrdinalIgnoreCase);

        static string Reason(string? reason) =>
            string.IsNullOrEmpty(reason) ? string.Empty : $" / {reason}";

        static string ForcedClause(bool? isForced, string? forcingType) =>
            isForced is null
                ? string.Empty
                : $", last_good_plan_is_forced = {(isForced.Value ? "true" : "false")}" +
                  (string.IsNullOrEmpty(forcingType) ? string.Empty : $", last_good_plan_forcing_type = {forcingType}");
    }

    private static bool IsAutoForcing(string? forcingType) =>
        string.Equals(forcingType, ForcePlanTargetState.ForcingTypeAuto, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #8628: whether the automatic-plan-correction (<c>plan_correction</c>) observation is NEWER than the
    /// forced-plan (<c>query_store_stats</c>) row and says that row no longer holds: the recommendation is
    /// <c>Reverted</c> or <c>Expired</c> (the engine has backed out), or the plan it named
    /// (<c>last_good_plan_id</c>, the forced plan in question) is not forced. Only a strictly newer
    /// observation supersedes; the same age or an older one leaves the forced-plan row to decide, and a forced
    /// row with no snapshot time is never superseded. One predicate for every reader of the gate, so the
    /// analyze_server blocker, the guidance and <c>get_plan_force_precheck</c> read it the same way.
    /// </summary>
    internal static bool ApcSupersedesForcedRow(ForcePlanTargetState state, DateTime? forcedObservedAtUtc, long forcedPlanId)
    {
        if (state.ApcObservedAtUtc is not DateTime apcAt || forcedObservedAtUtc is not DateTime forcedAt || apcAt <= forcedAt)
        {
            return false;
        }

        return IsApcBackedOut(state.ApcState)
            || (state.ApcLastGoodPlanIsForced == false && state.ApcLastGoodPlanId == forcedPlanId);
    }

    /// <summary>The engine's recommendation states in which it has stopped managing the plan: <c>Reverted</c> (no gain) and <c>Expired</c> (the situation changed). The others are <c>Active</c>, <c>Verifying</c> and <c>Success</c>.</summary>
    internal static bool IsApcBackedOut(string? apcState) =>
        string.Equals(apcState, "Reverted", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(apcState, "Expired", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #4736: the engine's own OPEN (<c>Active</c>) recommendation names the proposed plan as the regressed,
    /// worse one (<c>regressedPlanId</c> equals the target's plan). One predicate for the two readers: the
    /// target's guidance says so to a person, and <see cref="ForcePlanBotPolicy.Blockers"/> stops the bot,
    /// so what the page says and what the bot enforces cannot drift apart (#2146).
    ///
    /// <para><b>Only <c>Active</c>.</b> <c>Reverted</c> and <c>Expired</c> are the engine withdrawing the
    /// claim (no gain, or the situation changed), so the row no longer says the plan is worse.
    /// <c>Verifying</c> and <c>Success</c> already block through <c>apc_owns_it</c> and
    /// <c>apc_resolved_differently</c>, because the engine is forcing (or has forced) a different plan.</para>
    /// </summary>
    internal static bool ApcNamesPlanAsRegressed(ForcePlanTarget target, ForcePlanTargetState state) =>
        string.Equals(state.ApcState, "Active", StringComparison.OrdinalIgnoreCase)
        && state.ApcRegressedPlanId is long regressed
        && regressed == target.PlanId;

    /// <summary>The snapshot stamp every blocker's evidence ends with — ISO-8601 UTC, or a stated
    /// absence, never an empty string that could read as "now". Internal so the bot's own blockers
    /// (<see cref="ForcePlanBotPolicy.Blockers"/>, #3654) stamp their evidence the same way.</summary>
    internal static string Stamp(DateTime? observedAtUtc) =>
        observedAtUtc is DateTime t
            ? DateTime.SpecifyKind(t, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)
            : "(no snapshot time)";

    /// <summary>
    /// Whether the action is a standing CONFIG fix: a database-config, RCSI, or percent-autogrowth file
    /// target list is non-empty. Force-plan and missing-index actions are not config
    /// fixes, so those findings stay incidents. The viewer card and the MCP <c>is_config_fix</c> field share this.
    /// </summary>
    public static bool IsConfigFix(RemediationAction? action)
    {
        if (action is null) return false;
        return (action.DbConfigTargets?.Count ?? 0) > 0
            || (action.RcsiTargets?.Count ?? 0) > 0
            || (action.FileGrowthTargets?.Count ?? 0) > 0;
    }

    /// <summary>
    /// The machine-first remediation projection (#2138) — see <see cref="StructuredRemediation"/> for
    /// why it exists and why it is built at read time rather than persisted. Null when the action is
    /// null or carries no force-plan targets (other verbs can gain shapes when a consumer needs them).
    ///
    /// <para>This overload carries NO store state and exists for callers that have none (tests, the
    /// bot's journal rendering). Every target it produces says so in <c>state_note</c> — since #3652 a
    /// projection without the forcing/APC state is an incomplete verdict, and an incomplete verdict that
    /// reads <c>eligible: true</c> without a note is exactly the lie the issue recorded.</para>
    /// </summary>
    public static StructuredRemediation? BuildStructuredRemediation(RemediationAction? action) =>
        BuildStructuredRemediation(action, states: null, stateUnavailableReason: null);

    /// <summary>
    /// The projection WITH the read-time forcing/APC state (#3652). <paramref name="states"/> is what the
    /// SKU's state reader returned for this action's targets, keyed by <see cref="ForcePlanTargetKey"/>;
    /// null when the read did not happen or failed, in which case <paramref name="stateUnavailableReason"/>
    /// (or a default sentence) becomes every target's <c>state_note</c>. A target the dictionary lacks, or
    /// whose state is <see cref="ForcePlanTargetState.IsEmpty"/>, gets a note saying no snapshot was found
    /// inside the lookback. The note is never a blocker — absence of evidence is not evidence — but it is
    /// never silent either.
    /// </summary>
    public static StructuredRemediation? BuildStructuredRemediation(
        RemediationAction? action,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states,
        string? stateUnavailableReason = null)
    {
        if (action?.Targets is not { Count: > 0 } targets)
        {
            return null;
        }

        var structured = new List<StructuredForcePlanTarget>(targets.Count);
        var anyApcOn = false;
        foreach (var t in targets)
        {
            ForcePlanTargetState? state = null;
            string? note;
            if (states is null)
            {
                note = "unknown: " + (string.IsNullOrWhiteSpace(stateUnavailableReason)
                    ? "the forcing and automatic-plan-correction state was not read for this target; eligible reflects only the finding's own evidence (parameter sensitivity, replica). Check get_plan_corrections and sys.query_store_plan before forcing."
                    : stateUnavailableReason.Trim());
            }
            else if (!states.TryGetValue(ForcePlanTargetKey.Of(t), out state) || state is null || state.IsEmpty)
            {
                state = null;
                note = $"unknown: {NoStateRowInLookback}; eligible reflects only the finding's own evidence. {CheckBeforeForcing}";
            }
            else
            {
                note = null;
            }

            var detailed = ForcePlanBlockers(t, state);
            var names = new List<string>(detailed.Count);
            foreach (var b in detailed)
            {
                names.Add(b.Name);
            }

            var apcMode = state?.ForceLastGoodPlanActualState is null
                ? null
                : state.ApcIsOn ? "on" : "off";
            anyApcOn |= state?.ApcIsOn == true;

            structured.Add(new StructuredForcePlanTarget(
                t.Database,
                t.QueryId,
                t.PlanId,
                t.LatestPlanHash,
                t.BestPlanHash,
                string.IsNullOrEmpty(t.ReplicaRole) ? null : t.ReplicaRole,
                Eligible: names.Count == 0,
                names,
                new StructuredForcePlanEvidence(
                    t.RegressionFactor,
                    t.LatestCpuPerExecUs,
                    t.BestCpuPerExecUs,
                    t.ParameterSensitivityCoFired,
                    t.BestPlanLastSeenUtc is DateTime bestLastSeen ? Stamp(bestLastSeen) : null,
                    t.BestPlanAgeDays is double bestAgeDays ? Math.Round(bestAgeDays, 1) : null),
                ForceSql: $"USE {QuoteName(t.Database)};{Environment.NewLine}" +
                    $"EXEC sys.sp_query_store_force_plan @query_id = {t.QueryId}, @plan_id = {t.PlanId};",
                UnforceSql: $"USE {QuoteName(t.Database)};{Environment.NewLine}" +
                    $"EXEC sys.sp_query_store_unforce_plan @query_id = {t.QueryId}, @plan_id = {t.PlanId};",
                VerifySql: BuildForcePlanVerifySql(t),
                BlockerEvidence: detailed,
                ForcingState: state,
                StateNote: note,
                ApcMode: apcMode,
                Guidance: BuildForcePlanGuidance(t, state, detailed)));
        }

        var guidance = anyApcOn
            ? "Automatic plan correction (FORCE_LAST_GOOD_PLAN) is ON for at least one of these databases: the engine forces and verifies its own last-good plan there and reverts it if it does not help. Read each target's guidance and blockers before forcing by hand: a manual force replaces AUTO forcing and removes the engine's revert path. Intervene only where a recommendation has reverted or expired, or where the engine has none."
            : null;

        return new StructuredRemediation(action.FactKey, action.Action, structured, guidance);
    }

    /// <summary>
    /// The per-target verb (#3652): when FORCE_LAST_GOOD_PLAN is ON for the database the remediation is no
    /// longer "run this" but "the engine is doing X for this query; intervene only if it reverts or
    /// expires" — stated with the engine's own state and reason. #8628: once the state IS Reverted or
    /// Expired the engine has backed out, and the sentence says that (with the state, its reason and any
    /// standing blocker's reason) instead of telling the reader to wait for what already happened. When the enablement is OFF or unknown,
    /// the only guidance is the non-blocking disagreement cases (an <c>Active</c> recommendation naming a
    /// different plan, or naming this plan as the regressed one — #4736). Null when there is nothing to add
    /// to the blockers.
    /// </summary>
    private static string? BuildForcePlanGuidance(ForcePlanTarget t, ForcePlanTargetState? state, IReadOnlyList<ForcePlanBlocker> blockers)
    {
        if (state is null)
        {
            return null;
        }

        var apcState = state.ApcState;
        var reason = string.IsNullOrEmpty(state.ApcStateReason) ? string.Empty : $" ({state.ApcStateReason})";
        var namedAsRegressed = ApcNamesPlanAsRegressed(t, state);

        if (state.ApcIsOn)
        {
            var sb = new StringBuilder();
            sb.Append($"Automatic plan correction is ON for {QuoteName(t.Database)}");
            if (string.IsNullOrEmpty(apcState))
            {
                sb.Append($" and the engine has no open recommendation for query {t.QueryId} as of {Stamp(state.EnablementObservedAtUtc)}; a manual force here is yours to decide, and the engine may later revert or replace it.");
            }
            else
            {
                var via = state.ApcLastGoodPlanId is long lg
                    ? (lg == t.PlanId ? $" via plan {lg} (the plan proposed here)" : $" via plan {lg} (not the plan proposed here, {t.PlanId})")
                    : string.Empty;
                sb.Append($" and is currently {apcState}{reason} for query {t.QueryId}{via} as of {Stamp(state.ApcObservedAtUtc)}; ");
                if (IsApcBackedOut(apcState))
                {
                    /* #8628: Reverted and Expired are the engine withdrawing, so "intervene only if it reverts or
                       expires" would tell the reader to wait for what already happened. The engine has let go; a
                       manual force is the reader's call, and a blocker that still stands is named beside it. */
                    if (blockers.Count == 0)
                    {
                        sb.Append("the engine has backed out of it, so a manual force here is yours to decide.");
                    }
                    else
                    {
                        sb.Append("the engine has backed out of it, but this target is not eligible:");
                        foreach (var blocker in blockers)
                        {
                            sb.Append($" {blocker.Name} ({OneLine(blocker.Evidence)});");
                        }

                        sb.Length--;
                        sb.Append('.');
                    }
                }
                else
                {
                    sb.Append("intervene only if it reverts or expires.");
                }
            }

            if (namedAsRegressed)
            {
                sb.Append($" The engine names plan {t.PlanId} (the plan proposed here) as the regressed, worse plan.");
            }

            return sb.ToString();
        }

        /* #4736: an OPEN recommendation that calls the proposed plan the regressed one is the engine's verdict
           against this page's, and "two candidate plans" undersells it. Said first, before the plain
           disagreement below; a human still decides (the bot alone carries the blocker). */
        if (namedAsRegressed)
        {
            var better = state.ApcLastGoodPlanId is long good ? $" and plan {good} as the better one" : string.Empty;
            return $"The engine's own open recommendation{reason} for query {t.QueryId} names plan {t.PlanId} (the plan proposed here) as the regressed, worse plan{better}, as of {Stamp(state.ApcObservedAtUtc)}: the engine disagrees with this page's choice; compare both plans before forcing either.";
        }

        if (string.Equals(apcState, "Active", StringComparison.OrdinalIgnoreCase) &&
            state.ApcLastGoodPlanId is long activePlan && activePlan != t.PlanId)
        {
            return $"The engine's own open recommendation{reason} for query {t.QueryId} names plan {activePlan}, not {t.PlanId}, as of {Stamp(state.ApcObservedAtUtc)}: two candidate plans; compare both before forcing either.";
        }

        return null;
    }

    /// <summary>
    /// The post-force verification an agent (or the future bot's self-review window) runs: did the force
    /// STICK (<c>is_forced_plan</c>, <c>plan_forcing_type_desc</c>, <c>force_failure_count</c>, and the
    /// failure reason when it did not), what does the engine's own automatic plan correction say about
    /// the query, and what has the per-interval cost looked like SINCE — the first two are the same facts
    /// the eligibility half now reads from the store (#3652: <c>apc_owns_it</c> reads
    /// <c>plan_forcing_type = AUTO</c>, <c>forcing_failed_on_this_plan</c> reads <c>force_failure_count</c>,
    /// the APC blockers read <c>state.currentValue</c> / <c>state.reason</c> / <c>recommendedPlanId</c>),
    /// so "verify after forcing" and "eligible before forcing" speak one vocabulary; the third is the
    /// #2141 arc's "re-check the spread, not just the average", as runnable statements. Column aliases
    /// are the store's spellings where the DMV's differ (<c>plan_forcing_type</c>,
    /// <c>apc_state</c> / <c>apc_state_reason</c> / <c>apc_last_good_plan_id</c>) so a reader can lay the
    /// live result beside <c>forcing_state</c> field for field.
    /// </summary>
    private static string BuildForcePlanVerifySql(ForcePlanTarget t)
    {
        var nl = Environment.NewLine;
        return
            $"USE {QuoteName(t.Database)};{nl}" +
            $"SELECT qsp.plan_id, qsp.is_forced_plan, plan_forcing_type = qsp.plan_forcing_type_desc, qsp.force_failure_count, qsp.last_force_failure_reason_desc{nl}" +
            $"FROM sys.query_store_plan AS qsp{nl}" +
            $"WHERE qsp.query_id = {t.QueryId};{nl}" +
            $"{nl}" +
            $"SELECT apc_state = JSON_VALUE(dtr.state, '$.currentValue'), apc_state_reason = JSON_VALUE(dtr.state, '$.reason'),{nl}" +
            $"       apc_regressed_plan_id = JSON_VALUE(dtr.details, '$.planForceDetails.regressedPlanId'), apc_last_good_plan_id = JSON_VALUE(dtr.details, '$.planForceDetails.recommendedPlanId'),{nl}" +
            $"       dtr.execute_action_initiated_by, dtr.last_refresh{nl}" +
            $"FROM sys.dm_db_tuning_recommendations AS dtr{nl}" +
            $"WHERE TRY_CAST(JSON_VALUE(dtr.details, '$.planForceDetails.queryId') AS bigint) = {t.QueryId};{nl}" +
            $"{nl}" +
            $"SELECT TOP (24) rs.plan_id, rs.runtime_stats_interval_id, rs.count_executions, rs.avg_cpu_time, rs.avg_duration, rs.max_cpu_time{nl}" +
            $"FROM sys.query_store_runtime_stats AS rs{nl}" +
            $"JOIN sys.query_store_plan AS qsp{nl}" +
            $"  ON qsp.plan_id = rs.plan_id{nl}" +
            $"WHERE qsp.query_id = {t.QueryId}{nl}" +
            $"ORDER BY rs.runtime_stats_interval_id DESC;";
    }

    /// <summary>
    /// The back-out counterpart of <see cref="AppendSecondaryReplicaDisclosure"/>, emitted for any target
    /// the server attributed to a replica at all — including the primary's own rows, because the trap it
    /// warns about is one an operator hits on a correctly-scoped primary force too.
    ///
    /// <para>The two procedures do NOT default the same way, and the asymmetry is easy to miss because
    /// the argument has the same name on both.
    /// <see href="https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-query-store-force-plan-transact-sql">
    /// Force</see> says @replica_group_id "defaults to the primary replica";
    /// <see href="https://learn.microsoft.com/en-us/sql/relational-databases/system-stored-procedures/sp-query-store-unforce-plan-transact-sql">
    /// unforce</see> says it "defaults to the local replica where the command is being executed". So the
    /// unforce line above, which reads like the exact inverse of the force line above it, silently is not
    /// one when it is run anywhere but the primary — it would un-force a different replica's plan and
    /// leave the forced plan in place. Nothing warns the operator; this does.</para>
    /// </summary>
    private static void AppendUnforceScopeNote(StringBuilder sb, ForcePlanTarget target)
    {
        if (string.IsNullOrEmpty(target.ReplicaRole))
            return;

        sb.AppendLine("-- Run the unforce ON THE PRIMARY: unlike force (which defaults @replica_group_id to the");
        sb.AppendLine("-- primary), unforce defaults it to whichever replica you are connected to.");
    }

    /// <summary>
    /// Extracts the always-safe DB-config targets from a DB_CONFIG finding's
    /// drill-down <c>config_issues</c> array. For each row with a non-empty
    /// <c>database</c>, emits one target per safe setting currently in the wrong
    /// state, reading the STRUCTURED typed fields (<c>auto_shrink</c> bool,
    /// <c>auto_close</c> bool, <c>page_verify</c> string) — never parsing the human
    /// <c>issues</c> strings (which are display wording defined in two collectors
    /// and would drift). RCSI is NEVER emitted (destructive — excluded);
    /// recovery_model / query_store are out of scope. This is the single parse:
    /// <see cref="GenerateForDbConfig"/> renders entirely from this list and
    /// <see cref="BuildAction"/> persists it. A defensive cap of 50 targets mirrors
    /// the force-plan cap discipline.
    /// </summary>
    public static IReadOnlyList<DbConfigTarget> ExtractDbConfigTargets(AnalysisFinding finding)
    {
        var targets = new List<DbConfigTarget>();

        if (finding?.DrillDown is null ||
            !finding.DrillDown.TryGetValue("config_issues", out var raw) ||
            raw is null)
            return targets;

        JsonElement element;
        try
        {
            element = JsonSerializer.SerializeToElement(raw);
        }
        catch
        {
            return targets;
        }

        if (element.ValueKind != JsonValueKind.Array)
            return targets;

        foreach (var row in element.EnumerateArray())
        {
            if (targets.Count >= 50) break;
            if (row.ValueKind != JsonValueKind.Object) continue;

            var database = GetString(row, "database");
            if (string.IsNullOrEmpty(database))
                continue;

            // Each setting is an independent (db, setting) target. RCSI is never
            // emitted — it is intentionally absent from DbConfigSetting.
            if (GetBool(row, "auto_shrink"))
            {
                if (targets.Count >= 50) break;
                targets.Add(new DbConfigTarget(database, DbConfigSetting.AutoShrinkOff, "ON"));
            }
            if (GetBool(row, "auto_close"))
            {
                if (targets.Count >= 50) break;
                targets.Add(new DbConfigTarget(database, DbConfigSetting.AutoCloseOff, "ON"));
            }
            var pageVerify = GetString(row, "page_verify");
            if (!string.IsNullOrEmpty(pageVerify) &&
                !string.Equals(pageVerify, "CHECKSUM", StringComparison.OrdinalIgnoreCase))
            {
                if (targets.Count >= 50) break;
                targets.Add(new DbConfigTarget(database, DbConfigSetting.PageVerifyChecksum, pageVerify));
            }
        }

        return targets;
    }

    /// <summary>
    /// Thin renderer over <see cref="ExtractDbConfigTargets"/>. Emits the exact
    /// <c>ALTER DATABASE [db] SET ...;</c> statements that will run (matching the
    /// executor and the audited generated_sql), grouped by database, with a "was X"
    /// comment per statement and an explicit note when a database ALSO has RCSI OFF
    /// (intentionally NOT auto-fixed). The bracketed identifier uses the same
    /// QUOTENAME doubling as the force-plan renderer; the displayed text is NEVER
    /// executed (the executor builds its own statement from the validated identifier
    /// + the enum literal).
    /// </summary>
    private static string? GenerateForDbConfig(AnalysisFinding finding)
    {
        var targets = ExtractDbConfigTargets(finding);
        if (targets.Count == 0)
            return null;

        // Which databases also carry RCSI OFF (so we can append the note). Read the
        // structured rcsi flag from the same drill-down; never parse issues strings.
        var rcsiOffDatabases = new HashSet<string>(StringComparer.Ordinal);
        if (finding?.DrillDown is not null &&
            finding.DrillDown.TryGetValue("config_issues", out var raw) && raw is not null)
        {
            try
            {
                var element = JsonSerializer.SerializeToElement(raw);
                if (element.ValueKind == JsonValueKind.Array)
                {
                    foreach (var row in element.EnumerateArray())
                    {
                        if (row.ValueKind != JsonValueKind.Object) continue;
                        var db = GetString(row, "database");
                        // rcsi == false means RCSI is OFF (the wrong-state we exclude).
                        if (!string.IsNullOrEmpty(db) && row.TryGetProperty("rcsi", out var r)
                            && r.ValueKind == JsonValueKind.False)
                            rcsiOffDatabases.Add(db);
                    }
                }
            }
            catch { /* note is best-effort */ }
        }

        var sb = new StringBuilder();
        string? currentDb = null;

        foreach (var target in targets)
        {
            if (!string.Equals(currentDb, target.Database, StringComparison.Ordinal))
            {
                if (currentDb is not null)
                {
                    // Close out the previous database group with its RCSI note (if any).
                    if (rcsiOffDatabases.Contains(currentDb))
                        sb.AppendLine($"-- NOTE: {QuoteName(currentDb)} also has RCSI OFF. Intentionally NOT auto-fixed (test on a copy first).");
                    sb.AppendLine();
                }
                currentDb = target.Database;
                sb.AppendLine($"-- Database: {OneLine(target.Database)}");
            }

            sb.AppendLine($"{StatementFor(target.Setting, target.Database)}   -- was {target.CurrentValue}");
        }

        if (currentDb is not null && rcsiOffDatabases.Contains(currentDb))
            sb.AppendLine($"-- NOTE: {QuoteName(currentDb)} also has RCSI OFF. Intentionally NOT auto-fixed (test on a copy first).");

        return sb.ToString().TrimEnd();
    }

    /// <summary>
    /// The full <c>ALTER DATABASE [db] SET ...;</c> statement text for display
    /// rendering, built from the QUOTENAME'd identifier + a hardcoded SET-clause
    /// literal selected by the enum. The Dashboard executor builds its OWN
    /// byte-identical statement and never executes this rendered string.
    /// </summary>
    private static string StatementFor(DbConfigSetting setting, string database)
    {
        var setClause = setting switch
        {
            DbConfigSetting.AutoShrinkOff => "SET AUTO_SHRINK OFF",
            DbConfigSetting.AutoCloseOff => "SET AUTO_CLOSE OFF",
            DbConfigSetting.PageVerifyChecksum => "SET PAGE_VERIFY CHECKSUM",
            DbConfigSetting.ReadCommittedSnapshotOn => "SET READ_COMMITTED_SNAPSHOT ON",
            _ => throw new ArgumentOutOfRangeException(nameof(setting), setting, "Unknown DbConfigSetting")
        };
        return $"ALTER DATABASE {QuoteName(database)} {setClause};";
    }

    /// <summary>
    /// Extracts the percent-autogrowth file targets from a FILE_AUTOGROWTH_PERCENT
    /// finding's drill-down <c>autogrowth_percent_files</c> array (WS3). For each row with a
    /// non-empty <c>database</c> and <c>logical_file_name</c>, emits one
    /// <see cref="FileGrowthTarget"/> carrying the structured fields (<c>total_size_mb</c>,
    /// <c>growth_pct</c>) — never parsing the human <c>issue</c>/<c>alter_statement</c>
    /// strings. The recommended fixed-MB step is computed once here via
    /// <see cref="RecommendedGrowthMbFor"/> so the collector's rendered statement and the
    /// reader's rendered statement agree. A defensive cap of 50 mirrors the other extractors.
    /// </summary>
    public static IReadOnlyList<FileGrowthTarget> ExtractFileGrowthTargets(AnalysisFinding finding)
    {
        var targets = new List<FileGrowthTarget>();

        if (finding?.DrillDown is null ||
            !finding.DrillDown.TryGetValue("autogrowth_percent_files", out var raw) ||
            raw is null)
            return targets;

        JsonElement element;
        try
        {
            element = JsonSerializer.SerializeToElement(raw);
        }
        catch
        {
            return targets;
        }

        if (element.ValueKind != JsonValueKind.Array)
            return targets;

        foreach (var row in element.EnumerateArray())
        {
            if (targets.Count >= 50) break;
            if (row.ValueKind != JsonValueKind.Object) continue;

            var database = GetString(row, "database");
            var logical = GetString(row, "logical_file_name");
            if (string.IsNullOrEmpty(database) || string.IsNullOrEmpty(logical))
                continue;

            var sizeMb = GetDouble(row, "total_size_mb");
            var growthPct = GetInt(row, "growth_pct");
            var fileType = GetString(row, "file_type");
            targets.Add(new FileGrowthTarget(
                database, logical, sizeMb, growthPct, RecommendedGrowthMbFor(fileType, sizeMb, growthPct)));
        }

        return targets;
    }

    /// <summary>
    /// Extracts the missing-index suggestions from a MISSING_INDEX finding's drill-down
    /// <c>missing_indexes</c> array (WS4). For each row with a non-empty <c>create_statement</c> it
    /// emits one <see cref="MissingIndexTarget"/> carrying the schema-qualified <c>table</c>, the
    /// <c>impact</c> estimate, and the SQL Server-suggested <c>create_statement</c> (the copy-paste
    /// payload — never parsed or executed, only surfaced). The structured fields are exactly those
    /// the drill-down collectors emit (<c>SqlServerDrillDownCollector</c> / Lite
    /// <c>DrillDownCollector</c> "missing_indexes"). A defensive cap of 5 mirrors the drill-down's
    /// own Take(5) and the other extractors.
    /// </summary>
    public static IReadOnlyList<MissingIndexTarget> ExtractMissingIndexTargets(AnalysisFinding finding)
    {
        var targets = new List<MissingIndexTarget>();

        if (finding?.DrillDown is null ||
            !finding.DrillDown.TryGetValue("missing_indexes", out var raw) ||
            raw is null)
            return targets;

        JsonElement element;
        try
        {
            element = JsonSerializer.SerializeToElement(raw);
        }
        catch
        {
            return targets;
        }

        if (element.ValueKind != JsonValueKind.Array)
            return targets;

        foreach (var row in element.EnumerateArray())
        {
            if (targets.Count >= 5) break;
            if (row.ValueKind != JsonValueKind.Object) continue;

            // The CREATE statement is the whole point — skip a row that has none to copy.
            var createStatement = GetString(row, "create_statement");
            if (string.IsNullOrWhiteSpace(createStatement))
                continue;

            targets.Add(new MissingIndexTarget(
                Table: GetString(row, "table"),
                Impact: GetDouble(row, "impact"),
                CreateStatement: createStatement));
        }

        return targets;
    }

    /// <summary>
    /// Thin renderer over <see cref="ExtractFileGrowthTargets"/> for the read-only surfaces
    /// (email / webhook / MCP): the exact copy-paste <c>ALTER DATABASE ... MODIFY FILE</c>
    /// statements, one per file, with a "was N% on X GB" comment. Nothing executes this — it
    /// is advisory text (there is no handler for the fact key). Null when no file applies.
    /// </summary>
    private static string? GenerateForFileAutogrowth(AnalysisFinding finding)
    {
        var targets = ExtractFileGrowthTargets(finding);
        if (targets.Count == 0)
            return null;

        var sb = new StringBuilder();
        foreach (var t in targets)
        {
            var gb = t.CurrentSizeMb / 1024.0;
            sb.AppendLine($"-- {QuoteName(t.Database)}.{QuoteName(t.LogicalFileName)}: was {t.CurrentGrowthPercent}% growth on {gb:N1} GB");
            sb.AppendLine(BuildModifyFileStatement(t.Database, t.LogicalFileName, t.RecommendedGrowthMb));
        }

        return sb.ToString().TrimEnd();
    }

    /* #12400: the fixed step follows the file's size and type. The tiers follow the finding's own advice text ("a few hundred MB to
       a few GB"), not a field measurement. A log keeps a fixed step because every log growth is zeroed and adds virtual log files,
       so the log tiers are lower than the data tiers. Each row is the size in GB from which the step applies.
       #12432: both drill-down collectors read only files of 10 GB and more, so the tiers under 8 GB (log) and 1 GB (data) are not
       reached from a finding today. They stay for a lower floor. GrowthStepRule is built from these two tables, so the advice text
       cannot drift from the step the statement uses. */
    internal static readonly (double FromGb, int StepMb)[] LogGrowthTiers = [(0, 64), (1, 256), (8, 1024), (64, 4096)];
    internal static readonly (double FromGb, int StepMb)[] DataGrowthTiers = [(0, 64), (1, 256), (16, 1024)];

    /// <summary>
    /// The rule behind <see cref="RecommendedGrowthMbFor"/>, in words, for the advice text. The statement and the advice name the same rule,
    /// because the sentence is built from the same two tier tables.
    /// </summary>
    public static readonly string GrowthStepRule =
        "Log files: " + DescribeGrowthTiers(LogGrowthTiers) + " (a log keeps a fixed step so it does not " +
        "split into many small virtual log files). Data files: " + DescribeGrowthTiers(DataGrowthTiers) + ". " +
        "The step is never larger than the current percent step it replaces.";

    /* "64 MB under 1 GB, 256 MB from 1 to 8 GB, 1 GB from 8 GB up": a step of 1024 MB and up prints in GB. */
    private static string DescribeGrowthTiers((double FromGb, int StepMb)[] tiers)
    {
        var parts = new string[tiers.Length];
        for (var i = 0; i < tiers.Length; i++)
        {
            var step = tiers[i].StepMb >= 1024
                ? tiers[i].StepMb / 1024 + " GB"
                : tiers[i].StepMb + " MB";
            var from = tiers[i].FromGb.ToString("0.##", CultureInfo.InvariantCulture);
            if (i == 0)
                parts[i] = step + " under " + tiers[1].FromGb.ToString("0.##", CultureInfo.InvariantCulture) + " GB";
            else if (i == tiers.Length - 1)
                parts[i] = step + " from " + from + " GB up";
            else
                parts[i] = step + " from " + from + " to " + tiers[i + 1].FromGb.ToString("0.##", CultureInfo.InvariantCulture) + " GB";
        }

        return string.Join(", ", parts);
    }

    /// <summary>
    /// The fixed-MB FILEGROWTH recommended for a file by its type and size (#12400): a flat, predictable step, so every growth is a
    /// bounded allocation instead of an ever-larger percentage of the file, and never larger than the percent step it replaces
    /// (<paramref name="currentGrowthPercent"/> of <paramref name="sizeMb"/>). Single source of truth so the drill-down collectors and
    /// the Recommendations reader render byte-identical statements.
    /// </summary>
    public static int RecommendedGrowthMbFor(string fileType, double sizeMb, int currentGrowthPercent)
    {
        var tiers = string.Equals(fileType, "LOG", StringComparison.OrdinalIgnoreCase) ? LogGrowthTiers : DataGrowthTiers;
        var gb = sizeMb / 1024.0;
        var step = tiers[0].StepMb;
        foreach (var tier in tiers)
        {
            if (gb >= tier.FromGb)
                step = tier.StepMb;
        }

        if (currentGrowthPercent > 0 && sizeMb > 0)
        {
            var percentStepMb = (int)Math.Min(int.MaxValue, Math.Floor(sizeMb * currentGrowthPercent / 100.0));
            if (percentStepMb >= 1 && percentStepMb < step)
                step = percentStepMb;
        }

        return step;
    }

    /// <summary>
    /// Renders one copy-paste <c>ALTER DATABASE [db] MODIFY FILE (NAME = [logical],</c>
    /// <c>FILEGROWTH = NMB);</c> statement with both identifiers QUOTENAME-bracketed. Shared by
    /// the drill-down collectors (the per-file <c>alter_statement</c>) and the reader's
    /// copy-paste rebuild so they never drift. Advisory text only — nothing executes it.
    /// </summary>
    public static string BuildModifyFileStatement(string database, string logicalFileName, int growthMb)
    {
        return $"ALTER DATABASE {QuoteName(database)} MODIFY FILE (NAME = {QuoteName(logicalFileName)}, FILEGROWTH = {growthMb}MB);";
    }

    // ── Copy-paste command rendering (shared: Darling viewer today; available to Dashboard/Lite) ──
    //
    // The Darling viewer is advise-only (Postgres read-through, no in-app remediation executor), so a
    // runnable copy-paste command IS its remediation surface: for EVERY remediable finding it must
    // hand the operator T-SQL they can run themselves. RenderCopyPasteCommand turns a PERSISTED
    // RemediationAction back into that runnable T-SQL for all five shapes — the single source of
    // truth so no surface (Darling / Dashboard reader / email / MCP) can drift from another. The three
    // always-safe shapes render bare (percent-autogrowth MODIFY FILE, missing-index CREATE, safe
    // DB-config ALTER); force-plan (USE + sp_query_store_force_plan, which is database-scoped so each
    // target carries its own USE) and RCSI render too. RCSI is DESTRUCTIVE (IsDestructive) and prepends
    // its two-sided FactRiskDisclosure text as a /* ... */ header so the copy-paste itself states the
    // risk of changing AND of not changing. Reuses BuildModifyFileStatement / StatementFor /
    // FactRiskDisclosure.

    /// <summary>
    /// Renders runnable, copy-paste T-SQL for a persisted <see cref="RemediationAction"/> — one command
    /// (or block) per target across all five remediation shapes — or null when the action carries no
    /// renderable target. This is the shared source the Darling viewer's copy-paste affordance delegates
    /// to; it operates purely on the persisted typed targets (the ephemeral drill-down is gone on
    /// read-back), so it never parses preview prose. The always-safe shapes render bare; the
    /// destructive shape (RCSI) prepends the two-sided <see cref="FactRiskDisclosure"/> text
    /// as a <c>/* ... */</c> comment header. Nothing here executes — it is advisory text the operator runs.
    /// </summary>
    public static string? RenderCopyPasteCommand(RemediationAction? action) =>
        RenderCopyPasteCommand(action, states: null);

    /// <summary>
    /// <see cref="RenderCopyPasteCommand(RemediationAction?)"/> with the read-time forcing and
    /// automatic-plan-correction state of the action's force-plan targets (#8542). A force-plan target
    /// that state blocks (<see cref="BlockersFor"/>) is named in comments with its blockers and gets no
    /// runnable statement; when it blocks every target the text says so and carries no force statement.
    /// A target the read holds no row for keeps its statement under a line saying its state is unknown
    /// (<see cref="StateUnknownLine"/>). A null <paramref name="states"/> withholds nothing; when the
    /// read failed, pass why in <paramref name="stateUnavailableReason"/> and the force-plan text opens by
    /// saying no target was checked (<see cref="StateNotReadPrefix"/>). With a null
    /// <paramref name="states"/> and no reason the text carries no such line: the caller made no read,
    /// and says nothing about the store. The other remediation shapes ignore both.
    /// </summary>
    public static string? RenderCopyPasteCommand(
        RemediationAction? action,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states,
        string? stateUnavailableReason = null)
    {
        if (action is null)
            return null;

        var nl = Environment.NewLine;

        // FILE_AUTOGROWTH_PERCENT — one MODIFY FILE per file (shared builder), one per line. Safe.
        if (action.FileGrowthTargets is { Count: > 0 } fileTargets)
        {
            var sb = new StringBuilder();
            foreach (var t in fileTargets)
            {
                if (sb.Length > 0) sb.Append(nl);
                sb.Append(BuildModifyFileStatement(t.Database, t.LogicalFileName, t.RecommendedGrowthMb));
            }
            return sb.Length == 0 ? null : sb.ToString();
        }

        // MISSING_INDEX — the SQL Server-suggested CREATE, verbatim, one per line. Copy-paste only.
        if (action.MissingIndexTargets is { Count: > 0 } indexTargets)
        {
            var sb = new StringBuilder();
            foreach (var t in indexTargets)
            {
                if (string.IsNullOrWhiteSpace(t.CreateStatement)) continue;
                if (sb.Length > 0) sb.Append(nl);
                sb.Append(t.CreateStatement);
            }
            return sb.Length == 0 ? null : sb.ToString();
        }

        // PLAN_REGRESSION (force-plan) — sp_query_store_force_plan is DATABASE-scoped, so each target
        // is a standalone USE + EXEC block (the copy-paste runs without an ambient database). Safe.
        //
        // #1882: a target measured on a NON-PRIMARY replica gets a two-line disclosure ahead of its
        // block. This surface matters more than the preview's fuller version, not less — the preview is
        // read, this is PASTED, and the omitted @replica_group_id makes the statement primary-scoped
        // while its evidence is not. Kept to two lines because a paste target buried in prose stops
        // being a paste target; the preview carries the lookup query and the doc link. Nothing is
        // emitted when the target has no replica_role, so the byte-exact goldens over this renderer
        // still pin the shape every non-AG server gets.
        if (action.Targets is { Count: > 0 } forceTargets)
        {
            var blocks = new List<string>(forceTargets.Count);
            var eligible = 0;
            foreach (var t in forceTargets)
            {
                var disclosure = IsNonPrimaryReplicaRow(t.ReplicaRole)
                    ? $"-- Measured on the {OneLine(t.ReplicaRole)} replica; this forces on the PRIMARY (@replica_group_id" + nl +
                      "-- defaults there when omitted). Scope it with @replica_group_id to target that replica." + nl
                    : string.Empty;

                // #2138 gap 3: two lines, same discipline as the replica disclosure — this surface is
                // PASTED, so the parameter-sensitivity warning matters here at least as much as in the
                // preview, and it matters that it stays short enough to survive the paste.
                var pspCaution = t.ParameterSensitivityCoFired
                    ? "-- CAUTION: parameter-sensitive (plan-cache cost varies >= 10x across parameter values)." + nl +
                      "-- Forcing pins ONE shape for every value; consider stats updates first (see the preview)." + nl
                    : string.Empty;

                /* #8542: a target the store's state blocks is named with its blockers, in comments only. */
                var blockers = BlockersFor(t, states);
                if (blockers.Count > 0)
                {
                    var blocked = new StringBuilder();
                    AppendNotEligible(blocked, t, blockers);
                    blocks.Add(blocked.ToString().TrimEnd());
                    continue;
                }

                eligible++;
                blocks.Add(
                    disclosure +
                    pspCaution +
                    (StateUnknownLine(t, states) is { } stateUnknown ? stateUnknown + nl : string.Empty) +
                    $"USE {QuoteName(t.Database)};" + nl +
                    $"EXEC sys.sp_query_store_force_plan @query_id = {t.QueryId}, @plan_id = {t.PlanId};");
            }

            if (blocks.Count == 0)
                return null;

            var forceText = string.Join(nl + nl, blocks);
            if (eligible == 0)
                forceText = NoEligibleForceTarget + nl + nl + forceText;

            return WithStateNotRead(forceText, states, stateUnavailableReason);
        }

        // RCSI reconstructed action (FactKey "RCSI") — DESTRUCTIVE. Carries a ReadCommittedSnapshotOn
        // DbConfigTarget (the alert-path / Dashboard-reader shape); render header + ALTER per target.
        if (string.Equals(action.FactKey, "RCSI", StringComparison.Ordinal) &&
            action.DbConfigTargets is { Count: > 0 } reconstructedRcsi)
        {
            var blocks = new List<string>(reconstructedRcsi.Count);
            foreach (var t in reconstructedRcsi)
            {
                if (t.Setting != DbConfigSetting.ReadCommittedSnapshotOn) continue;
                blocks.Add(RenderRcsiBlock(t.Database, action.RcsiFigures, nl));
            }
            return blocks.Count == 0 ? null : string.Join(nl + nl, blocks);
        }

        // DB_CONFIG — the always-safe settings (bare, no header) and/or the per-database RCSI targets
        // carried on the same action (DESTRUCTIVE, each with its own two-sided disclosure header). Both
        // can be present; render the safe block first, then one RCSI block per target.
        var configBlocks = new List<string>();
        if (action.DbConfigTargets is { Count: > 0 } dbTargets)
        {
            var safe = new StringBuilder();
            foreach (var t in dbTargets)
            {
                // RCSI is destructive — it never renders bare here; it rides the header path below.
                if (t.Setting == DbConfigSetting.ReadCommittedSnapshotOn) continue;
                if (safe.Length > 0) safe.Append(nl);
                safe.Append(StatementFor(t.Setting, t.Database));
            }
            if (safe.Length > 0) configBlocks.Add(safe.ToString());
        }
        if (action.RcsiTargets is { Count: > 0 } rcsiTargets)
        {
            foreach (var t in rcsiTargets)
                configBlocks.Add(RenderRcsiBlock(t.Database, t.Figures, nl));
        }
        return configBlocks.Count == 0 ? null : string.Join(nl + nl, configBlocks);
    }

    /// <summary>
    /// Renders one destructive RCSI enable block: the two-sided <see cref="FactRiskDisclosure"/> comment
    /// header (reconstructed as a distinct FactKey "RCSI" action so the shared disclosure renders the REAL
    /// carried figures) above the enabling <c>ALTER DATABASE … SET READ_COMMITTED_SNAPSHOT ON;</c>.
    /// </summary>
    private static string RenderRcsiBlock(string database, RcsiInactionFigures? figures, string nl)
    {
        var rcsiAction = new RemediationAction(
            "RCSI", "set", Array.Empty<ForcePlanTarget>(),
            new[] { new DbConfigTarget(database, DbConfigSetting.ReadCommittedSnapshotOn, "OFF") },
            RcsiFigures: figures);

        var sb = new StringBuilder();
        var disclosure = FactRiskDisclosure.GetForAction(rcsiAction, null);
        if (disclosure is not null)
            sb.Append(RenderRiskDisclosureComment(disclosure, nl)).Append(nl);
        sb.Append($"ALTER DATABASE {QuoteName(database)} SET READ_COMMITTED_SNAPSHOT ON;");
        return sb.ToString();
    }

    /// <summary>
    /// Renders a two-sided <see cref="RiskDisclosure"/> as a <c>/* … */</c> T-SQL comment header, so a
    /// destructive copy-paste command states the risk of changing AND of not changing inline. The prose
    /// is fixed/reviewed (only validated identifiers + numeric figures are substituted); any embedded
    /// <c>*/</c> is defused so a pathological identifier cannot close the comment early.
    /// </summary>
    private static string RenderRiskDisclosureComment(RiskDisclosure disclosure, string nl)
    {
        var sb = new StringBuilder();
        sb.Append("/*").Append(nl);
        sb.Append(" * REVIEW BEFORE RUNNING - this is a destructive change with trade-offs BOTH ways.").Append(nl);
        sb.Append(" *").Append(nl);
        sb.Append(" * Risks of MAKING this change:").Append(nl);
        foreach (var r in disclosure.RisksOfChanging)
            sb.Append(" *   - ").Append(SanitizeForComment(r.Text)).Append(nl);
        sb.Append(" *").Append(nl);
        sb.Append(" * Risks of NOT making this change:").Append(nl);
        foreach (var r in disclosure.RisksOfNotChanging)
            sb.Append(" *   - ").Append(SanitizeForComment(r.Text)).Append(nl);
        sb.Append(" */");
        return sb.ToString();
    }

    /// <summary>Defuses an embedded C-style comment terminator so disclosure prose cannot close the header early.</summary>
    private static string SanitizeForComment(string text) =>
        string.IsNullOrEmpty(text) ? string.Empty : text.Replace("*/", "* /");

    /// <summary>
    /// QUOTENAME-equivalent: wrap an identifier in square brackets and double
    /// any embedded close-bracket. The database name comes from
    /// sys.databases (via the drill-down collector), so it is already a valid
    /// SQL identifier — this guards against pathologically bracketed names
    /// without trusting that guarantee.
    /// </summary>
    private static string QuoteName(string identifier)
    {
        return "[" + identifier.Replace("]", "]]") + "]";
    }

    private static string GetString(JsonElement row, string property)
    {
        if (!row.TryGetProperty(property, out var v)) return string.Empty;
        return v.ValueKind == JsonValueKind.String ? (v.GetString() ?? string.Empty) : string.Empty;
    }

    private static long GetInt64(JsonElement row, string property)
    {
        if (!row.TryGetProperty(property, out var v)) return 0;
        return v.ValueKind switch
        {
            JsonValueKind.Number when v.TryGetInt64(out var i) => i,
            JsonValueKind.Number => (long)v.GetDouble(),
            _ => 0
        };
    }

    private static double GetDouble(JsonElement row, string property)
    {
        if (!row.TryGetProperty(property, out var v)) return 0.0;
        return v.ValueKind == JsonValueKind.Number ? v.GetDouble() : 0.0;
    }

    private static int GetInt(JsonElement row, string property)
    {
        if (!row.TryGetProperty(property, out var v)) return 0;
        return v.ValueKind switch
        {
            JsonValueKind.Number when v.TryGetInt32(out var i) => i,
            JsonValueKind.Number => (int)v.GetDouble(),
            _ => 0
        };
    }

    private static int? GetNullableInt(JsonElement row, string property)
    {
        if (!row.TryGetProperty(property, out var v)) return null;
        return v.ValueKind switch
        {
            JsonValueKind.Number when v.TryGetInt32(out var i) => i,
            JsonValueKind.Number => (int)v.GetDouble(),
            _ => null
        };
    }

    /// <summary>
    /// A drill-down timestamp (#3953's <c>best_plan_last_seen</c>): a JSON string in the round-trip form the
    /// serializer writes, read back as the same naive value. Null when absent, null or unparseable.
    /// </summary>
    private static DateTime? GetDateTime(JsonElement row, string property)
    {
        if (!row.TryGetProperty(property, out var v) || v.ValueKind != JsonValueKind.String) return null;
        return DateTime.TryParse(v.GetString(), System.Globalization.CultureInfo.InvariantCulture,
            System.Globalization.DateTimeStyles.RoundtripKind, out var parsed)
            ? DateTime.SpecifyKind(parsed, DateTimeKind.Unspecified)
            : null;
    }

    private static bool GetBool(JsonElement row, string property)
    {
        if (!row.TryGetProperty(property, out var v)) return false;
        return v.ValueKind switch
        {
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            // Defensive: a collector that emitted a "1"/"0" string or a number still
            // reads correctly, but both collectors emit a JSON bool (§4.1 parity).
            JsonValueKind.String => string.Equals(v.GetString(), "1", StringComparison.Ordinal)
                                     || string.Equals(v.GetString(), "true", StringComparison.OrdinalIgnoreCase),
            JsonValueKind.Number => v.TryGetInt64(out var n) && n != 0,
            _ => false
        };
    }
}
