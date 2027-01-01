/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Pins the read-only MCP copy-paste remediation command on Lite's get_analysis_findings: the tool
/// must return <c>remediation_command</c> — the SAME text the viewer cards render via the shared
/// <see cref="FactRemediation.RenderCopyPasteCommand"/> — for a finding whose persisted
/// <see cref="RemediationAction"/> was hydrated from <c>remediation_action_json</c> (the drill-down
/// is GONE on this read path, which is exactly why the older drill-down-sourced
/// <c>suggested_remediation_sql</c> stays omitted here). A DESTRUCTIVE shape (RCSI) proves the
/// two-sided risk-disclosure comment header rides along inside the command; a non-remediable finding
/// proves the field is null. The tool stays STRICTLY read-only — it renders advisory text and never
/// executes anything. The renderer's per-shape output is pinned separately by
/// <c>LiteRecommendationsReaderTests</c>; this pins the MCP ENVELOPE carrying it, mirroring the
/// Darling gated e2e assertion in <c>DarlingMcpToolsTests</c>.
/// </summary>
public sealed class McpAnalysisFindingsCommandTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public McpAnalysisFindingsCommandTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        /* The temp dir stays test-local for the ServerManager's config directory;
           only the database is shared through the class fixture. */
        _tempDir = Path.Combine(Path.GetTempPath(), "McpRemediationTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);

        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);

        /* A real ServerManager with one enabled, Windows-auth server — AddServer never touches the
           credential store, so no DPAPI / OS keychain side effects (the McpStatusEnvelopeTests pattern). */
        _serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = "TestServer", DisplayName = "TestServer" };
        _serverManager.AddServer(server);

        /* The server_id the tool resolves to — the SAME derivation ServerResolver uses. */
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task GetAnalysisFindings_EmitsRemediationCommand_FromPersistedAction_WithRiskHeader_AndNullWhenNone()
    {
        var store = new FindingStore(_duckDb);
        var analysisTime = DateTime.UtcNow;
        var context = new AnalysisContext
        {
            ServerId = _serverId,
            ServerName = "TestServer",
            TimeRangeStart = analysisTime.AddHours(-4),
            TimeRangeEnd = analysisTime
        };

        /* A DESTRUCTIVE RCSI finding: the persisted DB_CONFIG action carries a per-database
           RcsiTarget, so the shared renderer prepends the two-sided disclosure header above the
           enabling ALTER — proving the risk disclosure rides along through the MCP envelope. */
        var destructive = MakeFinding(
            findingId: 900001, analysisTime, severity: 2.5,
            rootFactKey: "DB_CONFIG", storyPathHash: "reco_rcsi_hash",
            remediation: new RemediationAction(
                "DB_CONFIG", "set", Array.Empty<ForcePlanTarget>(),
                RcsiTargets: new[] { new RcsiTarget("StackOverflow", new RcsiInactionFigures(50, 3, 70)) }));

        /* A non-remediable finding: no persisted action, so remediation_command must be null. */
        var nonRemediable = MakeFinding(
            findingId: 900002, analysisTime, severity: 1.0,
            rootFactKey: "SOS_SCHEDULER_YIELD", storyPathHash: "reco_none_hash",
            remediation: null);

        /* #2138: a FORCE finding with a PSP-flagged target. Asserting its verdict at the WIRE — after
           the persisted action round-trips the store — proves both the one-line tool wiring (a dropped
           field here is invisible to the builder's unit pins) and, incidentally, that the #2140 DTO
           mirror really does carry the flag through persistence. */
        var force = MakeFinding(
            findingId: 900003, analysisTime, severity: 1.6,
            rootFactKey: "PLAN_REGRESSION", storyPathHash: "reco_force_hash",
            remediation: new RemediationAction(
                "PLAN_REGRESSION", "force",
                new[]
                {
                    new ForcePlanTarget(
                        "MyDb", 123, 99, "0xBEST", "0xLATEST", 9000, 1200, 7.5,
                        ReplicaRole: null, ParameterSensitivityCoFired: true)
                }));

        await store.InsertFindingsAsync(
            new List<AnalysisFinding> { destructive, nonRemediable, force }, context);

        var json = await McpAnalysisTools.GetAnalysisFindings(
            new AnalysisService(_duckDb), _serverManager, "TestServer", 24);

        using var doc = JsonDocument.Parse(json);
        var findings = doc.RootElement.GetProperty("findings").EnumerateArray().ToList();
        Assert.Equal(3, findings.Count);

        /* The field is present on EVERY finding (JsonOptions does not ignore nulls). */
        Assert.All(findings, f => Assert.True(f.TryGetProperty("remediation_command", out _),
            "every finding must expose remediation_command"));

        /* Destructive finding: the full command carries the two-sided risk-disclosure header,
           then the enabling ALTER — byte-identical to the shared renderer the viewer cards use. */
        var rcsi = findings.Single(f => f.GetProperty("story_path_hash").GetString() == "reco_rcsi_hash");
        var command = rcsi.GetProperty("remediation_command").GetString();
        Assert.False(string.IsNullOrEmpty(command));
        Assert.StartsWith("/*", command, StringComparison.Ordinal);
        Assert.Contains("Risks of MAKING this change:", command!, StringComparison.Ordinal);
        Assert.Contains("Risks of NOT making this change:", command!, StringComparison.Ordinal);
        Assert.Contains("ALTER DATABASE [StackOverflow] SET READ_COMMITTED_SNAPSHOT ON;", command!, StringComparison.Ordinal);
        Assert.True(
            command!.IndexOf("*/", StringComparison.Ordinal) <
            command.IndexOf("ALTER DATABASE", StringComparison.Ordinal),
            "the disclosure comment header must precede the ALTER statement");
        Assert.Equal(FactRemediation.RenderCopyPasteCommand(destructive.Remediation), command);

        /* Non-remediable finding: the field is present but null (no command). */
        var none = findings.Single(f => f.GetProperty("story_path_hash").GetString() == "reco_none_hash");
        Assert.Equal(JsonValueKind.Null, none.GetProperty("remediation_command").ValueKind);

        /* #2138: structured_remediation rides every finding (present-but-null off the force verb)... */
        Assert.All(findings, f => Assert.True(f.TryGetProperty("structured_remediation", out _),
            "every finding must expose structured_remediation"));
        Assert.Equal(JsonValueKind.Null, rcsi.GetProperty("structured_remediation").ValueKind);
        Assert.Equal(JsonValueKind.Null, none.GetProperty("structured_remediation").ValueKind);

        /* #7416 parity with Darling's envelope: is_config_fix and standing_state ride every finding. A persisted RCSI action on a DB_CONFIG root is both;
           a wait root with no action and a plan-regression root are neither. */
        Assert.All(findings, f => Assert.True(f.TryGetProperty("is_config_fix", out _) && f.TryGetProperty("standing_state", out _),
            "every finding must expose is_config_fix and standing_state"));
        Assert.True(rcsi.GetProperty("is_config_fix").GetBoolean());
        Assert.True(rcsi.GetProperty("standing_state").GetBoolean());
        Assert.False(none.GetProperty("is_config_fix").GetBoolean());
        Assert.False(none.GetProperty("standing_state").GetBoolean());

        /* ...and the force finding's verdict crosses the wire intact: ineligible, the blocker NAMED,
           the artifacts split. This is the flag surviving FindingStore -> AlertContextSerializer ->
           tool projection end to end, not just the builder's unit pins. */
        var forced = findings.Single(f => f.GetProperty("story_path_hash").GetString() == "reco_force_hash");
        Assert.False(forced.GetProperty("standing_state").GetBoolean());
        var structured = forced.GetProperty("structured_remediation");
        Assert.Equal("force", structured.GetProperty("verb").GetString());
        var target = Assert.Single(structured.GetProperty("force_plan_targets").EnumerateArray());
        Assert.False(target.GetProperty("eligible").GetBoolean());
        Assert.Equal("parameter_sensitivity_cofired",
            Assert.Single(target.GetProperty("blockers").EnumerateArray()).GetString());
        Assert.Contains("sp_query_store_force_plan", target.GetProperty("force_sql").GetString()!, StringComparison.Ordinal);
        Assert.Contains("force_failure_count", target.GetProperty("verify_sql").GetString()!, StringComparison.Ordinal);
        Assert.Equal(7.5, target.GetProperty("evidence").GetProperty("regression_factor").GetDouble());
    }

    /// <summary>
    /// Pins the #2000 collapse through Lite's OWN tool method and serializer — the Darling twin's
    /// equivalent assertions live in a DARLING_TEST_PG-gated e2e, and the tool bodies are twin
    /// COPIES (only <see cref="FindingOccurrences.Collapse"/> is shared), so without this fact
    /// Lite's JSON wiring for the new fields would run in no default CI lane. Three rows — a
    /// chain occurring twice (the LATER occurrence at a LOWER severity, so representative and
    /// peak provably differ) plus a distinct chain — must collapse to two entries with honest
    /// occurrence stats, the still-firing chain first.
    /// </summary>
    [Fact]
    public async Task GetAnalysisFindings_CollapsesRepeatedChains_LatestRepresentative_WithOccurrenceStats()
    {
        var store = new FindingStore(_duckDb);
        var analysisTime = DateTime.UtcNow;
        var context = new AnalysisContext
        {
            ServerId = _serverId,
            ServerName = "TestServer",
            TimeRangeStart = analysisTime.AddHours(-4),
            TimeRangeEnd = analysisTime
        };

        var firstOccurrence = MakeFinding(
            findingId: 910001, analysisTime, severity: 1.0,
            rootFactKey: "SOS_SCHEDULER_YIELD", storyPathHash: "dedup_chain_hash", remediation: null);
        var laterLowerOccurrence = MakeFinding(
            findingId: 910002, analysisTime.AddMinutes(30), severity: 0.5,
            rootFactKey: "SOS_SCHEDULER_YIELD", storyPathHash: "dedup_chain_hash", remediation: null);
        var otherChain = MakeFinding(
            findingId: 910003, analysisTime, severity: 2.5,
            rootFactKey: "WRITELOG", storyPathHash: "dedup_other_hash", remediation: null);

        await store.InsertFindingsAsync(
            new List<AnalysisFinding> { firstOccurrence, laterLowerOccurrence, otherChain }, context);

        var json = await McpAnalysisTools.GetAnalysisFindings(
            new AnalysisService(_duckDb), _serverManager, "TestServer", 24);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        /* finding_count is DEDUPED chains; total_occurrences is raw rows. A read nowhere near
           the window-covering cap carries a present-but-null truncation_note. */
        Assert.Equal(2, root.GetProperty("finding_count").GetInt32());
        Assert.Equal(3, root.GetProperty("total_occurrences").GetInt32());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);

        var findings = root.GetProperty("findings").EnumerateArray().ToList();
        Assert.Equal(2, findings.Count);

        /* Still-firing chains order first: the duplicated chain's last_seen is 30 minutes later. */
        Assert.Equal("dedup_chain_hash", findings[0].GetProperty("story_path_hash").GetString());

        /* The collapsed chain: the LATEST occurrence represents it (severity 0.5, finding_id
           910002), while peak_severity keeps the first occurrence's 1.0 — latest and peak differ. */
        var collapsed = findings[0];
        Assert.Equal(910002, collapsed.GetProperty("finding_id").GetInt64());
        Assert.Equal(2, collapsed.GetProperty("occurrences").GetInt32());
        Assert.Equal(0.5, collapsed.GetProperty("severity").GetDouble());
        Assert.Equal(1.0, collapsed.GetProperty("peak_severity").GetDouble());
        Assert.True(
            DateTime.Parse(collapsed.GetProperty("first_seen").GetString()!) <
            DateTime.Parse(collapsed.GetProperty("last_seen").GetString()!),
            "first_seen must precede last_seen on a two-occurrence chain");

        /* #11913: every instant of a stored finding is UTC, so each ends in Z the way analyze_server's analysis_time does. */
        foreach (var stamp in new[] { collapsed.GetProperty("analysis_time"), collapsed.GetProperty("first_seen"), collapsed.GetProperty("last_seen"),
                     collapsed.GetProperty("time_range").GetProperty("start"), collapsed.GetProperty("time_range").GetProperty("end") })
        {
            Assert.EndsWith("Z", stamp.GetString(), StringComparison.Ordinal);
        }

        /* The group time range spans both occurrences: earliest window start, latest end. */
        var timeRange = collapsed.GetProperty("time_range");
        Assert.True(
            DateTime.Parse(timeRange.GetProperty("start").GetString()!) <
            DateTime.Parse(timeRange.GetProperty("end").GetString()!),
            "the collapsed time_range must span the group");

        /* The single-occurrence chain keeps trivial stats: latest IS peak IS only. */
        var single = findings.Single(f => f.GetProperty("story_path_hash").GetString() == "dedup_other_hash");
        Assert.Equal(1, single.GetProperty("occurrences").GetInt32());
        Assert.Equal(2.5, single.GetProperty("severity").GetDouble());
        Assert.Equal(2.5, single.GetProperty("peak_severity").GetDouble());
        Assert.Equal(
            single.GetProperty("first_seen").GetString(),
            single.GetProperty("last_seen").GetString());
    }

    /// <summary>
    /// #3538 A6: every finding carries <c>confidence_basis</c> beside <c>confidence</c>, and the basis is
    /// derived from the row's own shape at read time — the store has no version column, so a row
    /// persisted under the pre-change path-shape formula (a lone symptom at 1.0) is recognised by its
    /// VALUE and labelled as such, while a corroboration-derived value names the formula, and the pileup
    /// detector's by-construction 1.0 is named by its root key rather than called legacy. Pinned through
    /// Lite's OWN tool method and serializer (the Darling twin's equivalent lives in the gated e2e) so a
    /// dropped projection field is caught in a default CI lane.
    /// </summary>
    [Fact]
    public async Task GetAnalysisFindings_PublishesConfidenceBasis_LabellingLegacyRowsByTheirShape()
    {
        var store = new FindingStore(_duckDb);
        var analysisTime = DateTime.UtcNow;
        var context = new AnalysisContext
        {
            ServerId = _serverId,
            ServerName = "TestServer",
            TimeRangeStart = analysisTime.AddHours(-4),
            TimeRangeEnd = analysisTime
        };

        /* A pre-#3538 row: lone symptom, confidence 1.0 — the legacy formula's signature. */
        var legacy = MakeFinding(
            findingId: 930001, analysisTime, severity: 0.72,
            rootFactKey: "SCH_M", storyPathHash: "basis_legacy_hash", remediation: null);
        legacy.Confidence = 1.0;
        legacy.FactCount = 1;

        /* A post-#3538 row: two-node chain, no catalogue — 0.20 + 0.80 × 0.5. */
        var corroborated = MakeFinding(
            findingId: 930002, analysisTime, severity: 1.14,
            rootFactKey: "IO_WRITE_LATENCY_MS", storyPathHash: "basis_corroborated_hash", remediation: null);
        corroborated.StoryPath = "IO_WRITE_LATENCY_MS → RUNNING_JOBS";
        corroborated.FactCount = 2;
        corroborated.Confidence = StoryConfidence.Compute(0, 0, 2);

        /* The pileup detector's story: 1.0 by construction, one node — the shape a legacy row has, told
           apart by its root key. */
        var pileup = MakeFinding(
            findingId: 930003, analysisTime, severity: 1.8,
            rootFactKey: SameStatementPileupDetector.RootFactKey, storyPathHash: "basis_pileup_hash", remediation: null);
        pileup.Confidence = 1.0;
        pileup.FactCount = 1;

        await store.InsertFindingsAsync(new List<AnalysisFinding> { legacy, corroborated, pileup }, context);

        // #4198: full_text, since this probes confidence_basis CONTENT (the composed sentence), not the
        // response-budget preview every finding gets by default.
        var json = await McpAnalysisTools.GetAnalysisFindings(
            new AnalysisService(_duckDb), _serverManager, "TestServer", 24, full_text: true);

        using var doc = JsonDocument.Parse(json);
        var findings = doc.RootElement.GetProperty("findings").EnumerateArray().ToList();
        Assert.Equal(3, findings.Count);
        Assert.All(findings, f => Assert.True(f.TryGetProperty("confidence_basis", out _),
            "every finding must expose confidence_basis beside confidence"));

        var legacyOut = findings.Single(f => f.GetProperty("story_path_hash").GetString() == "basis_legacy_hash");
        Assert.Equal(1.0, legacyOut.GetProperty("confidence").GetDouble());
        Assert.StartsWith("path-shape (older confidence formula)", legacyOut.GetProperty("confidence_basis").GetString(), StringComparison.Ordinal);

        var corroboratedOut = findings.Single(f => f.GetProperty("story_path_hash").GetString() == "basis_corroborated_hash");
        Assert.Equal(0.6, corroboratedOut.GetProperty("confidence").GetDouble());
        var basis = corroboratedOut.GetProperty("confidence_basis").GetString()!;
        Assert.StartsWith("corroboration:", basis, StringComparison.Ordinal);
        Assert.Contains("2-node story path", basis, StringComparison.Ordinal);

        var pileupOut = findings.Single(f => f.GetProperty("story_path_hash").GetString() == "basis_pileup_hash");
        Assert.StartsWith("detector-measured", pileupOut.GetProperty("confidence_basis").GetString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// #4198: this tool's own response-budget pin, Lite twin of
    /// <c>DarlingMcpAnalysisFindingsBudgetLiveTests</c> — see that class for the 66,838-byte production
    /// measurement this was sized from. Plants 30 distinct chains with realistic-length advice prose and a
    /// mix of remediation shapes, and asserts the default call (limit 18) stays under
    /// <see cref="McpResponseBudget.DefaultBytes"/> while <c>limit: 30, full_text: true</c> returns
    /// or names every chain, and the returned ones carry confidence_basis/advice untruncated.
    /// </summary>
    [Fact]
    public async Task GetAnalysisFindings_Default_StaysUnderResponseBudget_WithThirtyDistinctChains()
    {
        var store = new FindingStore(_duckDb);
        var analysisTime = DateTime.UtcNow;
        var context = new AnalysisContext
        {
            ServerId = _serverId,
            ServerName = "TestServer",
            TimeRangeStart = analysisTime.AddHours(-4),
            TimeRangeEnd = analysisTime
        };

        const string investigation =
            "Checked wait_stats, query_stats and the current plan cache for corroborating evidence: the fired " +
            "symptom alone is a weak signal, but this chain matched additional amplifier checks (blocking " +
            "chains, memory grant pressure and recent plan changes on the same object) within the same " +
            "analysis window, which is what raises the confidence score above the lone-symptom floor.";
        const string remediationProse =
            "Start with the least invasive change and re-measure before going further: confirm the finding is " +
            "still current, check for an obvious root cause, and only then apply the suggested fix below. " +
            "Re-run analyze_server after the change to confirm the story cleared rather than assuming it did.";

        var planted = new List<AnalysisFinding>();
        for (var i = 0; i < 30; i++)
        {
            RemediationAction? remediation = (i % 3) switch
            {
                0 => new RemediationAction("DB_CONFIG", "set", Array.Empty<ForcePlanTarget>(),
                    DbConfigTargets: new[] { new DbConfigTarget("Sales", DbConfigSetting.AutoShrinkOff) }),
                1 => new RemediationAction("MISSING_INDEX", "set", Array.Empty<ForcePlanTarget>(),
                    MissingIndexTargets: new[] { new MissingIndexTarget(
                        "dbo.Posts", 83.2,
                        $"CREATE NONCLUSTERED INDEX [ix_Posts_OwnerUserId_{i}] ON [dbo].[Posts] ([OwnerUserId], [PostTypeId]) " +
                        "INCLUDE ([Score], [ViewCount], [CreationDate], [LastActivityDate], [Title]) WITH (ONLINE = ON, SORT_IN_TEMPDB = ON);") }),
                _ => null,
            };
            planted.Add(new AnalysisFinding
            {
                FindingId = 940000 + i,
                AnalysisTime = analysisTime.AddMinutes(i),
                ServerId = _serverId,
                ServerName = "TestServer",
                TimeRangeStart = analysisTime.AddHours(-4),
                TimeRangeEnd = analysisTime,
                Severity = 0.72,
                Confidence = 0.55,
                Category = "waits",
                StoryPath = $"HIGH_CPU → PLAN_REGRESSION_{i}",
                StoryPathHash = $"AF4198_HASH_{i}",
                StoryText = FactAdvice.SerializeForStoryText(new AdviceBlock($"High CPU with a regressed plan, chain {i}", investigation, remediationProse)),
                RootFactKey = "HIGH_CPU",
                RootFactValue = 92.5,
                LeafFactKey = "PLAN_REGRESSION",
                LeafFactValue = 4.1,
                FactCount = 2,
                IncidentId = $"AF4198_INCIDENT_{i}",
                Remediation = remediation
            });
        }
        await store.InsertFindingsAsync(planted, context);

        var defaultJson = await McpAnalysisTools.GetAnalysisFindings(new AnalysisService(_duckDb), _serverManager, "TestServer", 24);
        var defaultBytes = Encoding.UTF8.GetByteCount(defaultJson);
        using (var doc = JsonDocument.Parse(defaultJson))
        {
            var root = doc.RootElement;
            Assert.Equal(18, root.GetProperty("finding_count").GetInt32());
            Assert.Equal(30, root.GetProperty("total_finding_count").GetInt32());
            Assert.True(root.GetProperty("findings_truncated").GetBoolean());
            var findings = root.GetProperty("findings").EnumerateArray().ToList();
            Assert.All(findings, f => Assert.True(f.GetProperty("confidence_basis_truncated").GetBoolean()));
            /* remediation_command is NEVER previewed, even at default. */
            Assert.Contains(findings, f =>
                f.TryGetProperty("remediation_command", out var rc) && rc.ValueKind == JsonValueKind.String
                && rc.GetString()!.Contains("CREATE NONCLUSTERED INDEX", StringComparison.Ordinal));
        }

        Assert.True(defaultBytes < McpResponseBudget.DefaultBytes,
            $"get_analysis_findings' default call is {defaultBytes:N0} bytes over 30 planted chains, at or over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

        var fullJson = await McpAnalysisTools.GetAnalysisFindings(new AnalysisService(_duckDb), _serverManager, "TestServer", 24, limit: 30, full_text: true);
        using (var fullDoc = JsonDocument.Parse(fullJson))
        {
            var fullRoot = fullDoc.RootElement;
            Assert.True(Encoding.UTF8.GetByteCount(fullJson) <= McpResponseBudget.DefaultBytes);
            Assert.Equal(30, fullRoot.GetProperty("finding_count").GetInt32() + fullRoot.GetProperty("findings_left_out").GetArrayLength());
            Assert.All(fullRoot.GetProperty("findings").EnumerateArray(), f =>
            {
                Assert.False(f.GetProperty("confidence_basis_truncated").GetBoolean());
                Assert.False(f.GetProperty("advice_truncated").GetBoolean());
            });
        }
    }

    /// <summary>#5558: rows for one group where this node's copy is SECONDARY (or PRIMARY), written for the tool's server.</summary>
    private async Task SeedAgAsync(DateTime at, string localRole)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        async Task Exec(string sql, params object[] values)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            foreach (var v in values) cmd.Parameters.Add(new DuckDBParameter { Value = v });
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await Exec("INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,'n',$4,$5,$6,$7)",
            -55_810_001L, at, _serverId, "AG1", "NODE1", localRole, true);
        await Exec("INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,'n',$4,$5,$6,$7)",
            -55_810_002L, at, _serverId, "AG1", "SecDb", "NODE1", true);
    }

    /// <summary>
    /// #5558: get_analysis_findings carries the one-sentence secondary-copy note beside a non-empty list and inside the
    /// empty answer, so a short list is not read as a clean bill of health; a primary (or no AG rows) carries none.
    /// </summary>
    [Fact]
    public async Task GetAnalysisFindings_CarriesTheSecondaryReplicaNote_OnlyWhenThisNodeHoldsASecondaryCopy()
    {
        var now = DateTime.UtcNow;
        var analysisService = new AnalysisService(_duckDb);

        /* Nothing stored, no AG rows: the plain empty answer, no note. */
        var plainEmpty = JsonDocument.Parse(await McpAnalysisTools.GetAnalysisFindings(analysisService, _serverManager, "TestServer", 24));
        Assert.Equal("empty", plainEmpty.RootElement.GetProperty("status").GetString());
        Assert.DoesNotContain("secondary copy", plainEmpty.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

        /* A secondary copy, still no findings: the empty answer names the skipped database. */
        await SeedAgAsync(now.AddMinutes(-1), "SECONDARY");
        var emptyWithNote = JsonDocument.Parse(await McpAnalysisTools.GetAnalysisFindings(analysisService, _serverManager, "TestServer", 24));
        Assert.Contains(AgReplicaScope.SkippedNote(1)!, emptyWithNote.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

        /* With a finding stored the field rides on the payload. */
        var context = new AnalysisContext { ServerId = _serverId, ServerName = "TestServer", TimeRangeStart = now.AddHours(-4), TimeRangeEnd = now };
        await new FindingStore(_duckDb).InsertFindingsAsync(new List<AnalysisFinding>
        {
            MakeFinding(920001, now, 1.0, "SOS_SCHEDULER_YIELD", "ag_note_hash", remediation: null),
        }, context);
        var withNote = JsonDocument.Parse(await McpAnalysisTools.GetAnalysisFindings(analysisService, _serverManager, "TestServer", 24));
        Assert.Equal(AgReplicaScope.SkippedNote(1), withNote.RootElement.GetProperty("secondary_replica_note").GetString());
    }

    private AnalysisFinding MakeFinding(
        long findingId, DateTime analysisTime, double severity,
        string rootFactKey, string storyPathHash, RemediationAction? remediation) =>
        new AnalysisFinding
        {
            FindingId = findingId,
            AnalysisTime = analysisTime,
            ServerId = _serverId,
            ServerName = "TestServer",
            TimeRangeStart = analysisTime.AddHours(-4),
            TimeRangeEnd = analysisTime,
            Severity = severity,
            Confidence = 0.9,
            Category = "config",
            StoryPath = rootFactKey,
            StoryPathHash = storyPathHash,
            StoryText = "planted finding",
            RootFactKey = rootFactKey,
            RootFactValue = 1.0,
            FactCount = 1,
            IncidentId = "mcp-remediation-test",
            Remediation = remediation
        };
}
