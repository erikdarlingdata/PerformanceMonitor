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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One Recommendations-tab list row: a persisted <see cref="AnalysisFinding"/> banded, titled and sorted as Lite's recommendations
/// reader does, carrying the finding for the detail pane. Advise-only: the stored remediation action shows as read-only JSON.
/// </summary>
public sealed class ViewerFindingRow
{
    public required string SeverityBand { get; init; }

    public required double RawSeverity { get; init; }

    public required string Title { get; init; }

    public required string Category { get; init; }

    public required string DatabaseName { get; init; }

    public required AnalysisFinding Finding { get; init; }

    /// <summary>
    /// True when this finding's story pattern is in <c>analysis_muted</c> for the server (the engine drops it on the next analysis run,
    /// and it shows muted in this persisted batch). Set after the mapping so <see cref="MapFindings"/> stays pure.
    /// </summary>
    public bool IsMuted { get; set; }

    /// <summary>The <c>mute_id</c> of the matching registry row when <see cref="IsMuted"/>, for unmute.</summary>
    public long? MuteId { get; set; }

    /// <summary>Grid cell text for the muted state — "Muted" or blank.</summary>
    public string MutedLabel => IsMuted ? "Muted" : "";
}

/// <summary>
/// The per-server analysis-state marker (V19) the Darling service writes after each analysis pass: whether the pass hit the 24h
/// data-span gate (<see cref="InsufficientData"/> true, with the engine's <see cref="Message"/>) or completed (false). A zero-finding
/// young deployment shows "still collecting" from it instead of a false all-clear. A read yields <c>null</c> when no pass has run
/// and <see cref="Unread"/> when the read fails (#12948).
/// </summary>
public sealed record AnalysisStateMarker(bool InsufficientData, string? Message, DateTime AnalysisTimeUtc)
{
    /// <summary>
    /// True when the marker records a WINDOW-EMPTY pass (#3524, #3551): the pass cleared the 24h gate (<see cref="InsufficientData"/> false)
    /// but collected zero facts, so a collector is dead or a target unreachable, or found nothing over a window it saw only part of or
    /// could not fully read (#12948). Encoded as false-with-a-message. The Recommendations tab then shows the message instead of the all-clear.
    /// </summary>
    public bool WindowEmpty => !InsufficientData && !string.IsNullOrEmpty(Message);

    /// <summary>The time of the pass that read the server's present state and found nothing (#13771, <see cref="QuietPass"/>), or null.</summary>
    public DateTime? QuietPassUtc => !ReadFailed && QuietPass.IsQuiet(InsufficientData, Message) ? AnalysisTimeUtc : null;

    /// <summary>True when the marker could not be read, so nothing is known about the last pass (#12948).</summary>
    public bool ReadFailed { get; private init; }

    /// <summary>The marker of a failed read.</summary>
    public static AnalysisStateMarker Unread { get; } = new(false, null, default) { ReadFailed = true };
}

public sealed partial class ViewerDataService
{
    private PgFindingStore? _findingStore;

    private static readonly JsonSerializerOptions s_indentedJson = new() { WriteIndented = true };

    /// <summary>
    /// The per-server analysis-state marker (V19). Bare <c>analysis_state</c> resolves through the search path to <c>collect.analysis_state</c>.
    /// </summary>
    public const string GetAnalysisStateSql = QuietPass.StateSql;

    /// <summary>
    /// Reads the per-server analysis-state marker written after each analysis pass (<c>DarlingObservability.WriteAnalysisStateAsync</c>).
    /// Returns <c>null</c> when no pass has run and <see cref="AnalysisStateMarker.Unread"/> on any read error, such as a store not yet
    /// migrated to V19. Neither is an all-clear (#12948).
    /// </summary>
    public async Task<AnalysisStateMarker?> GetAnalysisStateAsync(int serverId, CancellationToken cancellationToken = default)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        try
        {
            await using var command = _dataSource.CreateCommand(GetAnalysisStateSql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            var insufficient = !reader.IsDBNull(0) && reader.GetBoolean(0);
            var message = reader.IsDBNull(1) ? null : reader.GetString(1);
            /* Stored naive-UTC; tag Utc on read so the kind is explicit (the store-wide read discipline). */
            var analysisTime = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
            return new AnalysisStateMarker(insufficient, message, analysisTime);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            ViewerLogger.Warn("Recommendations", $"analysis state read failed for server {serverId}: {ex.Message}");
            return AnalysisStateMarker.Unread;
        }
    }

    /// <summary>
    /// #5558: the shared note when the monitored node holds only a secondary copy of any AG database right now (their findings are the
    /// primary's), else null. Read from the store's AG snapshots, and any read failure is "no note".
    /// </summary>
    public Task<string?> GetSecondaryReplicaNoteAsync(int serverId, CancellationToken cancellationToken = default) =>
        PgSecondaryReplicaScope.NoteAsync(_dataSource, serverId, logger: null, cancellationToken);

    /// <summary>
    /// The store's forcing and automatic-plan-correction state for every force-plan target in the findings of <paramref name="rows"/>,
    /// through <see cref="DarlingForcePlanTargetStateReader"/>, so a card gives no force statement for a plan the store blocks.
    /// A failed read is null states plus the reason, and the cards keep every statement and open with that reason.
    /// </summary>
    public Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)> GetForcePlanTargetStatesAsync(
        int serverId, IReadOnlyList<ViewerFindingRow> rows, CancellationToken cancellationToken = default) =>
        DarlingForcePlanTargetStateReader.TryReadAsync(
            _dataSource, serverId, rows.Where(r => r is not null).Select(r => r.Finding),
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds,
            logger: new ViewerStoreLogger(cancellationToken), cancellationToken: cancellationToken);

    /// <summary>
    /// The latest analysis run's findings for one server, mapped to display rows, read through <see cref="PgFindingStore"/>
    /// (<c>GetLatestFindingsSql</c>, the MAX(analysis_time) batch, severity descending, with <c>remediation_action_json</c>).
    /// A failed read throws, because an empty list would show as an all-clear (#13998).
    /// </summary>
    public async Task<List<ViewerFindingRow>> GetLatestFindingsAsync(int serverId, CancellationToken cancellationToken = default)
    {
        _findingStore ??= new PgFindingStore(_dataSource);
        var findings = await _findingStore.ReadLatestFindingsAsync(serverId, cancellationToken);
        var rows = MapFindings(findings);

        /* Mark rows whose story pattern is already muted so the tab shows the state and can offer
           the unmute. Muting doesn't retract this persisted batch — the engine filters the pattern
           on the NEXT analysis run — so a just-muted finding stays visible here, flagged "Muted".

           GetMutedStoriesAsync spans this server's mutes AND global ones (server_id IS NULL, plus legacy
           server_id = 0 all-servers rows). Only a PER-SERVER mute carries a MuteId here — the viewer
           offers unmute for those — while a global mute flags the finding muted but is left un-unmutable,
           because deleting it would unmute the pattern for EVERY server (a scope the per-server viewer
           must not silently change). A real server_id is never 0, so the m.ServerId == serverId check
           below routes both NULL and legacy-0 rows to the global branch. Among duplicate per-server rows
           for one hash the smallest mute_id wins, so the choice is stable. */
        var muted = await _findingStore.GetMutedStoriesAsync(serverId, cancellationToken);
        if (muted.Count > 0)
        {
            var perServerMuteId = new Dictionary<string, long>(StringComparer.Ordinal);
            var globallyMuted = new HashSet<string>(StringComparer.Ordinal);
            foreach (var m in muted)
            {
                if (m.ServerId == serverId)
                {
                    if (!perServerMuteId.TryGetValue(m.StoryPathHash, out var existing) || m.MuteId < existing)
                    {
                        perServerMuteId[m.StoryPathHash] = m.MuteId;
                    }
                }
                else
                {
                    globallyMuted.Add(m.StoryPathHash);
                }
            }

            foreach (var row in rows)
            {
                var hash = row.Finding.StoryPathHash;
                if (perServerMuteId.TryGetValue(hash, out var muteId))
                {
                    row.IsMuted = true;
                    row.MuteId = muteId;
                }
                else if (globallyMuted.Contains(hash))
                {
                    row.IsMuted = true; /* MuteId stays null — global mute, not unmutable from here. */
                }
            }
        }

        return rows;
    }

    /// <summary>
    /// Mutes a finding's story pattern for the selected server so the engine drops it on the next analysis run, through the same
    /// <see cref="PgFindingStore.MuteStoryAsync"/> the MCP <c>mute_analysis_finding</c> tool uses. The viewer always mutes per server
    /// (a non-zero server_id), never the MCP "all servers" path (<see cref="PgFindingStore.GetMutedStoriesAsync"/>).
    /// <see cref="PgFindingStore.MuteStoryAsync"/> logs and swallows a read-only (<c>viewer</c>-role) permission error. A UI for this
    /// should gate on <see cref="IsReadOnly"/>.
    /// </summary>
    public async Task MuteFindingAsync(int serverId, AnalysisFinding finding)
    {
        if (finding is null)
        {
            throw new ArgumentNullException(nameof(finding));
        }

        _findingStore ??= new PgFindingStore(_dataSource);
        await _findingStore.MuteStoryAsync(
            serverId,
            finding.StoryPathHash,
            string.IsNullOrEmpty(finding.StoryPath) ? finding.StoryPathHash : finding.StoryPath,
            reason: "Muted from Recommendations");
    }

    /// <summary>
    /// Removes a mute registry row (<see cref="PgFindingStore.UnmuteStoryAsync"/>), so the pattern
    /// is reported again from the next analysis run.
    /// </summary>
    public async Task UnmuteFindingAsync(long muteId)
    {
        _findingStore ??= new PgFindingStore(_dataSource);
        await _findingStore.UnmuteStoryAsync(muteId);
    }

    /// <summary>
    /// Maps stored findings to display rows in Lite's display order: severity band descending, raw severity descending,
    /// database (case-insensitive), then title. Pure, so it is testable without a store.
    /// </summary>
    public static List<ViewerFindingRow> MapFindings(IReadOnlyList<AnalysisFinding> findings)
    {
        if (findings is null)
        {
            throw new ArgumentNullException(nameof(findings));
        }

        var rows = new List<ViewerFindingRow>(findings.Count);
        foreach (var finding in findings)
        {
            if (finding is null)
            {
                continue;
            }

            rows.Add(new ViewerFindingRow
            {
                SeverityBand = SeverityBand(finding.Severity),
                RawSeverity = finding.Severity,
                Title = FindingTitle(finding),
                Category = FindingCategoryNames.DisplayName(finding.Category),
                DatabaseName = finding.DatabaseName ?? "",
                Finding = finding,
            });
        }

        rows.Sort(CompareForDisplay);
        return rows;
    }

    /// <summary>
    /// The engine's double severity (0 to about 2.0) mapped onto the three bands with the cutoffs both apps' readers use:
    /// &gt;= 1.5 CRITICAL, &gt;= 0.75 WARNING, else INFO. Uppercase so <see cref="StatusToBrushConverter"/> bands the grid.
    /// </summary>
    public static string SeverityBand(double severity)
    {
        if (severity >= 1.5)
        {
            return "CRITICAL";
        }

        if (severity >= 0.75)
        {
            return "WARNING";
        }

        return "INFO";
    }

    /// <summary>
    /// The list title: the composed advice headline (frozen into StoryText at analysis time, static block fallback), else the root
    /// fact key, as Lite's reader does.
    /// </summary>
    public static string FindingTitle(AnalysisFinding finding)
    {
        if (finding is null)
        {
            throw new ArgumentNullException(nameof(finding));
        }

        /* #10486: one derivation for both apps' cards, the shared core's. */
        return RecommendationCardCore.TitleFor(finding);
    }

    /// <summary>
    /// The detail pane's text for one finding: the composed story (headline, investigation, remediation via
    /// <see cref="FactAdvice.GetForFinding"/>, which also derives copy-paste T-SQL), then the persisted remediation action as
    /// read-only JSON. The viewer has no Apply.
    /// </summary>
    public static string ComposeFindingDetailText(AnalysisFinding finding)
    {
        if (finding is null)
        {
            throw new ArgumentNullException(nameof(finding));
        }

        var advice = FactAdvice.GetForFinding(finding);
        var sb = new StringBuilder();

        sb.AppendLine(!string.IsNullOrEmpty(advice?.Headline) ? advice!.Headline : finding.RootFactKey);
        sb.AppendLine();

        if (advice is null)
        {
            sb.AppendLine($"No advice text is available for fact key '{finding.RootFactKey}'.");
            sb.AppendLine();
        }
        else
        {
            if (!string.IsNullOrEmpty(advice.Investigation))
            {
                sb.AppendLine("Investigation:");
                sb.AppendLine(advice.Investigation);
                sb.AppendLine();
            }

            if (!string.IsNullOrEmpty(advice.Remediation))
            {
                sb.AppendLine("Remediation:");
                sb.AppendLine(advice.Remediation);
                sb.AppendLine();
            }

            if (!string.IsNullOrEmpty(advice.RemediationTsql))
            {
                sb.AppendLine("Suggested T-SQL (copy/paste):");
                sb.AppendLine(advice.RemediationTsql);
                sb.AppendLine();
            }
        }

        var remediationJson = PrettyPrintRemediation(finding.Remediation);
        if (remediationJson is not null)
        {
            sb.AppendLine("Stored remediation action (read-only):");
            sb.AppendLine(remediationJson);
        }

        return sb.ToString().TrimEnd();
    }

    /// <summary>
    /// Pretty-prints a finding's persisted remediation action through the serializer that wrote <c>remediation_action_json</c>
    /// (<see cref="AlertContextSerializer.SerializeAction"/>). Null when the finding carries no action.
    /// </summary>
    public static string? PrettyPrintRemediation(RemediationAction? action)
    {
        var json = AlertContextSerializer.SerializeAction(action);
        if (json is null)
        {
            return null;
        }

        using var document = JsonDocument.Parse(json);
        return JsonSerializer.Serialize(document.RootElement, s_indentedJson);
    }

    /// <summary>
    /// Lite's recommendations display order: band descending, raw severity descending, database (ordinal, case-insensitive), then title.
    /// </summary>
    private static int CompareForDisplay(ViewerFindingRow x, ViewerFindingRow y)
    {
        int bySeverityBand = BandRank(y.SeverityBand).CompareTo(BandRank(x.SeverityBand));
        if (bySeverityBand != 0)
        {
            return bySeverityBand;
        }

        int byRaw = y.RawSeverity.CompareTo(x.RawSeverity);
        if (byRaw != 0)
        {
            return byRaw;
        }

        int byDb = string.Compare(x.DatabaseName, y.DatabaseName, StringComparison.OrdinalIgnoreCase);
        if (byDb != 0)
        {
            return byDb;
        }

        return string.Compare(x.Title, y.Title, StringComparison.Ordinal);
    }

    private static int BandRank(string band) => band switch
    {
        "CRITICAL" => 2,
        "WARNING" => 1,
        _ => 0,
    };
}
