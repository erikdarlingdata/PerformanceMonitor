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
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12188: decides whether <c>synchronous_standby_names</c> requires more synchronous or quorum standbys than the newest stored <c>pg_stat_replication</c> sample shows
/// connected. When it does, every commit on the primary waits for a standby that is not there.
/// </summary>
public static class SyncStandbyFinding
{
    /// <summary>How the setting reads.</summary>
    public enum SettingKind
    {
        /// <summary>Empty: synchronous replication is off.</summary>
        Off,
        /// <summary>A form the parser knows, with <see cref="ParsedSetting.Required"/> standbys needed.</summary>
        Required,
        /// <summary>Text that is none of the documented forms. Never read as off.</summary>
        Unparseable,
    }

    /// <param name="Required">How many standbys must confirm a commit: <c>n</c> of <c>FIRST n</c> or <c>ANY n</c>, 1 for a bare list or <c>*</c>. 0 unless <paramref name="Kind"/> is Required.</param>
    /// <param name="Any">True for <c>ANY n</c> (quorum). False for <c>FIRST n</c>, the bare list and <c>*</c>.</param>
    public sealed record ParsedSetting(SettingKind Kind, int Required, bool Any);

    /// <summary>What the check concluded. Only <see cref="Fires"/> becomes a fact. The two not-stored statuses and <see cref="Unparseable"/> are answers of their own and never read as clear.</summary>
    public enum Status
    {
        Fires,
        Clear,
        Off,
        SettingNotStored,
        SampleNotStored,
        /// <summary>#12188: every row of the newest sample has a NULL <c>sync_state</c>, which is how a login without <c>pg_read_all_stats</c> sees <c>pg_stat_replication</c>. Nothing can be counted.</summary>
        SampleRedacted,
        Unparseable,
    }

    /// <param name="Connected">Rows whose <c>sync_state</c> reads sync or quorum.</param>
    /// <param name="Redacted">Rows whose <c>sync_state</c> is NULL (redacted): connected, with a sync state nobody can read. 0 unless the sample mixes redacted and readable rows.</param>
    public sealed record Verdict(Status Status, int Required, int? Connected, bool Any, string? Setting, int Redacted = 0)
    {
        /// <summary>The connected standbys the check can account for: the readable sync or quorum rows plus the redacted rows that might be.</summary>
        public int ConnectedOrUnknown => (Connected ?? 0) + Redacted;

        /// <summary>How many required standbys are not connected even if every redacted row were a sync standby. 0 unless the status is <see cref="Status.Fires"/>.</summary>
        public int Missing => Status == Status.Fires && Connected is not null ? Required - ConnectedOrUnknown : 0;
    }

    /* num_sync ( names ), optionally after FIRST or ANY. The names are not split by the pattern: they may be double-quoted and hold commas or parentheses. */
    private static readonly Regex s_numbered = new(
        @"^\s*(?:(?<mode>FIRST|ANY)\s+)?(?<n>\d+)\s*\((?<list>.*)\)\s*$",
        RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant);

    /// <summary>
    /// Reads <c>synchronous_standby_names</c>: <c>FIRST n (a, b)</c> and <c>n (a, b)</c> (the same), <c>ANY n (a, b)</c>, a bare list <c>a, b</c> (FIRST 1), <c>*</c> (FIRST 1
    /// of any standby) and the empty string (off). A name may be double-quoted. A count of 0, a missing name or an unbalanced quote is <see cref="SettingKind.Unparseable"/>.
    /// </summary>
    public static ParsedSetting Parse(string? setting)
    {
        if (string.IsNullOrWhiteSpace(setting))
            return new ParsedSetting(SettingKind.Off, 0, false);

        var numbered = s_numbered.Match(setting);
        if (numbered.Success)
        {
            if (!int.TryParse(numbered.Groups["n"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var n) || n < 1 || !ValidList(numbered.Groups["list"].Value))
                return new ParsedSetting(SettingKind.Unparseable, 0, false);
            var any = string.Equals(numbered.Groups["mode"].Value, "ANY", StringComparison.OrdinalIgnoreCase);
            return new ParsedSetting(SettingKind.Required, n, any);
        }

        /* No count: a bare list, which PostgreSQL reads as FIRST 1. */
        return ValidList(setting)
            ? new ParsedSetting(SettingKind.Required, 1, false)
            : new ParsedSetting(SettingKind.Unparseable, 0, false);
    }

    /// <summary>True when <paramref name="list"/> is one or more comma-separated names, each a bare word, <c>*</c> or a double-quoted string (<c>""</c> inside it is a quote).</summary>
    private static bool ValidList(string list)
    {
        var names = 0;
        var inQuote = false;
        var current = new System.Text.StringBuilder();
        for (var i = 0; i <= list.Length; i++)
        {
            var c = i < list.Length ? list[i] : ',';
            if (c == '"')
            {
                inQuote = !inQuote;
                current.Append(c);
            }
            else if (c == ',' && !inQuote)
            {
                if (current.ToString().Trim().Length == 0)
                    return false;
                names++;
                current.Clear();
            }
            else if (!inQuote && (c == '(' || c == ')'))
            {
                return false;
            }
            else
            {
                current.Append(c);
            }
        }

        return !inQuote && names > 0;
    }

    /// <summary>
    /// The verdict from the setting's stored text (<c>null</c> when no snapshot holds it) and the number of connected standbys whose <c>sync_state</c> is <c>sync</c> or
    /// <c>quorum</c> in the newest sample (<c>null</c> when no sample is stored). Order matters: a setting that is off needs no sample, and a missing sample is never read as zero.
    /// <paramref name="redactedRows"/> of the sample's <paramref name="sampleRows"/> have a NULL <c>sync_state</c> (a login without <c>pg_read_all_stats</c>): a sample of only those says
    /// nothing, and in a mixed sample they count as possibly in sync, so the verdict fires only when even they cannot make up the requirement.
    /// </summary>
    public static Verdict Decide(string? settingText, int? connectedSyncOrQuorum, int redactedRows = 0, int sampleRows = 0)
    {
        if (settingText is null)
            return new Verdict(Status.SettingNotStored, 0, connectedSyncOrQuorum, false, null);

        var parsed = Parse(settingText);
        if (parsed.Kind == SettingKind.Off)
            return new Verdict(Status.Off, 0, connectedSyncOrQuorum, false, settingText);
        if (parsed.Kind == SettingKind.Unparseable)
            return new Verdict(Status.Unparseable, 0, connectedSyncOrQuorum, false, settingText);
        if (connectedSyncOrQuorum is not { } connected)
            return new Verdict(Status.SampleNotStored, parsed.Required, null, parsed.Any, settingText);
        if (sampleRows > 0 && redactedRows >= sampleRows)
            return new Verdict(Status.SampleRedacted, parsed.Required, connected, parsed.Any, settingText, redactedRows);

        return new Verdict(connected + redactedRows < parsed.Required ? Status.Fires : Status.Clear, parsed.Required, connected, parsed.Any, settingText, redactedRows);
    }

    /// <summary>
    /// Whether a commit waits for a standby under this <c>synchronous_commit</c> value: <c>off</c> (and its spellings) and <c>local</c> do not, <c>on</c>, <c>remote_write</c>, <c>remote_apply</c> do.
    /// <c>null</c> for no value or text that is none of those, so the advice states nothing.
    /// </summary>
    public static bool? CommitsWait(string? synchronousCommit) => synchronousCommit?.Trim().ToLowerInvariant() switch
    {
        "off" or "false" or "no" or "0" or "local" => false,
        "on" or "true" or "yes" or "1" or "remote_write" or "remote_apply" => true,
        _ => null,
    };

    /// <summary>The fact for a verdict that fires, or <c>null</c> for every other status. Value = standbys missing.</summary>
    public static Fact? ToFact(Verdict verdict, int serverId)
    {
        ArgumentNullException.ThrowIfNull(verdict);
        if (verdict.Status != Status.Fires)
            return null;

        var text = verdict.Setting!.Trim();
        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.SyncStandbyMissing,
            Value = verdict.Missing,
            ServerId = serverId,
            ObjectName = text.Length > 200 ? text[..200] : text,
        };
        fact.Metadata[PgTargetAdvice.SyncRequiredKey] = verdict.Required;
        fact.Metadata[PgTargetAdvice.SyncConnectedKey] = verdict.ConnectedOrUnknown;
        return fact;
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>How old the newest <c>pg_replication_stats</c> sample (or collector run) may be, against the window's end, and still describe who is connected now.</summary>
    private static readonly TimeSpan s_syncSampleMaxAge = TimeSpan.FromMinutes(15);

    /// <summary>
    /// #12188: the runner stamps a sample's rows with the run's START and <c>collection_log</c> with the run's END (<c>DarlingObservability</c> writes <c>UtcNow</c> after the work),
    /// so a run's log row is always later than its own rows. A sample is the run's own when the log row is no more than the run's logged duration plus this slack after it. CHOSEN, not
    /// measured: the slack covers the clock reads either side of the logged work, and stays under the collector's shortest cadence so the previous run's sample is never taken for this one's.
    /// </summary>
    private static readonly TimeSpan s_syncRunSampleSlack = TimeSpan.FromSeconds(30);

    /// <summary>
    /// #12188: <c>PG_SYNC_STANDBY_MISSING</c>. Compares <c>synchronous_standby_names</c> of the newest config snapshot with the standbys the newest <c>pg_replication_stats</c>
    /// sample shows as sync or quorum. A sample with no rows is not stored, so a primary whose last standby left has no newer row: a later successful run of the collector in
    /// <c>collection_log</c> is then the witness that nobody is connected. With neither a sample nor a run in the last 15 minutes the connected count is not known, which the
    /// verdict reports as <see cref="SyncStandbyFinding.Status.SampleNotStored"/>, never as clear. Only a firing verdict becomes a fact.
    /// </summary>
    private async Task ReadSyncStandbyFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* A standby has no pg_stat_replication rows of its own, and a copied synchronous_standby_names (pg_basebackup carries it) would read as every standby missing. */
            if (await IsInRecoveryAsync(connection, context))
                return;

            var (anySnapshot, settings) = await ReadNamedSettingsAsync(connection, context, ["synchronous_standby_names", "synchronous_commit"]);
            /* A snapshot that lacks the setting is as unknown as no snapshot: the setting exists on every server that reports pg_settings. */
            var setting = anySnapshot && settings.TryGetValue("synchronous_standby_names", out var text) ? text ?? string.Empty : null;

            SyncSample? sample = null;
            if (setting is not null && SyncStandbyFinding.Parse(setting).Kind == SyncStandbyFinding.SettingKind.Required)
                sample = await ReadConnectedSyncStandbysAsync(connection, context);

            var verdict = SyncStandbyFinding.Decide(setting, sample?.Connected, sample?.Redacted ?? 0, sample?.Rows ?? 0);
            if (SyncStandbyFinding.ToFact(verdict, context.ServerId) is { } fact)
            {
                /* A snapshot without synchronous_commit leaves the key out and the advice states nothing about it. */
                if (settings.TryGetValue("synchronous_commit", out var commit) && SyncStandbyFinding.CommitsWait(commit) is { } waits)
                    fact.Metadata[PgTargetAdvice.SyncCommitsWaitKey] = waits ? 1 : 0;
                facts.Add(fact);
            }
            else if (verdict.Status == SyncStandbyFinding.Status.SampleRedacted)
            {
                /* #12188: the login sees pg_stat_replication with every column but pid blanked, so who is in sync cannot be read. Saying "missing" would be a guess. */
                _logger?.LogDebug(
                    "[PgTargetFactCollector] synchronous standby check on server {ServerId} ({ServerName}) says nothing: every pg_stat_replication row in the newest sample has a redacted sync_state. Grant the monitoring login pg_monitor or pg_read_all_stats to read it.",
                    context.ServerId, context.ServerName);
            }
            else if (verdict.Status is SyncStandbyFinding.Status.SettingNotStored or SyncStandbyFinding.Status.SampleNotStored or SyncStandbyFinding.Status.Unparseable)
            {
                _logger?.LogDebug(
                    "[PgTargetFactCollector] synchronous standby check on server {ServerId} ({ServerName}) could not judge: {Status}, so it says nothing, which is not the same as clear.",
                    context.ServerId, context.ServerName, verdict.Status);
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// True when the store knows the target is a standby: its registry role (<c>servers.is_in_recovery</c>, V366) says so, or, when no connect has reported the role,
    /// <c>pg_standby_stats</c> holds a row in the window (only a standby collects it).
    /// </summary>
    private async Task<bool> IsInRecoveryAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        using var cmd = new NpgsqlCommand(PgTargetInRecoverySql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));

        var answer = await cmd.ExecuteScalarAsync(context.CancellationToken);
        return answer is true;
    }

    /// <summary>#12188: whether server $1 is a standby: the registry's stored role when a connect reported one, else any <c>pg_standby_stats</c> row after $3 and at or before $2. One row, one boolean.</summary>
    public const string PgTargetInRecoverySql = @"
SELECT coalesce(
    (SELECT s.is_in_recovery FROM servers AS s WHERE s.server_id = $1),
    EXISTS (SELECT 1 FROM pg_standby_stats AS p WHERE p.server_id = $1 AND p.collection_time > $3 AND p.collection_time <= $2))";

    /// <summary>The newest sample's rows: how many are sync or quorum, how many have a NULL (redacted) <c>sync_state</c>, and how many there are.</summary>
    private sealed record SyncSample(int Connected, int Redacted, int Rows);

    /// <summary>The standbys in sync or quorum state at the newest sample, none when a successful run after it stored no rows, <c>null</c> when neither a sample nor a run is recent.</summary>
    private async Task<SyncSample?> ReadConnectedSyncStandbysAsync(NpgsqlConnection connection, AnalysisContext context)
    {
        using var cmd = new NpgsqlCommand(PgTargetSyncConnectedSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd - s_syncSampleMaxAge));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
            return null;

        var count = reader.IsDBNull(0) ? 0 : (int)reader.GetInt64(0);
        var redacted = reader.IsDBNull(4) ? 0 : (int)reader.GetInt64(4);
        var rows = reader.IsDBNull(5) ? 0 : (int)reader.GetInt64(5);
        DateTime? sampleTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
        DateTime? lastRun = reader.IsDBNull(2) ? null : reader.GetDateTime(2);

        var runDuration = reader.IsDBNull(3) ? TimeSpan.Zero : TimeSpan.FromMilliseconds(Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture));

        /* The newest run produced the sample when its log time is within its own duration (and the slack) of the sample's time. A later run with no sample of its own stored no rows. */
        if (sampleTime is { } sample && (lastRun is not { } run || run - sample <= runDuration + s_syncRunSampleSlack))
            return new SyncSample(count, redacted, rows);
        return lastRun is not null ? new SyncSample(0, 0, 0) : null;
    }

    /// <summary>
    /// #12188: for server $1 at or before $2 and after $3, the rows of the newest <c>pg_replication_stats</c> sample whose <c>sync_state</c> is sync or quorum (column 0), that
    /// sample's time (1), the time of the newest SUCCESS run of the collector (2), its duration (3), and the rows of that sample with a NULL <c>sync_state</c> (4) and in all (5). One row.
    /// </summary>
    public const string PgTargetSyncConnectedSql = @"
WITH newest AS (
    SELECT MAX(collection_time) AS sample_time
    FROM pg_replication_stats
    WHERE server_id = $1
    AND   collection_time > $3
    AND   collection_time <= $2
)
SELECT
    (SELECT count(*) FILTER (WHERE r.sync_state IN ('sync', 'quorum'))
     FROM pg_replication_stats AS r
     WHERE r.server_id = $1
     AND   r.collection_time > $3
     AND   r.collection_time = newest.sample_time) AS connected,
    newest.sample_time,
    last_run.collection_time AS last_run,
    last_run.duration_ms,
    (SELECT count(*) FILTER (WHERE r.sync_state IS NULL)
     FROM pg_replication_stats AS r
     WHERE r.server_id = $1
     AND   r.collection_time > $3
     AND   r.collection_time = newest.sample_time) AS redacted,
    (SELECT count(*)
     FROM pg_replication_stats AS r
     WHERE r.server_id = $1
     AND   r.collection_time > $3
     AND   r.collection_time = newest.sample_time) AS sample_rows
FROM newest
LEFT JOIN LATERAL (
    SELECT l.collection_time, l.duration_ms
    FROM collection_log AS l
    WHERE l.server_id = $1
    AND   l.collection_time > $3
    AND   l.collection_time <= $2
    AND   l.collector_name = 'pg_replication_stats'
    AND   l.status = 'SUCCESS'
    ORDER BY l.collection_time DESC
    LIMIT 1) AS last_run ON true";
}
