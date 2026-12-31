/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// Durability settings and <c>data_checksums</c> (#12130) from the latest <c>pg_server_config</c> snapshot, joined to the
    /// registry for engine kind. <c>$1</c> server_id, <c>$2</c> window end, <c>$3</c> lower bound from <see cref="ConfigSnapshotLowerBounds"/> (#3928).
    /// A separate read from the config family so tuning cannot reach <c>pg_posture</c>. The latest snapshot at or before the window end: the
    /// collector is hourly. The age rides on the fact as <c>snapshot_age_minutes</c>. The <c>client</c>, <c>session</c>,
    /// <c>override</c> source exclusion drops the collector's own session settings.
    /// The registry join is the one non-collector table an analysis read may name (<c>PgTargetFactCollectorTests</c>). It is
    /// here because the metadata fact needs a known major, and an Aurora row with a NULL major would grade as stock, reading
    /// platform-managed <c>fsync</c> as a choice.
    /// </summary>
    public const string PgTargetPostureSql = """
        SELECT
            c.name,
            c.setting,
            c.context,
            coalesce(c.source, 'default'),
            coalesce(c.pending_restart, false),
            c.collection_time,
            s.engine_kind
        FROM pg_server_config AS c
        JOIN servers AS s
          ON s.server_id = c.server_id
        WHERE c.server_id = $1
        AND   c.collection_time >= $3
        AND   c.collection_time = (
                  SELECT MAX(collection_time)
                  FROM pg_server_config
                  WHERE server_id = $1
                  AND   collection_time >= $3
                  AND   collection_time <= $2)
        AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
        /* V138 (#3691): server-wide rows only. pg_server_config now also holds the per-database and
           per-role overrides, which repeat a setting's NAME under a different scope, and a posture fact is
           emitted per setting NAME - an override row would emit a second fact for the same setting or
           shadow the server-wide one. All four of these are postmaster, sighup or internal-context settings that
           cannot legally be set per database or per role, so in practice the overrides never carry them;
           the filter is spelled anyway because a read whose correctness depends on which settings happen
           to be overridable is a read nobody can check. The inner MAX(collection_time) is per SERVER. */
        AND   c.database_name IS NULL
        AND   c.role_name IS NULL
        /* #12642: an older snapshot also holds ALTER ROLE ALL SET as a second server-wide row, source 'database' with no vartype. */
        AND   NOT (coalesce(c.source, '') = 'database' AND c.vartype IS NULL)
        AND   c.name IN ('fsync', 'full_page_writes', 'synchronous_commit', 'data_checksums')
        """;

    /// <summary>
    /// Posture settings as <see cref="PgTargetSources.PostureSource"/> facts, one per setting, on or off, from
    /// <see cref="PgTargetPostureSql"/>. <c>Value</c> is 1 when <c>off</c> (only <c>off</c> gives up local durability for
    /// <c>synchronous_commit</c>). <c>managed_by_platform</c> is 1 for every setting except <c>synchronous_commit</c> on
    /// Aurora and AlloyDB, and the scorer grades it 0. <c>requires_restart</c> is context <c>postmaster</c>, <c>session_settable</c> is <c>user</c>,
    /// <c>superuser</c> or <c>backend</c>. <c>is_default</c> is <c>source = 'default'</c> (#7409). Age is against the window
    /// end. No row, no fact (#3541).
    /// </summary>
    private async partial Task CollectPostureFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* #3928: the day first, and every retained snapshot only when that found nothing. */
            foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
            {
                using var cmd = new NpgsqlCommand(PgTargetPostureSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                cmd.Parameters.AddWithValue(lowerBound);

                var found = false;
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    found = true;
                    var name = reader.GetString(0);
                    var setting = reader.IsDBNull(1) ? null : reader.GetString(1);
                    var settingContext = reader.IsDBNull(2) ? null : reader.GetString(2);
                    var source = reader.GetString(3);
                    var pendingRestart = reader.GetBoolean(4);
                    var collectedAt = reader.GetDateTime(5);
                    var engineKind = reader.IsDBNull(6) ? null : reader.GetString(6);

                    var key = PostureKeyFor(name);
                    if (key is null) continue;
                    if (HiddenByLogin(context, name, source) is { } hiddenFact)
                    {
                        facts.Add(hiddenFact);
                        continue;
                    }

                    var isAurora = MonitoredEngineKind.IsAurora(engineKind);
                    var isAlloyDb = MonitoredEngineKind.IsAlloyDb(engineKind);
                    var managedByPlatform = (isAurora || isAlloyDb) && key != PgTargetFactKeys.PostureSynchronousCommit;

                    facts.Add(new Fact
                    {
                        Source = PgTargetSources.PostureSource,
                        Key = key,
                        Value = IsOff(setting) ? 1 : 0,
                        ServerId = context.ServerId,
                        Metadata =
                        {
                            ["managed_by_platform"] = managedByPlatform ? 1 : 0,
                            ["is_aurora"] = isAurora ? 1 : 0,
                            [PgTargetScorer.IsAlloyDbKey] = isAlloyDb ? 1 : 0,
                            ["requires_restart"] = string.Equals(settingContext, "postmaster", StringComparison.Ordinal) ? 1 : 0,
                            ["session_settable"] = settingContext is "user" or "superuser" or "backend" ? 1 : 0,
                            ["pending_restart"] = pendingRestart ? 1 : 0,
                            ["is_default"] = string.Equals(source, "default", StringComparison.Ordinal) ? 1 : 0,
                            ["snapshot_age_minutes"] = Math.Max(0, (context.TimeRangeEnd - collectedAt).TotalMinutes),
                        },
                    });
                }

                if (found) break;
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_server_config arrived in V102 — a pre-migration store raises 42P01 here, which the reporter
               classifies quiet. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The setting name → posture key map, closed over the four names the SQL selects; a name the SQL
    /// grew that this map did not is dropped rather than emitted under a guessed key.</summary>
    private static string? PostureKeyFor(string settingName) => settingName switch
    {
        "fsync" => PgTargetFactKeys.PostureFsync,
        "full_page_writes" => PgTargetFactKeys.PostureFullPageWrites,
        "synchronous_commit" => PgTargetFactKeys.PostureSynchronousCommit,
        "data_checksums" => PgTargetFactKeys.PostureDataChecksums,
        _ => null,
    };

    /// <summary><c>pg_settings.setting</c> renders every bool as <c>on</c> / <c>off</c> and
    /// <c>synchronous_commit</c> as one of its five enum tokens; <c>off</c> is the one token that means the same
    /// thing for all three. Trimmed and case-folded because the stored text is whatever the collector read.</summary>
    private static bool IsOff(string? setting) =>
        setting is not null && string.Equals(setting.Trim(), "off", StringComparison.OrdinalIgnoreCase);
}
