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
using System.Linq;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// One row of <c>audit_config</c>'s PostgreSQL projection (#3691). Separate from <see cref="ConfigRecommendation"/> so the SQL Server
/// arm's payload stays byte-identical.
/// </summary>
internal record PgConfigRecommendation(
    string Setting,
    string FactKey,
    string CurrentValue,
    string Status,
    string Recommendation,
    double? ThresholdLineage,
    string? ObjectName,
    string? SuggestedValue = null)
{
    /// <summary>The status as the Viewer grid shows it. <see cref="Status"/> is the reply's value.</summary>
    public string StatusText => Status == "not_applicable" ? "not applicable" : Status;

    /* The Viewer grid's color, the web's statusToSev: not_applicable is neutral. */
    public PerformanceMonitor.Common.HealthSeverity Severity => Status switch
    {
        "ok" => PerformanceMonitor.Common.HealthSeverity.Healthy,
        "warning" or "review" => PerformanceMonitor.Common.HealthSeverity.Warning,
        _ => PerformanceMonitor.Common.HealthSeverity.Unknown,
    };

    /// <summary>The serialized row. <c>object_name</c> is OMITTED, not null, for the server-level settings:
    /// a null table name on a <c>shared_buffers</c> row invites a reader to wonder which table it meant, and
    /// the two arms below are the whole reason this is a record with a payload method rather than an
    /// anonymous type in the tool body.</summary>
    public object ToPayload() => ObjectName is null
        ? new
        {
            setting = Setting,
            fact_key = FactKey,
            current_value = CurrentValue,
            suggested_value = SuggestedValue,
            status = Status,
            recommendation = Recommendation,
            threshold_lineage = ThresholdLineage
        }
        : new
        {
            setting = Setting,
            fact_key = FactKey,
            current_value = CurrentValue,
            suggested_value = SuggestedValue,
            status = Status,
            recommendation = Recommendation,
            threshold_lineage = ThresholdLineage,
            object_name = ObjectName
        };
}

/// <summary>The rows of the PostgreSQL configuration audit: <c>audit_config</c> and the Viewer's grid read them.</summary>
internal static class PgConfigAuditRows
{
    /// <summary>One row per <c>CONFIG_PG_*</c> fact. The facts must arrive scored: the status reads their severity.</summary>
    public static List<PgConfigRecommendation> Build(IReadOnlyList<Fact> facts, bool isAurora)
    {
        var factsByKey = facts.ToFactLookup();
        var suggestions = PgConfigSizing.Suggest(factsByKey);
        var pressure = factsByKey.GetValueOrDefault(PgTargetFactKeys.CheckpointPressure);

        /* By KEY prefix, not source: the CONFIG_PG_* family lives on three sources. A list, because the per-table
           autovacuum check repeats its key. */
        return facts
            .Where(f => f.Key.StartsWith(PgTargetFactKeys.ConfigPrefix, StringComparison.Ordinal))
            .OrderBy(f => f.Key, StringComparer.Ordinal)
            .ThenBy(f => f.ObjectName, StringComparer.Ordinal)
            .Select(fact =>
            {
                /* #13465: no value to judge, so no grade. */
                if (fact.Key == PgTargetFactKeys.ConfigHiddenByLogin)
                {
                    return new PgConfigRecommendation(
                        fact.ObjectName ?? fact.Key, fact.Key, "unknown", "unknown", PgConfigAuditText.HiddenByLogin(fact), null, null);
                }

                var advice = FactAdvice.Compose(fact.Key, factsByKey);

                /* The collector stamps not_applicable on Aurora. The checkpoint_timeout arm keeps the guarantee here (#3868). */
                var notApplicable = fact.Metadata.GetValueOrDefault("not_applicable") > 0
                    || (isAurora && fact.Key == PgTargetFactKeys.ConfigCheckpointTimeout);

                var settingName = PgTargetFactKeys.ConfigPgSettingName(fact.Key) ?? fact.Key;
                var currentValue = FormatConfigPgValue(fact);
                var suggestion = notApplicable ? null : suggestions.GetValueOrDefault(fact.Key);
                var suggested = suggestion?.Text;
                /* Out of range with no value: the sentence says what blocks the change. */
                var hasSuggestion = suggested is not null || suggestion?.OutOfRange == true;
                /* The shipped default scores above 0. It needs no review when it holds the measured WAL (#13287). */
                var walFits = fact.Key == PgTargetFactKeys.ConfigMaxWalSize && pressure?.Severity == 0
                    && PgConfigSizing.MaxWalSizeHoldsMeasuredWal(fact, pressure) == true;

                return new PgConfigRecommendation(
                    Setting: settingName,
                    FactKey: fact.Key,
                    CurrentValue: currentValue,
                    Status: notApplicable ? "not_applicable"
                        : fact.Severity >= 0.5 ? "warning"
                        : walFits ? "ok"
                        : fact.Severity > 0 || hasSuggestion ? "review"
                        : "ok",
                    /* #7447: a severity 0 row with no suggestion states the setting and value only. #13183: some settings on Aurora have their own sentence. */
                    Recommendation: PgConfigAuditText.AuroraSentence(fact.Key, isAurora, notApplicable)
                        ?? PgConfigAuditText.Compose(fact, settingName, currentValue, advice, notApplicable, hasSuggestion),
                    /* The fact's own stamp: 0 = chosen bar, 1 = measured. Absent is normal for config facts (the bar is
                       PostgreSQL's default). */
                    ThresholdLineage: fact.Metadata.TryGetValue("threshold_lineage", out var lineage) ? lineage : null,
                    ObjectName: fact.ObjectName,
                    SuggestedValue: suggested);
            })
            .ToList();
    }

    /// <summary>
    /// A <c>CONFIG_PG_*</c> value with its unit, keyed off the FACT KEY: a magnitude heuristic would call a 1 GB <c>work_mem</c> a boolean.
    /// <para>Two inversions. <c>CONFIG_PG_AUTOVACUUM_OFF</c> is a FINDING flag, so 1 means <c>autovacuum</c> is <c>off</c>.
    /// <c>CONFIG_PG_AUTOVACUUM_DISABLED</c>'s value is the table's backlog RATIO, not its reloption,
    /// so the row states <c>off</c> and the ratio stays in the advice.</para>
    /// <para>Renders the same shapes as <c>PgTargetAdvice</c>'s private <c>Knob*</c> formatters, so a value reads alike in both.</para>
    /// </summary>
    private static string FormatConfigPgValue(Fact fact) => fact.Key switch
    {
        /* Megabyte-valued facts: the collector divides bytes down to MB (ToMb) before scoring. */
        PgTargetFactKeys.ConfigSharedBuffers
            or PgTargetFactKeys.ConfigMaxWalSize
            or PgTargetFactKeys.ConfigEffectiveCacheSize
            or PgTargetFactKeys.ConfigWorkMem
            or PgTargetFactKeys.ConfigMaintWorkMem
            => FormatConfigPgMb(fact.Value),

        /* Seconds, as the collector stores checkpoint_timeout (ms / 1000). */
        PgTargetFactKeys.ConfigCheckpointTimeout => FormatConfigPgSeconds(fact.Value),

        /* Booleans, as the setting spells itself. */
        PgTargetFactKeys.ConfigTrackIoTiming
            or PgTargetFactKeys.ConfigWalCompression
            => fact.Value > 0 ? "on" : "off",

        /* The two inversions from the summary above. */
        PgTargetFactKeys.ConfigAutovacuumOff => fact.Value > 0 ? "off" : "on",
        PgTargetFactKeys.ConfigAutovacuumDisabled => "off",

        /* Counts. */
        PgTargetFactKeys.ConfigMaxConnections
            or PgTargetFactKeys.ConfigSuperuserReserved
            or PgTargetFactKeys.ConfigReservedConnections
            => fact.Value.ToString("#,0", CultureInfo.InvariantCulture),

        /* Presence, not a value: the extension is either in shared_preload_libraries or it is not. */
        PgTargetFactKeys.ConfigStatStatementsMissing
            => fact.Value > 0 ? "not loaded" : "loaded",

        /* The evicting hours out of the last six. */
        PgTargetFactKeys.ConfigStatStatementsEviction
            => fact.Value.ToString("0", CultureInfo.InvariantCulture) + " of " + EvictionFinding.WindowHours + " hours",

        /* #12094: how many settings wait for a restart. */
        PgTargetFactKeys.PendingRestart
            => fact.Value.ToString("#,0", CultureInfo.InvariantCulture) + (fact.Value == 1 ? " setting" : " settings"),

        /* #12191: the fact's value is shared_buffers, and it exists only when huge_pages_status is off. */
        PgTargetFactKeys.ConfigHugePages
            => "off (shared_buffers " + FormatConfigPgMb(fact.Value) + ")",

        /* A ratio of the graded worst case (observed or configured) to the host's physical memory — stated as what it divides, so
           1.4 cannot be read as 1.4 GB. */
        PgTargetFactKeys.ConfigMemoryOvercommit
            => HostMemoryRatio(fact.Value),

        /* Planner cost ratios and anything else this build has not classified: one decimal, no unit to
           invent. random_page_cost 4.0 is the shipped default and reads as the planner writes it. */
        _ => fact.Value.ToString("0.0", CultureInfo.InvariantCulture),
    };

    internal static string HostMemoryRatio(double ratio) => ratio.ToString("0.0", CultureInfo.InvariantCulture) + "\u00d7 host memory";

    /// <summary>Megabytes as an operator would write them: whole GB when whole, else MB — the shape
    /// <c>PgTargetAdvice</c>'s <c>KnobMb</c> renders inside an advice sentence, so one value does not read two
    /// ways across the two surfaces.</summary>
    private static string FormatConfigPgMb(double mb)
    {
        if (mb >= 1024 && mb % 1024 == 0)
            return (mb / 1024).ToString("0", CultureInfo.InvariantCulture) + " GB";
        if (mb >= 1024)
            return (mb / 1024).ToString("0.#", CultureInfo.InvariantCulture) + " GB";
        if (mb >= 1 || mb == 0)
            return mb.ToString("0.#", CultureInfo.InvariantCulture) + " MB";
        return (mb * 1024).ToString("0.#", CultureInfo.InvariantCulture) + " kB";
    }

    /// <summary>Seconds in the unit the operator set them in: hours or minutes when whole, else seconds
    /// (<c>KnobSeconds</c>'s shape, for the same reason).</summary>
    private static string FormatConfigPgSeconds(double seconds)
    {
        if (seconds >= 3600 && seconds % 3600 == 0) return (seconds / 3600).ToString("0", CultureInfo.InvariantCulture) + " h";
        if (seconds >= 60 && seconds % 60 == 0) return (seconds / 60).ToString("0", CultureInfo.InvariantCulture) + " min";
        return seconds.ToString("0.#", CultureInfo.InvariantCulture) + " s";
    }
}
