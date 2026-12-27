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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The settings the <c>CONFIG_PG_*</c> facts are cut from. <c>$1</c> server_id, <c>$2</c> window end, <c>$3</c> lower bound
    /// from <see cref="ConfigSnapshotLowerBounds"/> (#3928). <c>reserved_connections</c> is PostgreSQL 16+, so the ceiling
    /// subtracts 0 without it.
    /// <para>Shaped like <c>DarlingPgServerConfigReader.CurrentConfigSql</c>, but anchored at or before <c>$2</c> for historical
    /// windows, with a closed name list. The <c>source</c> exclusions describe the collector's own session, and a parse pin
    /// needs them inline. <c>is_default</c> here is <c>source = 'default'</c>, unlike the reader's since #7409.</para>
    /// </summary>
    public const string PgTargetConfigSnapshotSql = @"
SELECT
    c.name,
    c.setting,
    c.unit,
    c.boot_val,
    (coalesce(c.source, 'default') = 'default') AS is_default,
    coalesce(c.pending_restart, false) AS pending_restart,
    c.collection_time,
    c.source
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
/* V138 (#3691): the SERVER-WIDE population only. pg_server_config now also holds the per-database and
   per-role overrides out of pg_db_role_setting, which repeat a setting's NAME under a different scope -
   and the C# below loads these rows into a dictionary keyed by name, so an override row would either
   shadow the server-wide value or throw on the duplicate key. The CONFIG_PG_* facts stay server-wide in
   this lane by ruling: a per-database fact family needs a database dimension on the fact and an answer to
   ""which database's work_mem is the server's work_mem"", which is a later brief. Only the OUTER select
   needs this - the MAX(collection_time) subquery above is per SERVER, not per name, so an override row
   cannot move the anchor. */
AND   c.database_name IS NULL
AND   c.role_name IS NULL
/* #12642: an older snapshot also holds ALTER ROLE ALL SET as a second server-wide row, source 'database' with no vartype. */
AND   NOT (coalesce(c.source, '') = 'database' AND c.vartype IS NULL)
AND   c.name IN (
          'shared_buffers', 'max_wal_size', 'min_wal_size', 'effective_cache_size', 'random_page_cost',
          'track_io_timing', 'checkpoint_timeout', 'checkpoint_completion_target', 'wal_compression',
          'bgwriter_delay', 'bgwriter_lru_maxpages',
          'max_connections', 'superuser_reserved_connections', 'reserved_connections',
          'work_mem', 'maintenance_work_mem', 'autovacuum_work_mem', 'autovacuum',
          'huge_pages_status', 'shared_memory_size_in_huge_pages')";

    /// <summary>
    /// #3928: the lower bounds for every <c>pg_server_config</c> snapshot read: this family's four and
    /// <c>PgTargetBaselineProvider.PgTargetClockSql</c>. First one <see cref="AnalysisContext.LatestValueLookback"/> before the
    /// window end, bound on both the <c>MAX</c> anchor and the outer scan so TimescaleDB plans only those chunks.
    /// <para>Then <see cref="DateTime.MinValue"/> (<c>-infinity</c>), only when the first finds nothing, for a config collector
    /// dark over a day. A flat day, not the cadence: one snapshot per server has no stale series to drop.</para>
    /// </summary>
    internal static DateTime[] ConfigSnapshotLowerBounds(DateTime windowEnd) =>
        [AsNaive(windowEnd - AnalysisContext.LatestValueLookback), DateTime.MinValue];

    /// <summary>One <c>pg_settings</c> row as the snapshot stores it: raw text plus its unit.</summary>
    private readonly record struct PgConfigSetting(string? Setting, string? Unit, string? BootVal, bool IsDefault, bool PendingRestart);

    /// <summary>
    /// The latest snapshot to <c>CONFIG_PG_*</c> facts. <see cref="Fact.Value"/> is in a display unit and the metadata carries the
    /// normalised figure (<see cref="PgSettingValue"/>), <c>is_default</c> and <c>pending_restart</c>.
    /// <para>Some facts score 0.4 when bad, others are context (base 0) that advice and the connection ceiling read. The
    /// buffer and write collectors that run later read bgwriter and WAL knobs off the fact list, so this runs first.</para>
    /// <para>A setting that does not normalise emits no fact, never a zero. No snapshot emits nothing.</para>
    /// </summary>
    private async partial Task CollectConfigFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var settings = new Dictionary<string, PgConfigSetting>(StringComparer.Ordinal);
            DateTime? snapshotTime = null;

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* #3928: the day first, and every retained snapshot only when that found nothing. */
            foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
            {
                using var cmd = new NpgsqlCommand(PgTargetConfigSnapshotSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                cmd.Parameters.AddWithValue(lowerBound);

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    if (reader.IsDBNull(0)) continue;
                    var name = reader.GetString(0);
                    snapshotTime ??= reader.IsDBNull(6) ? null : reader.GetDateTime(6);
                    if (HiddenByLogin(context, name, reader.IsDBNull(7) ? null : reader.GetString(7)) is { } hiddenFact)
                    {
                        facts.Add(hiddenFact);
                        continue;
                    }

                    settings[name] = new PgConfigSetting(
                        Setting: reader.IsDBNull(1) ? null : reader.GetString(1),
                        Unit: reader.IsDBNull(2) ? null : reader.GetString(2),
                        BootVal: reader.IsDBNull(3) ? null : reader.GetString(3),
                        IsDefault: !reader.IsDBNull(4) && reader.GetBoolean(4),
                        PendingRestart: !reader.IsDBNull(5) && reader.GetBoolean(5));
                }

                if (snapshotTime is not null) break;
            }

            if (settings.Count == 0 || snapshotTime is null) return;

            var snapshotAgeSeconds = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(snapshotTime.Value)).TotalSeconds);

            /* ── Knob 1: shared_buffers, with the bgwriter knobs the buffer composite reads beside it. ── */
            if (TryBytes(settings, "shared_buffers", out var sharedBuffers, out var sharedBuffersRow))
            {
                var fact = ConfigFact(context, PgTargetFactKeys.ConfigSharedBuffers, ToMb(sharedBuffers), sharedBuffersRow, snapshotAgeSeconds);
                fact.Metadata["bytes"] = sharedBuffers;
                if (TryBytes(settings, "effective_cache_size", out var ecsForRatio, out _))
                    fact.Metadata["effective_cache_size_bytes"] = ecsForRatio;
                if (TryMs(settings, "bgwriter_delay", out var bgwriterDelayMs))
                    fact.Metadata["bgwriter_delay_ms"] = bgwriterDelayMs;
                if (TryNumber(settings, "bgwriter_lru_maxpages", out var lruMaxPages))
                    fact.Metadata["bgwriter_lru_maxpages"] = lruMaxPages;

                /* #8322: on aurora-postgres the parameter group sets shared_buffers, by default with a formula over the
                   instance class's memory, and Serverless moves it with the capacity, so a value at the initdb figure is not
                   "nobody sized this". The fact is still
                   emitted (the buffer composite reads bytes and the bgwriter knobs off it) but stamped not_applicable, the
                   stamp max_wal_size takes below for the same engine, and PgTargetScorer.Config.cs scores it 0 off the flag
                   so no advisory card roots and no co-fire can lift it. Engine off the registry fact emitted before this
                   method (emission order: Metadata before Config), through MonitoredEngineKind — never a column's presence
                   (#2530). */
                var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
                if (registry is not null && registry.Metadata.GetValueOrDefault("is_aurora") > 0)
                {
                    fact.Metadata["not_applicable"] = 1;
                    fact.Metadata["not_applicable_on_aurora"] = 1;
                }
                facts.Add(fact);
            }

            /* ── #12191: huge pages off beside a large shared_buffers. huge_pages_status is a PostgreSQL 17 setting, so a
               snapshot from an older server has no row and the fact is not emitted. An Aurora target is skipped by the
               registry flag (the parameter group owns the setting there, the same flag the knobs above read), and
               'unknown' is the server's own word for "not reported yet", which is no claim either way. #12205: no stored value names the
               target's operating system (shared_memory_size_in_huge_pages reads -1 on every non-Linux host, Windows included), so a macOS or
               BSD target still emits the fact and the advice says huge pages need Linux or Windows. ── */
            if (settings.TryGetValue("huge_pages_status", out var hugePagesStatus)
                && string.Equals(hugePagesStatus.Setting?.Trim(), "off", StringComparison.OrdinalIgnoreCase)
                && TryBytes(settings, "shared_buffers", out var hugePagesBuffers, out _)
                && ToMb(hugePagesBuffers) >= PgTargetScorer.HugePagesMinSharedBuffersMb
                && !(facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion) is { } hugePagesRegistry
                     && hugePagesRegistry.Metadata.GetValueOrDefault("is_aurora") > 0))
            {
                var fact = ConfigFact(context, PgTargetFactKeys.ConfigHugePages, ToMb(hugePagesBuffers), hugePagesStatus, snapshotAgeSeconds);
                fact.Metadata["bytes"] = hugePagesBuffers;
                /* PostgreSQL 15 and later: the huge pages the server's shared memory needs, the figure vm.nr_hugepages is sized from. */
                if (TryNumber(settings, "shared_memory_size_in_huge_pages", out var hugePagesNeeded) && hugePagesNeeded > 0)
                    fact.Metadata["huge_pages_needed"] = hugePagesNeeded;
                facts.Add(fact);
            }

            /* ── Knob 2: max_wal_size, with the checkpoint rhythm the write chain reads beside it. ── */
            if (TryBytes(settings, "max_wal_size", out var maxWalSize, out var maxWalRow))
            {
                var fact = ConfigFact(context, PgTargetFactKeys.ConfigMaxWalSize, ToMb(maxWalSize), maxWalRow, snapshotAgeSeconds);
                fact.Metadata["bytes"] = maxWalSize;
                if (TryBytes(settings, "min_wal_size", out var minWalSize, out _))
                    fact.Metadata["min_wal_size_bytes"] = minWalSize;
                if (TryMs(settings, "checkpoint_timeout", out var checkpointTimeoutMs))
                    fact.Metadata["checkpoint_timeout_s"] = checkpointTimeoutMs / 1000.0;
                if (TryNumber(settings, "checkpoint_completion_target", out var completionTarget))
                    fact.Metadata["checkpoint_completion_target"] = completionTarget;

                /* Lane 15 (#3691 calibration §A4): on aurora-postgres max_wal_size governs nothing — Aurora storage
                   owns checkpointing and the checkpointer counters are synthetic (sixty timed an hour, requested
                   share 0, on all fifty measured clusters) — so "at the shipped default" is not a convention
                   finding there; it is the parameter group's value for a knob the engine does not consult. The
                   fact is still emitted (the write partial reads checkpoint_timeout_s and bytes off it, and the
                   value is true) but stamped not_applicable, and PgTargetScorer.Config.cs scores it 0 off the flag
                   so no advisory card roots and no co-fire can lift it. Engine off the registry fact emitted just
                   before this method (emission order: Metadata before Config), through MonitoredEngineKind — never
                   a column's presence (#2530). */
                var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
                if (registry is not null && registry.Metadata.GetValueOrDefault("is_aurora") > 0)
                {
                    fact.Metadata["not_applicable"] = 1;
                    fact.Metadata["not_applicable_on_aurora"] = 1;
                }
                facts.Add(fact);
            }

            /* ── Convention checks the same snapshot yields for free (D5: advisory band only, never amplified). ── */
            if (TryBytes(settings, "effective_cache_size", out var effectiveCacheSize, out var ecsRow))
            {
                var fact = ConfigFact(context, PgTargetFactKeys.ConfigEffectiveCacheSize, ToMb(effectiveCacheSize), ecsRow, snapshotAgeSeconds);
                fact.Metadata["bytes"] = effectiveCacheSize;
                facts.Add(fact);
            }

            if (TryNumber(settings, "random_page_cost", out var randomPageCost, out var rpcRow))
                facts.Add(ConfigFact(context, PgTargetFactKeys.ConfigRandomPageCost, randomPageCost, rpcRow, snapshotAgeSeconds));

            if (TryBool(settings, "track_io_timing", out var trackIoTiming, out var tioRow))
                facts.Add(ConfigFact(context, PgTargetFactKeys.ConfigTrackIoTiming, trackIoTiming ? 1 : 0, tioRow, snapshotAgeSeconds));

            /* ── Write-chain context (base 0): stated in the checkpoint-pressure advice, never a root. ── */
            if (TryMs(settings, "checkpoint_timeout", out var checkpointTimeout, out var ctRow))
            {
                var fact = ConfigFact(context, PgTargetFactKeys.ConfigCheckpointTimeout, checkpointTimeout / 1000.0, ctRow, snapshotAgeSeconds);

                /* #3868: the same stamp max_wal_size takes above, for the same reason and off the same flag.
                   checkpoint_timeout is base 0 here, so nothing was grading it — but the composed advice tells
                   an operator to tune it WITH max_wal_size, and on aurora-postgres that is a knob the storage
                   layer ignores (lane 15 / #3691 §A4: sixty timed "checkpoints" an hour, requested share 0, on
                   all fifty measured clusters). audit_config already rendered the pair not_applicable through an
                   engine-side arm (#3867, rider 1 of Erik's ruling); this is the fact saying it too, so
                   get_analysis_facts and every other reader agree with the tool. The value is still emitted —
                   the write partial reads it off max_wal_size's
                   metadata. Engine off the registry fact emitted before this method, through
                   MonitoredEngineKind — never a column's presence (#2530). */
                var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
                if (registry is not null && registry.Metadata.GetValueOrDefault("is_aurora") > 0)
                {
                    fact.Metadata["not_applicable"] = 1;
                    fact.Metadata["not_applicable_on_aurora"] = 1;
                }
                facts.Add(fact);
            }

            if (settings.TryGetValue("wal_compression", out var walCompression) && walCompression.Setting is not null)
            {
                /* PostgreSQL 15 turned the boolean into an enum (off / pglz / lz4 / zstd; 'on' still means pglz).
                   Anything that is not off is on — the fact says whether full-page images are compressed, not
                   with which codec. */
                var on = PgSettingValue.ToBool(walCompression.Setting) ?? !string.Equals(walCompression.Setting.Trim(), "off", StringComparison.OrdinalIgnoreCase);
                facts.Add(ConfigFact(context, PgTargetFactKeys.ConfigWalCompression, on ? 1 : 0, walCompression, snapshotAgeSeconds));
            }

            /* ── Lane 3's ceiling (base 0 here; read at score time by the saturation fact). ── */
            if (TryNumber(settings, "max_connections", out var maxConnections, out var mcRow))
                facts.Add(ConfigFact(context, PgTargetFactKeys.ConfigMaxConnections, maxConnections, mcRow, snapshotAgeSeconds));

            if (TryNumber(settings, "superuser_reserved_connections", out var reserved, out var srRow))
                facts.Add(ConfigFact(context, PgTargetFactKeys.ConfigSuperuserReserved, reserved, srRow, snapshotAgeSeconds));

            /* PostgreSQL 16+ only (pg_use_reserved_connections); a pre-16 snapshot has no such row and the fact is
               simply not emitted — the ceiling treats absence as 0, which is also the 16+ default. */
            if (TryNumber(settings, "reserved_connections", out var reservedForRole, out var rcRow))
                facts.Add(ConfigFact(context, PgTargetFactKeys.ConfigReservedConnections, reservedForRole, rcRow, snapshotAgeSeconds));

            /* ── Lanes 6 and 4 score these; emitted here because the read already has them. ── */
            if (TryBytes(settings, "work_mem", out var workMem, out var wmRow))
            {
                var fact = ConfigFact(context, PgTargetFactKeys.ConfigWorkMem, ToMb(workMem), wmRow, snapshotAgeSeconds);
                fact.Metadata["bytes"] = workMem;
                facts.Add(fact);
            }

            if (TryBytes(settings, "maintenance_work_mem", out var maintWorkMem, out var mwmRow))
            {
                var fact = ConfigFact(context, PgTargetFactKeys.ConfigMaintWorkMem, ToMb(maintWorkMem), mwmRow, snapshotAgeSeconds);
                fact.Metadata["bytes"] = maintWorkMem;
                /* autovacuum_work_mem = -1 means "use maintenance_work_mem", and ToBytes keeps the -1. */
                fact.Metadata[PgTargetScorer.MaintWorkMemAutovacuumBytesKey] =
                    TryBytes(settings, "autovacuum_work_mem", out var autovacuumWorkMem, out _) && autovacuumWorkMem >= 0 ? autovacuumWorkMem : maintWorkMem;
                facts.Add(fact);
            }

            if (TryBool(settings, "autovacuum", out var autovacuumOn, out var avRow))
                facts.Add(ConfigFact(context, PgTargetFactKeys.ConfigAutovacuumOff, autovacuumOn ? 0 : 1, avRow, snapshotAgeSeconds));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_server_config arrived in V102; a pre-migration store raises 42P01 here, which the reporter
               classifies quiet. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>#13465: <c>pg_settings</c> shows the collector's session the value of its own login or database, which hides the server's
    /// value. Such a setting gives this fact and no graded one. Null for every other source.</summary>
    private static Fact? HiddenByLogin(AnalysisContext context, string setting, string? source) =>
        source is not ("user" or "database" or "database user")
            ? null
            : new Fact
            {
                Source = PgTargetSources.ConfigSource,
                Key = PgTargetFactKeys.ConfigHiddenByLogin,
                ServerId = context.ServerId,
                Value = 0,
                ObjectName = setting,
                Metadata =
                {
                    ["set_for_login"] = source is "user" or "database user" ? 1 : 0,
                    ["set_for_database"] = source is "database" or "database user" ? 1 : 0,
                },
            };

    private static Fact ConfigFact(AnalysisContext context, string key, double value, PgConfigSetting row, double snapshotAgeSeconds) =>
        new()
        {
            Source = PgTargetSources.ConfigSource,
            Key = key,
            Value = value,
            ServerId = context.ServerId,
            Metadata =
            {
                ["is_default"] = row.IsDefault ? 1 : 0,
                ["pending_restart"] = row.PendingRestart ? 1 : 0,
                ["snapshot_age_s"] = snapshotAgeSeconds,
            },
        };

    private static double ToMb(long bytes) => bytes / (1024.0 * 1024.0);

    private static bool TryBytes(Dictionary<string, PgConfigSetting> settings, string name, out long bytes, out PgConfigSetting row)
    {
        bytes = 0;
        if (!settings.TryGetValue(name, out row)) return false;
        var parsed = PgSettingValue.ToBytes(row.Setting, row.Unit);
        if (parsed is null) return false;
        bytes = parsed.Value;
        return true;
    }

    private static bool TryMs(Dictionary<string, PgConfigSetting> settings, string name, out double ms) =>
        TryMs(settings, name, out ms, out _);

    private static bool TryMs(Dictionary<string, PgConfigSetting> settings, string name, out double ms, out PgConfigSetting row)
    {
        ms = 0;
        if (!settings.TryGetValue(name, out row)) return false;
        var parsed = PgSettingValue.ToMs(row.Setting, row.Unit);
        if (parsed is null) return false;
        ms = parsed.Value;
        return true;
    }

    private static bool TryNumber(Dictionary<string, PgConfigSetting> settings, string name, out double number) =>
        TryNumber(settings, name, out number, out _);

    private static bool TryNumber(Dictionary<string, PgConfigSetting> settings, string name, out double number, out PgConfigSetting row)
    {
        number = 0;
        if (!settings.TryGetValue(name, out row)) return false;
        var parsed = PgSettingValue.ToNumber(row.Setting);
        if (parsed is null) return false;
        number = parsed.Value;
        return true;
    }

    private static bool TryBool(Dictionary<string, PgConfigSetting> settings, string name, out bool value, out PgConfigSetting row)
    {
        value = false;
        if (!settings.TryGetValue(name, out row)) return false;
        var parsed = PgSettingValue.ToBool(row.Setting);
        if (parsed is null) return false;
        value = parsed.Value;
        return true;
    }
}

/// <summary>
/// Normalises a <c>pg_settings</c> value by its <c>unit</c> (#3542), so two settings compare in one unit. Memory units include
/// the block form <c>NkB</c>, time units run <c>us</c> to <c>d</c>, case-insensitive. An unknown unit gives <c>null</c>,
/// never the bare number. A negative value (<c>-1</c> = unlimited or inherit) passes through in no unit. An embedded unit
/// (<c>128MB</c> from <c>SHOW</c>) is honoured only when the unit column is empty.
/// </summary>
public static class PgSettingValue
{
    /// <summary>The block size a stock build reports as <c>8kB</c>; the unit string carries the multiple, so
    /// a 16 kB build normalises correctly without this constant changing.</summary>
    public const long DefaultBlockBytes = 8192;

    /// <summary>
    /// The setting in BYTES, or <c>null</c> when the text is not a number or the unit is not a memory unit.
    /// A negative value (the <c>-1</c> sentinel) is returned unchanged.
    /// </summary>
    public static long? ToBytes(string? setting, string? unit)
    {
        if (!TrySplit(setting, unit, out var number, out var effectiveUnit)) return null;
        if (number < 0) return (long)Math.Round(number);

        var multiplier = MemoryUnitBytes(effectiveUnit);
        if (multiplier is null) return null;

        var bytes = number * multiplier.Value;
        if (bytes > long.MaxValue) return null;
        return (long)Math.Round(bytes);
    }

    /// <summary>
    /// The setting in milliseconds, or <c>null</c> when the text is not a number or the unit is not a time unit. A negative value (the
    /// <c>-1</c> sentinel) is returned unchanged. Fractional results are real: <c>autovacuum_vacuum_cost_delay</c> is a real number of
    /// milliseconds and <c>us</c> divides.
    /// </summary>
    public static double? ToMs(string? setting, string? unit)
    {
        if (!TrySplit(setting, unit, out var number, out var effectiveUnit)) return null;
        if (number < 0) return number;

        var multiplier = TimeUnitMs(effectiveUnit);
        if (multiplier is null) return null;
        return number * multiplier.Value;
    }

    /// <summary>The setting in SECONDS — <see cref="ToMs"/> over 1000, with the sentinel preserved.</summary>
    public static double? ToSeconds(string? setting, string? unit)
    {
        var ms = ToMs(setting, unit);
        if (ms is null) return null;
        return ms.Value < 0 ? ms.Value : ms.Value / 1000.0;
    }

    /// <summary>A unitless number (<c>random_page_cost</c>, <c>max_connections</c>,
    /// <c>checkpoint_completion_target</c>), invariant-culture, or <c>null</c>.</summary>
    public static double? ToNumber(string? setting)
    {
        if (string.IsNullOrWhiteSpace(setting)) return null;
        return double.TryParse(setting.Trim(), NumberStyles.Float, CultureInfo.InvariantCulture, out var value) && double.IsFinite(value)
            ? value
            : null;
    }

    /// <summary>A PostgreSQL boolean in any of the spellings the engine accepts (<c>on</c> / <c>off</c>,
    /// <c>true</c> / <c>false</c>, <c>yes</c> / <c>no</c>, <c>1</c> / <c>0</c>), or <c>null</c> for anything
    /// else — including the enum values a former boolean grew (<c>wal_compression = lz4</c>), which the caller
    /// decides about.</summary>
    public static bool? ToBool(string? setting)
    {
        if (string.IsNullOrWhiteSpace(setting)) return null;
        return setting.Trim().ToLowerInvariant() switch
        {
            "on" or "true" or "yes" or "1" or "t" or "y" => true,
            "off" or "false" or "no" or "0" or "f" or "n" => false,
            _ => null,
        };
    }

    /// <summary>
    /// A byte count in the unit an operator would write in <c>postgresql.conf</c> (whole GB, MB or kB, else bytes), one decimal where the
    /// value is not whole in its unit. Invariant culture, because this text lands in advice prose and persisted story text.
    /// </summary>
    public static string FormatBytes(long bytes)
    {
        if (bytes < 0) return bytes.ToString(CultureInfo.InvariantCulture);
        const long kb = 1024, mb = kb * 1024, gb = mb * 1024;
        if (bytes >= gb) return Scaled(bytes, gb, "GB");
        if (bytes >= mb) return Scaled(bytes, mb, "MB");
        if (bytes >= kb) return Scaled(bytes, kb, "kB");
        return bytes.ToString(CultureInfo.InvariantCulture) + " B";

        static string Scaled(long value, long unit, string suffix)
        {
            var scaled = value / (double)unit;
            return (value % unit == 0
                    ? scaled.ToString("0", CultureInfo.InvariantCulture)
                    : scaled.ToString("0.#", CultureInfo.InvariantCulture))
                + " " + suffix;
        }
    }

    private static bool TrySplit(string? setting, string? unit, out double number, out string? effectiveUnit)
    {
        number = 0;
        effectiveUnit = null;
        if (string.IsNullOrWhiteSpace(setting)) return false;

        var text = setting.Trim();
        var split = text.Length;
        while (split > 0 && (char.IsLetter(text[split - 1]) || text[split - 1] == ' '))
            split--;

        var numberText = text[..split].Trim();
        var suffix = text[split..].Trim();

        if (!double.TryParse(numberText, NumberStyles.Float, CultureInfo.InvariantCulture, out number) || !double.IsFinite(number))
            return false;

        effectiveUnit = !string.IsNullOrWhiteSpace(unit) ? unit.Trim() : (suffix.Length > 0 ? suffix : null);
        return true;
    }

    private static double? MemoryUnitBytes(string? unit)
    {
        if (string.IsNullOrEmpty(unit)) return null;

        /* The block-multiple form: a leading integer and a memory unit — 8kB, 16kB, 32kB, 16MB. */
        var split = 0;
        while (split < unit.Length && char.IsDigit(unit[split])) split++;
        var multiple = 1.0;
        if (split > 0)
        {
            if (!double.TryParse(unit[..split], NumberStyles.None, CultureInfo.InvariantCulture, out multiple)) return null;
            unit = unit[split..].Trim();
        }

        double? baseBytes = unit.ToLowerInvariant() switch
        {
            "b" => 1.0,
            "kb" => 1024.0,
            "mb" => 1024.0 * 1024.0,
            "gb" => 1024.0 * 1024.0 * 1024.0,
            "tb" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
            _ => null,
        };
        return baseBytes is null ? null : baseBytes.Value * multiple;
    }

    private static double? TimeUnitMs(string? unit)
    {
        if (string.IsNullOrEmpty(unit)) return null;
        return unit.ToLowerInvariant() switch
        {
            "us" => 0.001,
            "ms" => 1.0,
            "s" => 1000.0,
            "min" => 60_000.0,
            "h" => 3_600_000.0,
            "d" => 86_400_000.0,
            _ => null,
        };
    }
}
