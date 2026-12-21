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
using System.Security.Cryptography;
using System.Text;
using System.Threading;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// One derived value <see cref="ManagedConfFile.Render"/> disagreed with the file in force (#4215): the setting, the file's
/// value (null when a fresh render drops it), and the fresh render's value (null when no formula emits it).
/// </summary>
internal readonly record struct ManagedConfKeyDiff(string Key, string? FileValue, string? RenderedValue);

/// <summary>
/// What <see cref="DarlingManagedPostgres.WriteManagedConfFile"/> did with <c>darling-managed.conf</c> (#4215): whether it wrote,
/// whether it found a hand edit (never overwritten), and the keys where the edit and a fresh render disagree.
/// </summary>
internal readonly record struct ManagedConfWriteResult(
    bool Written,
    bool HandEdited,
    bool WriteFailed,
    string RenderedText,
    IReadOnlyList<ManagedConfKeyDiff> ChangedKeys,
    string? PreviousText = null,
    ManagedConfFile.RenderInputs? Inputs = null);

/// <summary>
/// The service-owned settings file for a managed store (#4215), rendered fresh on every start and included from
/// <c>postgresql.conf</c>. It holds no formulas: every value comes from <see cref="DarlingManagedPostgres"/>'s
/// <c>Build*ConfAppend</c> builders. This class owns a diffable single render, a hash that tells whether the file is
/// still what the service wrote, and an atomic replace so a running server never reads a half-written file.
///
/// <para><see cref="RenderBody"/> concatenates the v1 through v15 builders in <c>EnsureConfAppended</c> order and reduces
/// them with <c>DarlingManagedPostgres.ParseConfText</c> the way PostgreSQL does: the last occurrence of a key wins.</para>
/// </summary>
internal static class ManagedConfFile
{
    /// <summary>The file's name, in the data directory beside <c>postgresql.conf</c>.</summary>
    internal const string FileName = "darling-managed.conf";

    /// <summary>The last file this service wrote that PostgreSQL accepted: what a rejected
    /// render falls back to rather than failing the start outright.</summary>
    internal const string LastGoodFileName = "darling-managed.conf.last-good";

    /// <summary>The temp file <see cref="TryReplaceAtomic"/> writes and flushes before the rename that makes it
    /// <see cref="FileName"/> — so a reader never observes a partially written file (this class never writes
    /// in place).</summary>
    internal const string TempFileName = FileName + ".tmp";

    /// <summary>The plain <c>include</c> line <c>postgresql.conf</c> carries once this design is in force
    /// (plain form, not <c>include_if_exists</c>). Single-quoted so a Windows path with no
    /// special characters never needs escaping in practice, and so the form matches every other quoted value
    /// this class and <c>DarlingManagedPostgres</c> write.</summary>
    internal const string IncludeLine = "include 'darling-managed.conf'";

    /// <summary>The comment prefix that opens the line carrying the body's hash (<see cref="ComputeBodyHash"/>).
    /// Everything from the line AFTER this one to end of file is "the body" for hashing and for
    /// <see cref="DiffBodyKeys"/> alike.</summary>
    internal const string BodyHashPrefix = "# body-sha256=";

    /// <summary>Bumped whenever a render input changes shape (a header field added or removed, a builder
    /// dropped or gains a parameter) — not on every value change, which the hash already covers. Recorded in
    /// the header so a support bundle names the shape of file it is reading.</summary>
    internal const int CurrentFormulaVersion = 1;

    /// <summary>The replace's retry budget on a sharing violation (design step 1): 40 attempts, 50 ms apart —
    /// two seconds — before giving up and keeping the file that was already there.</summary>
    internal const int DefaultMaxReplaceAttempts = 40;

    /// <summary>The delay between replace attempts. See <see cref="DefaultMaxReplaceAttempts"/>.</summary>
    internal static readonly TimeSpan DefaultReplaceRetryDelay = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Every value <see cref="Render"/> needs, gathered by the caller (<c>DarlingManagedPostgres</c>, which alone holds the
    /// Windows-only readers) so rendering stays pure: no P/Invoke, no file I/O.
    ///
    /// <para><paramref name="InForceMaxWalSizeMb"/> (#5459) is the <c>max_wal_size</c> in whole MB of the file on disk, or null
    /// when there is none, it is a hand edit, or it has no such figure. <see cref="RenderBody"/> keeps that rung while it is within
    /// <see cref="DarlingManagedPostgres.IsWalSizeWithinDriftOf"/> of the free-space reading, so a volume near a ladder edge does
    /// not flip bodies between starts.</para>
    ///
    /// <para><paramref name="OperatorPinned"/> (#7370) holds, per <see cref="ManagedOnlyKeys"/> key, the operator's own active line
    /// above the include (<see cref="FindOperatorLinesAboveInclude"/>), or null. <see cref="RenderBody"/> leaves such a key out,
    /// because the include is at the END of <c>postgresql.conf</c> and would override that line.</para>
    ///
    /// <para><paramref name="IsWindowsHost"/> (#11520): the autovacuum throttle pair
    /// (<see cref="DarlingManagedPostgres.BuildWindowsVacuumTickConfAppend"/>) is written only on Windows, where a short cost delay
    /// sleeps a whole timer tick. The caller sets it from <c>OperatingSystem.IsWindows()</c> so a test renders both.</para>
    /// </summary>
    internal readonly record struct RenderInputs(
        int FormulaVersion,
        string Platform,
        long RamBytes,
        bool RamAuthoritative,
        int ProcessorCount,
        int HypertableCount,
        int PostgresMajor,
        long DataVolumeFreeBytes,
        long DataVolumeTotalBytes,
        bool DataVolumeAuthoritative,
        int Port,
        string? EffectivePreloadList,
        long? InForceMaxWalSizeMb = null,
        IReadOnlyDictionary<string, OperatorPinnedLine>? OperatorPinned = null,
        bool IsWindowsHost = false);

    /// <summary>An active operator assignment in <c>postgresql.conf</c> ABOVE the managed include: its 1-based line
    /// and its value as PostgreSQL reads it. See <see cref="FindOperatorLinesAboveInclude"/>.</summary>
    internal readonly record struct OperatorPinnedLine(int Line, string Value);

    /// <summary>One parse of an existing <see cref="FileName"/>: whether it carries a recognizable
    /// <see cref="BodyHashPrefix"/> line at all, the hash it declares, and the body text that line's hash is
    /// supposed to cover.</summary>
    internal readonly record struct ParsedManagedConf(bool IsWellFormed, string? DeclaredHash, string Body);

    /// <summary>
    /// The full file text: header, the <see cref="BodyHashPrefix"/> line, then the body. Pure and timestamp-free, so the same
    /// <paramref name="inputs"/> give the same bytes.
    /// </summary>
    internal static string Render(RenderInputs inputs)
    {
        var body = RenderBody(inputs);
        var header = RenderHeader(inputs, ComputeBodyHash(body));
        return header + body;
    }

    /// <summary>
    /// The header alone (#4215): a fixed explanation, one <c>#</c> comment per input, then the <see cref="BodyHashPrefix"/> line.
    /// It carries no timestamp, which would make two renders of the same inputs differ.
    ///
    /// <para>The data-volume figures are rounded to GiB (<see cref="RoundToGiB"/>) for display only, since free space drifts by
    /// kilobytes (this write included) and exact bytes would make unchanged renders differ. <see cref="RenderBody"/> uses the exact bytes.</para>
    /// </summary>
    internal static string RenderHeader(RenderInputs inputs, string bodyHash)
    {
        var header = new StringBuilder();
        header.Append("# Managed by PerformanceMonitor Darling -- generated fresh on every start (#4215).\n");
        header.Append("# A hand edit below this point is detected and left in force, never overwritten silently.\n");
        header.Append("# To pin a value, add a line after 'include ''darling-managed.conf''' in postgresql.conf,\n");
        header.Append("# or run ALTER SYSTEM once the store is running.\n");
        header.Append("# formula-version=").Append(inputs.FormulaVersion).Append('\n');
        header.Append("# platform=").Append(inputs.Platform).Append('\n');
        header.Append("# ram-bytes=").Append(inputs.RamBytes).Append('\n');
        header.Append("# cpus=").Append(inputs.ProcessorCount).Append('\n');
        header.Append("# hypertables=").Append(inputs.HypertableCount).Append('\n');
        header.Append("# postgres-major=").Append(inputs.PostgresMajor).Append('\n');
        header.Append("# data-volume-free-gib=").Append(RoundToGiB(inputs.DataVolumeFreeBytes)).Append('\n');
        header.Append("# data-volume-total-gib=").Append(RoundToGiB(inputs.DataVolumeTotalBytes)).Append('\n');
        header.Append(BodyHashPrefix).Append(bodyHash).Append('\n');
        return header.ToString();
    }

    /// <summary>Bytes rounded to the nearest GiB, for <see cref="RenderHeader"/>'s display-only data-volume
    /// fields. See the remarks on <see cref="RenderHeader"/> for why this is rounded and the body's own
    /// derivation is not.</summary>
    private static long RoundToGiB(long bytes)
    {
        const long gib = 1024L * 1024 * 1024;
        return (bytes + gib / 2) / gib;
    }

    /// <summary>
    /// The body alone: one <c>key = 'value'</c> line per setting of the v1 through v18 blocks, in the order each key is first
    /// introduced, with the value it has last, as PostgreSQL would read those blocks appended in order. Every value is
    /// single-quoted and escaped (<c>DarlingManagedPostgres.EscapeConfValue</c>), which PostgreSQL accepts for numeric and boolean GUCs too.
    /// </summary>
    internal static string RenderBody(RenderInputs inputs)
    {
        var blocks = new StringBuilder();
        blocks.Append(DarlingManagedPostgres.BuildConfAppend(inputs.Port));
        blocks.Append(DarlingManagedPostgres.BuildWorkerSizingConfAppend());
        blocks.Append(DarlingManagedPostgres.BuildMemorySizingConfAppend(inputs.RamBytes));
        blocks.Append(DarlingManagedPostgres.BuildWriteThroughputConfAppend());
        blocks.Append(DarlingManagedPostgres.BuildColocatedSizingConfAppend(inputs.RamBytes));
        blocks.Append(DarlingManagedPostgres.BuildLogRotationConfAppend());
        blocks.Append(DarlingManagedPostgres.BuildCompressionMemoryConfAppend(inputs.RamBytes));

        /* v8 (#2845) only ever re-derives from an AUTHORITATIVE reading — see
           DarlingManagedPostgres.TryGetAuthoritativePhysicalMemoryBytes's remarks. Without one, v3/v5/v7's
           values above stay exactly as they are today when v8 skips itself. */
        if (inputs.RamAuthoritative)
        {
            var quantizedRam = DarlingManagedPostgres.QuantizeRam(inputs.RamBytes);
            blocks.Append(DarlingManagedPostgres.BuildHardwareSizingConfAppend(quantizedRam, inputs.HypertableCount));
        }

        blocks.Append(DarlingManagedPostgres.BuildTimeZoneConfAppend());
        blocks.Append(DarlingManagedPostgres.BuildMessageLocaleConfAppend());
        blocks.Append(DarlingManagedPostgres.BuildJobExecutionLoggingConfAppend());

        /* v12 (#3802) only re-derives with an authoritative free-space reading, same discipline as v8. Without
           one, max_wal_size stays at v4's fixed 4GB — nothing above sets it otherwise. */
        if (inputs.DataVolumeAuthoritative)
        {
            blocks.Append(DarlingManagedPostgres.BuildWalSizingConfAppend(
                inputs.DataVolumeFreeBytes, inputs.DataVolumeTotalBytes, inputs.PostgresMajor, inputs.InForceMaxWalSizeMb));
        }

        /* v13 (#3899): the preload list is the MERGE of what's in force plus timescaledb and
           pg_stat_statements — MergePreloadLibraries never shrinks the list, and BuildStatementStatisticsConfAppend
           calls it, so the merge lives in exactly the one place it always has. */
        blocks.Append(DarlingManagedPostgres.BuildStatementStatisticsConfAppend(inputs.EffectivePreloadList));

        /* v14 (#3909): capped only when the value in force after v1-v13 above would stop this PostgreSQL major
           from starting. NeedsLegacyMaintenanceWorkMemCap is the same pure predicate EnsureConfAppended's own
           heal uses — called here, not re-decided. */
        var (_, valuesSoFar) = ReduceToLastOccurrence(blocks.ToString());
        valuesSoFar.TryGetValue(DarlingManagedPostgres.MaintenanceWorkMemSetting, out var maintenanceWorkMemSoFar);
        var postgresMajorForCap = inputs.PostgresMajor > 0 ? inputs.PostgresMajor : (int?)null;
        if (DarlingManagedPostgres.NeedsLegacyMaintenanceWorkMemCap(postgresMajorForCap, maintenanceWorkMemSoFar))
        {
            blocks.Append(DarlingManagedPostgres.BuildLegacyMaintenanceWorkMemCapConfAppend());
        }

        blocks.Append(DarlingManagedPostgres.BuildWalVolumeConfAppend());

        /* v16 (#4246): a fixed checkpoint_timeout, appended in the same order as the legacy blocks above. */
        blocks.Append(DarlingManagedPostgres.BuildCheckpointIntervalConfAppend());

        /* v17: a fixed log_line_prefix, appended in the same order as the legacy blocks above. */
        blocks.Append(DarlingManagedPostgres.BuildLogLinePrefixConfAppend());

        /* v18 (part of #5097): auto_explain. Its preload line is the MERGE of the effective list plus
           pg_stat_statements and auto_explain, so ReduceToLastOccurrence lets it win over v13's, and a list
           that already names auto_explain renders identically on every start. */
        blocks.Append(DarlingManagedPostgres.BuildSlowPlanConfAppend(inputs.EffectivePreloadList));

        /* Planner page cost: no legacy block and no marker; this file is the only place the setting is written. */
        blocks.Append(DarlingManagedPostgres.BuildPlannerPageCostConfAppend());

        /* TimescaleDB telemetry off (#7446): same shape, no legacy block and no marker. */
        blocks.Append(DarlingManagedPostgres.BuildTelemetryLevelConfAppend());

        /* Lock-wait logging (#9267): same shape, no legacy block and no marker. */
        blocks.Append(DarlingManagedPostgres.BuildLogLockWaitsConfAppend());

        /* Autovacuum cost delay and limit on a Windows store (#11520): same shape, no legacy block and no marker. */
        if (inputs.IsWindowsHost)
        {
            blocks.Append(DarlingManagedPostgres.BuildWindowsVacuumTickConfAppend());
        }

        var (order, values) = ReduceToLastOccurrence(blocks.ToString());
        var body = new StringBuilder();
        foreach (var key in order)
        {
            /* A key the operator already assigns above the include is left out (#7370): this file is included at the
               END of postgresql.conf, so a line here would override theirs on a store that migrated before the key
               became managed. Only ManagedOnlyKeys can be pinned: no legacy block ever wrote them, so a line above
               the include is the operator's by construction. */
            if (inputs.OperatorPinned is { } pinned && ManagedOnlyKeys.ContainsKey(key) && pinned.ContainsKey(key))
            {
                continue;
            }

            body.Append(key).Append(" = '")
                .Append(DarlingManagedPostgres.EscapeConfValue(values[key]))
                .Append("'\n");
        }

        return body.ToString();
    }

    /// <summary>
    /// Every <see cref="ManagedOnlyKeys"/> key the operator assigns in an active line of <paramref name="postgresqlConf"/> ABOVE
    /// the managed include (#7370), with the last such line. The include is at the end and overrides lines above it.
    /// <see cref="ManagedConfMigration.Rewrite"/> moved only the keys managed at migration time and later runs are no-ops, so a key
    /// managed afterwards (<c>random_page_cost</c>) would silently override the operator's line.
    ///
    /// <para>A line counts only outside every covered marker block (<see cref="ManagedConfMigration.ClassifyLines(string)"/>).
    /// Empty when there is no working include. A line below the include is not listed, since it already wins.</para>
    /// </summary>
    internal static IReadOnlyDictionary<string, OperatorPinnedLine> FindOperatorLinesAboveInclude(string postgresqlConf)
    {
        var result = new Dictionary<string, OperatorPinnedLine>(StringComparer.OrdinalIgnoreCase);
        var includeLine = -1;
        foreach (var (line, name, value) in DarlingManagedPostgres.ParseConfText(postgresqlConf))
        {
            if (name.Equals("include", StringComparison.OrdinalIgnoreCase)
                && string.Equals(Path.GetFileName(value), FileName, StringComparison.OrdinalIgnoreCase))
            {
                includeLine = line;
                break;
            }
        }

        if (includeLine < 0)
        {
            return result;
        }

        var candidates = new List<(int Line, string Key, string Value)>();
        foreach (var (line, name, value) in DarlingManagedPostgres.ParseConfText(postgresqlConf))
        {
            if (line >= includeLine)
            {
                break;
            }

            var key = ManagedOnlyKeys.Keys.FirstOrDefault(k => k.Equals(name, StringComparison.OrdinalIgnoreCase));
            if (key is not null)
            {
                candidates.Add((line, key, value));
            }
        }

        if (candidates.Count == 0)
        {
            return result;
        }

        /* The classification walks every line of the file, so it only runs when a line could be the operator's. */
        var outsideEveryBlock = new HashSet<int>(
            ManagedConfMigration.ClassifyLines(postgresqlConf)
                .Where(l => l.Classification == ManagedConfMigration.ConfLineClassification.HandEdit
                    && l.Reason == ManagedConfMigration.HandEditReason.OutsideBlock)
                .Select(l => l.LineNumber));
        foreach (var (line, key, value) in candidates)
        {
            if (outsideEveryBlock.Contains(line))
            {
                result[key] = new OperatorPinnedLine(line, value);
            }
        }

        return result;
    }

    /// <summary>
    /// The owned keys no legacy <c>postgresql.conf</c> block wrote, with the value <see cref="RenderBody"/> derives. Only
    /// <c>darling-managed.conf</c> carries them. <see cref="RenderWithValues"/> writes that value when the snapshot has none, and
    /// <see cref="ManagedConfFileSettings.Compare"/> gets the same map so Step A's verification accepts exactly that addition.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> ManagedOnlyKeys =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [DarlingManagedPostgres.RandomPageCostSetting] = DarlingManagedPostgres.RandomPageCostValue,
            [DarlingManagedPostgres.TelemetryLevelSetting] = DarlingManagedPostgres.TelemetryLevelValue,
            [DarlingManagedPostgres.LogLockWaitsSetting] = DarlingManagedPostgres.LogLockWaitsValue,
            [PerformanceMonitor.Common.WindowsVacuumTick.CostDelaySetting] = PerformanceMonitor.Common.WindowsVacuumTick.CostDelayValue,
            [PerformanceMonitor.Common.WindowsVacuumTick.CostLimitSetting] = PerformanceMonitor.Common.WindowsVacuumTick.CostLimitValue,
        };

    /// <summary>
    /// Renders <c>darling-managed.conf</c> for Step A's post-start verification (#4336): the owned keys and order of
    /// <see cref="RenderBody"/>, but each value is the <c>applied</c> text from <paramref name="values"/> (<c>pg_file_settings</c>).
    /// An owned key missing from <paramref name="values"/> is dropped, except a <see cref="ManagedOnlyKeys"/> key, which keeps its
    /// derived value. <paramref name="extraKeys"/> are keys the rewritten <c>postgresql.conf</c> lost that this render does not own
    /// (v12's <c>min_wal_size</c> when the disk reading is not authoritative), written after the owned keys without duplicates.
    /// The hash is recomputed, so <see cref="IsHandEdited"/> is false for the result.
    /// </summary>
    internal static string RenderWithValues(
        RenderInputs inputs,
        IReadOnlyDictionary<string, string> values,
        IReadOnlyList<string>? extraKeys = null)
    {
        var derivedBody = RenderBody(inputs);
        var (order, derivedValues) = ReduceToLastOccurrence(derivedBody);

        var body = new StringBuilder();
        var written = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var key in order)
        {
            if (values.TryGetValue(key, out var snapshotValue))
            {
                body.Append(key).Append(" = '")
                    .Append(DarlingManagedPostgres.EscapeConfValue(snapshotValue))
                    .Append("'\n");
                written.Add(key);
            }
            else if (ManagedOnlyKeys.ContainsKey(key))
            {
                /* No legacy block ever wrote this key, so a legacy store's snapshot never has it. Dropping it here
                   would leave the migrated file one line short of what the next start renders, and that start
                   would rewrite the file. Its derived value is written instead. */
                body.Append(key).Append(" = '")
                    .Append(DarlingManagedPostgres.EscapeConfValue(derivedValues[key]))
                    .Append("'\n");
                written.Add(key);
            }
        }

        if (extraKeys is not null)
        {
            foreach (var key in extraKeys)
            {
                if (!written.Add(key) || !values.TryGetValue(key, out var snapshotValue))
                {
                    continue;
                }

                body.Append(key).Append(" = '")
                    .Append(DarlingManagedPostgres.EscapeConfValue(snapshotValue))
                    .Append("'\n");
            }
        }

        var header = RenderHeader(inputs, ComputeBodyHash(body.ToString()));
        return header + body.ToString();
    }

    /// <summary>
    /// Reduces conf text to one value per key with <c>DarlingManagedPostgres.ParseConfText</c>: keys in first-seen order,
    /// values from the last occurrence.
    /// </summary>
    private static (List<string> Order, Dictionary<string, string> Values) ReduceToLastOccurrence(string text)
    {
        var order = new List<string>();
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(text))
        {
            if (values.TryAdd(name, value))
            {
                order.Add(name);
            }
            else
            {
                values[name] = value;
            }
        }

        return (order, values);
    }

    /// <summary>
    /// The body's hash, the text after <see cref="BodyHashPrefix"/>: lower-case hex SHA-256 of the UTF-8 body.
    /// <see cref="IsHandEdited"/> compares it with the hash the file declares.
    /// </summary>
    internal static string ComputeBodyHash(string body)
        => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(body))).ToLowerInvariant();

    /// <summary>
    /// Splits an existing file's text at its <see cref="BodyHashPrefix"/> line: what follows is the body the declared hash covers.
    /// Not well-formed, with a null hash, when no such line exists.
    /// </summary>
    internal static ParsedManagedConf ParseExisting(string fileText)
    {
        var normalized = fileText.Replace("\r\n", "\n", StringComparison.Ordinal);
        var lines = normalized.Split('\n');
        for (var i = 0; i < lines.Length; i++)
        {
            if (lines[i].StartsWith(BodyHashPrefix, StringComparison.Ordinal))
            {
                var declaredHash = lines[i][BodyHashPrefix.Length..].Trim();
                var body = lines.Length > i + 1 ? string.Join('\n', lines[(i + 1)..]) : string.Empty;
                return new ParsedManagedConf(true, declaredHash, body);
            }
        }

        return new ParsedManagedConf(false, null, normalized);
    }

    /// <summary>
    /// The <c>max_wal_size</c> in whole MB of an existing file (#5459), for <see cref="RenderInputs.InForceMaxWalSizeMb"/>. Null for
    /// a hand edit, and for a file with no such line or one not in whole MB (v4's fixed <c>4GB</c>).
    /// </summary>
    internal static long? ReadInForceMaxWalSizeMb(string existingFileText)
    {
        if (IsHandEdited(existingFileText))
        {
            return null;
        }

        var (_, values) = ReduceToLastOccurrence(ParseExisting(existingFileText).Body);
        if (!values.TryGetValue("max_wal_size", out var value))
        {
            return null;
        }

        var match = System.Text.RegularExpressions.Regex.Match(
            value, @"^(\d{1,9})MB$", System.Text.RegularExpressions.RegexOptions.CultureInvariant);
        return match.Success
            ? long.Parse(match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture)
            : null;
    }

    /// <summary>
    /// Whether an existing file is no longer what this class rendered: its body hash does not match its header. A file with no
    /// <see cref="BodyHashPrefix"/> line counts as a hand edit, so nothing not provably written here is overwritten.
    /// </summary>
    internal static bool IsHandEdited(string existingFileText)
    {
        var parsed = ParseExisting(existingFileText);
        return !parsed.IsWellFormed || !string.Equals(parsed.DeclaredHash, ComputeBodyHash(parsed.Body), StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Whether <see cref="DarlingManagedPostgres.WriteManagedConfFile"/> should replace <paramref name="existingText"/> with
    /// <paramref name="renderedText"/> (#4215). Header fields such as <c>data-volume-free-gib</c> lag between starts, so renders
    /// with identical bodies are the same file. False for a hand edit or a matching body. A missing file writes without this helper.
    /// </summary>
    internal static bool ShouldReplaceManagedConf(string? existingText, string renderedText)
    {
        if (existingText is null)
        {
            return true;
        }

        if (string.Equals(existingText, renderedText, StringComparison.Ordinal))
        {
            return false;
        }

        if (IsHandEdited(existingText))
        {
            return false;
        }

        var existingBody = ParseExisting(existingText).Body;
        var renderedBody = ParseExisting(renderedText).Body;
        return !string.Equals(existingBody, renderedBody, StringComparison.Ordinal);
    }

    /// <summary>
    /// Every key where <paramref name="fileBody"/> (on disk) and <paramref name="renderedBody"/> (a fresh render) disagree,
    /// so the hand-edit log line can name each one.
    /// </summary>
    internal static IReadOnlyList<ManagedConfKeyDiff> DiffBodyKeys(string fileBody, string renderedBody)
    {
        var (fileOrder, fileValues) = ReduceToLastOccurrence(fileBody);
        var (renderedOrder, renderedValues) = ReduceToLastOccurrence(renderedBody);

        var keys = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var key in fileOrder.Concat(renderedOrder))
        {
            if (seen.Add(key))
            {
                keys.Add(key);
            }
        }

        var diffs = new List<ManagedConfKeyDiff>();
        foreach (var key in keys)
        {
            fileValues.TryGetValue(key, out var fileValue);
            renderedValues.TryGetValue(key, out var renderedValue);
            if (!string.Equals(fileValue, renderedValue, StringComparison.Ordinal))
            {
                diffs.Add(new ManagedConfKeyDiff(key, fileValue, renderedValue));
            }
        }

        return diffs;
    }

    /// <summary>
    /// Whether <paramref name="postgresqlConfText"/> carries a working <c>include</c> of <see cref="FileName"/>, parsed as
    /// PostgreSQL does (<c>DarlingManagedPostgres.ParseConfText</c>) so any quoting it accepts counts.
    /// </summary>
    internal static bool HasManagedInclude(string postgresqlConfText)
    {
        foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(postgresqlConfText))
        {
            if (name.Equals("include", StringComparison.OrdinalIgnoreCase)
                && string.Equals(Path.GetFileName(value), FileName, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Writes <paramref name="content"/> to <paramref name="destPath"/> so a reader never sees a partial file: to <c>.tmp</c> first,
    /// flushed, then <see cref="File.Move(string, string, bool)"/>. A sharing violation on the move retries
    /// <paramref name="maxAttempts"/> times, <paramref name="retryDelay"/> apart. The old file stays if every attempt fails.
    /// </summary>
    internal static bool TryReplaceAtomic(
        string destPath,
        string content,
        int maxAttempts,
        TimeSpan retryDelay,
        out Exception? lastError)
    {
        lastError = null;
        var tempPath = Path.Combine(Path.GetDirectoryName(destPath) ?? ".", TempFileName);
        try
        {
            using (var stream = new FileStream(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
            using (var writer = new StreamWriter(stream, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false)))
            {
                writer.Write(content);
                writer.Flush();
                stream.Flush(flushToDisk: true);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            lastError = ex;
            return false;
        }

        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            try
            {
                File.Move(tempPath, destPath, overwrite: true);
                lastError = null;
                return true;
            }
            catch (IOException ex)
            {
                lastError = ex;
                if (attempt < maxAttempts)
                {
                    Thread.Sleep(retryDelay);
                }
            }
            catch (UnauthorizedAccessException ex)
            {
                lastError = ex;
                if (attempt < maxAttempts)
                {
                    Thread.Sleep(retryDelay);
                }
            }
        }

        /* The temp file could not be renamed onto destPath in any attempt — clean it up rather than leaving a
           stray .tmp beside the file that stays in force. Best-effort: a failure here is not itself fatal. */
        try
        {
            File.Delete(tempPath);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* Nothing more to do — the caller already has lastError from the move failures above. */
        }

        return false;
    }
}
