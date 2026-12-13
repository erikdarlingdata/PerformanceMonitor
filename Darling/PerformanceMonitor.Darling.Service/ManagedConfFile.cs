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
/// One derived value <see cref="ManagedConfFile.Render"/> disagreed with what the file in force already holds
/// (#4215): the setting, the value the file on disk carries (null when the fresh render drops it), and the
/// value a fresh render would write (null when the file on disk carries a setting no current formula emits).
/// </summary>
internal readonly record struct ManagedConfKeyDiff(string Key, string? FileValue, string? RenderedValue);

/// <summary>
/// What <see cref="DarlingManagedPostgres.WriteManagedConfFile"/> did with <c>darling-managed.conf</c> on one
/// start (#4215):
/// whether it wrote a new file, whether the file it found was a hand edit (never overwritten), and — for a hand
/// edit — the keys where the edit and a fresh render disagree, for the caller to report as an override.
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
/// The one service-owned settings file for a managed store (#4215): <c>darling-managed.conf</c>, rendered fresh
/// on every start from the SAME formulas the v1-v15 <c>postgresql.conf</c> blocks use today, and included from
/// <c>postgresql.conf</c> rather than appended into it. Nothing here decides WHAT a setting should be — every
/// value comes from calling <see cref="DarlingManagedPostgres"/>'s existing <c>Build*ConfAppend</c> builders and
/// reading back what they wrote, so a formula lives in exactly one place. This class owns three things a
/// per-block append never had to: a single render an operator can diff against a fresh one, a hash that tells
/// the service whether that file is still what it wrote, and an atomic replace so a running server never opens
/// a half-written file.
///
/// <para><b>Rendering, not deriving.</b> <see cref="RenderBody"/> calls the v1 through v15 builders in the same
/// order <c>EnsureConfAppended</c> appends them, concatenates their text, and reduces it with
/// <c>DarlingManagedPostgres.ParseConfText</c> the same way PostgreSQL itself would: last occurrence of a key
/// wins. That is what "one file replaces fifteen appended blocks" means in code — the REDUCTION is new, no
/// FORMULA is.</para>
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
    /// Every value <see cref="Render"/> needs, gathered by the caller (<c>DarlingManagedPostgres</c>, which
    /// alone holds the Windows-only readers) so this type and <see cref="Render"/> stay pure and portable: no
    /// P/Invoke, no file I/O, callable from a plain unit test with literal numbers.
    ///
    /// <para><paramref name="InForceMaxWalSizeMb"/> (#5459) is the <c>max_wal_size</c> the file already on disk
    /// carries, in whole MB, or null when there is no such file, it is a hand edit, or it has no whole-MB figure.
    /// <see cref="RenderBody"/> keeps that rung while it is still within the verdict tolerance of the free-space
    /// reading (<see cref="DarlingManagedPostgres.IsWalSizeWithinDriftOf"/>), so a volume standing next to a
    /// ladder edge does not render a different body from one start to the next. It is an input rather than
    /// something <see cref="RenderBody"/> reads, to keep the render pure: the same inputs, the same bytes.</para>
    ///
    /// <para><paramref name="OperatorPinned"/> (#7370) holds, per <see cref="ManagedOnlyKeys"/> key, the operator's own
    /// active line above the include in <c>postgresql.conf</c> (<see cref="FindOperatorLinesAboveInclude"/>); null or
    /// empty when there is none or the caller did not look. <see cref="RenderBody"/> leaves such a key out of the file:
    /// the include sits at the END of <c>postgresql.conf</c>, so a key written there would override the operator's
    /// line above it.</para>
    ///
    /// <para><paramref name="IsWindowsHost"/> (#11520) is whether the store runs on Windows. <see cref="RenderBody"/> writes the
    /// autovacuum throttle pair (<see cref="DarlingManagedPostgres.BuildWindowsVacuumTickConfAppend"/>) only then, because only a
    /// Windows server sleeps a short cost delay a whole timer tick. The caller sets it from <c>OperatingSystem.IsWindows()</c>, so
    /// this type stays pure and a test renders both platforms.</para>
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
    /// The full file text: the header (formula version, platform, RAM, CPUs, hypertable count, PostgreSQL
    /// major, data-volume free/total — no timestamp, so two renders of the same inputs are byte-identical),
    /// the <see cref="BodyHashPrefix"/> line, then the body. Pure: same <paramref name="inputs"/>, same bytes,
    /// every time.
    /// </summary>
    internal static string Render(RenderInputs inputs)
    {
        var body = RenderBody(inputs);
        var header = RenderHeader(inputs, ComputeBodyHash(body));
        return header + body;
    }

    /// <summary>
    /// The header alone (#4215 design section 2): a fixed explanation, then one <c>#</c> comment per input,
    /// then the <see cref="BodyHashPrefix"/> line. No timestamp — the ONLY thing that can change two renders of
    /// the same inputs is missing here on purpose, because a timestamp would make "byte-identical when nothing
    /// changed" false on every start.
    ///
    /// <para>The two data-volume figures are rounded to the nearest GiB (<see cref="RoundToGiB"/>) for display
    /// only — <see cref="RenderBody"/> still derives from the EXACT bytes in <paramref name="inputs"/>. Free
    /// space on the volume holding the data directory moves by a few kilobytes on its own (this very write
    /// included), and an exact byte count in the header would make two renders that changed nothing PostgreSQL
    /// cares about differ anyway, defeating "byte-identical when nothing changed" and the hand-edit hash alike.
    /// </para>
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
    /// The body alone: one <c>key = 'value'</c> line per setting the v1 through v18 blocks set today, in the
    /// order each key is FIRST introduced (v1 before v2 before v3 ...), holding the value each key has LAST —
    /// exactly what PostgreSQL itself would read from those eighteen blocks appended in order to one file. Every
    /// value is single-quoted and escaped (<c>DarlingManagedPostgres.EscapeConfValue</c>): PostgreSQL accepts a
    /// quoted string for a numeric or boolean GUC too, and quoting uniformly means no value's own content (a
    /// path with a backslash, say) needs a second escaping rule here.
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
    /// Every <see cref="ManagedOnlyKeys"/> key the operator assigns in an active line of <paramref name="postgresqlConf"/>
    /// ABOVE its managed include (#7370), with the last such line. <c>darling-managed.conf</c> is included at the end
    /// of <c>postgresql.conf</c> and so overrides every line above it. <see cref="ManagedConfMigration.Rewrite"/>
    /// (rule 3) moved the lines of the keys that were managed when a store migrated, and its rule 6 makes later runs
    /// no-ops, so a key that became managed afterwards (<c>random_page_cost</c>) keeps the
    /// operator's line where it was, and the first render that carries the key would silently win over it. The
    /// stock <c>#random_page_cost = 4.0</c> line edited in place is the common case.
    ///
    /// <para>A line only counts when <see cref="ManagedConfMigration.ClassifyLines(string)"/> finds it outside every
    /// covered marker block: nothing the product wrote ever counts as an operator line. Empty when the file has no
    /// working include (a legacy conf, which the migration's rule 3 still moves), and a line below the include is
    /// not listed, since it already wins.</para>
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
    /// The owned keys no legacy <c>postgresql.conf</c> block ever wrote, with the value <see cref="RenderBody"/>
    /// derives for each: only <c>darling-managed.conf</c> carries them. <see cref="RenderWithValues"/> writes
    /// that value when the before-snapshot has none, and <see cref="ManagedConfFileSettings.Compare"/> is given
    /// the same map so Step A's verification accepts exactly that addition and nothing else.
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
    /// Renders <c>darling-managed.conf</c> the way Step A's post-start verification needs (#4336):
    /// the SAME owned keys and order <see cref="RenderBody"/> would produce for
    /// <paramref name="inputs"/>, but each owned key's VALUE comes from <paramref name="values"/> — the raw
    /// text <c>pg_file_settings</c> reports as <c>applied</c> for that key — instead of the freshly derived
    /// one. An owned key <see cref="RenderBody"/> would have written that is missing from
    /// <paramref name="values"/> is dropped from the body entirely (it stays at whatever default is already
    /// in force; Step A never invents a value the snapshot did not report), except a <see cref="ManagedOnlyKeys"/>
    /// key, which is written at its derived value. <paramref name="extraKeys"/>
    /// (#4336) carries the keys the rewritten <c>postgresql.conf</c> lost that this render does not own —
    /// for example v12's <c>min_wal_size</c> when the disk reading is not authoritative this start — each
    /// written from <paramref name="values"/>'s snapshot value, in the order given, after every owned key;
    /// a key already written from <paramref name="values"/> above is never duplicated. The header — and
    /// therefore the body hash — is recomputed from the snapshot-valued body, so a fresh <see cref="Render"/>
    /// call over the RESULT reports <see cref="IsHandEdited"/> false: this is what Step A itself just wrote, verified, not
    /// an edit.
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
    /// Reduces builder-appended conf text to one value per key: <paramref name="text"/> parsed with
    /// <c>DarlingManagedPostgres.ParseConfText</c>, keys kept in FIRST-seen order, values overwritten by every
    /// later occurrence — exactly "last occurrence wins", read off in the order a person scanning v1 to v15
    /// would first meet each setting.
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
    /// The body's hash, as the text after <see cref="BodyHashPrefix"/>: lower-case hex SHA-256 over the body's
    /// UTF-8 bytes. Comparing this against what an existing file DECLARES is how <see cref="IsHandEdited"/>
    /// tells a file this class wrote from one an operator has since edited.
    /// </summary>
    internal static string ComputeBodyHash(string body)
        => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(body))).ToLowerInvariant();

    /// <summary>
    /// Splits an existing <see cref="FileName"/>'s text at its <see cref="BodyHashPrefix"/> line: everything
    /// after that line is the body the declared hash is supposed to cover. Not well-formed (and the declared
    /// hash null) when no such line exists — a file from before this design, or one with nothing recognizable
    /// as ours.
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
    /// The <c>max_wal_size</c> an existing <see cref="FileName"/> carries, in whole MB (#5459), for
    /// <see cref="RenderInputs.InForceMaxWalSizeMb"/>. Null for a hand edit (<see cref="IsHandEdited"/>), which
    /// never has its values carried forward, and for a file with no <c>max_wal_size</c> line or one that is not
    /// a whole number of megabytes (v4's fixed <c>4GB</c>, which the file carries when no disk reading was
    /// authoritative).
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
    /// Whether an existing <see cref="FileName"/> is no longer what this class rendered (a "hand
    /// edit"): its body's hash no longer matches what its own header declares. A file with no
    /// recognizable <see cref="BodyHashPrefix"/> line at all counts as a hand edit too — anything this class did
    /// not provably just write is never silently overwritten.
    /// </summary>
    internal static bool IsHandEdited(string existingFileText)
    {
        var parsed = ParseExisting(existingFileText);
        return !parsed.IsWellFormed || !string.Equals(parsed.DeclaredHash, ComputeBodyHash(parsed.Body), StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Whether <see cref="DarlingManagedPostgres.WriteManagedConfFile"/> should replace <paramref
    /// name="existingText"/> on disk with <paramref name="renderedText"/> (#4215 flake fix). The header
    /// describes the inputs as of the last time the BODY changed — <c>data-volume-free-gib</c> and the other
    /// display-only fields in <see cref="RenderHeader"/> can legitimately lag reality between starts, since
    /// free disk space moves on its own. A header-only difference must never trigger a rewrite: two renders
    /// whose bodies are byte-identical are the SAME file for this decision, no matter what their headers say.
    /// Returns <c>false</c> (no rewrite) when there is no existing file to compare — that case writes
    /// unconditionally and never reaches this helper — or when the existing file is a hand edit (<see
    /// cref="IsHandEdited"/>; never silently overwritten) or when its BODY already matches the fresh render's
    /// body byte-for-byte. Pure and portable so a unit test can drive it with literal text.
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
    /// Every key where <paramref name="fileBody"/> (what is on disk) and <paramref name="renderedBody"/> (what a
    /// fresh render would write) disagree — for the hand-edit log line (design step 1) to name each one, rather
    /// than say only that a difference exists.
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
    /// Whether <paramref name="postgresqlConfText"/> already carries a working <c>include</c> of
    /// <see cref="FileName"/> — matched the way PostgreSQL itself would parse the line
    /// (<c>DarlingManagedPostgres.ParseConfText</c>), not by comparing raw text against
    /// <see cref="IncludeLine"/>, so a quoting style PostgreSQL also accepts is not reported missing.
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
    /// Writes <paramref name="content"/> to <paramref name="destPath"/> without ever leaving a reader to observe
    /// a partial file (design step 1): the SAME content goes to <paramref name="destPath"/> + <c>.tmp</c> first,
    /// flushed to disk, then <see cref="File.Move(string, string, bool)"/> replaces the destination. A sharing
    /// violation on the move (another handle has <paramref name="destPath"/> open) retries
    /// <paramref name="maxAttempts"/> times, <paramref name="retryDelay"/> apart, before giving up — the caller
    /// keeps whatever was already at <paramref name="destPath"/> either way.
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
