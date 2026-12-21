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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Darling.Service;

/// <summary>Which step an outcome came from — used only to report a Failed or Unknown result, since both A
/// and Step B share the same tri-state verification shape.</summary>
internal enum ManagedConfMigrationStep
{
    A,
    B,
}

/// <summary>The tri-state verdict of a Step A run: <c>Verified</c> when
/// every applied setting the after-snapshot reports matches the before snapshot; <c>Failed</c> when a
/// mismatch was found and the restore already ran; <c>Unknown</c> when a snapshot itself could not be taken
/// — which side of the write that failure landed on decides the outcome.</summary>
internal enum ManagedConfVerificationStatus
{
    Verified,
    Failed,
    Unknown,
}

/// <summary>
/// The result of <see cref="ManagedConfMigrationRunner.RunStepA"/> or <see cref="ManagedConfMigrationRunner.ResumePending"/>:
/// the status, the mismatched keys a <c>Failed</c> result named (empty otherwise), and the backup path (null only when
/// nothing was written). For <c>Unknown</c>, <c>Detail</c> holds the exception type, message and phase, never file contents.
/// </summary>
internal readonly record struct ManagedConfMigrationOutcome(
    ManagedConfVerificationStatus Status,
    IReadOnlyList<string> MismatchedKeys,
    string? BackupPath,
    ManagedConfMigrationStep Step,
    string? Detail = null);

/// <summary>
/// Drives Step A over <see cref="ManagedConfMigrationSteps"/>, <see cref="ManagedConfFile"/> and
/// <see cref="ManagedConfFileSettings"/>: snapshot the old conf's values, persist that for crash recovery, back up,
/// write the two new files, re-snapshot, compare, then stamp or restore. Every I/O call is a caller-supplied delegate
/// (the real one queries <see cref="ManagedConfFileSettings.SnapshotSql"/>), so tests need no database.
/// </summary>
internal static class ManagedConfMigrationRunner
{
    /// <summary>
    /// Runs Step A once for a conf never migrated before. Order:
    /// <list type="number">
    /// <item>snapshot the old conf (a throw leaves nothing written, <c>Unknown</c>);</item>
    /// <item><see cref="ManagedConfMigrationSteps.WritePending"/> (a throw aborts before the backup, <c>Unknown</c>);</item>
    /// <item><see cref="ManagedConfMigrationSteps.BackupOriginal"/>;</item>
    /// <item><see cref="ManagedConfMigration.Rewrite"/> over <paramref name="derived"/>, collecting the keys it dropped
    /// that this render does not derive (#4336);</item>
    /// <item><see cref="ManagedConfFile.RenderWithValues"/> over the before snapshot's applied values plus those keys;</item>
    /// <item>the rewrite's log lines through <paramref name="logger"/>;</item>
    /// <item><see cref="ManagedConfMigrationSteps.WriteTwoSteps"/>;</item>
    /// <item>re-snapshot (a throw restores both files via <see cref="ManagedConfMigrationSteps.RestoreOriginal"/>,
    /// deletes the pending file, no stamp, <c>Unknown</c>);</item>
    /// <item><see cref="ManagedConfFileSettings.Compare"/> the snapshots;</item>
    /// <item>a match: <see cref="ManagedConfMigrationSteps.WriteVerifiedStamp"/>, delete pending, <c>Verified</c>.
    /// A mismatch: restore, delete pending, <c>Failed</c> with the mismatched keys.</item>
    /// </list>
    /// </summary>
    internal static async Task<ManagedConfMigrationOutcome> RunStepA(
        string dataDir,
        Func<CancellationToken, Task<IReadOnlyList<FileSettingRow>>> snapshot,
        IReadOnlyDictionary<string, string> derived,
        ManagedConfFile.RenderInputs inputs,
        int port,
        DateTime utcNow,
        ILogger logger,
        CancellationToken ct)
    {
        var postgresqlConfPath = Path.Combine(dataDir, "postgresql.conf");
        var managedConfPath = Path.Combine(dataDir, ManagedConfFile.FileName);
        string? priorManagedText = File.Exists(managedConfPath) ? File.ReadAllText(managedConfPath) : null;

        IReadOnlyList<FileSettingRow> before;
        try
        {
            before = await snapshot(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ct.IsCancellationRequested is false)
        {
            /* Nothing has been written yet — the before-snapshot-throws case. Nothing to restore. */
            var detail = FormattableString.Invariant($"before-snapshot: {ex.GetType().Name}: {ex.Message}");
            logger.LogWarning(
                "The #4215 conf migration's before-snapshot failed for {DataDirectory}: {Detail}", dataDir, detail);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Unknown, Array.Empty<string>(), null, ManagedConfMigrationStep.A, detail);
        }

        try
        {
            ManagedConfMigrationSteps.WritePending(dataDir, before, priorManagedText);
        }
        catch (IOException ex)
        {
            /* The pending file could not be written — abort before BackupOriginal, nothing changed. */
            var detail = FormattableString.Invariant($"pending write: {ex.GetType().Name}: {ex.Message}");
            logger.LogWarning(
                "The #4215 conf migration's pending-file write failed for {DataDirectory}: {Detail}", dataDir, detail);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Unknown, Array.Empty<string>(), null, ManagedConfMigrationStep.A, detail);
        }

        var backupPath = ManagedConfMigrationSteps.BackupOriginal(dataDir, postgresqlConfPath, utcNow);

        var beforeValues = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var row in before)
        {
            if (row.Applied && row.Name is not null && row.Setting is not null)
            {
                beforeValues[row.Name] = row.Setting;
            }
        }

        /* #4336: a carried maintenance_work_mem goes through the SAME cap ManagedConfFile.RenderBody's
           v14 block uses for a freshly derived value — NeedsLegacyMaintenanceWorkMemCap over this running major,
           MaintenanceWorkMemCapMb as the ceiling — so a pre-#3909 2048MB BEFORE snapshot lands in
           darling-managed.conf capped, not carried verbatim into a value PostgreSQL 17 and earlier reject. */
        var postgresMajorForCap = inputs.PostgresMajor > 0 ? inputs.PostgresMajor : (int?)null;
        if (beforeValues.TryGetValue(DarlingManagedPostgres.MaintenanceWorkMemSetting, out var maintenanceWorkMemBefore)
            && DarlingManagedPostgres.NeedsLegacyMaintenanceWorkMemCap(postgresMajorForCap, maintenanceWorkMemBefore))
        {
            beforeValues[DarlingManagedPostgres.MaintenanceWorkMemSetting] =
                FormattableString.Invariant($"{DarlingManagedPostgres.MaintenanceWorkMemCapMb}MB");
        }

        var postgresqlConfText = File.ReadAllText(postgresqlConfPath);
        var rewrite = ManagedConfMigration.Rewrite(postgresqlConfText, derived, port);

        /* The keys the rewrite dropped as Ours (design rule 2, ManagedConfMigration.Rewrite) that this
           render does not itself derive a value for — v12's min_wal_size when the disk reading is not
           authoritative, for example. Without carrying the BEFORE snapshot's value forward, the managed
           file simply has nothing for that key, the after-snapshot loses it, and Compare reports a mismatch
           on every start. */
        var classifiedBefore = ManagedConfMigration.ClassifyLines(postgresqlConfText, port);
        var droppedKeys = new List<string>();
        foreach (var line in classifiedBefore)
        {
            if (line.Classification == ManagedConfMigration.ConfLineClassification.Ours
                && line.Key is not null
                && !derived.ContainsKey(line.Key)
                && beforeValues.ContainsKey(line.Key)
                && !droppedKeys.Exists(k => string.Equals(k, line.Key, StringComparison.OrdinalIgnoreCase)))
            {
                droppedKeys.Add(line.Key);
            }
        }

        var newManagedConfText = ManagedConfFile.RenderWithValues(inputs, beforeValues, droppedKeys);

        foreach (var entry in rewrite.Log)
        {
            logger.LogInformation("{Message}", entry.Message);
        }

        /* #4336: if any product marker survives the rewrite — an unclassified or hand-edited marker line
           this rewrite kept verbatim — the file classifies Legacy again on the very next start
           (ManagedConfMigrationState.Classify), and EnsureConfAppended then re-appends the missing blocks
           at the end, after the moved operator lines, overriding them. Abort BEFORE any write — nothing on
           disk has changed yet — and report Failed rather than let that happen silently. */
        var survivingMarker = Array.Find(DarlingManagedPostgres.AllManagedConfMarkers,
            marker => rewrite.NewConfText.Contains(marker, StringComparison.Ordinal));
        if (survivingMarker is not null)
        {
            var markerDetail = FormattableString.Invariant($"rewrite: a product marker survived the rewrite: {survivingMarker}");
            logger.LogWarning(
                "The #4215 conf migration's rewrite for {DataDirectory} left a product marker in the new postgresql.conf; aborting before any write. {Detail}",
                dataDir, markerDetail);
            ManagedConfMigrationSteps.DeletePending(dataDir);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Failed, Array.Empty<string>(), backupPath, ManagedConfMigrationStep.A, markerDetail);
        }

        ManagedConfMigrationSteps.WriteTwoSteps(dataDir, newManagedConfText, rewrite.NewConfText);

        IReadOnlyList<FileSettingRow> after;
        try
        {
            after = await snapshot(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ct.IsCancellationRequested is false)
        {
            /* The after-snapshot throws — restore both files to their exact pre-migration bytes, no
               stamp, delete the pending file, report Unknown. */
            var detail = FormattableString.Invariant($"after-snapshot: {ex.GetType().Name}: {ex.Message}");
            logger.LogWarning(
                "The #4215 conf migration's after-snapshot failed for {DataDirectory}: {Detail}", dataDir, detail);
            ManagedConfMigrationSteps.RestoreOriginal(dataDir, backupPath, priorManagedText);
            ManagedConfMigrationSteps.DeletePending(dataDir);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Unknown, Array.Empty<string>(), backupPath, ManagedConfMigrationStep.A, detail);
        }

        return CompareAndFinish(dataDir, backupPath, priorManagedText, newManagedConfText, before, after);
    }

    /// <summary>
    /// Resumes a run left <c>PendingVerify</c> by a crash after <see cref="ManagedConfMigrationSteps.WriteTwoSteps"/>:
    /// reads the persisted before snapshot (<see cref="ManagedConfMigrationSteps.TryReadPending"/>), takes a fresh after
    /// snapshot, and runs the same tail as <see cref="RunStepA"/>. A snapshot throw restores, deletes pending, <c>Unknown</c>.
    /// A pending file that cannot be parsed (#4336) restores from <paramref name="backupPath"/>, deletes pending and reports
    /// <c>Failed</c> not <c>Unknown</c>, so the store-settings alert fires instead of staying silent on a stuck PendingVerify.
    /// </summary>
    internal static async Task<ManagedConfMigrationOutcome> ResumePending(
        string dataDir,
        Func<CancellationToken, Task<IReadOnlyList<FileSettingRow>>> snapshot,
        string backupPath,
        CancellationToken ct,
        ILogger? logger = null)
    {
        if (!ManagedConfMigrationSteps.TryReadPending(dataDir, out var before, out var priorManagedText))
        {
            const string detail = "resume: the pending file exists but could not be parsed";
            logger?.LogWarning(
                "The #4215 conf migration's pending file for {DataDirectory} could not be parsed; restoring from backup and reporting Failed.", dataDir);
            ManagedConfMigrationSteps.RestoreOriginal(dataDir, backupPath, priorManagedText: null);
            ManagedConfMigrationSteps.DeletePending(dataDir);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Failed, Array.Empty<string>(), backupPath, ManagedConfMigrationStep.A, detail);
        }

        var managedConfPath = Path.Combine(dataDir, ManagedConfFile.FileName);
        var currentManagedConfText = File.Exists(managedConfPath) ? File.ReadAllText(managedConfPath) : string.Empty;

        IReadOnlyList<FileSettingRow> after;
        try
        {
            after = await snapshot(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ct.IsCancellationRequested is false)
        {
            var detail = FormattableString.Invariant($"resume: {ex.GetType().Name}: {ex.Message}");
            logger?.LogWarning(
                "The #4215 conf migration's resume after-snapshot failed for {DataDirectory}: {Detail}", dataDir, detail);
            ManagedConfMigrationSteps.RestoreOriginal(dataDir, backupPath, priorManagedText);
            ManagedConfMigrationSteps.DeletePending(dataDir);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Unknown, Array.Empty<string>(), backupPath, ManagedConfMigrationStep.A, detail);
        }

        return CompareAndFinish(dataDir, backupPath, priorManagedText, currentManagedConfText, before, after);
    }

    private static ManagedConfMigrationOutcome CompareAndFinish(
        string dataDir,
        string backupPath,
        string? priorManagedText,
        string newManagedConfText,
        IReadOnlyList<FileSettingRow> before,
        IReadOnlyList<FileSettingRow> after)
    {
        var (match, mismatches) = ManagedConfFileSettings.Compare(before, after, ManagedConfFile.ManagedOnlyKeys);

        if (match)
        {
            ManagedConfMigrationSteps.WriteVerifiedStamp(dataDir, newManagedConfText);
            ManagedConfMigrationSteps.DeletePending(dataDir);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Verified, Array.Empty<string>(), backupPath, ManagedConfMigrationStep.A);
        }

        ManagedConfMigrationSteps.RestoreOriginal(dataDir, backupPath, priorManagedText);
        ManagedConfMigrationSteps.DeletePending(dataDir);
        return new ManagedConfMigrationOutcome(
            ManagedConfVerificationStatus.Failed, mismatches, backupPath, ManagedConfMigrationStep.A);
    }

    /// <summary>
    /// Re-verification of a <see cref="ManagedConfMigrationState.Kind.MigratedUnstamped"/> store: every error row in a fresh
    /// <c>pg_file_settings</c> snapshot whose <c>sourcefile</c> file name is <see cref="ManagedConfFile.FileName"/> (by
    /// <see cref="Path.GetFileName(string)"/>, not a suffix match, so <c>old-darling-managed.conf</c> is a different file),
    /// except <see cref="DarlingStoreHostProfile.CommandLineOnlyKeys"/>. The command line always outranks the file for those,
    /// so PostgreSQL reports <c>error = 'setting could not be applied'</c> on every start. <c>HasError</c> is true for any
    /// other error row, including one with no <c>Name</c>.
    /// </summary>
    internal static (bool HasError, IReadOnlyList<string> MismatchedKeys) FindUnstampedManagedFileErrors(
        IReadOnlyList<FileSettingRow> rows)
    {
        var hasError = false;
        var mismatchedKeys = new List<string>();
        foreach (var row in rows)
        {
            if (row.Error is null || row.SourceFile is null
                || !string.Equals(Path.GetFileName(row.SourceFile), ManagedConfFile.FileName, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (row.Name is not null && Array.IndexOf(DarlingStoreHostProfile.CommandLineOnlyKeys, row.Name) >= 0)
            {
                continue;
            }

            hasError = true;
            if (row.Name is not null)
            {
                mismatchedKeys.Add(row.Name);
            }
        }

        return (hasError, mismatchedKeys);
    }

    /// <summary>
    /// Step B: after <c>darling-managed.conf</c> is rendered and written, checks that <paramref name="rows"/> (a fresh
    /// <c>pg_file_settings</c> snapshot) shows every key <paramref name="renderedText"/> declares with the rendered value
    /// and no error, from a row whose file name is <see cref="ManagedConfFile.FileName"/> (#4336, by
    /// <see cref="Path.GetFileName(string)"/>, not a suffix match). <c>applied</c> may be false, since an operator line below
    /// the include can override it. Only the value and the absence of an error matter.
    /// <para><see cref="DarlingStoreHostProfile.CommandLineOnlyKeys"/> are skipped: <c>BuildServerRuntimeOptions</c> starts
    /// PostgreSQL with them on the <c>pg_ctl -o "-c ..."</c> command line, which outranks the conf file. An exposed store's
    /// <c>listen_addresses</c> carries the network IP while the file renders loopback only (#4215), so PostgreSQL reports the
    /// file row as <c>setting could not be applied</c>. Comparing them would fail Step B on every start.</para>
    /// </summary>
    internal static ManagedConfMigrationOutcome VerifyStepB(
        string dataDir,
        IReadOnlyList<FileSettingRow> rows,
        string renderedText,
        string? previousText)
    {
        var byKey = new Dictionary<string, List<FileSettingRow>>(StringComparer.OrdinalIgnoreCase);
        foreach (var row in rows)
        {
            if (row.Name is null || row.SourceFile is null
                || !string.Equals(Path.GetFileName(row.SourceFile), ManagedConfFile.FileName, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (!byKey.TryGetValue(row.Name, out var list))
            {
                list = new List<FileSettingRow>();
                byKey[row.Name] = list;
            }

            list.Add(row);
        }

        var mismatchedKeys = new List<string>();
        foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(renderedText))
        {
            if (Array.IndexOf(DarlingStoreHostProfile.CommandLineOnlyKeys, name) >= 0)
            {
                continue;
            }

            var ok = byKey.TryGetValue(name, out var candidates)
                && candidates.Exists(r => r.Error is null && string.Equals(r.Setting, value, StringComparison.Ordinal));
            if (!ok)
            {
                mismatchedKeys.Add(name);
            }
        }

        var managedConfPath = Path.Combine(dataDir, ManagedConfFile.FileName);

        if (mismatchedKeys.Count == 0)
        {
            ManagedConfMigrationSteps.WriteVerifiedStamp(dataDir, renderedText);
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Verified, Array.Empty<string>(), null, ManagedConfMigrationStep.B);
        }

        if (previousText is not null)
        {
            if (!ManagedConfFile.TryReplaceAtomic(
                    managedConfPath,
                    previousText,
                    ManagedConfFile.DefaultMaxReplaceAttempts,
                    ManagedConfFile.DefaultReplaceRetryDelay,
                    out var restoreError))
            {
                throw new IOException(
                    FormattableString.Invariant($"Failed to restore {managedConfPath}."), restoreError);
            }
        }

        return new ManagedConfMigrationOutcome(
            ManagedConfVerificationStatus.Failed, mismatchedKeys, null, ManagedConfMigrationStep.B);
    }

    /// <summary>
    /// One Information line per key that changed between <paramref name="previousText"/> and the fresh render, for Step B's
    /// log: the key, its old value (<c>(unset)</c> if none), the new value, and the <see cref="ManagedConfFile.RenderInputs"/>
    /// that produced it.
    /// </summary>
    internal static string FormatStepBChangeLog(
        IReadOnlyList<(string Key, string? Old, string New)> changes,
        ManagedConfFile.RenderInputs inputs)
    {
        var lines = new List<string>(changes.Count);
        foreach (var (key, old, @new) in changes)
        {
            lines.Add(FormattableString.Invariant(
                $"{key}: {old ?? "(unset)"} -> {@new} (RAM {inputs.RamBytes / (1024 * 1024)} MB, authoritative {inputs.RamAuthoritative}; platform {inputs.Platform}; PG {inputs.PostgresMajor}; CPUs {inputs.ProcessorCount}; hypertables {inputs.HypertableCount})"));
        }

        return string.Join("\n", lines);
    }

    /// <summary>
    /// Diffs <paramref name="previousText"/> (null when none) against <paramref name="renderedText"/> key by key for
    /// <see cref="FormatStepBChangeLog"/>. Only keys whose value changed are returned.
    /// </summary>
    internal static IReadOnlyList<(string Key, string? Old, string New)> DiffStepBChanges(
        string? previousText, string renderedText)
    {
        var oldValues = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (previousText is not null)
        {
            foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(previousText))
            {
                oldValues[name] = value;
            }
        }

        var changes = new List<(string Key, string? Old, string New)>();
        foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(renderedText))
        {
            var hadOld = oldValues.TryGetValue(name, out var old);
            if (!hadOld || !string.Equals(old, value, StringComparison.Ordinal))
            {
                changes.Add((name, hadOld ? old : null, value));
            }
        }

        return changes;
    }
}
