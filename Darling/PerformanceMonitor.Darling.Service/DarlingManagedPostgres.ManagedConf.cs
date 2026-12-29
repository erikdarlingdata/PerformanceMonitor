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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    /// <summary>
    /// Marker-guarded conf append, re-checked on EVERY start to heal a crash between initdb and the first append (without
    /// shared_preload_libraries, CREATE EXTENSION fails).
    ///
    /// <para>Takes the data directory because the store upgrade (#1706) must apply the same blocks to the new cluster BEFORE
    /// pg_upgrade: TimescaleDB cannot restore into a server that has not preloaded it. Windows-only for
    /// <see cref="DarlingStoreUpgrade.TryReadDataDirectoryMajor"/>.</para>
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal void EnsureConfAppended(string dataDirectory) => EnsureConfAppended(dataDirectory, null);

    /* ===================== darling-managed.conf (#4215): the one service-owned settings file =====================
       EnsureConfAppended above and its v1-v15 blocks run ONLY on a Legacy conf (ManagedConfMigrationState.Classify):
       the blocks are appended when a postgresql.conf still carries them, or is missing the managed include.
       ManagedConfMigrationRunner.Rewrite (#4336) then migrates that conf, post-start, dropping every block's own
       line and adding the managed include — from the NEXT start on, darling-managed.conf is the only file that
       carries these settings. */

    /// <summary>
    /// Gathers this host's values for <see cref="ManagedConfFile.RenderInputs"/> with the SAME readers v3/v5/v7/v8/v12/v13 use
    /// (<see cref="GetTotalPhysicalMemoryBytes"/>, <see cref="TryGetAuthoritativePhysicalMemoryBytes"/>, <see cref="TryReadDataVolumeSpace"/>,
    /// <see cref="TimescaleSupport.HypertableCount"/>, <see cref="ReadConfAssignments"/>), so a fresh render agrees with the old blocks.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal ManagedConfFile.RenderInputs GatherManagedConfRenderInputs(string dataDirectory, int postgresMajor)
    {
        var confPath = Path.Combine(dataDirectory, "postgresql.conf");
        var ramBytes = GetTotalPhysicalMemoryBytes();
        var ramAuthoritative = TryGetAuthoritativePhysicalMemoryBytes(out _);
        var diskAuthoritative = TryReadDataVolumeSpace(dataDirectory, out var freeBytes, out var totalBytes);
        var preloadChain = ReadConfAssignments(confPath, PreloadSetting);
        var effectivePreload = preloadChain.Count == 0 ? null : preloadChain[^1].Value;

        /* #7370: the operator lines above the include that a key managed only by this file would override. */
        IReadOnlyDictionary<string, ManagedConfFile.OperatorPinnedLine>? operatorPinned = null;
        try
        {
            if (File.Exists(confPath))
            {
                operatorPinned = ManagedConfFile.FindOperatorLinesAboveInclude(File.ReadAllText(confPath));
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning("Could not read {Path} for operator lines above the include ({Message}).", confPath, ex.Message);
        }

        /* #7370: once per start, for each key the managed file leaves out because postgresql.conf assigns it above the
           include. The start path's WriteManagedConfFile and the post-start Legacy Step A both gather their inputs
           here, and a start takes only one of the two, so the line is logged here and not in either caller. */
        if (operatorPinned is not null)
        {
            foreach (var (key, pinned) in operatorPinned)
            {
                _logger.LogInformation(
                    "{Key} = {Value} on line {Line} of postgresql.conf, above the include of {ManagedFile}, stays in force: the managed file leaves the key out rather than override it. Remove or comment out that line to let the managed value apply.",
                    key, pinned.Value, pinned.Line, ManagedConfFile.FileName);
            }
        }

        return new ManagedConfFile.RenderInputs(
            ManagedConfFile.CurrentFormulaVersion,
            "Windows",
            ramBytes,
            ramAuthoritative,
            Environment.ProcessorCount,
            TimescaleSupport.HypertableCount,
            postgresMajor,
            freeBytes,
            totalBytes,
            diskAuthoritative,
            _config.Port,
            effectivePreload,
            OperatorPinned: operatorPinned,
            IsWindowsHost: OperatingSystem.IsWindows());
    }

    /// <summary>
    /// Renders and, unless the file on disk is a hand edit (<see cref="ManagedConfFile.IsHandEdited"/>) or its BODY already matches the fresh
    /// body, replaces <c>darling-managed.conf</c> (<see cref="ManagedConfFile.ShouldReplaceManagedConf"/>, #4215). A header-only difference
    /// (<c>data-volume-free-gib</c> crossing a rounding boundary) never rewrites. Always ensures the <c>include</c> line is present in
    /// <c>postgresql.conf</c>. Never throws: an I/O failure is reported in the result and the file in force stays in force.
    /// <paramref name="binDirectory"/> is the runtime about to start, which decides whether <c>pg_prewarm</c> is in the list (#13984).
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal ManagedConfWriteResult WriteManagedConfFile(string dataDirectory, int postgresMajor, string? binDirectory = null)
    {
        var managedPath = Path.Combine(dataDirectory, ManagedConfFile.FileName);
        var inputs = GatherManagedConfRenderInputs(dataDirectory, postgresMajor);

        /* #13984: checked on every start, because the runtime under the same path can change between two starts. */
        string? missingPrewarmPath = null;
        if (binDirectory is not null)
        {
            var prewarmPath = PrewarmLibraryPath(binDirectory);
            inputs = inputs with { PrewarmLibraryPresent = File.Exists(prewarmPath) };
            missingPrewarmPath = inputs.PrewarmLibraryPresent == true ? null : prewarmPath;
        }

        string? existingText = null;
        try
        {
            if (File.Exists(managedPath))
            {
                existingText = File.ReadAllText(managedPath);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning("Could not read {Path} ({Message}); writing a fresh one.", managedPath, ex.Message);
        }

        /* #5459: the free-space reading moves by a few hundred MB between two starts on a busy machine. Read next
           to a ladder edge (16, 32, 64 or 128 GiB free) it would derive another max_wal_size from nothing but that
           churn, give the body another hash, and rewrite a file nothing had changed. The file's own rung is an
           input to the render, kept while it is within the tolerance the settings check and the stored verdicts
           already share (IsWalSizeWithinDriftOf); halved or doubled headroom still moves it. A hand edit is
           never read, so its diff against a fresh render below is still the plain derivation. */
        if (existingText is not null)
        {
            inputs = inputs with { InForceMaxWalSizeMb = ManagedConfFile.ReadInForceMaxWalSizeMb(existingText) };
        }

        var rendered = ManagedConfFile.Render(inputs);
        var renderOverride = TestOnlyRenderOverride.Value;
        if (renderOverride is not null)
        {
            rendered = renderOverride(rendered);
        }

        if (existingText is not null && ManagedConfFile.IsHandEdited(existingText))
        {
            var existingBody = ManagedConfFile.ParseExisting(existingText).Body;
            var renderedBody = ManagedConfFile.ParseExisting(rendered).Body;
            var diffs = ManagedConfFile.DiffBodyKeys(existingBody, renderedBody);
            foreach (var diff in diffs)
            {
                _logger.LogWarning(
                    "{Path} was hand-edited: {Key} = {FileValue} stays in force (a fresh render would write {RenderedValue}).",
                    managedPath, diff.Key, diff.FileValue ?? "(absent)", diff.RenderedValue ?? "(absent)");
            }

            LogMissingPrewarmLibrary(missingPrewarmPath, managedPath, keptText: existingText);
            EnsureManagedIncludeLine(dataDirectory);
            return new ManagedConfWriteResult(Written: false, HandEdited: true, WriteFailed: false, rendered, diffs);
        }

        if (!ManagedConfFile.ShouldReplaceManagedConf(existingText, rendered))
        {
            LogMissingPrewarmLibrary(missingPrewarmPath, managedPath, keptText: existingText);
            EnsureManagedIncludeLine(dataDirectory);
            return new ManagedConfWriteResult(Written: false, HandEdited: false, WriteFailed: false, rendered, []);
        }

        if (!ManagedConfFile.TryReplaceAtomic(
                managedPath, rendered, ManagedConfFile.DefaultMaxReplaceAttempts, ManagedConfFile.DefaultReplaceRetryDelay, out var writeError))
        {
            _logger.LogError(
                writeError,
                "Could not update {Path}; the file already in force stays in force.",
                managedPath);
            LogMissingPrewarmLibrary(missingPrewarmPath, managedPath, keptText: existingText);
            EnsureManagedIncludeLine(dataDirectory);
            return new ManagedConfWriteResult(Written: false, HandEdited: false, WriteFailed: true, rendered, []);
        }

        _logger.LogInformation(
            existingText is null ? "Wrote {Path}" : "Updated {Path}",
            managedPath);
        LogMissingPrewarmLibrary(missingPrewarmPath, managedPath, keptText: rendered);
        EnsureManagedIncludeLine(dataDirectory);
        return new ManagedConfWriteResult(Written: true, HandEdited: false, WriteFailed: false, rendered, [], PreviousText: existingText, Inputs: inputs);
    }

    /// <summary>
    /// Says what a runtime without <see cref="PrewarmLibrary"/> means for this start (#13984). <paramref name="keptText"/> is the managed
    /// file that is now on disk: one the service could not write can still name the library, and <c>postgres -C</c> does not catch that.
    /// </summary>
    private void LogMissingPrewarmLibrary(string? missingPath, string managedPath, string? keptText)
    {
        if (missingPath is null)
        {
            return;
        }

        var preload = ParseConfText(keptText).LastOrDefault(a => a.Name.Equals(PreloadSetting, StringComparison.OrdinalIgnoreCase)).Value;
        if (ParsePreloadList(preload).Contains(PrewarmLibrary, StringComparer.OrdinalIgnoreCase))
        {
            _logger.LogError(
                "{Path} is not there, and {ManagedPath} still names {Library} in shared_preload_libraries. PostgreSQL does not start with a library it cannot load. Take {Library} out of that line, or put the file back.",
                missingPath, managedPath, PrewarmLibrary, PrewarmLibrary);
            return;
        }

        _logger.LogWarning(
            "{Path} is not there, so {ManagedPath} leaves {Library} out of shared_preload_libraries: PostgreSQL does not start with a library it cannot load. The first reads after a restart come from disk until the runtime has it.",
            missingPath, managedPath, PrewarmLibrary);
    }

    /// <summary>
    /// Appends <see cref="ManagedConfFile.IncludeLine"/> to <c>postgresql.conf</c> when missing, with a warning on the next start if an operator
    /// removed it. An include PostgreSQL parses the same way (<see cref="ManagedConfFile.HasManagedInclude"/>) is never moved or duplicated.
    /// </summary>
    internal void EnsureManagedIncludeLine(string dataDirectory)
    {
        var confPath = Path.Combine(dataDirectory, "postgresql.conf");
        var conf = File.ReadAllText(confPath);
        if (ManagedConfFile.HasManagedInclude(conf))
        {
            return;
        }

        File.AppendAllText(confPath, "\n" + ManagedConfFile.IncludeLine + "\n");
        _logger.LogWarning(
            "{ConfPath} had no include of {ManagedFile} — appended it back. There is no way to opt out of the managed settings file.",
            confPath, ManagedConfFile.FileName);
    }

    /// <summary>
    /// The <c>postgres -C</c> validation: parses every configuration file this data directory's postgresql.conf reaches, <c>darling-managed.conf</c>
    /// included, without starting a postmaster. <c>-C</c> FIRST is load-bearing: PostgreSQL skips its "refuses to run as an administrator" check
    /// only when <c>-C</c> is the first argument, and this service can run under LocalSystem or an admin domain account.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static async Task<(bool Valid, string Output)> ValidateManagedConfAsync(
        string binDirectory, string dataDirectory, CancellationToken cancellationToken)
    {
        var postgresExe = Path.Combine(binDirectory, "postgres.exe");
        var (exitCode, output) = await RunToolAsync(
            postgresExe, $"-C shared_buffers -D \"{dataDirectory}\"", s_confValidateTimeout, cancellationToken);
        return (exitCode == 0, output);
    }

    /// <summary>
    /// The recovery message for a rejected <c>darling-managed.conf</c>: a line after the include in <c>postgresql.conf</c>, or
    /// <c>ALTER SYSTEM</c> once a store is running on it.
    /// </summary>
    internal static string BuildManagedConfValidationFailureMessage(string dataDirectory, string postgresOutput)
        => $"{ManagedConfFile.FileName} in {dataDirectory} was rejected by postgres -C: {postgresOutput}\n" +
           "Fix the rejected setting with a line after 'include ''darling-managed.conf''' in " +
           $"{Path.Combine(dataDirectory, "postgresql.conf")}, or with ALTER SYSTEM once the store is running.";

    /// <summary>
    /// Everything <see cref="EnsureRunningAsync"/> needs before it can start a server on this data directory (#4215): write and validate the
    /// managed file, and fall back to the last file that started cleanly rather than repeat a start failure. Service-owned start path only.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal async Task EnsureManagedConfReadyAsync(string binDirectory, string dataDirectory, CancellationToken cancellationToken)
    {
        var postgresMajor = DarlingStoreUpgrade.TryReadDataDirectoryMajor(dataDirectory) ?? 0;
        LastManagedConfWriteResult = WriteManagedConfFile(dataDirectory, postgresMajor, binDirectory);
        LastStartUsedLastGoodManagedConf = false;

        var (valid, output) = await ValidateManagedConfAsync(binDirectory, dataDirectory, cancellationToken);
        if (valid)
        {
            return;
        }

        var managedPath = Path.Combine(dataDirectory, ManagedConfFile.FileName);
        var lastGoodPath = Path.Combine(dataDirectory, ManagedConfFile.LastGoodFileName);
        if (File.Exists(lastGoodPath))
        {
            File.Copy(lastGoodPath, managedPath, overwrite: true);
            var (validAfterRestore, outputAfterRestore) = await ValidateManagedConfAsync(binDirectory, dataDirectory, cancellationToken);
            if (validAfterRestore)
            {
                LastStartUsedLastGoodManagedConf = true;
                _logger.LogError(
                    "{Message} Restored {LastGood}, which still starts.",
                    BuildManagedConfValidationFailureMessage(dataDirectory, output), lastGoodPath);
                return;
            }

            throw new InvalidOperationException(BuildManagedConfValidationFailureMessage(dataDirectory, outputAfterRestore));
        }

        throw new InvalidOperationException(BuildManagedConfValidationFailureMessage(dataDirectory, output));
    }

    /// <summary>
    /// Copies the file this start just proved PostgreSQL accepts to <see cref="ManagedConfFile.LastGoodFileName"/>, the fallback for a later
    /// start whose render this runtime refuses. Never throws: a failed copy leaves the previous last-good file as it was.
    /// </summary>
    internal void SaveLastGoodManagedConf(string dataDirectory)
    {
        var managedPath = Path.Combine(dataDirectory, ManagedConfFile.FileName);
        var lastGoodPath = Path.Combine(dataDirectory, ManagedConfFile.LastGoodFileName);
        try
        {
            File.Copy(managedPath, lastGoodPath, overwrite: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "Could not update {LastGood} after a successful start ({Message}). A future rejected render would have nothing to fall back to.",
                lastGoodPath, ex.Message);
        }
    }

    /// <summary>
    /// The v12 ALTER SYSTEM check (#3802): one Warning per WAL key <c>postgresql.auto.conf</c> assigns, since that file wins
    /// over the block. It edits nothing (<c>ALTER SYSTEM RESET</c> is the operator's move). Never throws: an unreadable
    /// auto.conf counts as no overrides. Separate from <see cref="EnsureConfAppended"/> so a test can fake the file.
    /// </summary>
    internal void LogWalSizingAutoConfOverrides(string dataDirectory, WalSettings derived)
    {
        var autoConfPath = Path.Combine(dataDirectory, "postgresql.auto.conf");
        string? autoConf;
        try
        {
            autoConf = File.Exists(autoConfPath) ? File.ReadAllText(autoConfPath) : null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogDebug("v12 WAL sizing: could not read {AutoConf} to check for ALTER SYSTEM overrides ({Message}); the block is authored regardless.", autoConfPath, ex.Message);
            return;
        }

        foreach (var (name, value) in FindWalSizingAutoConfOverrides(autoConf))
        {
            var derivedText = name switch
            {
                "max_wal_size" => FormattableString.Invariant($"{derived.MaxWalSizeMb}MB"),
                "min_wal_size" => FormattableString.Invariant($"{derived.MinWalSizeMb}MB"),
                _ => CheckpointCompletionTargetPin + " (or PostgreSQL's default on 14+)",
            };
            _logger.LogWarning(
                "postgresql.auto.conf sets {Setting} = {Value} (an ALTER SYSTEM override). PostgreSQL reads postgresql.auto.conf AFTER postgresql.conf, so that value wins over the v12 WAL-sizing block's derived {Derived} and the block is inert for this setting until the override is removed (ALTER SYSTEM RESET {Setting}, then reload). This service does not edit postgresql.auto.conf; the block is authored regardless so the file records what the product derived.",
                name, value, derivedText, name);
        }
    }

    /// <summary>
    /// The AUTHORITATIVE free/total read of the volume holding <paramref name="dataDirectory"/> (#3802), the call the upgrade's
    /// headroom check makes (<see cref="DarlingStoreUpgrade.ReadVolumeSpace"/>). Honours mounted folders, and free is what
    /// the service account can use (quotas). False with zeros, logged at Warning, when it cannot be read.
    /// <paramref name="readVolumeSpace"/> replaces the read for tests.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal bool TryReadDataVolumeSpace(
        string dataDirectory, out long freeBytes, out long totalBytes,
        Func<string, (long AvailableFreeBytes, long TotalBytes)>? readVolumeSpace = null)
    {
        try
        {
            (freeBytes, totalBytes) = (readVolumeSpace ?? TestOnlyVolumeSpaceReader ?? DarlingStoreUpgrade.ReadVolumeSpace)(dataDirectory);
            if (freeBytes >= 0 && totalBytes > 0)
            {
                return true;
            }

            _logger.LogWarning("Could not read the free space on the volume holding {DataDirectory} (the volume reported no size).", dataDirectory);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
        {
            _logger.LogWarning("Could not read the free space on the volume holding {DataDirectory} ({Message}).", dataDirectory, ex.Message);
        }

        freeBytes = 0;
        totalBytes = 0;
        return false;
    }

    /// <summary>
    /// Total physical RAM in bytes, read once per bootstrap to size the v3 memory block. Uses <c>GlobalMemoryStatusEx</c>
    /// (<c>ullTotalPhys</c>), falling back to the GC's total available memory, then to a conservative 4 GB, so sizing never runs on a zero reading.
    /// </summary>
    private long GetTotalPhysicalMemoryBytes()
        => TryGetAuthoritativePhysicalMemoryBytes(out var authoritative)
            ? authoritative
            : GC.GetGCMemoryInfo().TotalAvailableMemoryBytes is var gcTotal && gcTotal > 0
                ? gcTotal
                : MemoryFallbackRamBytes;

    /// <summary>
    /// The AUTHORITATIVE physical-RAM read: true only when <c>GlobalMemoryStatusEx</c> reported the installed memory (#2845). The fallback in
    /// <see cref="GetTotalPhysicalMemoryBytes"/> is a LIVE GC snapshot that varies between calls and sits under true RAM. v8 re-evaluates on
    /// EVERY start, so it does nothing without an authoritative reading: a rare Win32 failure would otherwise mint a novel fingerprint and
    /// derive from the low guess.
    /// </summary>
    private bool TryGetAuthoritativePhysicalMemoryBytes(out long totalPhysicalMemoryBytes)
    {
        if (TryReadWindowsPhysicalMemoryBytes(out totalPhysicalMemoryBytes, out var win32Error, out var thrown))
        {
            return true;
        }

        if (thrown is not null)
        {
            _logger.LogWarning("Could not query total physical memory ({Message}); sizing Postgres memory from a fallback.", thrown.Message);
        }
        else
        {
            _logger.LogWarning(
                "GlobalMemoryStatusEx did not return total physical memory (Win32 error {Error}); sizing Postgres memory from a fallback.",
                win32Error);
        }

        return false;
    }

    /// <summary>
    /// The RAW <c>GlobalMemoryStatusEx</c> read with no logger dependency (#4214), so the host-profile check's RAM fact calls the SAME read
    /// this class sizes Postgres from. <paramref name="thrown"/> carries the exception on the rare throw path so each caller logs its own
    /// wording. <paramref name="win32Error"/> is <see cref="Marshal.GetLastWin32Error"/> on a clean false.
    /// </summary>
    internal static bool TryReadWindowsPhysicalMemoryBytes(out long totalPhysicalMemoryBytes, out int win32Error, out Exception? thrown)
        => TryReadWindowsMemoryStatus(out totalPhysicalMemoryBytes, out _, out win32Error, out thrown);

    /// <summary>
    /// The same <c>GlobalMemoryStatusEx</c> read with the memory the machine can still hand out (<c>ullAvailPhys</c>) beside the total (#9437): the
    /// struct already holds it, so the store connection sample's available-memory figure is no second call or P/Invoke.
    /// </summary>
    internal static bool TryReadWindowsMemoryStatus(out long totalPhysicalMemoryBytes, out long availablePhysicalMemoryBytes, out int win32Error, out Exception? thrown)
    {
        try
        {
            var status = new MemoryStatusEx();
            if (GlobalMemoryStatusEx(status) && status.ullTotalPhys > 0)
            {
                totalPhysicalMemoryBytes = (long)status.ullTotalPhys;
                availablePhysicalMemoryBytes = (long)status.ullAvailPhys;
                win32Error = 0;
                thrown = null;
                return true;
            }

            win32Error = Marshal.GetLastWin32Error();
        }
        catch (Exception ex)
        {
            thrown = ex;
            totalPhysicalMemoryBytes = 0;
            availablePhysicalMemoryBytes = 0;
            win32Error = 0;
            return false;
        }

        thrown = null;
        totalPhysicalMemoryBytes = 0;
        availablePhysicalMemoryBytes = 0;
        return false;
    }

#pragma warning disable CS0649 // fields are populated by the native GlobalMemoryStatusEx call, not in managed code

    [StructLayout(LayoutKind.Sequential)]
    private sealed class MemoryStatusEx
    {
        public uint dwLength = (uint)Marshal.SizeOf<MemoryStatusEx>();
        public uint dwMemoryLoad;
        public ulong ullTotalPhys;
        public ulong ullAvailPhys;
        public ulong ullTotalPageFile;
        public ulong ullAvailPageFile;
        public ulong ullTotalVirtual;
        public ulong ullAvailVirtual;
        public ulong ullAvailExtendedVirtual;
    }
#pragma warning restore CS0649

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GlobalMemoryStatusEx([In, Out] MemoryStatusEx lpBuffer);
}
