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
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The verdict on one sizing-relevant setting (#4214): what the check verb and the once-per-start log line
/// both report. Four states in #4214's original scope — see
/// <see cref="DarlingStoreHostProfile.ClassifyVerdict"/> for how a managed store's file attribution collapses
/// onto those. #4215 adds three more, produced only by
/// <see cref="DarlingStoreHostProfile.ComputeAndStoreManagedConfVerdictsAsync"/>'s restart-check and
/// command-line layer, never by <see cref="DarlingStoreHostProfile.ClassifyVerdict"/> itself.
/// </summary>
public enum HostSettingVerdict
{
    /// <summary>A managed block sets it, and it equals the value derived for THIS host right now.</summary>
    Matches,

    /// <summary>A managed block sets it, but re-deriving from the CURRENT host (RAM, hypertable count, free
    /// disk) gives a different number — the #2845/#4207/#3802 class of drift this whole issue is about.</summary>
    StaleAfterHardwareChange,

    /// <summary><c>postgresql.auto.conf</c> (an <c>ALTER SYSTEM</c>), or a line placed after every managed
    /// block in <c>postgresql.conf</c>, is what is actually in force. Also the verdict a hand edit of
    /// <c>darling-managed.conf</c> gets for each key it changed (#4215): the file the operator
    /// touched by hand is exactly as much an override as an <c>ALTER SYSTEM</c>.</summary>
    OperatorOverride,

    /// <summary>A bring-your-own store: this class never wrote any block here, so there is nothing to compare
    /// the live value against beyond what <c>pg_settings.source</c> itself says.</summary>
    NotManaged,

    /// <summary>#4215: <c>pg_settings.source = 'command line'</c> for this key (<c>port</c>,
    /// <c>listen_addresses</c>, always; the SSL trio, only on an exposed store — every one of them rides
    /// <c>pg_ctl</c>'s <c>-o</c> runtime override, never a conf file). Never classified as an override and
    /// never checked for a pending restart: there is no <c>sourcefile</c> to attribute it to, file or otherwise,
    /// and re-deriving would report a false override on every managed store.</summary>
    CommandLine,

    /// <summary>#4215/#4251: <c>pg_file_settings</c> shows this key's file value as
    /// <c>error = 'setting could not be applied'</c>, and <c>pg_settings.context = 'postmaster'</c> for it — the
    /// file (which already passed this start's own <c>postgres -C</c> validation) holds a value that needs a
    /// restart, not a reload, to take effect. Deliberately never read from
    /// <c>pg_settings.pending_restart</c>: on Windows a connection opened after the reload reads <c>f</c> there
    /// regardless (#4251).</summary>
    PendingRestart,

    /// <summary>#4215: the same <c>pg_file_settings</c> error text as
    /// <see cref="PendingRestart"/>, but for a key whose <c>pg_settings.context</c> is NOT <c>postmaster</c> —
    /// PostgreSQL's <c>guc.c</c> gives one error string for two different causes (restart-only timing vs. an
    /// outright invalid value), and this is the "outright invalid" one: no restart will make it apply.</summary>
    RejectedValue,
}

/// <summary>Where one setting's winning assignment was found, before it is collapsed into a verdict.</summary>
internal enum ConfSettingOrigin
{
    /// <summary>No assignment anywhere PostgreSQL would read one — the compiled-in default is in force. Not
    /// expected on a managed store (every one of the eight checked settings is written by v2/v3/v4/v8/v12 on
    /// the very first bootstrap); kept as its own case so a hand-stripped conf reports something definite
    /// rather than silently reading as a match.</summary>
    Unset,

    /// <summary>The winning line sits inside one of <see cref="DarlingManagedPostgres.AllManagedConfMarkers"/>'s
    /// blocks, in <c>postgresql.conf</c> itself, or anywhere in <see cref="ManagedConfFile.FileName"/>, the
    /// service's own generated file (#4215), which is managed content from its first line to its last.</summary>
    ManagedBlock,

    /// <summary><c>postgresql.auto.conf</c> set it, or a <c>postgresql.conf</c> line outside every managed
    /// block (a line spliced in after the last block, or after the include of
    /// <see cref="ManagedConfFile.FileName"/>), or an operator's own included file, is what won.</summary>
    OperatorOverride,
}

/// <summary>One setting's file-based attribution (#4214), read from disk rather than <c>pg_settings.sourcefile</c>
/// — see <see cref="Mcp.DarlingStoreMetricsReader.JobExecutionLoggingSql"/>'s remarks for why: that column needs
/// superuser/<c>pg_read_all_settings</c>, and source attribution must never escalate a role's privileges to get
/// it. The managed data directory is read directly instead, which needs no PostgreSQL privilege at all.</summary>
/// <remarks><paramref name="InOperatorInclude"/> is set when the winning line sits in an included file other than
/// postgresql.conf and <see cref="ManagedConfFile.FileName"/>, judged by full path against the data directory's own
/// postgresql.conf (#11628). A bare file name cannot tell that file from an operator's include that is also called
/// postgresql.conf, such as <c>conf.d/postgresql.conf</c>.</remarks>
internal readonly record struct ConfSettingAttribution(
    ConfSettingOrigin Origin, string? File, int Line, string? RawValue, bool InOperatorInclude = false);

/// <summary>Total RAM, the cgroup ceiling (if any), and which of the two governs — the model
/// <see cref="DarlingStoreHostProfile.GatherHostFacts"/> fills from the platform-appropriate read.</summary>
internal readonly record struct HostMemoryProfile(
    long TotalBytes,
    long? CgroupLimitBytes,
    long EffectiveBytes,
    bool IsAuthoritative,
    string SourceDescription);

/// <summary>The volume holding the data directory (managed) or this process's own install location (BYO;
/// see <see cref="DarlingStoreHostProfile.ResolveVolumeAnchor"/> for why that is the best available answer).</summary>
internal readonly record struct HostDataVolumeProfile(
    long TotalBytes,
    long FreeBytes,
    string? Filesystem,
    bool IsReady);

/// <summary>PostgreSQL/TimescaleDB versions and the store-level numbers the issue's Problem section named:
/// size, lifetime buffer hit, lifetime temp bytes, and the #4211 uncompressed-chunks-vs-RAM figure.
/// #5718: the two slow facts (size and uncompressed chunks) fail ALONE. <see cref="StoreSizeBytes"/> null
/// means unavailable and <see cref="StoreSizeUnavailableReason"/> says why; <see cref="UncompressedChunkBytes"/>
/// and <see cref="UncompressedChunkCount"/> null mean unavailable (a read that timed out, or one the role was
/// refused for any reason but TimescaleDB being absent; a store without TimescaleDB reads 0 and 0), and
/// <see cref="UncompressedUnavailableReason"/> says why. <see cref="StoreSizeAsOfUtc"/> is the sweep's
/// <c>metric_time</c> (naive UTC) when the size came from the stored hourly figure, null when it was read live.
/// <see cref="StoreSizeEstimated"/> (#6245) is true when that stored figure is the hourly catalog estimate, false when it
/// is the daily exact one, and null when it was read live or the row predates the marker.</summary>
internal readonly record struct HostStoreFacts(
    string PostgresVersion,
    string? TimescaleVersion,
    long? StoreSizeBytes,
    double? BufferHitRatioPercent,
    long? TempBytes,
    long? UncompressedChunkBytes,
    int? UncompressedChunkCount,
    DateTime? StoreSizeAsOfUtc = null,
    string? StoreSizeUnavailableReason = null,
    string? UncompressedUnavailableReason = null,
    bool? StoreSizeEstimated = null);

/// <summary>One row of the <c>--check-settings</c> table: a setting's live value, where it came from, what
/// this host would derive for it right now, and the verdict those two facts collapse to.
/// <see cref="SourceFile"/>/<see cref="SourceLine"/> (round-1 review, Medium 1) are the same file/line
/// <see cref="SourceDescription"/> already embeds as text for the CLI/local-log surfaces; they exist
/// separately so <see cref="DarlingStoreHostProfile.FormatSourceForMcp"/> can redact the path for a
/// remote MCP/web caller without touching <see cref="SourceDescription"/> itself. Default to null/0 —
/// only the managed-attribution branch of <see cref="DarlingStoreHostProfile.GatherSettingProfilesAsync"/>
/// ever sets them.</summary>
internal readonly record struct HostSettingProfile(
    string Name,
    string CurrentValueDisplay,
    long CurrentValueNormalized,
    string SourceDescription,
    string DerivedValueDisplay,
    long DerivedValueNormalized,
    HostSettingVerdict Verdict,
    string? SourceFile = null,
    int SourceLine = 0,
    SettingProvenance? Provenance = null,
    string? ProvenanceUnreadable = null,
    bool LineOutsideManagedBlocks = false);

/// <summary>One row of <c>collect.managed_conf_verdicts</c> (#4215 V146): a managed store's owner-computed
/// verdict for one owned key, stored once per start and read back by every later caller —
/// <c>--check-settings</c>, the MCP self-store reader, and (future work under #4215) the stale-setting alert. See
/// <see cref="DarlingStoreHostProfile.ComputeAndStoreManagedConfVerdictsAsync"/> for how a row is built and
/// <see cref="DarlingStoreHostProfile.ReadStoredManagedConfVerdictsAsync"/> for how it is read back.</summary>
internal readonly record struct ManagedConfVerdictRow(
    string SettingName,
    string CurrentValue,
    string DerivedValue,
    string SourceDescription,
    string? SourceFile,
    int? SourceLine,
    HostSettingVerdict Verdict,
    string? Detail,
    DateTime ComputedAtUtc,
    DateTime PostmasterStartTimeUtc);

/// <summary>One planner cost setting <c>get_store_host</c> reports (#9179): the live value, where it came from, and
/// whether it equals the value the managed runtime writes. <see cref="SourceFile"/> is already redacted for a remote
/// caller (a data-directory-relative path or a bare file name) and is null when the role cannot read
/// <c>pg_settings.sourcefile</c> or the source is not a file. <see cref="ManagedValue"/> and
/// <see cref="MatchesManaged"/> are null when the managed runtime sets no value for the key, and on a store that is
/// not on the managed runtime.</summary>
internal readonly record struct HostPlannerCostSetting(
    string Name,
    string Current,
    string? Source,
    string? SourceFile,
    string? ManagedValue,
    bool? MatchesManaged);

/// <summary>The whole host/store/settings snapshot one <c>--check-settings</c> run or one service-start log
/// line reports (#4214).</summary>
internal sealed class HostProfile
{
    public required string Platform { get; init; }
    public required bool IsContainerized { get; init; }
    public required int ProcessorCount { get; init; }
    public required HostMemoryProfile Memory { get; init; }
    public required HostDataVolumeProfile DataVolume { get; init; }
    public required bool IsManagedStore { get; init; }
    public required HostStoreFacts Store { get; init; }
    public required IReadOnlyList<HostSettingProfile> Settings { get; init; }

    /// <summary>The planner cost settings (#9179), read by <see cref="DarlingStoreHostProfile.GatherAsync"/> only.
    /// Empty on a startup profile, which never reads them.</summary>
    public IReadOnlyList<HostPlannerCostSetting> PlannerCosts { get; init; } = [];

    /// <summary>The EC2 instance type or Azure VM size (#4214 part 2b), or <see cref="CloudIdentity.None"/>
    /// when this host is not on either cloud, the probe failed, or (a <see cref="GatherStartupProfileAsync"/>
    /// profile) the probe was never run at all — see <see cref="DarlingCloudIdentityProbe"/>'s remarks for why
    /// that distinction never needs to reach a caller: nothing reads this field off a startup profile.</summary>
    public required CloudIdentity Cloud { get; init; }
}

/// <summary>
/// Gathers and reports the store host profile (#4214, part 1): the cross-platform host facts, the store facts,
/// and a verdict on the eight sizing-relevant settings — everything a remote shell used to be needed for (see
/// the issue's Problem section). Read-only throughout: nothing here ever writes a setting or a conf file; the
/// writer side is <see cref="DarlingManagedPostgres"/>, whose <c>Derive*</c> functions this class calls rather
/// than re-implementing (ruling 1 — a formula lives in exactly one place).
/// </summary>
internal static class DarlingStoreHostProfile
{
    /// <summary>The .NET/container-tooling convention env var naming a containerized process, checked
    /// alongside a finite cgroup memory limit (#4214's ruling 2).</summary>
    public const string DotnetRunningInContainerEnvVar = "DOTNET_RUNNING_IN_CONTAINER";

    /// <summary>Where the Linux paths below read total RAM and the cgroup memory limit. Shared with the memory
    /// launch guard (#5479), so the guard and <c>--check-settings</c> read the same files.</summary>
    internal const string ProcMeminfoPath = "/proc/meminfo";

    /// <summary>This process's own cgroup membership, and the two mount points the limit files live under (#5479).</summary>
    internal const string ProcSelfCgroupPath = "/proc/self/cgroup";
    internal const string CgroupV2MountPath = "/sys/fs/cgroup";
    internal const string CgroupV1MemoryMountPath = "/sys/fs/cgroup/memory";

    /* ============================= Linux RAM / cgroup: pure parse functions ============================= *
     * Pure over already-read file TEXT (not a path), so every branch — meminfo present/absent/unparseable,
     * cgroup v2 "max", v2 a real number, v1's near-long.MaxValue "no limit" sentinel, v1 a real number — has
     * a Windows-runnable test feeding it a literal string, with no Linux filesystem involved (ruling 2/10). */

    /// <summary>Parses <c>/proc/meminfo</c>'s <c>MemTotal:</c> line (kB) to bytes. Null when the text has no
    /// parseable <c>MemTotal</c> line — the caller treats that exactly like a failed
    /// <c>GlobalMemoryStatusEx</c> on Windows: fall back, never size from a zero/garbage reading.</summary>
    internal static long? ParseProcMeminfoTotalBytes(string? meminfoText)
    {
        if (string.IsNullOrEmpty(meminfoText))
        {
            return null;
        }

        foreach (var rawLine in meminfoText.Split('\n'))
        {
            var line = rawLine.TrimEnd('\r').TrimStart();
            if (!line.StartsWith("MemTotal:", StringComparison.Ordinal))
            {
                continue;
            }

            var rest = line["MemTotal:".Length..].Trim();
            var spaceIndex = rest.IndexOf(' ');
            var numberText = spaceIndex >= 0 ? rest[..spaceIndex] : rest;
            return long.TryParse(numberText, NumberStyles.None, CultureInfo.InvariantCulture, out var kb) && kb > 0
                ? kb * 1024L
                : null;
        }

        return null;
    }

    /// <summary>cgroup v2 <c>memory.max</c>: either a byte count, or the literal <c>max</c> meaning no limit
    /// (null). An empty/unparseable reading is also null — "could not tell" and "no limit" are the same
    /// answer to the one question this feeds: is there a ceiling under total RAM to report.</summary>
    internal static long? ParseCgroupV2MemoryMaxBytes(string? memoryMaxText)
    {
        if (string.IsNullOrEmpty(memoryMaxText))
        {
            return null;
        }

        var trimmed = memoryMaxText.Trim();
        if (string.Equals(trimmed, "max", StringComparison.Ordinal))
        {
            return null;
        }

        return long.TryParse(trimmed, NumberStyles.None, CultureInfo.InvariantCulture, out var bytes) && bytes > 0
            ? bytes
            : null;
    }

    /// <summary>The v1 kernel's "no limit" is not a keyword — <c>memory.limit_in_bytes</c> reads back near
    /// <see cref="long.MaxValue"/> (rounded down to the kernel's page size; historically
    /// 9223372036854771712 on a 4096-byte page), so anything within a GB of it is unlimited, not a real
    /// host's RAM (ruling 2: "so does v1's near-long.MaxValue sentinel").</summary>
    internal const long CgroupV1UnlimitedThreshold = long.MaxValue - 1_073_741_824L;

    /// <summary>cgroup v1 <c>memory.limit_in_bytes</c>: a byte count, or null for unset/unparseable/the
    /// near-<see cref="long.MaxValue"/> "unlimited" sentinel.</summary>
    internal static long? ParseCgroupV1MemoryLimitBytes(string? memoryLimitText)
    {
        if (string.IsNullOrEmpty(memoryLimitText))
        {
            return null;
        }

        if (!long.TryParse(memoryLimitText.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var bytes) || bytes <= 0)
        {
            return null;
        }

        return bytes >= CgroupV1UnlimitedThreshold ? null : bytes;
    }

    /* ======================= Linux cgroup: this process's own limit, nested-aware (#5479) ======================= *
     * The root files above only hold a limit when the process is in the root cgroup (a container with a private
     * cgroup namespace). A systemd unit with MemoryMax=2G, or a container started with --cgroupns=host, sits in a
     * NESTED cgroup, and its limit is in memory.max at that path or at one of its parents. The runtime resolves it
     * the same way, from /proc/self/cgroup. All of this is text-in, so a Windows test feeds it literal strings. */

    /// <summary>The cgroup v2 path of this process from the text of <c>/proc/self/cgroup</c> (the <c>0::/path</c>
    /// line), normalised to start with a slash. Null when there is no such line or the path is not usable.</summary>
    internal static string? ParseProcSelfCgroupV2Path(string? procSelfCgroupText)
        => ParseProcSelfCgroupPath(procSelfCgroupText, controller: null);

    /// <summary>The cgroup v1 path of this process's <c>memory</c> controller from the text of
    /// <c>/proc/self/cgroup</c> (a <c>N:memory:/path</c> line, or <c>N:cpu,memory:/path</c>). Null when there is none.</summary>
    internal static string? ParseProcSelfCgroupV1MemoryPath(string? procSelfCgroupText)
        => ParseProcSelfCgroupPath(procSelfCgroupText, controller: "memory");

    private static string? ParseProcSelfCgroupPath(string? text, string? controller)
    {
        if (string.IsNullOrEmpty(text))
        {
            return null;
        }

        foreach (var rawLine in text.Split('\n'))
        {
            var line = rawLine.TrimEnd('\r');
            var first = line.IndexOf(':');
            var second = first < 0 ? -1 : line.IndexOf(':', first + 1);
            if (second < 0)
            {
                continue;
            }

            var controllers = line[(first + 1)..second];
            var matches = controller is null
                ? line.StartsWith("0::", StringComparison.Ordinal)
                : controllers.Split(',').Contains(controller, StringComparer.Ordinal);
            if (!matches)
            {
                continue;
            }

            var path = line[(second + 1)..];
            const string deleted = " (deleted)";
            if (path.EndsWith(deleted, StringComparison.Ordinal))
            {
                path = path[..^deleted.Length];
            }

            /* A path that is not absolute, or tries to climb out of the mount, is not one to read files from. */
            if (!path.StartsWith('/') || path.Split('/').Contains(".."))
            {
                return null;
            }

            path = path.TrimEnd('/');
            return path.Length == 0 ? "/" : path;
        }

        return null;
    }

    /// <summary>A cgroup path and every parent of it up to the root: <c>/a/b</c> gives <c>/a/b</c>, <c>/a</c>, <c>/</c>.</summary>
    internal static IReadOnlyList<string> CgroupPathAndAncestors(string cgroupPath)
    {
        var result = new List<string>();
        var current = cgroupPath.Length == 0 ? "/" : cgroupPath;
        while (true)
        {
            result.Add(current);
            if (current == "/")
            {
                break;
            }

            var slash = current.LastIndexOf('/');
            current = slash <= 0 ? "/" : current[..slash];
        }

        return result;
    }

    /// <summary>
    /// The tightest finite memory limit that applies to this process: its own cgroup's <c>memory.max</c> (v2) or
    /// <c>memory.limit_in_bytes</c> (v1, the <c>memory</c> controller), and every parent cgroup's up to the root, the
    /// smallest finite value. The root files are always read, so a process whose <c>/proc/self/cgroup</c> cannot be
    /// read behaves as before. Null means no finite limit anywhere, or nothing readable; the caller treats both as
    /// "use total RAM".
    /// </summary>
    /// <param name="procSelfCgroupText">The text of <c>/proc/self/cgroup</c>, or null when unreadable.</param>
    /// <param name="readFile">Reads a whole text file, or null when it cannot be read.</param>
    internal static long? ResolveCgroupMemoryLimitBytes(string? procSelfCgroupText, Func<string, string?> readFile)
    {
        long? smallest = null;

        void Consider(long? candidate)
        {
            if (candidate is { } value && (smallest is null || value < smallest))
            {
                smallest = value;
            }
        }

        var v2Dirs = CgroupPathAndAncestors(ParseProcSelfCgroupV2Path(procSelfCgroupText) ?? "/");
        foreach (var dir in v2Dirs)
        {
            Consider(ParseCgroupV2MemoryMaxBytes(readFile(CgroupV2MountPath + (dir == "/" ? "" : dir) + "/memory.max")));
        }

        var v1Dirs = CgroupPathAndAncestors(ParseProcSelfCgroupV1MemoryPath(procSelfCgroupText) ?? "/");
        foreach (var dir in v1Dirs)
        {
            Consider(ParseCgroupV1MemoryLimitBytes(readFile(CgroupV1MemoryMountPath + (dir == "/" ? "" : dir) + "/memory.limit_in_bytes")));
        }

        return smallest;
    }

    /// <summary>The smaller of total RAM and the cgroup limit (null cgroup = no limit) — what the process can
    /// actually use, and the figure the settings' "derived value for this host" is computed from.</summary>
    internal static long ComputeEffectiveMemoryLimitBytes(long memTotalBytes, long? cgroupLimitBytes)
        => cgroupLimitBytes is { } limit && limit < memTotalBytes ? limit : memTotalBytes;

    /// <summary>Containerized when a FINITE cgroup memory limit is in force, or the runtime says so directly.
    /// A bare-metal Linux host has cgroups too but reports "no limit" on them, which is why presence alone is
    /// not the signal (ruling 2) — only a real ceiling, or the explicit env var, counts.</summary>
    internal static bool IsContainerized(long? cgroupMemoryLimitBytes, string? dotnetRunningInContainerEnv)
        => cgroupMemoryLimitBytes.HasValue
           || string.Equals(dotnetRunningInContainerEnv, "true", StringComparison.OrdinalIgnoreCase);

    /* ==================================== Host facts (impure gather) ===================================== */

    /// <summary>Reads the whole file if present, or null on any I/O failure — the one shared "best effort
    /// file read" every Linux path below uses, so a missing/unreadable cgroup file degrades the same way a
    /// missing meminfo line does: fall back, never throw.</summary>
    internal static string? TryReadFile(string path)
    {
        try
        {
            return File.Exists(path) ? File.ReadAllText(path) : null;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>OS platform, containerization, CPU count and RAM for the CURRENT process's host. Windows
    /// reuses <see cref="DarlingManagedPostgres.TryReadWindowsPhysicalMemoryBytes"/> — the SAME
    /// <c>GlobalMemoryStatusEx</c> call the managed store sizes itself from (ruling 2's "reuse the
    /// authoritative read"), not a second P/Invoke. Linux reads <c>/proc/meminfo</c> plus cgroup v2 (falling
    /// back to v1) through the pure functions above. <see cref="Environment.ProcessorCount"/> is already
    /// cgroup-aware on .NET, so no extra work is needed there.</summary>
    internal static (string Platform, bool IsContainerized, int ProcessorCount, HostMemoryProfile Memory) GatherHostFacts()
    {
        var processorCount = Environment.ProcessorCount;

        if (OperatingSystem.IsWindows())
        {
            var authoritative = DarlingManagedPostgres.TryReadWindowsPhysicalMemoryBytes(out var totalBytes, out _, out _);
            var total = authoritative ? totalBytes : GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
            var memory = new HostMemoryProfile(
                total, null, total, authoritative,
                authoritative ? "GlobalMemoryStatusEx" : "GC.GetGCMemoryInfo() fallback (GlobalMemoryStatusEx did not return a reading)");
            return ("Windows", false, processorCount, memory);
        }

        if (OperatingSystem.IsLinux())
        {
            var memTotal = ParseProcMeminfoTotalBytes(TryReadFile(ProcMeminfoPath));
            var cgroupLimit = ResolveCgroupMemoryLimitBytes(TryReadFile(ProcSelfCgroupPath), TryReadFile);
            var authoritative = memTotal.HasValue;
            var total = memTotal ?? GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
            var effective = ComputeEffectiveMemoryLimitBytes(total, cgroupLimit);
            var containerized = IsContainerized(cgroupLimit, Environment.GetEnvironmentVariable(DotnetRunningInContainerEnvVar));
            var memory = new HostMemoryProfile(
                total, cgroupLimit, effective, authoritative,
                authoritative ? "/proc/meminfo MemTotal" : "GC.GetGCMemoryInfo() fallback (/proc/meminfo unreadable)");
            return ("Linux", containerized, processorCount, memory);
        }

        var gcTotal = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        return (
            RuntimeInformation.OSDescription,
            string.Equals(Environment.GetEnvironmentVariable(DotnetRunningInContainerEnvVar), "true", StringComparison.OrdinalIgnoreCase),
            processorCount,
            new HostMemoryProfile(gcTotal, null, gcTotal, false, "GC.GetGCMemoryInfo() fallback (unsupported platform for an authoritative read)"));
    }

    /// <summary>The volume holding <paramref name="anchorPath"/>, plus <c>DriveFormat</c> for the filesystem
    /// name the profile also carries. On Windows the sizes are read for the volume that holds the path
    /// (<see cref="DarlingStoreUpgrade.ReadVolumeSpace"/>), so an anchor on a volume mounted at a folder reports
    /// that volume's size and free space, not those of the volume behind its drive letter. The readiness check
    /// and the filesystem name still come from the drive letter's <c>DriveInfo</c>, which has no per-path form.
    /// It is built BEFORE any size is read on purpose: it refuses a UNC root without touching the network, and
    /// the per-path call would reach out to that share as this process's identity (the reach
    /// <see cref="TryResolveProfileDataDirectory"/> exists to prevent). Elsewhere the sizes are the path
    /// root's, as they always were. <paramref name="readVolumeSpace"/> replaces the per-path read, so a test
    /// can say what the volume holds and what a failed read looks like.</summary>
    internal static HostDataVolumeProfile GatherDataVolume(
        string anchorPath, Func<string, (long AvailableFreeBytes, long TotalBytes)>? readVolumeSpace = null)
    {
        try
        {
            var fullPath = Path.GetFullPath(anchorPath);
            var root = Path.GetPathRoot(fullPath);
            if (!string.IsNullOrEmpty(root))
            {
                var drive = new DriveInfo(root);
                if (drive.IsReady)
                {
                    if (readVolumeSpace is null && OperatingSystem.IsWindows())
                    {
                        readVolumeSpace = DarlingStoreUpgrade.ReadVolumeSpace;
                    }

                    var (free, total) = readVolumeSpace is null
                        ? (drive.AvailableFreeSpace, drive.TotalSize)
                        : readVolumeSpace(fullPath);
                    return new HostDataVolumeProfile(total, free, drive.DriveFormat, true);
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
        {
            /* Fall through to the not-ready result below — a profile read never throws for a disk it cannot see. */
        }

        return new HostDataVolumeProfile(0, 0, null, false);
    }

    /// <summary>
    /// The managed data directory, refused when it resolves to a UNC path (round-1 review, Low 4): a remote
    /// MCP/web caller has no way to set <c>postgres.dataDirectory</c> today, but if it is ever configured to a
    /// UNC path, this process would otherwise reach out to that share AS ITS OWN IDENTITY purely to read a conf
    /// file for attribution or to stat the volume — an NTLM-relay vector, not just an unwanted network hop.
    /// Deliberately NOT a change to <see cref="DarlingManagedPostgres.ResolveDataDirectory"/> itself — that
    /// helper is shared by the writer/provisioning path too, where a UNC data directory is a different, out of
    /// scope question. Mirrors <c>DarlingManagedPostgres.TryResolveConfPath</c>'s own UNC refusal for an include
    /// directive.
    /// </summary>
    internal static string? TryResolveProfileDataDirectory(PostgresConfig postgres)
    {
        var resolved = DarlingManagedPostgres.ResolveDataDirectory(postgres);
        return resolved.StartsWith(@"\\", StringComparison.Ordinal) ? null : resolved;
    }

    /// <summary>
    /// The BYO fallback anchor for the "data volume" fact (#4214): a bring-your-own store has no data
    /// directory this process necessarily knows about — <c>postgres.connectionString</c> may point at a
    /// different host entirely. The smallest reasonable call, made explicitly rather than left unhandled:
    /// report the volume under THIS process's own base directory, clearly labelled by the caller as the
    /// service's disk rather than the store's. A co-located BYO deployment (Docker Compose, same VM — the
    /// common case) gets a real, useful answer; a genuinely remote store gets a labelled figure instead of a
    /// missing one. Part 2 (get_store_host / the web panel) can revisit this once it has a place to say "this
    /// may not be the store's own disk" beyond a CLI comment. A managed store whose data directory resolves to
    /// a UNC path (Low 4) takes the SAME fallback as BYO — <see cref="TryResolveProfileDataDirectory"/> refuses
    /// it rather than reaching out to the share.
    /// </summary>
    internal static string ResolveVolumeAnchor(PostgresConfig postgres)
        => postgres.Managed ? (TryResolveProfileDataDirectory(postgres) ?? AppContext.BaseDirectory) : AppContext.BaseDirectory;

    /* ======================================== Store facts (SQL) ========================================== */

    public const string PostgresVersionSql = "SHOW server_version";

    public const string TimescaleVersionSql = "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'";

    /// <summary>Store size read LIVE, unlike <c>StoreSelfMetrics.LatestStoreSizeSql</c>'s hourly-sweep figure:
    /// that avoidance is sized against a 5-MINUTE collection-loop cadence (300+ executions/day), and this is a
    /// one-shot, user-invoked <c>--check-settings</c> read, so paying <c>pg_database_size</c>'s real cost here
    /// is the honest trade for a current number instead of a stale one. Ruling 9 (#4214) keeps this OUT of the
    /// once-per-start profile log — <see cref="GatherStartupProfileAsync"/> never calls
    /// <see cref="GatherStoreFactsAsync"/> (see <c>SerialLoopStoreSizeSourceTests</c>, #3199). #5718: the
    /// POLLED reads (<c>get_store_host</c> over MCP and the web page) no longer run this SQL at all — they take
    /// the sweep's stored figure (<c>StoreSelfMetrics.LatestStoreSizeWithTimeSql</c>) and report its age,
    /// because the web page polls every few minutes and this read measured 5.8 s mean / 30.7 s max on a slow
    /// store; <c>--check-settings</c> is the only caller left, and it fails this one fact alone on a timeout.</summary>
    public const string StoreSizeSql = "SELECT pg_database_size(current_database())";

    /// <summary>Lifetime buffer hit ratio and temp bytes for the current database — a single in-memory
    /// <c>pg_stat_database</c> row, effectively free to read live every time.</summary>
    public const string BufferAndTempSql = @"
SELECT
    blks_hit,
    blks_read,
    temp_bytes
FROM pg_stat_database
WHERE datname = current_database()";

    /// <summary>
    /// The #4211 metric: how much of the store's raw ingest sits UNCOMPRESSED right now, summed over every
    /// chunk <c>timescaledb_information.chunks</c> reports as not yet compressed, across every hypertable —
    /// against RAM is the caller's job (<see cref="HostMemoryProfile.EffectiveBytes"/>), this is just the
    /// byte total and chunk count. <c>pg_total_relation_size</c> on the qualified chunk name matches how #4211
    /// itself measured it by hand. See the PR for an EXPLAIN (ANALYZE, BUFFERS) run on the rig.
    /// </summary>
    public const string UncompressedChunkSizeSql = @"
SELECT
    coalesce(sum(pg_total_relation_size(format('%I.%I', chunk_schema, chunk_name)::regclass)), 0)::bigint,
    count(*)::integer
FROM timescaledb_information.chunks
WHERE NOT is_compressed";

    /// <summary>
    /// True when <paramref name="exception"/> is a store read that ran out of time, on either side of the
    /// connection (#5718): Npgsql's own <c>CommandTimeout</c> (an <see cref="NpgsqlException"/> over a
    /// <see cref="TimeoutException"/>, rendered as "Exception while reading from stream" with no SQLSTATE)
    /// or the server's <c>statement_timeout</c> (<see cref="PostgresException"/>, SQLSTATE <c>57014</c>).
    /// Matched on TYPE and SQLSTATE, never on message text, which <c>lc_messages</c> translates. Never true
    /// for <see cref="OperationCanceledException"/>: the caller's own cancellation is not a slow store.
    /// </summary>
    internal static bool IsReadTimeout(Exception exception) =>
        exception is not OperationCanceledException
        && (exception is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled }
            || DarlingAlertReadAdapter.IsCommandTimeout(exception));

    /// <summary>
    /// True when <paramref name="exception"/> says TimescaleDB is not installed on this database: the
    /// <c>timescaledb_information</c> view, its schema or a function it needs is undefined (SQLSTATE
    /// <c>42P01</c>, <c>3F000</c>, <c>42883</c>). Every other SQLSTATE is a refusal or a fault, not an absence
    /// (#5718 review).
    /// </summary>
    internal static bool IsTimescaleAbsent(PostgresException exception) =>
        exception.SqlState is PostgresErrorCodes.UndefinedTable
            or PostgresErrorCodes.InvalidSchemaName
            or PostgresErrorCodes.UndefinedFunction;

    /// <summary>The wording a timed-out fact carries; the tool error's sentence is built from the same
    /// words so the profile and the envelope cannot disagree about what happened (#5718).</summary>
    internal static string DescribeReadTimeout(int seconds) => $"timed out after {seconds} s";

    /// <summary>
    /// The seam <see cref="GatherStoreFactsAsync"/> reads its slow facts through. The defaults are the
    /// shipped reads; a live test substitutes a <c>pg_sleep</c> statement and a short deadline to force a
    /// timeout on demand (#5718).
    /// </summary>
    internal sealed record StoreFactsReads
    {
        /// <summary>Per-command deadline of the slow facts, in seconds.</summary>
        public int SlowReadSeconds { get; init; } = ServiceCommandDeadlines.CliStoreReadSeconds;

        /// <summary>The live store-size statement (a single bigint).</summary>
        public string StoreSizeSql { get; init; } = DarlingStoreHostProfile.StoreSizeSql;

        /// <summary>The uncompressed-chunk statement (a bigint and an integer).</summary>
        public string UncompressedChunkSizeSql { get; init; } = DarlingStoreHostProfile.UncompressedChunkSizeSql;

        /// <summary>The stored-size statement (a bigint and a timestamp).</summary>
        public string StoredStoreSizeSql { get; init; } = StoreSelfMetrics.LatestStoreSizeWithTimeSql;
    }

    /// <summary>
    /// Gathers the store facts. <paramref name="useStoredStoreSize"/> picks where the size comes from: false
    /// (<c>--check-settings</c>, a one-shot console verb) pays <c>StoreSizeSql</c> live for a current number;
    /// true (the polled <c>get_store_host</c> MCP and web reads, #5718) takes the hourly sweep's stored figure
    /// and its <c>metric_time</c> instead, because the web page polls every few minutes and the live size
    /// read measured 5.8 s mean / 30.7 s max on a store whose reads were slow.
    ///
    /// <para><b>Each slow fact fails alone (#5718).</b> A timeout or error in the size read or in the
    /// uncompressed-chunk read marks only that fact unavailable, with the reason; the rest of the profile
    /// returns. The caller's own cancellation is never swallowed here.</para>
    /// </summary>
    internal static async Task<HostStoreFacts> GatherStoreFactsAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken,
        bool useStoredStoreSize = false, StoreFactsReads? reads = null)
    {
        reads ??= new StoreFactsReads();

        string version;
        await using (var cmd = new NpgsqlCommand(PostgresVersionSql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        {
            version = await cmd.ExecuteScalarAsync(cancellationToken) as string ?? "unknown";
        }

        string? timescaleVersion = null;
        try
        {
            await using var cmd = new NpgsqlCommand(TimescaleVersionSql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
            timescaleVersion = await cmd.ExecuteScalarAsync(cancellationToken) as string;
        }
        catch (PostgresException)
        {
            /* pg_extension always exists; a failure here means the connection role cannot read it, which is
               not expected of any role this service uses. Left null rather than surfaced — the settings table
               below reports the absence of TimescaleDB just as plainly via the uncompressed-chunks read. */
        }

        long? storeSizeBytes = null;
        DateTime? storeSizeAsOf = null;
        bool? storeSizeEstimated = null;
        string? storeSizeReason = null;
        try
        {
            if (useStoredStoreSize)
            {
                await using var cmd = new NpgsqlCommand(reads.StoredStoreSizeSql, connection) { CommandTimeout = reads.SlowReadSeconds };
                await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0))
                {
                    storeSizeBytes = reader.GetInt64(0);
                    storeSizeAsOf = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Unspecified);
                    storeSizeEstimated = reader.FieldCount > 2 && !reader.IsDBNull(2) ? reader.GetBoolean(2) : null;
                }
                else
                {
                    storeSizeReason = "no hourly sweep has recorded the store size yet";
                }
            }
            else
            {
                await using var cmd = new NpgsqlCommand(reads.StoreSizeSql, connection) { CommandTimeout = reads.SlowReadSeconds };
                storeSizeBytes = await cmd.ExecuteScalarAsync(cancellationToken) as long?;
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && IsReadTimeout(ex))
        {
            /* #5718: a slow size read costs this one fact, not the whole profile. */
            storeSizeBytes = null;
            storeSizeAsOf = null;
            storeSizeReason = DescribeReadTimeout(reads.SlowReadSeconds);
        }
        catch (PostgresException pg)
        {
            /* Least-privilege role without the right on the size read's target -- reported as unavailable
               rather than failing the whole profile. */
            storeSizeBytes = null;
            storeSizeAsOf = null;
            storeSizeReason = $"this role cannot read it (SQLSTATE {pg.SqlState})";
        }

        double? hitRatio = null;
        long? tempBytes = null;
        await using (var cmd = new NpgsqlCommand(BufferAndTempSql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        await using (var reader = await cmd.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                var hit = reader.GetInt64(0);
                var read = reader.GetInt64(1);
                hitRatio = hit + read > 0 ? 100.0 * hit / (hit + read) : null;
                tempBytes = reader.IsDBNull(2) ? null : reader.GetInt64(2);
            }
        }

        /* The sweep stores no uncompressed-chunk total (store_metrics carries a per-object total, the
           compressed before/after bytes and a chunk count, none of which is "bytes in chunks not yet
           compressed"), so this fact stays a live read on every path and only its failure is contained (#5718). */
        long? uncompressedBytes = 0;
        int? uncompressedCount = 0;
        string? uncompressedReason = null;
        try
        {
            await using var cmd = new NpgsqlCommand(reads.UncompressedChunkSizeSql, connection) { CommandTimeout = reads.SlowReadSeconds };
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                uncompressedBytes = reader.GetInt64(0);
                uncompressedCount = reader.GetInt32(1);
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && IsReadTimeout(ex))
        {
            uncompressedBytes = null;
            uncompressedCount = null;
            uncompressedReason = DescribeReadTimeout(reads.SlowReadSeconds);
        }
        catch (PostgresException pg) when (IsTimescaleAbsent(pg))
        {
            /* timescaledb_information.chunks does not exist on this connection's database -- no TimescaleDB
               extension here (plain PostgreSQL BYO, or preloaded-but-not-CREATE-EXTENSION'd, same shape the
               JobExecutionLoggingSql remarks describe for a different GUC). Zero/zero is the honest answer. */
            uncompressedBytes = 0;
            uncompressedCount = 0;
        }
        catch (PostgresException pg)
        {
            /* #5718 review: any OTHER refusal (a revoked grant, a broken view) is not "no chunks" -- zero would
               be a fabricated answer, and uncompressed_chunk_percent_of_ram would follow it to 0.0 (#3707).
               Unknown, with the SQLSTATE, the same shape as the timeout arm. */
            uncompressedBytes = null;
            uncompressedCount = null;
            uncompressedReason = $"this role cannot read it (SQLSTATE {pg.SqlState})";
        }

        return new HostStoreFacts(
            version, timescaleVersion, storeSizeBytes, hitRatio, tempBytes, uncompressedBytes, uncompressedCount,
            storeSizeAsOf, storeSizeReason, uncompressedReason, storeSizeEstimated);
    }

    /* ===================================== Settings: attribution + verdict =============================== */

    /// <summary>
    /// Whether 1-based <paramref name="line"/> sits inside some managed block (#4214): walking BACKWARD from
    /// it, the nearest managed marker line must be closer than the nearest blank line. A blank line between
    /// the marker and <paramref name="line"/> means the line is content spliced in AFTER that block's own
    /// blank-line terminator — exactly ruling 6's "a line after the managed blocks sets it". Generic over
    /// EVERY marker in <see cref="DarlingManagedPostgres.AllManagedConfMarkers"/> rather than one per setting,
    /// so it needs no update when a future version block changes which settings it carries.
    /// </summary>
    internal static bool IsLineInsideManagedBlock(string conf, int line)
    {
        var lines = conf.Split('\n');
        if (line < 1 || line > lines.Length)
        {
            return false;
        }

        var markerLine = -1;
        for (var i = line - 1; i >= 0; i--)
        {
            if (Array.IndexOf(DarlingManagedPostgres.AllManagedConfMarkers, lines[i].TrimEnd('\r')) >= 0)
            {
                markerLine = i + 1;
                break;
            }
        }

        if (markerLine < 0)
        {
            return false;
        }

        for (var i = markerLine; i < line - 1; i++)
        {
            if (lines[i].TrimEnd('\r').Length == 0)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// One setting's file-based attribution on a MANAGED store (#4214): <c>postgresql.auto.conf</c> wins if
    /// it has an assignment (PostgreSQL reads it after all of postgresql.conf); otherwise the LAST assignment
    /// <c>postgresql.conf</c>'s own include chain carries (<see cref="DarlingManagedPostgres.ReadConfAssignments"/>
    /// already returns them in PostgreSQL's own read order). A winning line in
    /// <see cref="ManagedConfFile.FileName"/> is managed (#4215: the file postgresql.conf includes last, so it
    /// wins every key it sets on an untouched store); a winning line in any other included file is an
    /// override; a winning line in postgresql.conf itself is classified managed/override by
    /// <see cref="IsLineInsideManagedBlock"/>. Never touches <c>pg_settings.sourcefile</c> — see
    /// <see cref="Mcp.DarlingStoreMetricsReader.JobExecutionLoggingSql"/>'s remarks for why that column cannot
    /// be relied on without escalating the connection's privileges.
    /// </summary>
    internal static ConfSettingAttribution AttributeManagedSetting(string dataDirectory, string settingName)
    {
        var confPath = Path.GetFullPath(Path.Combine(dataDirectory, "postgresql.conf"));
        var autoConfPath = Path.GetFullPath(Path.Combine(dataDirectory, "postgresql.auto.conf"));

        var autoAssignments = DarlingManagedPostgres.ReadConfAssignments(autoConfPath, settingName);
        if (autoAssignments.Count > 0)
        {
            var last = autoAssignments[^1];
            return new ConfSettingAttribution(ConfSettingOrigin.OperatorOverride, last.File, last.Line, last.Value);
        }

        var confAssignments = DarlingManagedPostgres.ReadConfAssignments(confPath, settingName);
        if (confAssignments.Count == 0)
        {
            return new ConfSettingAttribution(ConfSettingOrigin.Unset, null, 0, null);
        }

        var lastConf = confAssignments[^1];
        var winningFile = Path.GetFullPath(lastConf.File);
        if (string.Equals(winningFile, Path.GetFullPath(Path.Combine(dataDirectory, ManagedConfFile.FileName)), StringComparison.OrdinalIgnoreCase))
        {
            /* #4215: the winning line lives in darling-managed.conf, the service's OWN generated file.
               postgresql.conf includes it at its end, after every versioned block, and it carries every managed
               key, so on a fresh store it wins every one of them. The whole file is managed content, with no
               blocks to find, so every line of it is managed. This check must come before the included-file
               branch below: without it, every key the file sets read as an operator override on a store
               nobody had touched. A hand edit of the file is reported by
               ComputeAndStoreManagedConfVerdictsAsync, from the write result's changed keys, not here. */
            return new ConfSettingAttribution(ConfSettingOrigin.ManagedBlock, lastConf.File, lastConf.Line, lastConf.Value);
        }

        if (!string.Equals(winningFile, confPath, StringComparison.OrdinalIgnoreCase))
        {
            /* The winning line lives in an operator's INCLUDED file, not postgresql.conf itself and not
               darling-managed.conf. Every versioned managed block is appended directly to postgresql.conf, so
               no other include can carry one. #11628: the flag records that this file is not the data directory's
               postgresql.conf by full path, even when its name is postgresql.conf. */
            return new ConfSettingAttribution(ConfSettingOrigin.OperatorOverride, lastConf.File, lastConf.Line, lastConf.Value, InOperatorInclude: true);
        }

        string confText;
        try
        {
            confText = File.ReadAllText(confPath);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return new ConfSettingAttribution(ConfSettingOrigin.OperatorOverride, lastConf.File, lastConf.Line, lastConf.Value);
        }

        var isManaged = IsLineInsideManagedBlock(confText, lastConf.Line);
        return new ConfSettingAttribution(
            isManaged ? ConfSettingOrigin.ManagedBlock : ConfSettingOrigin.OperatorOverride,
            lastConf.File, lastConf.Line, lastConf.Value);
    }

    /// <summary>Collapses one setting's file attribution plus its current-vs-derived comparison into the
    /// verdict + source text the table reports (#4214's ruling 6).</summary>
    internal static (string SourceDescription, HostSettingVerdict Verdict) ClassifyVerdict(
        ConfSettingAttribution attribution, long currentValueNormalized, long derivedValueNormalized)
    {
        switch (attribution.Origin)
        {
            case ConfSettingOrigin.ManagedBlock:
                var matches = currentValueNormalized == derivedValueNormalized;
                return (
                    FormattableString.Invariant($"managed block ({attribution.File}:{attribution.Line})"),
                    matches ? HostSettingVerdict.Matches : HostSettingVerdict.StaleAfterHardwareChange);

            case ConfSettingOrigin.OperatorOverride:
                if (IsManagedValueFromOutsideBlocks(attribution, currentValueNormalized, derivedValueNormalized))
                {
                    /* #11613: the winning line sits outside the managed blocks, but the value in force is the one the
                       service renders. Nothing was overridden: a store the v3-to-v5 migration moved the product's own
                       shared_buffers lines on keeps them below the include line, with the managed value. The row
                       still names the line, so it stays truthful. A later RAM change leaves the line pinning a
                       different value, and that reads as an override again. */
                    return (
                        FormattableString.Invariant($"line outside the managed blocks, same value as managed ({attribution.File}:{attribution.Line})"),
                        HostSettingVerdict.Matches);
                }

                var where = attribution.File is null
                    ? "operator override"
                    : FormattableString.Invariant($"operator override ({attribution.File}:{attribution.Line})");
                return (where, HostSettingVerdict.OperatorOverride);

            default:
                return ("no managed block or override found; PostgreSQL default in force", HostSettingVerdict.OperatorOverride);
        }
    }

    /// <summary>Whether a winning line outside the managed blocks carries the value the service renders for the key
    /// (#11613). Both figures are the file's normalized ones (whole MB, or a bare count), so a <c>kB</c>
    /// pg_settings reading and an <c>MB</c> line compare as the same number. Only a line in postgresql.conf itself
    /// qualifies, the file the product's own blocks live in: an ALTER SYSTEM value or a line in an operator's include
    /// is a deliberate pin and stays an override, and an unset key (PostgreSQL's own default) is not a line anyone
    /// wrote. An include that is also named postgresql.conf, in another folder, is told apart by
    /// <see cref="ConfSettingAttribution.InOperatorInclude"/>, which <see cref="AttributeManagedSetting"/> sets from
    /// the full path (#11628).</summary>
    internal static bool IsManagedValueFromOutsideBlocks(
        ConfSettingAttribution attribution, long currentValueNormalized, long derivedValueNormalized)
        => attribution.Origin == ConfSettingOrigin.OperatorOverride
            && attribution.File is not null
            && !attribution.InOperatorInclude
            && string.Equals(Path.GetFileName(attribution.File), "postgresql.conf", StringComparison.OrdinalIgnoreCase)
            && currentValueNormalized == derivedValueNormalized;

    /// <summary>The string-valued twin of <see cref="ClassifyVerdict"/>, for <see cref="ValueOnlyKeys"/>
    /// (#4215): <c>timezone</c>/<c>log_timezone</c> are not numeric, so the
    /// match/mismatch is plain value equality against what <see cref="AttributeManagedSetting"/> found in the
    /// file, rather than <see cref="BuildDerivedTargets"/>'s MB/count comparison. The override and unset
    /// branches are identical to <see cref="ClassifyVerdict"/>'s — neither ever looked at a value either.</summary>
    internal static (string SourceDescription, HostSettingVerdict Verdict) ClassifyValueVerdict(
        ConfSettingAttribution attribution, string currentValue)
    {
        switch (attribution.Origin)
        {
            case ConfSettingOrigin.ManagedBlock:
                var matches = string.Equals(currentValue, attribution.RawValue, StringComparison.Ordinal);
                return (
                    FormattableString.Invariant($"managed block ({attribution.File}:{attribution.Line})"),
                    matches ? HostSettingVerdict.Matches : HostSettingVerdict.StaleAfterHardwareChange);

            case ConfSettingOrigin.OperatorOverride:
                var where = attribution.File is null
                    ? "operator override"
                    : FormattableString.Invariant($"operator override ({attribution.File}:{attribution.Line})");
                return (where, HostSettingVerdict.OperatorOverride);

            default:
                return ("no managed block or override found; PostgreSQL default in force", HostSettingVerdict.OperatorOverride);
        }
    }

    /// <summary>The MCP/web-safe rendering of one setting's source (round-1 review, Medium 1). The CLI/local
    /// surfaces (<see cref="FormatProfileText"/>, <see cref="FormatStartupProfileText"/>, the stale-setting
    /// warning in <c>DarlingWorker</c>) print <see cref="HostSettingProfile.SourceDescription"/> verbatim,
    /// which for a managed block or an operator override is a full local filesystem path — fine on a shell the
    /// operator already has, not fine handed to a remote MCP/web caller. <paramref name="dataDirectory"/> is
    /// the SAME managed data directory <see cref="GatherSettingProfilesAsync"/> resolved for this call; pass it
    /// once from the caller and reuse it for every row rather than re-resolving per setting.</summary>
    internal static string FormatSourceForMcp(HostSettingProfile setting, string? dataDirectory)
    {
        if (setting.SourceFile is null)
        {
            /* not-managed, unreadable, and bring-your-own sources are already a kind word (pg_settings.source,
               or one of the fixed unreadable/not-visible/no-block strings) — never a path, so nothing to
               redact. */
            return setting.SourceDescription;
        }

        var kind = setting.LineOutsideManagedBlocks
            ? "line outside the managed blocks, same value as managed"
            : setting.Verdict is HostSettingVerdict.Matches or HostSettingVerdict.StaleAfterHardwareChange
                ? "managed block"
                : "operator override";

        return FormattableString.Invariant($"{kind} ({SanitizeSourcePathForMcp(setting.SourceFile, dataDirectory)}:{setting.SourceLine})");
    }

    /// <summary>Redacts a conf file's absolute path to a data-directory-relative path when it lives inside
    /// <paramref name="dataDirectory"/>, or to the bare file name when it does not (an include living outside
    /// the data directory, or <paramref name="dataDirectory"/> unresolved) — never a raw absolute path, and
    /// never a leading <c>..\</c>/<c>../</c> from <see cref="Path.GetRelativePath"/> for an outside file, which
    /// would still leak the parent directory tree.</summary>
    internal static string SanitizeSourcePathForMcp(string file, string? dataDirectory)
    {
        var fullFile = Path.GetFullPath(file);
        if (dataDirectory is not null)
        {
            var fullDataDirectory = Path.GetFullPath(dataDirectory);
            var withSeparator = fullDataDirectory.EndsWith(Path.DirectorySeparatorChar)
                ? fullDataDirectory
                : fullDataDirectory + Path.DirectorySeparatorChar;

            if (fullFile.StartsWith(withSeparator, StringComparison.OrdinalIgnoreCase))
            {
                return Path.GetRelativePath(fullDataDirectory, fullFile);
            }
        }

        return Path.GetFileName(fullFile);
    }

    /// <summary>Converts a <c>pg_settings</c> (setting, unit) pair to the normalized unit each row of the
    /// table compares in: whole MB for a memory/WAL setting, the bare count for a connection/worker setting.
    /// Null for an unrecognized unit — the caller reports the row as unreadable rather than guessing.</summary>
    internal static long? NormalizePgSetting(string setting, string? unit)
    {
        if (!long.TryParse(setting, NumberStyles.Integer, CultureInfo.InvariantCulture, out var raw))
        {
            return null;
        }

        return unit switch
        {
            null or "" => raw,
            "8kB" => raw * 8 / 1024,
            "kB" => raw / 1024,
            "MB" => raw,
            "GB" => raw * 1024,
            _ => null,
        };
    }

    internal static string FormatSettingValue(long value, string unit) =>
        unit.Length == 0 ? value.ToString(CultureInfo.InvariantCulture) : FormattableString.Invariant($"{value}{unit}");

    /// <summary>#5459: <c>max_wal_size</c> is derived from the data volume's CURRENT free space, which moves
    /// between the service start that wrote the block and any later check. When the stored value is a rung the
    /// ladder would pick for a reading within <see cref="DarlingManagedPostgres.WalSizingVerdictToleranceDivisor"/>
    /// of this one, the derived figure reported is the stored one (so it reads Matches); anything further away is
    /// a real change in headroom and keeps the plain derivation.</summary>
    internal static long ApplyWalDriftTolerance(string settingName, long derivedValueMb, long? currentValueMb, long freeDiskBytes)
    {
        if (!string.Equals(settingName, "max_wal_size", StringComparison.Ordinal) || currentValueMb is not { } current)
        {
            return derivedValueMb;
        }

        return DarlingManagedPostgres.IsWalSizeWithinDriftOf(freeDiskBytes, current) ? current : derivedValueMb;
    }

    /// <summary>#5716: <c>shared_buffers</c> is written once, by the v5 block, from the RAW RAM reading
    /// (<see cref="DarlingManagedPostgres.QuantizeRam"/>: "v3/v5/v7 keep deriving from the raw reading"), and the
    /// v8 block never re-states it. <see cref="BuildDerivedTargets"/> derives from the QUANTIZED reading, so on a
    /// host whose OS reports a little under the nominal size (about 4092 MB on a 4 GB host) the stored 1023 MB
    /// read stale against 1024 MB, forever, with no hardware change. The reading also drifts with no resize on a
    /// balloon guest, so an exact match against today's raw reading would flip back to stale on a 4 MB wobble
    /// (1023 MB written from 4092 MB, now 4088 MB). The tolerance is therefore a band, defined as v8's fingerprint
    /// defines "no hardware change": the same quantized RAM. When the stored value lies between the derivation of
    /// the lowest and of the highest raw reading that quantizes to this host's size
    /// (<see cref="DarlingManagedPostgres.QuantizedRamBucket"/>), the derived figure reported is the stored one,
    /// so it reads Matches and the text never says "1023 in force, 1024 derived, Matches". A real resize still
    /// reads stale: a 2 GB host moved to 4 GB keeps v5's 512 MB and a 3 GB host moved to 4 GB keeps 768 MB; both
    /// lie below the 4 GB bucket's lowest derivation. Same shape as <see cref="ApplyWalDriftTolerance"/>; both
    /// ends go through <see cref="DarlingManagedPostgres.DeriveMemorySettings"/>, never a second copy of the
    /// formula.</summary>
    internal static long ApplySharedBuffersRawReadingTolerance(
        string settingName, long derivedValueMb, long? currentValueMb, long ramBytesForDerivation)
    {
        if (!string.Equals(settingName, "shared_buffers", StringComparison.Ordinal) || currentValueMb is not { } current)
        {
            return derivedValueMb;
        }

        var (lowestBytes, highestBytes) = DarlingManagedPostgres.QuantizedRamBucket(ramBytesForDerivation);
        var lowestMb = DarlingManagedPostgres.DeriveMemorySettings(lowestBytes).SharedBuffersMb;
        var highestMb = DarlingManagedPostgres.DeriveMemorySettings(highestBytes).SharedBuffersMb;

        return current >= lowestMb && current <= highestMb ? current : derivedValueMb;
    }

    /// <summary>The eight settings ruling 4 names, each with its unit and the <c>Derive*</c>/constant that
    /// supplies "the value derived for this host" — never a second copy of a formula (ruling 1).</summary>
    private static (string Name, long DerivedValueMb, string Unit)[] BuildDerivedTargets(
        long ramBytesForDerivation, long freeDiskBytesForDerivation)
    {
        var memory = DarlingManagedPostgres.DeriveMemorySettings(DarlingManagedPostgres.QuantizeRam(ramBytesForDerivation));
        var workers = DarlingManagedPostgres.DeriveWorkerSettings(
            TimescaleSupport.HypertableCount, DarlingManagedPostgres.QuantizeRam(ramBytesForDerivation));
        var wal = DarlingManagedPostgres.DeriveWalSettings(freeDiskBytesForDerivation);

        return
        [
            ("shared_buffers", memory.SharedBuffersMb, "MB"),
            ("effective_cache_size", memory.EffectiveCacheSizeMb, "MB"),
            ("maintenance_work_mem", memory.MaintenanceWorkMemMb, "MB"),
            ("work_mem", memory.WorkMemMb, "MB"),
            ("timescaledb.max_background_workers", workers.MaxBackgroundWorkers, ""),
            ("max_worker_processes", workers.MaxWorkerProcesses, ""),
            ("max_connections", DarlingManagedPostgres.TargetMaxConnections, ""),
            ("max_wal_size", wal.MaxWalSizeMb, "MB"),
        ];
    }

    /// <summary>Whether <paramref name="verdict"/> should read as <see cref="HostSettingVerdict.OperatorOverride"/>
    /// instead (#4215): <c>--check-settings</c>' LIVE read
    /// (<see cref="GatherSettingProfilesAsync"/>) has no write-result to consult — the file-attribution rule
    /// only reaches the STARTUP path, through <see cref="ComputeAndStoreManagedConfVerdictsAsync"/>'s
    /// <c>writeResult.ChangedKeys</c> — so a hand-edited <see cref="ManagedConfFile.FileName"/> was reporting
    /// every changed sizing key as <see cref="HostSettingVerdict.StaleAfterHardwareChange"/>: a hardware-drift
    /// story for a value the OPERATOR chose, not this host's formula. PURE, so it pins without a live
    /// connection. Only the STALE arm is overridden: a hand edit that happens to already match the derived
    /// value stays <see cref="HostSettingVerdict.Matches"/>, and every other verdict (override, not-managed,
    /// command-line…) already reads correctly without consulting the file at all.</summary>
    internal static (string SourceDescription, HostSettingVerdict Verdict) ApplyHandEditOverride(
        string sourceDescription, HostSettingVerdict verdict, bool isHandEdited)
        => isHandEdited && verdict == HostSettingVerdict.StaleAfterHardwareChange
            ? ("hand edit of darling-managed.conf", HostSettingVerdict.OperatorOverride)
            : (sourceDescription, verdict);

    /// <summary>Best-effort <see cref="ManagedConfFile.IsHandEdited"/> off disk, for the live
    /// <c>--check-settings</c> read, which (unlike the startup path) never has a
    /// <c>ManagedConfWriteResult</c> handed to it. An unreadable or absent file answers false — the same
    /// "degrade the signal, not the check" posture <see cref="AttributeManagedSetting"/> already takes on its
    /// own reads.</summary>
    private static bool TryReadManagedConfIsHandEdited(string dataDirectory)
    {
        try
        {
            var managedPath = Path.Combine(dataDirectory, ManagedConfFile.FileName);
            return File.Exists(managedPath) && ManagedConfFile.IsHandEdited(File.ReadAllText(managedPath));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    internal static async Task<IReadOnlyList<HostSettingProfile>> GatherSettingProfilesAsync(
        NpgsqlConnection connection,
        PostgresConfig postgres,
        long ramBytesForDerivation,
        long freeDiskBytesForDerivation,
        CancellationToken cancellationToken)
    {
        var targets = BuildDerivedTargets(ramBytesForDerivation, freeDiskBytesForDerivation);
        var names = targets.Select(t => t.Name).ToArray();

        var live = new Dictionary<string, (string Setting, string? Unit, string? Source)>(StringComparer.Ordinal);
        await using (var cmd = new NpgsqlCommand("SELECT name, setting, unit, source FROM pg_settings WHERE name = ANY($1)", connection)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        {
            cmd.Parameters.AddWithValue(names);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                live[reader.GetString(0)] = (
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3));
            }
        }

        /* #9418: the pg_settings source, file, line and pending-restart flag of each setting, and any pg_file_settings
           line for it that is not applied. A role that cannot read them gets null fields and ProvenanceUnreadable. */
        var provenance = await StoreSettingProvenance.ReadAsync(
            connection, names, ServiceCommandDeadlines.CliStoreReadSeconds, cancellationToken);
        var unreadable = StoreSettingProvenance.DescribeUnreadable(provenance);

        /* Round-1 review, Low 4: TryResolveProfileDataDirectory refuses a UNC-resolved data directory (null),
           which falls through to the dataDirectory-is-null branch below exactly like a bring-your-own store —
           every setting reports not-managed, and this method never reads a file off the share. */
        var dataDirectory = postgres.Managed ? TryResolveProfileDataDirectory(postgres) : null;
        var isHandEdited = dataDirectory is not null && TryReadManagedConfIsHandEdited(dataDirectory);
        var results = new List<HostSettingProfile>(targets.Length);

        foreach (var (name, rawDerivedValue, unit) in targets)
        {
            var derivedValue = rawDerivedValue;
            var derivedDisplay = FormatSettingValue(derivedValue, unit);

            if (!live.TryGetValue(name, out var pgValue))
            {
                results.Add(new HostSettingProfile(
                    name, "(not visible on this connection)", 0,
                    "unreadable. This connection's role, or this build of TimescaleDB, does not expose it",
                    derivedDisplay, derivedValue, HostSettingVerdict.NotManaged,
                    ProvenanceUnreadable: unreadable));
                continue;
            }

            var currentValue = NormalizePgSetting(pgValue.Setting, pgValue.Unit);
            var currentDisplay = currentValue.HasValue ? FormatSettingValue(currentValue.Value, unit) : pgValue.Setting;

            if (dataDirectory is null)
            {
                results.Add(new HostSettingProfile(
                    name, currentDisplay, currentValue ?? 0,
                    FormattableString.Invariant($"not-managed (bring-your-own store; pg_settings.source = {pgValue.Source ?? "unknown"})"),
                    derivedDisplay, derivedValue, HostSettingVerdict.NotManaged,
                    Provenance: provenance.ByName.GetValueOrDefault(name), ProvenanceUnreadable: unreadable));
                continue;
            }

            var attribution = AttributeManagedSetting(dataDirectory, name);
            derivedValue = ApplyWalDriftTolerance(name, rawDerivedValue, currentValue, freeDiskBytesForDerivation);
            derivedValue = ApplySharedBuffersRawReadingTolerance(name, derivedValue, currentValue, ramBytesForDerivation);
            derivedDisplay = FormatSettingValue(derivedValue, unit);
            var (sourceDescription, verdict) = ClassifyVerdict(attribution, currentValue ?? long.MinValue, derivedValue);
            (sourceDescription, verdict) = ApplyHandEditOverride(sourceDescription, verdict, isHandEdited);
            results.Add(new HostSettingProfile(
                name, currentDisplay, currentValue ?? 0, sourceDescription, derivedDisplay, derivedValue, verdict,
                attribution.File, attribution.Line,
                provenance.ByName.GetValueOrDefault(name), unreadable,
                IsManagedValueFromOutsideBlocks(attribution, currentValue ?? long.MinValue, derivedValue)));
        }

        return results;
    }

    /* ======================================= Planner costs (#9179) ======================================= */

    /// <summary>The planner cost settings <c>get_store_host</c> reports, in report order (#9179).</summary>
    internal static readonly string[] PlannerCostSettingNames = ["random_page_cost", "seq_page_cost", "effective_io_concurrency"];

    /// <summary>The value the managed runtime writes to <c>darling-managed.conf</c> for <paramref name="name"/>, or
    /// null when it writes none. Reads <see cref="DarlingManagedPostgres.RandomPageCostValue"/>, the one constant
    /// <see cref="ManagedConfFile.RenderBody"/> renders, so the numbers have one home. Only
    /// <c>random_page_cost</c> is managed today; a key added to the managed file is added here.</summary>
    internal static string? ManagedPlannerCostValue(string name) =>
        name == DarlingManagedPostgres.RandomPageCostSetting ? DarlingManagedPostgres.RandomPageCostValue : null;

    /// <summary>Shapes one <c>pg_settings</c> row into a <see cref="HostPlannerCostSetting"/>. PURE. Pass a null
    /// <paramref name="dataDirectory"/> for a store that is not on the managed runtime: the row then carries no
    /// managed value and no match flag, the same as the sizing rows' not-managed verdict. A null
    /// <paramref name="sourceFile"/> (a role without <c>pg_read_all_settings</c>, or a source that is not a file)
    /// reports the source alone. A file path is redacted like the sizing rows' (see
    /// <see cref="SanitizeSourcePathForMcp"/>).</summary>
    internal static HostPlannerCostSetting ShapePlannerCost(
        string name, string setting, string? source, string? sourceFile, string? dataDirectory)
    {
        var managedValue = dataDirectory is null ? null : ManagedPlannerCostValue(name);
        bool? matches = managedValue is null
            ? null
            : double.TryParse(setting, NumberStyles.Float, CultureInfo.InvariantCulture, out var live)
                && double.TryParse(managedValue, NumberStyles.Float, CultureInfo.InvariantCulture, out var managed)
                ? Math.Abs(live - managed) < 1e-9
                : string.Equals(setting, managedValue, StringComparison.Ordinal);

        return new HostPlannerCostSetting(
            name, setting, source,
            string.IsNullOrEmpty(sourceFile) ? null : SanitizeSourcePathForMcp(sourceFile, dataDirectory),
            managedValue, matches);
    }

    /// <summary>The one plain sentence for a <c>random_page_cost</c> that is not the managed value, or null when it
    /// matches, or when there is no managed value to compare with. PURE. It names where the value comes from
    /// (the source, and the file when the role can read it) and says what the planner may do, without listing
    /// reads.</summary>
    internal static string? DescribeRandomPageCostMismatch(IReadOnlyList<HostPlannerCostSetting> costs)
    {
        foreach (var cost in costs)
        {
            if (cost.Name != DarlingManagedPostgres.RandomPageCostSetting || cost.MatchesManaged != false)
            {
                continue;
            }

            var from = cost.Source ?? "an unknown source";
            var where = cost.SourceFile is null ? from : FormattableString.Invariant($"{from} ({cost.SourceFile})");
            return FormattableString.Invariant(
                $"random_page_cost is {cost.Current}, not the managed value {cost.ManagedValue}, so the planner may skip covering indexes and the shorter Query Store windows' plans on this store. The value comes from {where}.");
        }

        return null;
    }

    /// <summary>Reads the planner cost settings from <c>pg_settings</c> (#9179). <c>sourcefile</c> is NULL for a
    /// role that is neither a superuser nor a member of <c>pg_read_all_settings</c>, and the row then reports the
    /// source alone.</summary>
    internal static async Task<IReadOnlyList<HostPlannerCostSetting>> GatherPlannerCostsAsync(
        NpgsqlConnection connection, PostgresConfig postgres, CancellationToken cancellationToken)
    {
        var live = new Dictionary<string, (string Setting, string? Source, string? SourceFile)>(StringComparer.Ordinal);
        await using (var cmd = new NpgsqlCommand(
            "SELECT name, setting, source, sourcefile FROM pg_settings WHERE name = ANY($1)", connection)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        {
            cmd.Parameters.AddWithValue(PlannerCostSettingNames);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                live[reader.GetString(0)] = (
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3));
            }
        }

        var dataDirectory = postgres.Managed ? TryResolveProfileDataDirectory(postgres) : null;
        var results = new List<HostPlannerCostSetting>(PlannerCostSettingNames.Length);
        foreach (var name in PlannerCostSettingNames)
        {
            if (live.TryGetValue(name, out var row))
            {
                results.Add(ShapePlannerCost(name, row.Setting, row.Source, row.SourceFile, dataDirectory));
            }
        }

        return results;
    }

    /* ========================================== Orchestration ============================================ */

    internal static async Task<HostProfile> GatherAsync(
        PostgresConfig postgres, NpgsqlConnection connection, CancellationToken cancellationToken,
        bool useStoredStoreSize = false, StoreFactsReads? reads = null)
    {
        var (platform, containerized, cpuCount, memory) = GatherHostFacts();
        var dataVolume = GatherDataVolume(ResolveVolumeAnchor(postgres));
        var store = await GatherStoreFactsAsync(connection, cancellationToken, useStoredStoreSize, reads);
        var settings = await GatherSettingProfilesAsync(connection, postgres, memory.EffectiveBytes, dataVolume.FreeBytes, cancellationToken);
        var plannerCosts = await GatherPlannerCostsAsync(connection, postgres, cancellationToken);

        /* Ruling 3 (#4214 part 2b): the cloud identity probe is reached from HERE only — never from
           GatherStartupProfileAsync below, so a service start never pays an outbound HTTP call on every host,
           managed or not. */
        var cloud = await DarlingCloudIdentityProbe.ProbeAsync(cancellationToken);

        return new HostProfile
        {
            Platform = platform,
            IsContainerized = containerized,
            ProcessorCount = cpuCount,
            Memory = memory,
            DataVolume = dataVolume,
            IsManagedStore = postgres.Managed,
            Store = store,
            Settings = settings,
            PlannerCosts = plannerCosts,
            Cloud = cloud,
        };
    }

    /// <summary>The placeholder <see cref="HostStoreFacts"/> a <see cref="GatherStartupProfileAsync"/> profile
    /// carries — never gathered, never read. <c>string.Empty</c> rather than <c>default</c> so
    /// <see cref="HostStoreFacts.PostgresVersion"/> stays non-null even if some future caller misuses the
    /// profile: a wrong-but-harmless empty string beats a nullability contract broken at runtime.</summary>
    private static readonly HostStoreFacts s_storeFactsNotGatheredAtStartup = new(string.Empty, null, null, null, null, 0, 0);

    /// <summary>
    /// Ruling 9 (#4214): what the once-per-start log gathers — host facts, the live <c>pg_settings</c> read
    /// and the managed conf-file attribution behind each setting's verdict. Deliberately never calls
    /// <see cref="GatherStoreFactsAsync"/>: <c>StoreSizeSql</c> and <c>UncompressedChunkSizeSql</c> are reads
    /// whose cost scales with the store (measured 3,177 ms on a 225 GiB store — see
    /// <c>SerialLoopStoreSizeSourceTests</c>, #3199), and this runs once per process start rather than once
    /// per CLI invocation. Those stay in <see cref="GatherAsync"/> (<c>--check-settings</c>) and the later
    /// MCP read. The returned profile's <see cref="HostProfile.Store"/> is the not-gathered placeholder;
    /// <see cref="FormatStartupProfileText"/> never reads it.
    /// </summary>
    internal static async Task<HostProfile> GatherStartupProfileAsync(
        PostgresConfig postgres, NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var (platform, containerized, cpuCount, memory) = GatherHostFacts();
        var dataVolume = GatherDataVolume(ResolveVolumeAnchor(postgres));
        var settings = await GatherSettingProfilesAsync(connection, postgres, memory.EffectiveBytes, dataVolume.FreeBytes, cancellationToken);

        return new HostProfile
        {
            Platform = platform,
            IsContainerized = containerized,
            ProcessorCount = cpuCount,
            Memory = memory,
            DataVolume = dataVolume,
            IsManagedStore = postgres.Managed,
            Store = s_storeFactsNotGatheredAtStartup,
            Settings = settings,
            /* Ruling 3: never probed at startup — see GatherAsync's comment above. CloudIdentity.None reads
               identically to "probed, found nothing", but nothing ever prints this field off a startup
               profile (FormatStartupProfileText never reads HostProfile.Cloud), so that is never observable. */
            Cloud = CloudIdentity.None,
        };
    }

    /* ============================================ Formatting ============================================= */

    internal static string DescribeVerdict(HostSettingVerdict verdict) => verdict switch
    {
        HostSettingVerdict.Matches => "matches",
        HostSettingVerdict.StaleAfterHardwareChange => "stale-after-hardware-change",
        HostSettingVerdict.OperatorOverride => "operator-override",
        HostSettingVerdict.NotManaged => "not-managed",
        HostSettingVerdict.CommandLine => "command-line",
        HostSettingVerdict.PendingRestart => "pending-restart",
        HostSettingVerdict.RejectedValue => "rejected-value",
        _ => "unknown",
    };

    internal static string FormatBytes(long bytes)
    {
        double value = bytes;
        string[] units = ["B", "KB", "MB", "GB", "TB"];
        var unitIndex = 0;
        while (value >= 1024 && unitIndex < units.Length - 1)
        {
            value /= 1024;
            unitIndex++;
        }

        return FormattableString.Invariant($"{value:0.##} {units[unitIndex]}");
    }

    private static string Truncate(string text, int max) => text.Length <= max ? text : text[..(max - 1)] + "…";

    /// <summary>The <c>--check-settings</c>-only "Cloud:" line (ruling 5) — never printed by
    /// <see cref="FormatStartupProfileText"/>, whose profile never probes (ruling 3), so there is no "probed,
    /// found nothing" versus "never probed" line to confuse. <paramref name="cloud"/>'s instance type/VM size
    /// is whatever the link-local metadata service reported, not verified against anything this host
    /// actually runs on.</summary>
    internal static string DescribeCloud(CloudIdentity cloud) =>
        cloud.Provider is null ? "not detected" : $"{cloud.Provider} ({cloud.InstanceType})";

    /// <summary>The host lines both <see cref="FormatProfileText"/> (<c>--check-settings</c>) and
    /// <see cref="FormatStartupProfileText"/> (the once-per-start log) print identically — platform, RAM,
    /// data volume. Extracted so the two never drift (ruling 1): the only difference between the two
    /// formatters is whether a Store section and a blank-line separator follow.</summary>
    private static void AppendHostLines(StringBuilder sb, HostProfile profile)
    {
        sb.Append("Host: ").Append(profile.Platform).Append(profile.IsContainerized ? " (containerized)" : "")
          .Append(", ").Append(profile.ProcessorCount).Append(" CPU(s)").Append('\n');
        sb.Append("RAM: ").Append(FormatBytes(profile.Memory.EffectiveBytes))
          .Append(profile.Memory.IsAuthoritative ? "" : " (unauthoritative reading)")
          .Append(" [").Append(profile.Memory.SourceDescription).Append(']').Append('\n');
        sb.Append("Data volume: ").Append(FormatBytes(profile.DataVolume.TotalBytes)).Append(" total, ")
          .Append(FormatBytes(profile.DataVolume.FreeBytes)).Append(" free")
          .Append(profile.DataVolume.Filesystem is { } fs ? $" ({fs})" : "").Append('\n');
    }

    /// <summary>The per-setting table both formatters print identically — shared for the same reason as
    /// <see cref="AppendHostLines"/>.</summary>
    private static void AppendSettingsTable(StringBuilder sb, IReadOnlyList<HostSettingProfile> settings)
    {
        sb.Append(FormattableString.Invariant($"{"Setting",-38}{"Current",-14}{"Derived",-14}{"Source",-42}Verdict")).Append('\n');
        foreach (var s in settings)
        {
            sb.Append(FormattableString.Invariant(
                $"{s.Name,-38}{s.CurrentValueDisplay,-14}{s.DerivedValueDisplay,-14}{Truncate(s.SourceDescription, 40),-42}{DescribeVerdict(s.Verdict)}")).Append('\n');
        }
    }

    internal static string FormatProfileText(HostProfile profile)
    {
        var sb = new StringBuilder();
        AppendHostLines(sb, profile);
        sb.Append("Cloud: ").Append(DescribeCloud(profile.Cloud)).Append('\n');
        sb.Append("Store: PostgreSQL ").Append(profile.Store.PostgresVersion)
          .Append(profile.Store.TimescaleVersion is { } tv ? $", TimescaleDB {tv}" : ", TimescaleDB not installed").Append('\n');
        if (profile.Store.StoreSizeBytes is { } size)
        {
            sb.Append("  size ").Append(FormatBytes(size)).Append('\n');
        }
        else if (profile.Store.StoreSizeUnavailableReason is { } sizeReason)
        {
            sb.Append("  size unavailable: ").Append(sizeReason).Append('\n');
        }

        if (profile.Store.BufferHitRatioPercent is { } hit)
        {
            sb.Append("  lifetime buffer hit ").Append(hit.ToString("0.0", CultureInfo.InvariantCulture)).Append('%').Append('\n');
        }

        if (profile.Store.TempBytes is { } temp)
        {
            sb.Append("  lifetime temp bytes ").Append(FormatBytes(temp)).Append('\n');
        }

        if (profile.Store.UncompressedChunkBytes is { } uncompressedBytes && profile.Store.UncompressedChunkCount is { } uncompressedCount)
        {
            var ramPercent = profile.Memory.EffectiveBytes > 0
                ? 100.0 * uncompressedBytes / profile.Memory.EffectiveBytes
                : 0.0;
            sb.Append("  uncompressed chunks: ").Append(FormatBytes(uncompressedBytes)).Append(" in ")
              .Append(uncompressedCount).Append(" chunk(s), ")
              .Append(ramPercent.ToString("0.0", CultureInfo.InvariantCulture)).Append("% of RAM").Append('\n');
        }
        else
        {
            sb.Append("  uncompressed chunks: unavailable: ")
              .Append(profile.Store.UncompressedUnavailableReason ?? "not read").Append('\n');
        }
        sb.Append('\n');

        AppendSettingsTable(sb, profile.Settings);

        return sb.ToString();
    }

    /// <summary>The once-per-start log line's text (ruling 9, #4214): host facts and the per-setting verdict
    /// table, with no Store section — a <see cref="GatherStartupProfileAsync"/> profile's
    /// <see cref="HostProfile.Store"/> is a placeholder never gathered from the store, so this formatter
    /// never reads it. Kept as its own function rather than a Store-optional branch inside
    /// <see cref="FormatProfileText"/>: a caller cannot accidentally print a placeholder Store section by
    /// passing a startup profile through the wrong formatter.</summary>
    internal static string FormatStartupProfileText(HostProfile profile)
    {
        var sb = new StringBuilder();
        AppendHostLines(sb, profile);
        sb.Append('\n');
        AppendSettingsTable(sb, profile.Settings);

        return sb.ToString();
    }

    internal static string FormatProfileJson(HostProfile profile)
    {
        var payload = new
        {
            platform = profile.Platform,
            containerized = profile.IsContainerized,
            processorCount = profile.ProcessorCount,
            cloudProvider = profile.Cloud.Provider,
            cloudInstanceType = profile.Cloud.InstanceType,
            ramTotalBytes = profile.Memory.TotalBytes,
            ramCgroupLimitBytes = profile.Memory.CgroupLimitBytes,
            ramEffectiveBytes = profile.Memory.EffectiveBytes,
            ramAuthoritative = profile.Memory.IsAuthoritative,
            ramSource = profile.Memory.SourceDescription,
            dataVolumeTotalBytes = profile.DataVolume.TotalBytes,
            dataVolumeFreeBytes = profile.DataVolume.FreeBytes,
            dataVolumeFilesystem = profile.DataVolume.Filesystem,
            managed = profile.IsManagedStore,
            postgresVersion = profile.Store.PostgresVersion,
            timescaleVersion = profile.Store.TimescaleVersion,
            storeSizeBytes = profile.Store.StoreSizeBytes,
            bufferHitRatioPercent = profile.Store.BufferHitRatioPercent,
            tempBytes = profile.Store.TempBytes,
            uncompressedChunkBytes = profile.Store.UncompressedChunkBytes,
            uncompressedChunkCount = profile.Store.UncompressedChunkCount,
            storeSizeUnavailableReason = profile.Store.StoreSizeUnavailableReason,
            uncompressedUnavailableReason = profile.Store.UncompressedUnavailableReason,
            settings = profile.Settings.Select(s => new
            {
                name = s.Name,
                current = s.CurrentValueDisplay,
                derived = s.DerivedValueDisplay,
                source = s.SourceDescription,
                verdict = DescribeVerdict(s.Verdict),
            }),
        };

        return JsonSerializer.Serialize(payload, ProfileJsonOptions);
    }

    private static readonly JsonSerializerOptions ProfileJsonOptions = new() { WriteIndented = true };

    /* ================================ Stored verdicts (#4215, V146) ============================= */

    /// <summary>The text <c>--check-settings</c> appends after its existing table: every reader
    /// reads the stored rows, including --check-settings, which shows computed_at. Empty-but-present
    /// rather than omitted when nothing is stored yet, so an operator sees WHY rather than a silently shorter
    /// report.</summary>
    internal static string FormatStoredVerdictsText(IReadOnlyList<ManagedConfVerdictRow> rows)
    {
        var sb = new StringBuilder();
        if (rows.Count == 0)
        {
            sb.Append("Stored verdicts: none yet. No service-owned managed start has computed them.\n");
            return sb.ToString();
        }

        sb.Append("Stored verdicts (computed at ")
          .Append(rows[0].ComputedAtUtc.ToString("O", CultureInfo.InvariantCulture)).Append(" UTC, postmaster start ")
          .Append(rows[0].PostmasterStartTimeUtc.ToString("O", CultureInfo.InvariantCulture)).Append(" UTC):\n");
        sb.Append(FormattableString.Invariant($"{"Setting",-38}{"Current",-14}{"Derived",-14}{"Verdict",-18}Detail")).Append('\n');
        foreach (var row in rows)
        {
            sb.Append(FormattableString.Invariant(
                $"{row.SettingName,-38}{row.CurrentValue,-14}{row.DerivedValue,-14}{DescribeVerdict(row.Verdict),-18}{row.Detail ?? ""}")).Append('\n');
        }

        return sb.ToString();
    }

    internal static string FormatStoredVerdictsJson(IReadOnlyList<ManagedConfVerdictRow> rows)
    {
        var payload = rows.Select(r => new
        {
            setting = r.SettingName,
            current = r.CurrentValue,
            derived = r.DerivedValue,
            source = r.SourceDescription,
            sourceFile = r.SourceFile,
            sourceLine = r.SourceLine,
            verdict = DescribeVerdict(r.Verdict),
            detail = r.Detail,
            computedAt = r.ComputedAtUtc,
            postmasterStartTime = r.PostmasterStartTimeUtc,
        });

        return JsonSerializer.Serialize(payload, ProfileJsonOptions);
    }

    /// <summary>#4215: the keys that ALWAYS ride <c>pg_ctl</c>'s <c>-o</c> runtime override on a
    /// managed store — confirmed empirically in <c>ManagedConfFileLiveTests</c> — so <c>pg_settings.source</c>
    /// is <c>command line</c> for both, unconditionally, exposed or not. See <see cref="SslTrioKeys"/> for the
    /// sibling set that only rides it conditionally.</summary>
    internal static readonly string[] CommandLineOnlyKeys = ["port", "listen_addresses"];

    /// <summary>#4215: <c>ssl</c>, <c>ssl_cert_file</c> and
    /// <c>ssl_key_file</c> — <see cref="DarlingManagedPostgres.BuildServerRuntimeOptions"/>'s <c>-o</c> trio,
    /// appended ONLY when a cert is present (an exposed store). Unlike <see cref="CommandLineOnlyKeys"/>, a row
    /// for one of these is stored only when <c>pg_settings.source</c> actually reads <c>command line</c> for it
    /// — a loopback-only store never passes any of the three on the command line, so it reports nothing for
    /// them, same as any other key nothing here touches, rather than a fixed row regardless.</summary>
    internal static readonly string[] SslTrioKeys = ["ssl", "ssl_cert_file", "ssl_key_file"];

    /// <summary>#4215: <c>timezone</c> (v9's
    /// managed block, and <see cref="ManagedConfFile.FileName"/>'s own line) reads a NULL
    /// <c>pg_settings.sourcefile</c> in <c>ManagedConfFileLiveTests</c>, alongside
    /// <c>port</c>/<c>listen_addresses</c>; reading as a superuser on a fresh store instead shows
    /// <c>darling-managed.conf</c> and its line. <see cref="AttributeManagedSetting"/> reads the file
    /// directly rather than <c>pg_settings.sourcefile</c>, so it is unaffected either way; only the comparison differs
    /// from the eight sizing keys' (<see cref="ClassifyValueVerdict"/> is a plain string equality, since the
    /// value is not numeric — <see cref="NormalizePgSetting"/> would reject it). <c>pg_settings.name</c>
    /// for the session zone is <c>TimeZone</c> (mixed case, historical) even though the conf file and every
    /// other surface here spell it <c>timezone</c> — <c>PgSettingsName</c> carries the exact spelling the live
    /// lookup needs; <c>FileKeyName</c> is what storage, file attribution and display all use instead.
    ///
    /// <para><c>log_timezone</c> is deliberately NOT here (#4215): the
    /// service never sets it (<c>DarlingManagedPostgresTests</c> asserts the "not log_timezone" half), so
    /// there is no managed value to compare against, and initdb's own line, outside every managed block, would
    /// store <see cref="HostSettingVerdict.OperatorOverride"/> on every store, fresh ones included — an
    /// override alert on every store for a key nobody overrode.</para></summary>
    internal static readonly (string PgSettingsName, string FileKeyName)[] ValueOnlyKeys =
    [
        ("TimeZone", "timezone"),
    ];

    internal const string ManagedConfPgFileSettingsErrorSql = @"
SELECT name, sourcefile, sourceline
FROM pg_file_settings
WHERE error = '" + StoreSettingProvenance.FileSettingNotAppliedError + @"'
AND   name = ANY($1)";

    internal const string ManagedConfPostmasterStartTimeSql = "SELECT pg_postmaster_start_time() AT TIME ZONE 'UTC'";

    internal const string ManagedConfVerdictsDeleteSql = "DELETE FROM collect.managed_conf_verdicts";

    internal const string ManagedConfVerdictsInsertSql = @"
INSERT INTO collect.managed_conf_verdicts
    (setting_name, current_value, derived_value, source_description, source_file, source_line, verdict, detail, computed_at, postmaster_start_time)
VALUES
    ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";

    internal const string ManagedConfVerdictsSelectSql = @"
SELECT setting_name, current_value, derived_value, source_description, source_file, source_line, verdict, detail, computed_at, postmaster_start_time
FROM collect.managed_conf_verdicts
ORDER BY setting_name";

    /// <summary>
    /// #4215: computes every owned key's verdict on the OWNER connection and replaces
    /// <c>collect.managed_conf_verdicts</c> (V146) with the new set, so it never leaves a stale row from a
    /// previous start behind; this is a DELETE-then-INSERT in one transaction, never an UPSERT. Called once per
    /// service-owned managed start from <c>DarlingWorker.LogStoreHostProfileAsync</c>, right after
    /// <see cref="GatherStartupProfileAsync"/> on the SAME connection and the SAME never-fail-startup budget —
    /// this never throws past the caller's own cancellation, matching the sibling read's own "never fail or delay startup"
    /// rule.
    ///
    /// <para><b>The eight sizing keys</b> (<see cref="BuildDerivedTargets"/>) get the full treatment: file
    /// attribution (<see cref="AttributeManagedSetting"/>, unchanged — it never touches
    /// <c>pg_settings.sourcefile</c>, so it already handles <c>timescaledb.*</c> keys' missing sourcefile
    /// correctly), the current-vs-derived classification (<see cref="ClassifyVerdict"/>, unchanged), then the
    /// restart check below. <see cref="CommandLineOnlyKeys"/> get a fixed
    /// <see cref="HostSettingVerdict.CommandLine"/> row — never classified, never checked for a
    /// pending restart, because there is no conf file to attribute either to, and
    /// <c>pg_settings.source = 'command line'</c> is checked directly rather than inferred from a NULL
    /// <c>sourcefile</c> (<c>timezone</c>/<c>log_timezone</c> also read a NULL sourcefile —
    /// PostgreSQL's assign hook — despite being file-set, so NULL-sourcefile alone would misclassify them).</para>
    ///
    /// <para><b>The restart check</b> (#4251): every <c>pg_file_settings</c> row whose
    /// <c>error = 'setting could not be applied'</c>, for one of the eight sizing keys, OVERRIDES that key's
    /// verdict — <see cref="HostSettingVerdict.PendingRestart"/> when <c>pg_settings.context = 'postmaster'</c>,
    /// <see cref="HostSettingVerdict.RejectedValue"/> otherwise (PostgreSQL's <c>guc.c</c> gives one error text
    /// for both) — regardless of what the plain classification above found, because a row here means the file
    /// and the running value disagree RIGHT NOW. Read as the owner: <c>pg_file_settings</c> needs superuser or
    /// <c>pg_read_all_settings</c>. Deliberately never <c>pg_settings.pending_restart</c> — on Windows a
    /// connection opened after the reload reads <c>f</c> there regardless of the true state (#4251).</para>
    ///
    /// <para><b>A hand edit</b> is the LAST step and wins over both of the above: when
    /// <paramref name="writeResult"/> reports <c>HandEdited</c>, every key in its <c>ChangedKeys</c> is stored
    /// as <see cref="HostSettingVerdict.OperatorOverride"/> with <c>detail = "hand edit of darling-managed.conf"</c>
    /// — overriding a sizing-key row already built above, or added as a new row for a key outside the eight (a
    /// hand edit can touch any managed key). A hand edit is the most specific evidence available about a key's
    /// actual state.</para>
    /// </summary>
    internal static async Task ComputeAndStoreManagedConfVerdictsAsync(
        NpgsqlConnection connection,
        string dataDirectory,
        long ramBytesForDerivation,
        long freeDiskBytesForDerivation,
        ManagedConfWriteResult? writeResult,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        var targets = BuildDerivedTargets(ramBytesForDerivation, freeDiskBytesForDerivation);
        var sizingNames = targets.Select(t => t.Name).ToArray();
        var allNames = sizingNames
            .Concat(CommandLineOnlyKeys)
            .Concat(SslTrioKeys)
            .Concat(ValueOnlyKeys.Select(k => k.PgSettingsName))
            .ToArray();

        var live = new Dictionary<string, (string Setting, string? Unit, string? Source, string? Context)>(StringComparer.Ordinal);
        await using (var cmd = new NpgsqlCommand(
            "SELECT name, setting, unit, source, context FROM pg_settings WHERE name = ANY($1)", connection)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        {
            cmd.Parameters.AddWithValue(allNames);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                live[reader.GetString(0)] = (
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetString(4));
            }
        }

        var fileSettingErrors = new Dictionary<string, (string? File, int? Line)>(StringComparer.Ordinal);
        await using (var cmd = new NpgsqlCommand(ManagedConfPgFileSettingsErrorSql, connection)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        {
            cmd.Parameters.AddWithValue(sizingNames);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                fileSettingErrors[reader.GetString(0)] = (
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetInt32(2));
            }
        }

        DateTime postmasterStartTimeUtc;
        await using (var cmd = new NpgsqlCommand(ManagedConfPostmasterStartTimeSql, connection)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        {
            postmasterStartTimeUtc = DateTime.SpecifyKind((DateTime)(await cmd.ExecuteScalarAsync(cancellationToken))!, DateTimeKind.Utc);
        }

        /* #9418: where each owned setting's running value comes from, so an override names the winning file, line and
           value and the managed line it hides, not just the key. Read on the owner connection, which sees every column. */
        var provenance = await StoreSettingProvenance.ReadAsync(
            connection, sizingNames, ServiceCommandDeadlines.CliStoreReadSeconds, cancellationToken);

        var computedAtUtc = DateTime.UtcNow;
        var rows = new Dictionary<string, ManagedConfVerdictRow>(StringComparer.Ordinal);
        var pendingRestartKeys = new List<string>();
        var rejectedValueKeys = new List<string>();
        var overriddenKeys = new List<string>();
        var overrideDetails = new List<string>();

        foreach (var (name, rawDerivedValueMb, unit) in targets)
        {
            if (!live.TryGetValue(name, out var pgValue))
            {
                continue; /* not visible on this connection -- degrade quietly rather than storing an
                             unsupported row; GatherSettingProfilesAsync's live read reports this case for
                             --check-settings' own table. */
            }

            var derivedValueMb = rawDerivedValueMb;
            var derivedDisplay = FormatSettingValue(derivedValueMb, unit);
            var currentValue = NormalizePgSetting(pgValue.Setting, pgValue.Unit);
            var currentDisplay = currentValue.HasValue ? FormatSettingValue(currentValue.Value, unit) : pgValue.Setting;

            if (string.Equals(pgValue.Source, "command line", StringComparison.Ordinal))
            {
                /* Defensive only -- none of the eight sizing keys is command-line by default, but
                   report ANY command-line-sourced key this way, never as an override. */
                rows[name] = new ManagedConfVerdictRow(
                    name, currentDisplay, derivedDisplay, "command line", null, null,
                    HostSettingVerdict.CommandLine, null, computedAtUtc, postmasterStartTimeUtc);
                continue;
            }

            var attribution = AttributeManagedSetting(dataDirectory, name);
            derivedValueMb = ApplyWalDriftTolerance(name, rawDerivedValueMb, currentValue, freeDiskBytesForDerivation);
            derivedValueMb = ApplySharedBuffersRawReadingTolerance(name, derivedValueMb, currentValue, ramBytesForDerivation);
            derivedDisplay = FormatSettingValue(derivedValueMb, unit);
            var (sourceDescription, verdict) = ClassifyVerdict(attribution, currentValue ?? long.MinValue, derivedValueMb);
            string? detail = null;

            if (fileSettingErrors.TryGetValue(name, out var errorAttribution))
            {
                var isPostmasterContext = string.Equals(pgValue.Context, "postmaster", StringComparison.Ordinal);
                verdict = isPostmasterContext ? HostSettingVerdict.PendingRestart : HostSettingVerdict.RejectedValue;
                detail = isPostmasterContext
                    ? "the file holds a different value; restart the service to apply it"
                    : "the file's value for this key was rejected; the running value stays in force";
                (isPostmasterContext ? pendingRestartKeys : rejectedValueKeys).Add(name);

                /* The line pg_file_settings itself names for the PENDING value, which is what this row is
                   now describing -- not necessarily the same line AttributeManagedSetting's own scan found. */
                if (errorAttribution.File is not null)
                {
                    attribution = new ConfSettingAttribution(attribution.Origin, errorAttribution.File, errorAttribution.Line ?? 0, attribution.RawValue);
                    sourceDescription = FormattableString.Invariant($"{sourceDescription}. Pending ({errorAttribution.File}:{errorAttribution.Line})");
                }
            }
            else if (verdict == HostSettingVerdict.OperatorOverride)
            {
                overriddenKeys.Add(name);
                detail = StoreSettingProvenance.Describe(provenance.ByName.GetValueOrDefault(name), file => file);
                if (detail is not null)
                {
                    overrideDetails.Add(detail);
                }
            }

            rows[name] = new ManagedConfVerdictRow(
                name, currentDisplay, derivedDisplay, sourceDescription, attribution.File,
                attribution.Line == 0 ? null : attribution.Line, verdict, detail, computedAtUtc, postmasterStartTimeUtc);
        }

        foreach (var name in CommandLineOnlyKeys)
        {
            if (!live.TryGetValue(name, out var pgValue))
            {
                continue;
            }

            rows[name] = new ManagedConfVerdictRow(
                name, pgValue.Setting, pgValue.Setting, "command line", null, null,
                HostSettingVerdict.CommandLine, null, computedAtUtc, postmasterStartTimeUtc);
        }

        foreach (var name in SslTrioKeys)
        {
            if (!live.TryGetValue(name, out var pgValue))
            {
                continue;
            }

            /* Conditional, unlike the CommandLineOnlyKeys loop above: only store a row when this key is
               ACTUALLY command-line-sourced right now (an exposed store). A loopback-only store's ssl/cert/key
               settings come from the compiled-in default or an unmanaged conf line, and there is nothing #4215
               owns to report for them — skip rather than store a misleading fixed verdict. */
            if (string.Equals(pgValue.Source, "command line", StringComparison.Ordinal))
            {
                rows[name] = new ManagedConfVerdictRow(
                    name, pgValue.Setting, pgValue.Setting, "command line", null, null,
                    HostSettingVerdict.CommandLine, null, computedAtUtc, postmasterStartTimeUtc);
            }
        }

        foreach (var (pgSettingsName, fileKeyName) in ValueOnlyKeys)
        {
            if (!live.TryGetValue(pgSettingsName, out var pgValue))
            {
                continue;
            }

            var attribution = AttributeManagedSetting(dataDirectory, fileKeyName);
            var (sourceDescription, verdict) = ClassifyValueVerdict(attribution, pgValue.Setting);
            rows[fileKeyName] = new ManagedConfVerdictRow(
                fileKeyName, pgValue.Setting, attribution.RawValue ?? pgValue.Setting, sourceDescription,
                attribution.File, attribution.Line == 0 ? null : attribution.Line, verdict, null,
                computedAtUtc, postmasterStartTimeUtc);
        }

        if (writeResult is { HandEdited: true } handEdited)
        {
            foreach (var diff in handEdited.ChangedKeys)
            {
                rows[diff.Key] = new ManagedConfVerdictRow(
                    diff.Key, diff.FileValue ?? "(absent)", diff.RenderedValue ?? "(absent)",
                    "hand edit of darling-managed.conf", null, null,
                    HostSettingVerdict.OperatorOverride, "hand edit of darling-managed.conf", computedAtUtc, postmasterStartTimeUtc);
            }

            logger?.LogWarning(
                "{Path} was hand-edited: {Count} key(s) stored as operator overrides. Run --check-settings for the full picture.",
                ManagedConfFile.FileName, handEdited.ChangedKeys.Count);
        }

        if (pendingRestartKeys.Count > 0)
        {
            logger?.LogWarning(
                "{Count} owned setting(s) pending restart: {Keys}. Restart the service to apply them.",
                pendingRestartKeys.Count, string.Join(", ", pendingRestartKeys));
        }

        if (rejectedValueKeys.Count > 0)
        {
            logger?.LogWarning(
                "{Count} owned setting(s) rejected by PostgreSQL: {Keys}. Run --check-settings for the full picture.",
                rejectedValueKeys.Count, string.Join(", ", rejectedValueKeys));
        }

        if (overriddenKeys.Count > 0)
        {
            var unreadable = StoreSettingProvenance.DescribeUnreadable(provenance);
            logger?.LogWarning(
                "{Count} owned setting(s) overridden (ALTER SYSTEM, or a line placed after the managed blocks): {Keys}.{Details}{Unreadable}",
                overriddenKeys.Count, string.Join(", ", overriddenKeys),
                string.Concat(overrideDetails.Select(d => "\n  " + d)),
                unreadable is null ? string.Empty : "\n  " + unreadable);
        }

        await StoreManagedConfVerdictsAsync(connection, rows.Values.ToList(), cancellationToken);
    }

    private static async Task StoreManagedConfVerdictsAsync(
        NpgsqlConnection connection, IReadOnlyList<ManagedConfVerdictRow> rows, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await using (var delete = new NpgsqlCommand(ManagedConfVerdictsDeleteSql, connection, transaction)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds })
        {
            await delete.ExecuteNonQueryAsync(cancellationToken);
        }

        foreach (var row in rows)
        {
            await using var insert = new NpgsqlCommand(ManagedConfVerdictsInsertSql, connection, transaction)
                { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
            insert.Parameters.AddWithValue(row.SettingName);
            insert.Parameters.AddWithValue(row.CurrentValue);
            insert.Parameters.AddWithValue(row.DerivedValue);
            insert.Parameters.AddWithValue(row.SourceDescription);
            insert.Parameters.AddWithValue((object?)row.SourceFile ?? DBNull.Value);
            insert.Parameters.AddWithValue((object?)row.SourceLine ?? DBNull.Value);
            insert.Parameters.AddWithValue(DescribeVerdict(row.Verdict));
            insert.Parameters.AddWithValue((object?)row.Detail ?? DBNull.Value);
            insert.Parameters.AddWithValue(row.ComputedAtUtc);
            insert.Parameters.AddWithValue(row.PostmasterStartTimeUtc);
            await insert.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>Reads <c>collect.managed_conf_verdicts</c> back (#4215) — the only way a role without
    /// file access or <c>pg_file_settings</c> visibility (<c>viewer</c>, <c>mcp</c>, or a <c>--check-settings</c>
    /// run on a store this process did not just start) learns a managed key's file attribution and restart
    /// status. Empty on a store that has never completed a service-owned managed start under this feature.</summary>
    internal static async Task<IReadOnlyList<ManagedConfVerdictRow>> ReadStoredManagedConfVerdictsAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var results = new List<ManagedConfVerdictRow>();
        await using var cmd = new NpgsqlCommand(ManagedConfVerdictsSelectSql, connection)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            results.Add(new ManagedConfVerdictRow(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetInt32(5),
                ParseStoredVerdict(reader.GetString(6)),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc)));
        }

        return results;
    }

    private static HostSettingVerdict ParseStoredVerdict(string text) => text switch
    {
        "matches" => HostSettingVerdict.Matches,
        "stale-after-hardware-change" => HostSettingVerdict.StaleAfterHardwareChange,
        "operator-override" => HostSettingVerdict.OperatorOverride,
        "not-managed" => HostSettingVerdict.NotManaged,
        "command-line" => HostSettingVerdict.CommandLine,
        "pending-restart" => HostSettingVerdict.PendingRestart,
        "rejected-value" => HostSettingVerdict.RejectedValue,
        _ => HostSettingVerdict.NotManaged,
    };
}
