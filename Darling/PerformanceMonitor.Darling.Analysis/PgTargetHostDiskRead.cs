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
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The newest <c>pg_host_stats</c> row in the window that carries the free space of the mount holding <c>data_directory</c> (#12100).
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC). One row, so the fact is a spot reading and not a trend.
    /// </summary>
    public const string PgTargetHostDiskSql = @"
SELECT
    w.collection_time,
    w.data_dir_free_bytes,
    w.data_dir_total_bytes,
    w.data_dir_mount
FROM pg_host_stats AS w
WHERE w.server_id = $1
AND   w.collection_time >= $2
AND   w.collection_time <= $3
AND   w.data_dir_free_bytes IS NOT NULL
ORDER BY w.collection_time DESC
LIMIT 1";

    /// <summary>
    /// #12100: <c>PG_HOST_DISK_LOW</c>. One fact whose value is the free bytes of the data directory mount, with the mount's total when it is
    /// known. The fact is emitted whenever a reading exists and the scorer decides whether it is low, so <c>get_analysis_facts</c> shows it. A
    /// target with no <c>pg_host_stats</c> row, or whose login cannot see <c>data_directory</c>, has no reading and no fact.
    /// </summary>
    private async Task ReadHostDiskFactAsync(AnalysisContext context, List<Fact> facts)
    {
        await ReadDataDirDiskFactAsync(context, facts);
        await ReadHostMountFactAsync(context, facts);
    }

    private async Task ReadDataDirDiskFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            using var cmd = new NpgsqlCommand(PgTargetHostDiskSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken) || reader.IsDBNull(1)) return;

            var fact = new Fact
            {
                Source = PgTargetSources.KernelSource,
                Key = PgTargetFactKeys.HostDiskLow,
                Value = Convert.ToDouble(reader.GetValue(1)),
                ServerId = context.ServerId,
            };
            if (!reader.IsDBNull(2) && Convert.ToDouble(reader.GetValue(2)) > 0)
                fact.Metadata[PgTargetScorer.LocalStorageTotalBytesKey] = Convert.ToDouble(reader.GetValue(2));
            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// The newest <c>pg_host_stats</c> row in the window that lists the host's mounts (#12186). It does not need a data directory reading: a login that cannot see
    /// <c>data_directory</c> still stores <c>disks</c>.
    /// </summary>
    public const string PgTargetHostMountsSql = @"
SELECT
    w.data_dir_mount,
    w.disks,
    w.data_dir_total_bytes,
    w.data_dir_free_bytes
FROM pg_host_stats AS w
WHERE w.server_id = $1
AND   w.collection_time >= $2
AND   w.collection_time <= $3
AND   w.disks IS NOT NULL
ORDER BY w.collection_time DESC
LIMIT 1";

    /// <summary>
    /// #12186: <c>PG_HOST_MOUNT_LOW</c>. Grades every real file system mount of the newest <c>disks</c> list other than the data directory's on the data directory
    /// fact's bars, so a full pg_wal or tablespace volume is found without knowing where it is mounted. One fact: the tightest mount is the subject and the low ones
    /// are ranked. The tablespaces of the newest <c>pg_disk_usage</c> snapshot that carries their locations are named on the mount that holds them. No stored mount
    /// list grades nothing and says nothing, and a list that is as long as the collector's cap says so in a collection caveat.
    /// </summary>
    private async Task ReadHostMountFactAsync(AnalysisContext context, List<Fact> facts)
    {
        string? dataDirMount = null;
        string? disks = null;
        double? dataTotal = null;
        double? dataFree = null;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            using var cmd = new NpgsqlCommand(PgTargetHostMountsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (await reader.ReadAsync(context.CancellationToken))
            {
                dataDirMount = reader.IsDBNull(0) ? null : reader.GetString(0);
                disks = reader.IsDBNull(1) ? null : reader.GetString(1);
                dataTotal = reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2));
                dataFree = reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3));
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return;
        }

        /* No stored list is the same silence as no data directory reading above: a target with no host stats is a state, not a read that failed, so a clean pass
           carries no caveat for it (#12186). */
        if (disks is null) return;

        try
        {
            var tablespaces = await ReadTablespaceLocationsAsync(context);
            /* The collector fetches one more than the cap and stores it, so the list is past the cap only when it holds more raw entries than the cap. A list of exactly
               the cap lost nothing. A row stored before this change was cut at the cap with no extra entry, so an old row of exactly the cap reads as complete and gets no
               caveat: it cannot be told from a host with that many mounts, and the next collection replaces it (#12186). */
            var mounts = PgTargetHostMounts.Parse(disks, PgHostStatsCollector.MaxDisks, out var pastCap);
            if (pastCap)
            {
                context.RecordCollectionCaveat(
                    "hostdisk",
                    "mounts",
                    $"The host has more than {PgHostStatsCollector.MaxDisks} mounts after the pseudo file systems are dropped, largest first, so a small volume past the cap is not graded.");
            }

            if (PgTargetHostMounts.ToFact(mounts, dataDirMount, tablespaces, context.ServerId, dataTotal, dataFree) is { } fact)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The tablespaces with a location in the newest snapshot of the last day that sized them (#12190: a row holding only the base_backup element sized nothing, so it is skipped). A read that fails is reported and names nothing, the grade stands without the names.</summary>
    private async Task<List<(string Name, string Location)>> ReadTablespaceLocationsAsync(AnalysisContext context)
    {
        var found = new List<(string Name, string Location)>();
        try
        {
            var end = context.TimeRangeEnd;
            var rows = await DarlingPgDiskUsageReader.ReadAsync(_postgres, context.ServerId, end.AddHours(-PgTargetWalDirectoryGrowthFinding.WindowHours), end, context.CancellationToken);
            var json = rows.LastOrDefault(r => PgBaseBackupSeen.HasTablespaces(r.Tablespaces))?.Tablespaces;
            if (json is null) return found;

            using var doc = JsonDocument.Parse(json);
            foreach (var item in doc.RootElement.EnumerateArray())
            {
                if (item.TryGetProperty("name", out var name) && item.TryGetProperty("location", out var location)
                    && name.GetString() is { Length: > 0 } n && location.GetString() is { Length: > 0 } l)
                    found.Add((n, l));
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            found.Clear();
        }

        return found;
    }
}

/// <summary>
/// #12186: the grading behind <see cref="PgTargetFactKeys.HostMountLow"/>, pure so the planted shapes test it without a store.
/// </summary>
public static class PgTargetHostMounts
{
    /// <summary>One entry of the stored <c>disks</c> list.</summary>
    public sealed record Mount(string Path, string? FsType, double TotalBytes, double FreeBytes);

    /// <summary>File system types that are never a volume PostgreSQL writes to: the collector's own list, which its query already drops before its mount cap (#12186).</summary>
    private static readonly HashSet<string> s_notRealFileSystems = new(PgHostStatsCollector.NotRealFileSystems, StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Network shares are somebody's backup or archive target and not the host's own storage, and a full one does not take the server down with a PANIC (#12186). They are
    /// graded only when a tablespace lives on them, which is the operator's choice.
    /// </summary>
    private static readonly HashSet<string> s_networkFileSystems = new(StringComparer.OrdinalIgnoreCase) { "nfs", "nfs4", "cifs", "smb3", "smbfs" };

    /// <summary>The boot partitions fill with old kernels and are never written to by PostgreSQL, unless a tablespace was put there (#12186).</summary>
    private static readonly HashSet<string> s_bootPaths = new(StringComparer.Ordinal) { "/boot", "/boot/efi" };

    public static bool IsNetworkOrBoot(Mount m) =>
        (!string.IsNullOrEmpty(m.FsType) && s_networkFileSystems.Contains(m.FsType)) || s_bootPaths.Contains(Normalize(m.Path));

    /// <summary>True for a file system that can hold data. An entry with no type is graded: a type the extension did not report is not evidence of a pseudo file system.</summary>
    public static bool IsRealFileSystem(string? fsType) =>
        string.IsNullOrEmpty(fsType)
        || !(s_notRealFileSystems.Contains(fsType) || fsType.StartsWith("fuse.", StringComparison.OrdinalIgnoreCase)
             || fsType.Equals("fuse", StringComparison.OrdinalIgnoreCase));

    /// <summary>The collector's own path normalization (PgHostStatsCollector): forward slashes, lower case, no trailing slash, so a root mount is the empty string.</summary>
    public static string Normalize(string path) => path.Replace('\\', '/').ToLowerInvariant().TrimEnd('/');

    /// <summary>True when <paramref name="mountNorm"/> is a path prefix of <paramref name="pathNorm"/> on whole segments, the collector's rule.</summary>
    private static bool Holds(string mountNorm, string pathNorm) =>
        mountNorm.Length == 0 || pathNorm == mountNorm || pathNorm.StartsWith(mountNorm + "/", StringComparison.Ordinal);

    public static List<Mount> Parse(string disksJson) => Parse(disksJson, int.MaxValue, out _);

    /// <summary>
    /// The first <paramref name="cap"/> raw entries of the list, graded in stored order (largest first). <paramref name="pastCap"/> is true when the list holds more raw
    /// entries than the cap, counted before an entry without a usable reading is skipped, so a cut list is reported even when its entries do not all parse (#12186).
    /// </summary>
    public static List<Mount> Parse(string disksJson, int cap, out bool pastCap)
    {
        var mounts = new List<Mount>();
        pastCap = false;
        var seen = 0;
        using var doc = JsonDocument.Parse(disksJson);
        foreach (var item in doc.RootElement.EnumerateArray())
        {
            if (seen++ >= cap)
            {
                pastCap = true;
                break;
            }

            if (!item.TryGetProperty("mount", out var mount) || mount.GetString() is not { Length: > 0 } path) continue;
            if (!item.TryGetProperty("total_bytes", out var total) || total.ValueKind != JsonValueKind.Number || total.GetDouble() <= 0) continue;
            if (!item.TryGetProperty("free_bytes", out var free) || free.ValueKind != JsonValueKind.Number) continue;
            var fs = item.TryGetProperty("fs_type", out var type) && type.ValueKind == JsonValueKind.String ? type.GetString() : null;
            mounts.Add(new Mount(path, fs, total.GetDouble(), free.GetDouble()));
        }

        return mounts;
    }

    /// <summary>
    /// #12274: the volumes the Low Storage alert judges, from the newest stored mount list: the data directory's mount first (from its own reading, or its entry in the list), then every real mount
    /// that is not a network share or a boot partition. One entry per file system: a mount that reads the same total and free bytes as one already taken (a container's bind mount) is dropped, and the
    /// shortest path is kept. Unlike <see cref="ToFact"/> a tablespace on a network share or boot partition is not graded: the alert has no tablespace list to say it is the operator's choice.
    /// </summary>
    public static List<Mount> AlertVolumes(IReadOnlyList<Mount> mounts, string? dataDirMount, double? dataTotal, double? dataFree)
    {
        var dataNorm = dataDirMount is null ? null : Normalize(dataDirMount);
        var result = new List<Mount>();
        if (dataNorm is not null && (dataTotal is null || dataFree is null) && mounts.FirstOrDefault(m => Normalize(m.Path) == dataNorm) is { } entry)
        {
            dataTotal = entry.TotalBytes;
            dataFree = entry.FreeBytes;
        }

        if (dataTotal is > 0 && dataFree is { } free)
        {
            result.Add(new Mount(dataDirMount ?? "data directory", null, dataTotal.Value, free));
        }

        var seen = new HashSet<(double, double)>(result.Select(m => (m.TotalBytes, m.FreeBytes)));
        foreach (var m in mounts
                     .Where(m => IsRealFileSystem(m.FsType) && !IsNetworkOrBoot(m) && (dataNorm is null || Normalize(m.Path) != dataNorm))
                     .OrderBy(m => Normalize(m.Path).Length).ThenBy(m => m.Path, StringComparer.Ordinal))
        {
            if (seen.Add((m.TotalBytes, m.FreeBytes)))
            {
                result.Add(m);
            }
        }

        return result;
    }

    /// <summary>
    /// The fact for the mounts, or null when no real mount other than the data directory's has a reading. Tablespaces are named on the mount whose point is the
    /// longest prefix of their location, over every listed mount. A mount that reads the same total and free bytes as the data directory's in the same sample is the
    /// same file system (a container's bind mount of /etc/hosts), so it is not a second finding. Other mounts that are one file system collapse to the shortest path
    /// and name the rest. <paramref name="dataTotal"/> and <paramref name="dataFree"/> are the data directory reading, which the list may not carry when its mount is
    /// a pseudo file system (#12186).
    /// </summary>
    public static Fact? ToFact(IReadOnlyList<Mount> mounts, string? dataDirMount, IReadOnlyList<(string Name, string Location)> tablespaces, int serverId,
        double? dataTotal = null, double? dataFree = null)
    {
        var dataNorm = dataDirMount is null ? null : Normalize(dataDirMount);
        if (dataNorm is not null && (dataTotal is null || dataFree is null) && mounts.FirstOrDefault(m => Normalize(m.Path) == dataNorm) is { } dataEntry)
        {
            dataTotal = dataEntry.TotalBytes;
            dataFree = dataEntry.FreeBytes;
        }

        var holders = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var (name, location) in tablespaces)
        {
            var loc = Normalize(location);
            var owner = mounts.Where(m => Holds(Normalize(m.Path), loc)).OrderByDescending(m => Normalize(m.Path).Length).FirstOrDefault();
            if (owner is null) continue;
            if (!holders.TryGetValue(owner.Path, out var names)) holders[owner.Path] = names = [];
            names.Add(name);
        }

        var candidates = mounts
            .Where(m => IsRealFileSystem(m.FsType) && (dataNorm is null || Normalize(m.Path) != dataNorm))
            .Where(m => !(dataTotal is { } dt && dataFree is { } df && m.TotalBytes == dt && m.FreeBytes == df))
            .Where(m => !IsNetworkOrBoot(m) || holders.ContainsKey(m.Path))
            .ToList();

        /* One entry per file system: the shortest path keeps it, the others are named on it. */
        var graded = candidates
            .GroupBy(m => (m.TotalBytes, m.FreeBytes))
            .Select(g => g.OrderBy(m => Normalize(m.Path).Length).ThenBy(m => m.Path, StringComparer.Ordinal).ToList())
            .OrderBy(g => g[0].FreeBytes / g[0].TotalBytes)
            .ThenBy(g => g[0].Path, StringComparer.Ordinal)
            .ToList();
        if (graded.Count == 0) return null;

        string Label(List<Mount> fileSystem)
        {
            var names = fileSystem.SelectMany(m => holders.TryGetValue(m.Path, out var held) ? held : []).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
            var label = names.Count > 0 ? $"{fileSystem[0].Path} (tablespace {string.Join(", ", names)})" : fileSystem[0].Path;
            return fileSystem.Count > 1 ? $"{label} (also {string.Join(", ", fileSystem.Skip(1).Select(m => m.Path))})" : label;
        }

        int Holding(List<Mount> fileSystem) =>
            fileSystem.SelectMany(m => holders.TryGetValue(m.Path, out var held) ? held : []).Distinct(StringComparer.Ordinal).Count();

        var low = graded.Where(g => g[0].FreeBytes / g[0].TotalBytes < PgTargetScorer.LocalStorageLowFreeShare).ToList();
        var subject = graded[0];
        var fact = new Fact
        {
            Source = PgTargetSources.KernelSource,
            Key = PgTargetFactKeys.HostMountLow,
            Value = subject[0].FreeBytes,
            ServerId = serverId,
            ObjectName = Label(subject),
        };
        fact.Metadata[PgTargetScorer.LocalStorageTotalBytesKey] = subject[0].TotalBytes;
        fact.Metadata[PgTargetAdvice.HostMountHoldersKey] = Holding(subject);
        fact.Metadata[PgTargetAdvice.HostMountsGradedKey] = graded.Count;
        fact.Metadata[PgTargetAdvice.HostMountsLowKey] = low.Count;
        foreach (var m in low.Take(FactRanked.MaxObjects))
        {
            fact.Ranked.Add(new RankedObject(
                Label(m), null, m[0].FreeBytes,
                new Dictionary<string, double> { [PgTargetScorer.LocalStorageTotalBytesKey] = m[0].TotalBytes }));
        }

        return fact;
    }
}
