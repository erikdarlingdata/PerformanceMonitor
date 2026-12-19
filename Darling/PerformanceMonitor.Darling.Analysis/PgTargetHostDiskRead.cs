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
    w.disks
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
    /// list leaves today's behaviour and says so in a collection caveat, and so does a list that is as long as the collector's cap.
    /// </summary>
    private async Task ReadHostMountFactAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ServerId > 0) return;
        string? dataDirMount = null;
        string? disks = null;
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
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return;
        }

        if (disks is null)
        {
            /* Aurora has no host stats by design, so the caveat would only be noise there. */
            var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
            if (registry is null || registry.Metadata.GetValueOrDefault("is_aurora") <= 0)
            {
                context.RecordCollectionCaveat(
                    "hostdisk",
                    "mounts",
                    "No host stats were stored for this window, so the volumes other than the data directory's are not graded.");
            }

            return;
        }

        try
        {
            var tablespaces = await ReadTablespaceLocationsAsync(context);
            var mounts = PgTargetHostMounts.Parse(disks);
            if (mounts.Count >= PgHostStatsCollector.MaxDisks)
            {
                context.RecordCollectionCaveat(
                    "hostdisk",
                    "mounts",
                    $"The host's mount list is full at {PgHostStatsCollector.MaxDisks} mounts, largest first, so a small volume past the cap is not graded.");
            }

            if (PgTargetHostMounts.ToFact(mounts, dataDirMount, tablespaces, context.ServerId) is { } fact)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The tablespaces with a location in the newest snapshot of the last day that sized them. A read that fails is reported and names nothing, the grade stands without the names.</summary>
    private async Task<List<(string Name, string Location)>> ReadTablespaceLocationsAsync(AnalysisContext context)
    {
        var found = new List<(string Name, string Location)>();
        try
        {
            var end = context.TimeRangeEnd;
            var rows = await DarlingPgDiskUsageReader.ReadAsync(_postgres, context.ServerId, end.AddHours(-PgTargetWalDirectoryGrowthFinding.WindowHours), end, context.CancellationToken);
            var json = rows.LastOrDefault(r => r.Tablespaces is not null)?.Tablespaces;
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

    /// <summary>File system types that are never a volume PostgreSQL writes to: images and snaps read 100 % full by design, and the rest are not storage.</summary>
    private static readonly HashSet<string> s_notRealFileSystems = new(StringComparer.OrdinalIgnoreCase)
    {
        "squashfs", "iso9660", "udf", "tmpfs", "devtmpfs", "overlay", "proc", "sysfs", "cgroup", "cgroup2", "devpts", "autofs", "nsfs", "ramfs",
    };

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

    public static List<Mount> Parse(string disksJson)
    {
        var mounts = new List<Mount>();
        using var doc = JsonDocument.Parse(disksJson);
        foreach (var item in doc.RootElement.EnumerateArray())
        {
            if (!item.TryGetProperty("mount", out var mount) || mount.GetString() is not { Length: > 0 } path) continue;
            if (!item.TryGetProperty("total_bytes", out var total) || total.ValueKind != JsonValueKind.Number || total.GetDouble() <= 0) continue;
            if (!item.TryGetProperty("free_bytes", out var free) || free.ValueKind != JsonValueKind.Number) continue;
            var fs = item.TryGetProperty("fs_type", out var type) && type.ValueKind == JsonValueKind.String ? type.GetString() : null;
            mounts.Add(new Mount(path, fs, total.GetDouble(), free.GetDouble()));
        }

        return mounts;
    }

    /// <summary>
    /// The fact for the mounts, or null when no real mount other than the data directory's has a reading. Tablespaces are named on the mount whose point is the
    /// longest prefix of their location, over every listed mount.
    /// </summary>
    public static Fact? ToFact(IReadOnlyList<Mount> mounts, string? dataDirMount, IReadOnlyList<(string Name, string Location)> tablespaces, int serverId)
    {
        var dataNorm = dataDirMount is null ? null : Normalize(dataDirMount);
        var graded = mounts
            .Where(m => IsRealFileSystem(m.FsType) && (dataNorm is null || Normalize(m.Path) != dataNorm))
            .OrderBy(m => m.FreeBytes / m.TotalBytes)
            .ThenBy(m => m.Path, StringComparer.Ordinal)
            .ToList();
        if (graded.Count == 0) return null;

        var holders = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        foreach (var (name, location) in tablespaces)
        {
            var loc = Normalize(location);
            var owner = mounts.Where(m => Holds(Normalize(m.Path), loc)).OrderByDescending(m => Normalize(m.Path).Length).FirstOrDefault();
            if (owner is null) continue;
            if (!holders.TryGetValue(owner.Path, out var names)) holders[owner.Path] = names = [];
            names.Add(name);
        }

        string Label(Mount m) => holders.TryGetValue(m.Path, out var names) && names.Count > 0
            ? $"{m.Path} (tablespace {string.Join(", ", names.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))})"
            : m.Path;

        var low = graded.Where(m => m.FreeBytes / m.TotalBytes < PgTargetScorer.LocalStorageLowFreeShare).ToList();
        var subject = graded[0];
        var fact = new Fact
        {
            Source = PgTargetSources.KernelSource,
            Key = PgTargetFactKeys.HostMountLow,
            Value = subject.FreeBytes,
            ServerId = serverId,
            ObjectName = Label(subject),
        };
        fact.Metadata[PgTargetScorer.LocalStorageTotalBytesKey] = subject.TotalBytes;
        fact.Metadata[PgTargetAdvice.HostMountHoldersKey] = holders.TryGetValue(subject.Path, out var held) ? held.Count : 0;
        fact.Metadata[PgTargetAdvice.HostMountsGradedKey] = graded.Count;
        fact.Metadata[PgTargetAdvice.HostMountsLowKey] = low.Count;
        foreach (var m in low.Take(FactRanked.MaxObjects))
        {
            fact.Ranked.Add(new RankedObject(
                Label(m), null, m.FreeBytes,
                new Dictionary<string, double> { [PgTargetScorer.LocalStorageTotalBytesKey] = m.TotalBytes }));
        }

        return fact;
    }
}
