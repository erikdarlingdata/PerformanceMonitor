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
using System.Text;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// The metric keys a saved PerfCast projection's hours carry (#10531), and the one way a storage key is built and read back. A check row of
/// <c>config.perfcast_projection_checks</c> carries the same key as the projected row it checks, so the two join on (projection, metric, period).
/// </summary>
public static class PerfCastSavedMetricKeys
{
    /// <summary>The hourly CPU 95th percentile, in percent of the saved box.</summary>
    public const string CpuP95 = "cpu_p95";

    /// <summary>The hourly CPU mean, in percent of the saved box.</summary>
    public const string CpuMean = "cpu_mean";

    /// <summary>The prefix of a storage key: one data file's used size in MB, one row per UTC day.</summary>
    public const string StorageUsedMbPrefix = "storage_used_mb:";

    /// <summary>The key of one data file's used size: <c>storage_used_mb:</c>, the database escaped by <see cref="PerfCastProblemKinds.Escape"/>,
    /// <c>:</c> and the file id. Two files of one database are two keys.</summary>
    public static string StorageUsedMb(string database, int fileId)
    {
        ArgumentNullException.ThrowIfNull(database);
        return StorageUsedMbPrefix + PerfCastProblemKinds.Escape(database) + ":" + fileId.ToString(CultureInfo.InvariantCulture);
    }

    /// <summary>True when <paramref name="metric"/> is a CPU key, <see cref="CpuP95"/> or <see cref="CpuMean"/>.</summary>
    public static bool IsCpu(string metric) => metric is CpuP95 or CpuMean;

    /// <summary>Reads a storage key back into its database and file id. False for any other key, and for a storage key whose database part
    /// is not a well-formed escape or whose file id is not an integer.</summary>
    public static bool TryParseStorageUsedMb(string metric, out string database, out int fileId)
    {
        database = "";
        fileId = 0;
        if (metric is null || !metric.StartsWith(StorageUsedMbPrefix, StringComparison.Ordinal))
        {
            return false;
        }

        var rest = metric[StorageUsedMbPrefix.Length..];
        var colon = rest.LastIndexOf(':');
        if (colon <= 0 || colon == rest.Length - 1)
        {
            return false;
        }

        if (!int.TryParse(rest[(colon + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out fileId))
        {
            return false;
        }

        if (Unescape(rest[..colon]) is not { } name)
        {
            fileId = 0;
            return false;
        }

        database = name;
        return true;
    }

    /// <summary>The name <see cref="PerfCastProblemKinds.Escape"/> escaped, or null when the text holds a character Escape never writes
    /// (a <c>:</c>, a byte outside the safe set) or a <c>%</c> without two uppercase hex digits.</summary>
    private static string? Unescape(string escaped)
    {
        var bytes = new List<byte>(escaped.Length);
        for (var i = 0; i < escaped.Length; i++)
        {
            var c = escaped[i];
            if (c == '%')
            {
                if (i + 2 >= escaped.Length || HexValue(escaped[i + 1]) is not { } high || HexValue(escaped[i + 2]) is not { } low)
                {
                    return null;
                }

                bytes.Add((byte)((high << 4) | low));
                i += 2;
            }
            else if (c is >= 'A' and <= 'Z' or >= 'a' and <= 'z' or >= '0' and <= '9' or '.' or '_' or '/' or '-')
            {
                bytes.Add((byte)c);
            }
            else
            {
                return null;
            }
        }

        return Encoding.UTF8.GetString(bytes.ToArray());
    }

    private static int? HexValue(char c) => c switch
    {
        >= '0' and <= '9' => c - '0',
        >= 'A' and <= 'F' => c - 'A' + 10,
        _ => null,
    };
}
