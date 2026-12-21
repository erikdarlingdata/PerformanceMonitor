/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The log line for a collector a target's gate turns off, written at INFO once per server and collector (#9938).
/// <see cref="CollectorCatalog.AppliesTo(string, CollectorTargetInfo)"/> decides whether it runs. The line names every
/// fact a gate reads, so a skip on an RDS instance reads as RDS.
/// <para><see cref="ShouldLogAtInfo"/> is true for the first line of a server and collector, and when its text changes
/// (a reconnect finds a different platform). The caller writes other repeats at DEBUG. State is in memory, so a restart
/// logs each line once more. <see cref="Forget"/> and <see cref="ForgetExcept"/> drop a removed server's entries.</para>
/// </summary>
internal sealed class CollectorSkipNotice
{
    private readonly object _lock = new();
    private readonly Dictionary<(int ServerId, string CollectorName), string> _lastLine = new();

    /// <summary>
    /// The line for <paramref name="collectorName"/> skipped on <paramref name="target"/>:
    /// <c>agent_status not collected on this target (AWS RDS, engine edition 3, version 16)</c>. True facts come first
    /// in a fixed order. With none, the parentheses hold only edition and version (a version-floor gate).
    /// </summary>
    internal static string Describe(string collectorName, CollectorTargetInfo target, int engineEdition)
    {
        var facts = new List<string>(6);

        if (target.IsAzureSqlDb)
        {
            facts.Add("Azure SQL Database");
        }

        if (target.IsAzureManagedInstance)
        {
            facts.Add("Azure SQL Managed Instance");
        }

        if (target.IsAwsRds)
        {
            facts.Add("AWS RDS");
        }

        if (target.IsAwsRdsWebOrExpress)
        {
            facts.Add("RDS Web or Express edition");
        }

        facts.Add(string.Create(CultureInfo.InvariantCulture, $"engine edition {engineEdition}"));
        facts.Add(string.Create(CultureInfo.InvariantCulture, $"version {target.SqlMajorVersion}"));

        return $"{collectorName} not collected on this target ({string.Join(", ", facts)})";
    }

    /// <summary>
    /// True when <paramref name="line"/> is the first one for this server and collector, or differs from the last one
    /// recorded for them; records it either way. Thread-safe: collectors on different servers run in parallel.
    /// </summary>
    internal bool ShouldLogAtInfo(int serverId, string collectorName, string line)
    {
        lock (_lock)
        {
            var key = (serverId, collectorName);
            if (_lastLine.TryGetValue(key, out var previous) && string.Equals(previous, line, StringComparison.Ordinal))
            {
                return false;
            }

            _lastLine[key] = line;
            return true;
        }
    }

    /// <summary>Drops every entry for a server that was removed, so a server added again logs its skips at INFO again.</summary>
    internal void Forget(int serverId)
    {
        lock (_lock)
        {
            foreach (var key in new List<(int ServerId, string CollectorName)>(_lastLine.Keys))
            {
                if (key.ServerId == serverId)
                {
                    _lastLine.Remove(key);
                }
            }
        }
    }

    /// <summary>Drops every entry for a server not in <paramref name="activeServerIds"/>.</summary>
    internal void ForgetExcept(HashSet<int> activeServerIds)
    {
        lock (_lock)
        {
            foreach (var key in new List<(int ServerId, string CollectorName)>(_lastLine.Keys))
            {
                if (!activeServerIds.Contains(key.ServerId))
                {
                    _lastLine.Remove(key);
                }
            }
        }
    }

    /// <summary>The number of server and collector pairs held; for tests.</summary>
    internal int Count
    {
        get
        {
            lock (_lock)
            {
                return _lastLine.Count;
            }
        }
    }
}
