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
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>#12816: the warning rows of <c>pg_security_checks</c> as facts, one per check.</summary>
public static class PgSecurityCheckFinding
{
    /// <summary>How many database names a fact lists before it counts the rest.</summary>
    public const int NamedDatabases = 5;

    private static readonly (string Check, string Key)[] s_checks =
    [
        ("hba_no_password", PgTargetFactKeys.SecurityHbaNoPassword),
        ("hba_clear_password", PgTargetFactKeys.SecurityHbaClearPassword),
        ("password_encryption", PgTargetFactKeys.SecurityPasswordEncryption),
        ("unencrypted_sessions", PgTargetFactKeys.SecurityUnencryptedSessions),
        ("public_schema_create", PgTargetFactKeys.SecurityPublicSchemaCreate),
    ];

    /// <summary>A row captured more than a day before <paramref name="windowEnd"/>, or that the newest run no longer read, gives no fact.</summary>
    public static IEnumerable<Fact> ToFacts(IReadOnlyList<DarlingPgSecurityChecksReader.PgSecurityCheckRow> rows, int serverId, DateTime windowEnd)
    {
        var oldest = windowEnd.AddDays(-1);
        foreach (var (check, key) in s_checks)
        {
            var open = rows.Where(r => r.CheckName == check && r.State == "warning" && !r.IsOld && r.CapturedAt >= oldest).ToList();
            if (open.Count == 0)
                continue;

            var databases = open.Where(r => r.DatabaseName is not null).Select(r => r.DatabaseName!).Order(StringComparer.Ordinal).ToList();
            var fact = new Fact
            {
                Source = PgTargetSources.ConfigSource,
                Key = key,
                ServerId = serverId,
                Value = 1,
            };

            if (databases.Count > 0)
            {
                fact.Value = databases.Count;
                var named = string.Join(", ", databases.Take(NamedDatabases));
                var rest = databases.Count - NamedDatabases;
                fact.ObjectName = rest > 0 ? $"{named} and {rest.ToString(CultureInfo.InvariantCulture)} more" : named;
            }
            else if (check.StartsWith("hba_", StringComparison.Ordinal))
            {
                fact.Value = open[0].ItemCount ?? 1;
                fact.ObjectName = FirstRule(open[0].Items);
            }

            yield return fact;
        }
    }

    /* The items are worst first, so the first one is a rule that warns. file is NULL below PostgreSQL 16. */
    private static string? FirstRule(string? items)
    {
        if (items is null)
            return null;

        using var document = JsonDocument.Parse(items);
        if (document.RootElement.GetArrayLength() == 0)
            return null;

        var first = document.RootElement[0];
        if (!first.TryGetProperty("line", out var line) || line.ValueKind != JsonValueKind.Number)
            return null;

        var file = first.TryGetProperty("file", out var f) && f.ValueKind == JsonValueKind.String ? f.GetString() : null;
        return $"line {line.GetInt32().ToString(CultureInfo.InvariantCulture)} of {file ?? "pg_hba.conf"}";
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>#12816: the <c>PG_SECURITY_*</c> facts, from the newest stored checks at or before the end of the range.</summary>
    private async Task ReadSecurityFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var rows = await DarlingPgSecurityChecksReader.GetLatestAsync(_postgres, context.ServerId, context.CancellationToken, context.TimeRangeEnd);
            facts.AddRange(PgSecurityCheckFinding.ToFacts(rows, context.ServerId, context.TimeRangeEnd));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
