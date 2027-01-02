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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The names of custom alert rules for a report that reads alert history (#14647), where a rule is stored by its immutable id
/// (<see cref="CustomAlertEvaluator.MetricNameFor"/>).
/// </summary>
internal static class CustomAlertRuleNames
{
    private const string MetricPrefix = "Custom:";

    internal const string NamesSql = @"
SELECT id, name
FROM config.custom_alert_rules
WHERE id = ANY($1)";

    /// <summary>The display name of each custom rule among <paramref name="metricNames"/>, by metric name. A rule that no longer
    /// exists is absent. Reads nothing when no metric is a custom rule's. May throw.</summary>
    internal static async Task<IReadOnlyDictionary<string, string>> ReadAsync(
        NpgsqlDataSource postgres, IEnumerable<string> metricNames, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var names = new Dictionary<string, string>(StringComparer.Ordinal);
        var ids = metricNames.Select(RuleIdOf).OfType<long>().Distinct().ToArray();
        if (ids.Length == 0)
        {
            return names;
        }

        await using var command = postgres.CreateCommand(NamesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = ids });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var safeName = CustomAlertTeardown.SanitizeDisplayText(reader.GetString(1), CustomAlertRuleStore.MaxNameLength);
            if (safeName.Length > 0)
            {
                names[CustomAlertEvaluator.MetricNameFor(reader.GetInt64(0))] = CustomAlertTeardown.JudgedRuleName(safeName);
            }
        }

        return names;
    }

    /// <summary>The rule's name when <paramref name="ruleNames"/> has one, otherwise the metric name itself.</summary>
    internal static string NameOf(string metricName, IReadOnlyDictionary<string, string>? ruleNames) =>
        ruleNames is not null && ruleNames.TryGetValue(metricName, out var name) ? name : metricName;

    private static long? RuleIdOf(string metricName) =>
        metricName.StartsWith(MetricPrefix, StringComparison.Ordinal)
        && long.TryParse(metricName.AsSpan(MetricPrefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var id)
            ? id
            : null;
}
