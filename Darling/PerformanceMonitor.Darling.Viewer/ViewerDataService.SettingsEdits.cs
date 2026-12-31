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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>Which values of a settings row a window changed, compared with the row it opened (#13500).</summary>
internal static class SettingsRowEdits
{
    /// <summary>The properties whose value differs between the two rows. When one name in a <paramref name="together"/> group
    /// differs, the whole group counts: values that are only valid beside each other never come from two writers.</summary>
    internal static IReadOnlyList<PropertyInfo> Between<T>(T opened, T edited, IReadOnlyList<string[]> together) where T : class
    {
        var properties = typeof(T).GetProperties(BindingFlags.Instance | BindingFlags.Public).Where(p => p.CanRead && p.CanWrite).ToList();
        var changed = properties.Where(p => !Same(p.GetValue(opened), p.GetValue(edited))).Select(p => p.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var group in together.Where(g => g.Any(changed.Contains)).ToList())
        {
            changed.UnionWith(group);
        }

        return properties.Where(p => changed.Contains(p.Name)).ToList();
    }

    private static bool Same(object? a, object? b) =>
        a is IEnumerable<string> left && b is IEnumerable<string> right
            ? left.SequenceEqual(right, StringComparer.Ordinal)
            : Equals(a, b);
}

public sealed partial class ViewerDataService
{
    private static readonly string[][] s_noGroups = [];

    /* Each Warning and Critical pair the window and update_alert_settings keep in order. */
    private static readonly string[][] s_alertPairs =
    [
        [nameof(AlertSettingsRow.BlockingWarnPerHour), nameof(AlertSettingsRow.BlockingCriticalPerHour)],
        [nameof(AlertSettingsRow.BlockingWarnWaitSeconds), nameof(AlertSettingsRow.BlockingCriticalWaitSeconds)],
        [nameof(AlertSettingsRow.BlockingWarnSnapshotWaitSeconds), nameof(AlertSettingsRow.BlockingCriticalSnapshotWaitSeconds)],
        [nameof(AlertSettingsRow.RunnableQueueWarningPerScheduler), nameof(AlertSettingsRow.RunnableQueueCriticalPerScheduler)],
        [nameof(AlertSettingsRow.ClientTimeoutsWarningPerMinute), nameof(AlertSettingsRow.ClientTimeoutsCriticalPerMinute)],
        [nameof(AlertSettingsRow.ClientTimeoutsWarningMultiple), nameof(AlertSettingsRow.ClientTimeoutsCriticalMultiple)],
        [nameof(AlertSettingsRow.WaitPileupWarningRequests), nameof(AlertSettingsRow.WaitPileupCriticalRequests)],
        [nameof(AlertSettingsRow.IdentityCapacityWarningPercent), nameof(AlertSettingsRow.IdentityCapacityCriticalPercent)],
    ];

    /// <summary>A pair this save changed whose merged Critical is below its Warning gets both values from <paramref name="edited"/>. A merged pair
    /// that is in order keeps the other writer's value (#13500). A 0 is off and has no order.</summary>
    internal static void KeepPairsInOrder(AlertSettingsRow opened, AlertSettingsRow edited, AlertSettingsRow row)
    {
        foreach (var pair in s_alertPairs)
        {
            var (warning, critical) = (typeof(AlertSettingsRow).GetProperty(pair[0])!, typeof(AlertSettingsRow).GetProperty(pair[1])!);
            double Value(PropertyInfo property) => Convert.ToDouble(property.GetValue(row), System.Globalization.CultureInfo.InvariantCulture);
            if (Value(warning) > 0 && Value(critical) > 0 && Value(critical) < Value(warning) && SettingsRowEdits.Between(opened, edited, [pair]).Contains(warning))
            {
                warning.SetValue(row, warning.GetValue(edited));
                critical.SetValue(row, critical.GetValue(edited));
            }
        }
    }

    /* Each sealed value and what it is bound to (PasswordBinding): written together or not at all. */
    private static readonly string[][] s_notificationGroups =
    [
        [nameof(NotificationRow.SmtpHost), nameof(NotificationRow.SmtpPort), nameof(NotificationRow.SmtpUseSsl), nameof(NotificationRow.SmtpUsername), nameof(NotificationRow.SmtpEncryptedPassword)],
        [nameof(NotificationRow.TeamsUrl), nameof(NotificationRow.TeamsProxy)],
        [nameof(NotificationRow.SlackUrl), nameof(NotificationRow.SlackProxy)],
        [nameof(NotificationRow.GenericUrl), nameof(NotificationRow.GenericHeaders), nameof(NotificationRow.GenericProxy)],
        [nameof(NotificationRow.PagerDutyRoutingKey), nameof(NotificationRow.PagerDutyProxy)],
    ];

    /// <summary>
    /// Saves what a window changed on a single-row settings table: locks and reads the current row, puts the changed values on it and
    /// writes that, so another writer's change to any other column stays. Nothing changed means no write. A missing row is written whole.
    /// </summary>
    private async Task SaveEditsAsync<T>(
        T opened, T edited, IReadOnlyList<string[]> together, string selectSql, Func<NpgsqlDataReader, T> read,
        string writeSql, Action<NpgsqlCommand, T> bind, Func<NpgsqlConnection, NpgsqlTransaction, T, Task>? check, CancellationToken cancellationToken)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(opened);
        ArgumentNullException.ThrowIfNull(edited);
        var edits = SettingsRowEdits.Between(opened, edited, together);
        if (edits.Count == 0)
        {
            return;
        }

        try
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            var row = edited;
            await using (var select = new NpgsqlCommand(selectSql + " FOR UPDATE", connection, transaction))
            {
                select.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                await using var reader = await select.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                if (await reader.ReadAsync(cancellationToken))
                {
                    row = read(reader);
                    foreach (var property in edits)
                    {
                        property.SetValue(row, property.GetValue(edited));
                    }
                }
            }

            if (check is not null)
            {
                await check(connection, transaction, row);
            }

            await using var write = new NpgsqlCommand(writeSql, connection, transaction);
            write.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            bind(write, row);
            await write.ExecuteNonQueryAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState == InsufficientPrivilegeSqlState)
        {
            throw new ViewerReadOnlyException(ex);
        }
        catch (PostgresException ex) when (ex.SqlState is UndefinedColumnSqlState or UndefinedTableSqlState)
        {
            throw new ViewerSchemaSkewException(ex);
        }
    }
}
