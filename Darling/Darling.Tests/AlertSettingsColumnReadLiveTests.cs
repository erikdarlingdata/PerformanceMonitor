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
using System.Numerics;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database through ScratchPostgres and never touches the shared one. */
/// <summary>
/// The alert settings row is read by column position, so two columns of one type read in the wrong order change a
/// user's setting with no error. Every column of <c>config_alert_settings</c>, listed from the store's catalog, gets its
/// own value, and each read has to hand that value back on the property named for the column: the service's load
/// (<see cref="StoreConfigProvider.LoadViewAsync"/>), the read behind get_alert_settings, and the Viewer's read and save.
/// </summary>
public class AlertSettingsColumnReadLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The columns that are not settings: the row's key and its change stamp.</summary>
    private static readonly string[] NotSettings = ["id", "modified_at"];

    [Fact]
    public async Task EveryColumnOfTheSettingsRow_ComesBackOnItsOwnProperty_FromEveryRead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the settings row reads (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            var provider = new StoreConfigProvider(dataSource);
            await provider.SeedIfEmptyAsync(new DarlingConfig(), ct);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            /* The bounds are not under test, and they would refuse most of the values that tell two columns apart. */
            await ExecAsync(dataSource, @"
DO $$
DECLARE c record;
BEGIN
    FOR c IN SELECT conname FROM pg_constraint WHERE conrelid = 'config_alert_settings'::regclass AND contype = 'c' LOOP
        EXECUTE format('ALTER TABLE config_alert_settings DROP CONSTRAINT %I', c.conname);
    END LOOP;
END $$", ct);

            var columns = await ColumnsAsync(dataSource, ct);
            var booleans = columns.Where(c => c.Type == "boolean").Select(c => c.Name).ToList();
            /* A switch has only two values, so each one is told apart over several loads: its number among the switches,
               one bit per load. No two share a pattern, and every one is on in some load and off in another. */
            var rounds = BitOperations.Log2((uint)booleans.Count + 1) + 1;

            for (var round = 0; round < rounds; round++)
            {
                var stored = columns.ToDictionary(c => c.Name, c => ValueFor(c, ((booleans.IndexOf(c.Name) + 1) >> round & 1) == 1));
                await ExecAsync(dataSource, "UPDATE config_alert_settings SET "
                    + string.Join(", ", columns.Select(c => c.Name + " = " + Literal(stored[c.Name]))) + " WHERE id = 1", ct);
                var wrong = new List<string>();

                var view = await provider.LoadViewAsync(new DarlingConfig(), ct);
                Assert.NotNull(view);
                foreach (var (name, _, _) in columns)
                {
                    Check(wrong, "service load", name, stored[name],
                        Find(view.Alerts, name)
                        ?? (name.StartsWith("analysis_", StringComparison.Ordinal)
                            ? Find(view.Analysis, "store_" + name["analysis_".Length..]) ?? Find(view.Analysis, name["analysis_".Length..])
                            : null));
                }

                var mcp = (await DarlingAlertReader.GetAlertConfigurationAsync(dataSource, ct)).Settings;
                Assert.NotNull(mcp);
                foreach (var (name, _, _) in columns)
                {
                    Check(wrong, "get_alert_settings read", name, stored[name], Find(mcp, name));
                }

                var row = await viewer.GetAlertSettingsAsync(ct);
                Assert.NotNull(row);
                foreach (var (name, _, _) in columns)
                {
                    Check(wrong, "viewer read", name, stored[name], Find(row, name));
                }

                /* The save is an upsert by position too. With the row gone, a column it leaves out comes back as its default. */
                await ExecAsync(dataSource, "DELETE FROM config_alert_settings", ct);
                await viewer.UpsertAlertSettingsAsync(row, ct);
                await using (var saved = dataSource.CreateCommand("SELECT "
                    + string.Join(", ", columns.Select(c => c.Type == "time without time zone" ? c.Name + "::text" : c.Name))
                    + " FROM config_alert_settings WHERE id = 1"))
                await using (var reader = await saved.ExecuteReaderAsync(ct))
                {
                    Assert.True(await reader.ReadAsync(ct));
                    for (var i = 0; i < columns.Count; i++)
                    {
                        var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                        if (columns[i].Type == "time without time zone")
                        {
                            value = TimeOnly.Parse((string)value!, CultureInfo.InvariantCulture);
                        }

                        Check(wrong, "viewer save", columns[i].Name, stored[columns[i].Name], (true, value));
                    }
                }

                Assert.True(wrong.Count == 0, "load " + round + ":\n" + string.Join("\n", wrong));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A value only this column has, away from any shipped default.</summary>
    private static object ValueFor((string Name, string Type, int Number) column, bool on) => column.Type switch
    {
        /* The Viewer's save keeps these inside their bounds, so each takes its own value from inside them. */
        _ when column.Name == "identity_capacity_warning_percent" => 61,
        _ when column.Name == "identity_capacity_critical_percent" => 62,
        _ when column.Name == "tempdb_log_space_threshold_percent" => 63,
        _ when column.Name == "wait_pileup_window_minutes" => 17,
        _ when column.Name == "analysis_uncorroborated_route" => "page",
        "boolean" => on,
        /* The Viewer's save clamps other columns too (the narrowest upper bound is 1440 minutes, and each critical bar is at least its
           warning bar), so 1000 + the column number stays under 1440 and rises from warning to critical. If that stops holding,
           "viewer save" fails because of the clamp and not a swapped column. */
        "integer" or "smallint" => 1000 + column.Number,
        "bigint" => 5_000_000_000L + column.Number,
        "double precision" or "real" => 2000.5 + column.Number,
        "time without time zone" => new TimeOnly(0, 0).AddMinutes(column.Number),
        "text[]" => new[] { "first_" + column.Name, "second_" + column.Name },
        /* The service parses this one into an enum, so only a member name other than the default survives. */
        "text" when column.Name == "delivery_mode" => "PerEvent",
        "text" => "value_" + column.Name,
        _ => throw new InvalidOperationException($"config_alert_settings.{column.Name} is {column.Type}: give the type a value here."),
    };

    private static string Literal(object value) => value switch
    {
        string[] items => "ARRAY[" + string.Join(", ", items.Select(i => "'" + i + "'")) + "]",
        string text => "'" + text + "'",
        TimeOnly time => "'" + time.ToString("HH:mm", CultureInfo.InvariantCulture) + "'",
        _ => Convert.ToString(value, CultureInfo.InvariantCulture)!,
    };

    /// <summary>The property named for the column, whatever its casing; null when the object has none.</summary>
    private static (bool Found, object? Value)? Find(object target, string column)
    {
        var property = target.GetType().GetProperty(column.Replace("_", "", StringComparison.Ordinal),
            BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
        return property is null ? null : (true, property.GetValue(target));
    }

    private static void Check(List<string> wrong, string read, string column, object stored, (bool Found, object? Value)? actual)
    {
        if (actual is null)
        {
            wrong.Add($"{read}: no property takes {column}");
        }
        else if (!string.Equals(Text(stored), Text(actual.Value.Value), StringComparison.Ordinal))
        {
            wrong.Add($"{read}: {column} stored {Text(stored)}, came back {Text(actual.Value.Value)}");
        }
    }

    private static string Text(object? value) => value switch
    {
        null => "(null)",
        string text => text,
        TimeOnly time => time.ToString("HH:mm", CultureInfo.InvariantCulture),
        IEnumerable<string> items => string.Join("|", items),
        _ => Convert.ToString(value, CultureInfo.InvariantCulture)!,
    };

    private static async Task<List<(string Name, string Type, int Number)>> ColumnsAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(@"
SELECT attname::text, format_type(atttypid, atttypmod), attnum::integer
FROM pg_attribute
WHERE attrelid = 'config_alert_settings'::regclass AND attnum > 0 AND NOT attisdropped
ORDER BY attnum");
        await using var reader = await command.ExecuteReaderAsync(ct);
        var columns = new List<(string Name, string Type, int Number)>();
        while (await reader.ReadAsync(ct))
        {
            if (!NotSettings.Contains(reader.GetString(0)))
            {
                columns.Add((reader.GetString(0), reader.GetString(1), reader.GetInt32(2)));
            }
        }

        return columns;
    }

    private static async Task ExecAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }
}
