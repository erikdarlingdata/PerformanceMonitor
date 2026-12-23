/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;

namespace PerformanceMonitor.Ui;

/// <summary>The alert read counts for one server, as the process that runs the alert pass holds them (#12805).</summary>
internal sealed record AlertingReadsFigures(
    long ServerFailures, long Passes, long ServiceFailures, string? Read, long? RanForMs, DateTime? NewestUtc,
    long FleetFailures, string? FleetRead, long? FleetRanForMs, DateTime? FleetNewestUtc,
    string? ServiceRead, long? ServiceRanForMs, DateTime? ServiceNewestUtc, long Retried, long ServiceRetried, DateTime CountingSinceUtc);

/// <summary>The web's Alerting Reads tiles as one grid row, shared by Lite and the Viewer (#12805).</summary>
internal sealed record AlertingReadsRow(
    string ServerFailures, string Passes, string ServiceFailures, string? Read, string? RanFor, string? Newest,
    string FleetFailures, string? FleetRead, string? FleetRanFor, string? FleetNewest,
    string? ServiceRead, string? ServiceRanFor, string? ServiceNewest, string Retried, string ServiceRetried, string CountingSince)
{
    public DateTime? NewestUtc { get; init; }
    public DateTime? FleetNewestUtc { get; init; }
    public DateTime? ServiceNewestUtc { get; init; }
    public DateTime CountingSinceUtc { get; init; }

    internal static AlertingReadsRow From(AlertingReadsFigures f, Func<DateTime, string> time)
    {
        string? When(DateTime? utc) => utc is null ? null : time(utc.Value);
        static string? Ms(long? ms) => ms is null ? null : SweepPressurePanel.FormatMs(ms.Value);
        static string Int(long value) => SweepPressurePanel.FormatInteger(value);

        return new AlertingReadsRow(
            Int(f.ServerFailures), Int(f.Passes), Int(f.ServiceFailures), f.Read, Ms(f.RanForMs), When(f.NewestUtc),
            Int(f.FleetFailures), f.FleetRead, Ms(f.FleetRanForMs), When(f.FleetNewestUtc),
            f.ServiceRead, Ms(f.ServiceRanForMs), When(f.ServiceNewestUtc),
            Int(f.Retried), Int(f.ServiceRetried), time(f.CountingSinceUtc))
        {
            NewestUtc = f.NewestUtc,
            FleetNewestUtc = f.FleetNewestUtc,
            ServiceNewestUtc = f.ServiceNewestUtc,
            CountingSinceUtc = f.CountingSinceUtc,
        };
    }

    /// <summary>Puts the row in <paramref name="grid"/>, building the columns the first time. A column the web hides when empty is collapsed.</summary>
    internal static void Show(DataGrid grid, AlertingReadsRow row, Style? numericCell)
    {
        if (grid.Columns.Count == 0)
        {
            AddColumns(grid, numericCell);
        }

        foreach (var column in grid.Columns)
        {
            var path = ((Binding)((DataGridTextColumn)column).Binding).Path.Path;
            var value = path switch
            {
                nameof(Read) => row.Read,
                nameof(RanFor) => row.RanFor,
                nameof(Newest) => row.Newest,
                nameof(FleetRead) => row.FleetRead,
                nameof(FleetRanFor) => row.FleetRanFor,
                nameof(FleetNewest) => row.FleetNewest,
                nameof(ServiceRead) => row.ServiceRead,
                nameof(ServiceRanFor) => row.ServiceRanFor,
                nameof(ServiceNewest) => row.ServiceNewest,
                _ => "always shown",
            };
            column.Visibility = string.IsNullOrEmpty(value) ? Visibility.Collapsed : Visibility.Visible;
        }

        grid.ItemsSource = new[] { row };
    }

    private static void AddColumns(DataGrid grid, Style? numericCell)
    {
        void Add(string header, string path, bool numeric = false, string? sortPath = null)
        {
            var column = new DataGridTextColumn { Header = header, Binding = new Binding(path), Width = DataGridLength.Auto };
            if (numeric && numericCell is not null)
            {
                column.ElementStyle = numericCell;
            }

            if (sortPath is not null)
            {
                column.SortMemberPath = sortPath;
            }

            grid.Columns.Add(column);
        }

        Add("Failed alert reads (server)", nameof(ServerFailures), numeric: true);
        Add("Alert passes", nameof(Passes), numeric: true);
        Add("Failed alert reads (all servers)", nameof(ServiceFailures), numeric: true);
        Add("Which read", nameof(Read));
        Add("Ran for", nameof(RanFor), numeric: true);
        Add("Newest", nameof(Newest), sortPath: nameof(NewestUtc));
        Add("Failed alert reads (no server)", nameof(FleetFailures), numeric: true);
        Add("Which read (no server)", nameof(FleetRead));
        Add("Ran for (no server)", nameof(FleetRanFor), numeric: true);
        Add("Newest (no server)", nameof(FleetNewest), sortPath: nameof(FleetNewestUtc));
        Add("Which read (all servers)", nameof(ServiceRead));
        Add("Ran for (all servers)", nameof(ServiceRanFor), numeric: true);
        Add("Newest (all servers)", nameof(ServiceNewest), sortPath: nameof(ServiceNewestUtc));
        Add("Retried reads (server)", nameof(Retried), numeric: true);
        Add("Retried reads (all servers)", nameof(ServiceRetried), numeric: true);
        Add("Counting since", nameof(CountingSince), sortPath: nameof(CountingSinceUtc));
    }
}
