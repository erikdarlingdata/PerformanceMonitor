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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What a Log Summary row filters the Log Events grid to (#12817). A null member does not filter.</summary>
internal sealed record PgLogFilterChoice(
    string? Family = null, string? SqlState = null, string? Application = null, string? User = null, string? Database = null, string? Client = null)
{
    public PgLogFilters Filters => new(Database, User, Application, SqlState, Client);

    /// <summary>The filter as the line beside the Log Events note says it.</summary>
    public string Describe() => "Filtered to " + this switch
    {
        { Family: "lock_wait" } => "lock waits",
        { Family: "temp_file" } => "temp files",
        { SqlState: not null } => $"SQLSTATE {SqlState}",
        { Application: not null } => $"application {Application}",
        { User: not null, Database: not null, Client: PgLogFilters.NoClient } => $"user {User} on database {Database}, client {DarlingPgLogSummaryReader.NotRecorded}",
        { User: not null, Database: not null, Client: not null } => $"user {User} on database {Database} from {Client}",
        { User: not null, Database: not null } => $"user {User} on database {Database}",
        { User: not null } => $"user {User}",
        _ => $"database {Database}",
    };
}

/// <summary>One row of the Log Summary grid. A null count or time is an empty cell; a null filter is a row that does nothing.</summary>
internal sealed record PgLogSummaryRow(
    string Group, string Name, string? NameDetail, long? Events, long? Errors, DateTime? Last, PgLogFilterChoice? Filter);

/// <summary>Tells the answer of the newest read from a late one.</summary>
internal sealed class PgLogLatestRead
{
    private int _latest;

    public int Begin() => ++_latest;

    public bool IsLatest(int ticket) => ticket == _latest;
}

/// <summary>The Log Summary grid's rows and the row-to-filter rule (#12817), with no window.</summary>
internal static class PgLogSummaryRows
{
    internal const int GroupRows = 5;
    private static readonly TimeSpan s_longestRead = TimeSpan.FromHours(168);

    /// <summary>The summary read takes 168 hours at most, so a longer range reads its newest 7 days.</summary>
    internal static DateTime ReadStart(DateTime startUtc, DateTime endUtc) =>
        endUtc - startUtc > s_longestRead ? endUtc - s_longestRead : startUtc;

    /// <summary>The note over rows whose log stopped being read before the end of the range, or null.</summary>
    internal static string? LastReadNote(WatchVerdict? watched, Func<DateTime, string> formatTime) =>
        watched?.StoppedAtUtc is { } at ? $"Log last read {formatTime(at)}. Later events are missing." : null;

    /// <summary>The filter that survives a new summary: kept while a row still carries it.</summary>
    internal static PgLogFilterChoice? Keep(PgLogFilterChoice? filter, IReadOnlyList<PgLogSummaryRow> rows) =>
        filter is not null && rows.Any(r => r.Filter == filter) ? filter : null;

    internal static List<PgLogSummaryRow> Build(DarlingPgLogSummaryReader.Summary summary)
    {
        var rows = new List<PgLogSummaryRow>();

        Add(rows, "Error", summary.Errors, e =>
        {
            var message = e.ExampleMessage.Split('\n', 2)[0].TrimEnd('\r');
            var name = $"{e.SqlState ?? DarlingPgLogSummaryReader.NotRecorded}: {message}";
            return new PgLogSummaryRow("Error", name, $"{e.SqlState ?? DarlingPgLogSummaryReader.NotRecorded}: {e.ExampleMessage}", e.Count, null, e.Last,
                e.SqlState is null ? null : new PgLogFilterChoice(SqlState: e.SqlState));
        });
        Add(rows, "Application", summary.Applications,
            n => Named("Application", n, v => new PgLogFilterChoice(Application: v)));
        Add(rows, "User", summary.Users, n => Named("User", n, v => new PgLogFilterChoice(User: v)));
        Add(rows, "Database", summary.Databases, n => Named("Database", n, v => new PgLogFilterChoice(Database: v)));
        Add(rows, "Failed sign-in", summary.FailedSignIns, s =>
        {
            var name = s.User is null && s.Database is null ? DarlingPgLogSummaryReader.NotRecorded : $"{s.User ?? DarlingPgLogSummaryReader.NotRecorded} on {s.Database ?? DarlingPgLogSummaryReader.NotRecorded}";
            name = s.Client is null ? $"{name}, client {DarlingPgLogSummaryReader.NotRecorded}" : $"{name} from {s.Client}";
            return new PgLogSummaryRow("Failed sign-in", name, name, s.Count, null, s.Last,
                s.User is null || s.Database is null ? null : new PgLogFilterChoice(User: s.User, Database: s.Database, Client: s.Client ?? PgLogFilters.NoClient));
        });
        if (summary.SignInsNotCountable)
        {
            rows.Add(new PgLogSummaryRow("Failed sign-in", DarlingPgLogSummaryReader.SignInsNotCountableNote,
                DarlingPgLogSummaryReader.SignInsNotCountableNote, null, null, null, null));
        }

        Add(rows, "Lock wait", summary.LockWaits, l => new PgLogSummaryRow("Lock wait", l.Describe(), l.Mode is null ? l.Relation : l.Describe(), l.Count,
            null, l.Last, l.Mode is null && l.Relation is null ? null : new PgLogFilterChoice(Family: "lock_wait")));
        Add(rows, "Temp files", summary.TempFiles, t =>
        {
            var name = $"Statement in {t.Database ?? DarlingPgLogSummaryReader.NotRecorded}, {PgDisplay.Bytes(t.Bytes)}";
            return new PgLogSummaryRow("Temp files", name, name, t.Count, null, t.Last,
                t.Database is null ? null : new PgLogFilterChoice(Family: "temp_file"));
        });

        return rows;
    }

    private static PgLogSummaryRow Named(
        string group, DarlingPgLogSummaryReader.Named named, Func<string, PgLogFilterChoice> filter) =>
        new(group, named.Name ?? DarlingPgLogSummaryReader.NotRecorded, named.Name, named.Count, named.Errors == 0 ? null : named.Errors, named.Last,
            named.Name is null ? null : filter(named.Name));

    /// <summary>A cut list gives its last of <see cref="GroupRows"/> rows to the count of the groups not shown.</summary>
    private static void Add<T>(
        List<PgLogSummaryRow> rows, string group, DarlingPgLogSummaryReader.TopList<T> list, Func<T, PgLogSummaryRow> row)
    {
        var cut = list.Total > GroupRows;
        var shown = list.Rows.Take(cut ? GroupRows - 1 : GroupRows).ToList();
        rows.AddRange(shown.Select(row));
        if (cut)
        {
            rows.Add(new PgLogSummaryRow(group, $"and {list.Total - shown.Count} more", null, null, null, null, null));
        }
    }
}
