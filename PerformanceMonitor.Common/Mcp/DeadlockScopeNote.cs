/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// #13967: what an answer or a screen says when a database is chosen and its deadlocks still cover every database (by design, #5244).
/// Shared by Lite and Darling.
/// </summary>
public static class DeadlockScopeNote
{
    /// <summary>The <c>deadlock_scope_note</c> of get_blocking_stats. It fits one chosen database and several.</summary>
    public const string Answer = "deadlock_severity covers every database on this server: only blocking_duration is limited by database_name.";

    /// <summary>The line on a desktop sub-tab that charts deadlocks.</summary>
    public const string Screen = "Deadlocks here cover every database on this server: the database filter does not limit them.";

    /// <summary>The label of the time strip above the Deadlocks list. The database filter limits the list and not the strip.</summary>
    public static string StripLabel(bool databaseChosen) => databaseChosen ? "Deadlocks (all databases)" : "Deadlocks";

    /// <summary>The answer's note, or null when no database is chosen or the deadlock series has no rows.</summary>
    public static string? ForAnswer(bool databaseChosen, int deadlockRows) => databaseChosen && deadlockRows > 0 ? Answer : null;

    /// <summary>A sub-tab's note text: <paramref name="otherNote"/>, then the deadlock line when a database is chosen. Null when neither applies.</summary>
    public static string? WithScreenNote(string? otherNote, bool databaseChosen) =>
        !databaseChosen ? otherNote : otherNote is null ? Screen : otherNote + "\n" + Screen;
}
