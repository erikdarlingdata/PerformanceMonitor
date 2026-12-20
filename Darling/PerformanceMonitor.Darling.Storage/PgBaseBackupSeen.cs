/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12190: when a base backup was last SEEN on a self-hosted PostgreSQL server. The collector stores the newest <c>.backup</c> history file of <c>pg_wal</c> as one
/// element with the key <c>base_backup</c> inside the <c>tablespaces</c> JSON of <c>pg_disk_usage</c> (no store column of its own). This reads it back. The value is a
/// lower bound and information only: no finding fires from it and nothing scores it. A missing file proves nothing.
/// </summary>
public static class PgBaseBackupSeen
{
    public enum Kind
    {
        /// <summary>The stored row has no <c>base_backup</c> element: it was written before this read existed, or no row exists.</summary>
        NotCollectedYet,

        /// <summary>The monitoring login cannot list <c>pg_wal</c>, so nothing was measured.</summary>
        Unreadable,

        /// <summary><c>pg_wal</c> was listed and holds no <c>.backup</c> history file. This is not "no backup".</summary>
        NoneSeen,

        /// <summary>A <c>.backup</c> history file was there.</summary>
        Seen,
    }

    public sealed record Reading(Kind Kind, string? FileName, DateTime? ModifiedUtc);

    /// <summary>Why a missing file is not a missing backup. Shown wherever the value is shown.</summary>
    public const string AbsenceProvesNothing =
        "A missing file proves nothing: WAL cleanup removes the history file, a backup taken from a standby or by disk snapshot leaves none on this server, " +
        "and pgBackRest, Barman and WAL-G keep their own catalogs.";

    public const string UnreadableMessage =
        "The monitoring login cannot list pg_wal, so whether a base backup was seen is unmeasured and is not 'no backup'. " +
        "Run GRANT pg_monitor TO <the monitoring login>; (or GRANT EXECUTE ON FUNCTION pg_ls_waldir() TO <the monitoring login>;).";

    public const string NotCollectedYetMessage =
        "Not collected yet: the newest pg_disk_usage snapshot was stored before this read existed, and the next snapshot has it.";

    /// <summary>Reads the element from a stored <c>tablespaces</c> JSON array. Null, text that is not an array, or an array without the element is <see cref="Kind.NotCollectedYet"/>.</summary>
    public static Reading Read(string? tablespacesJson)
    {
        if (string.IsNullOrEmpty(tablespacesJson))
        {
            return new Reading(Kind.NotCollectedYet, null, null);
        }

        using var doc = JsonDocument.Parse(tablespacesJson);
        if (doc.RootElement.ValueKind != JsonValueKind.Array)
        {
            return new Reading(Kind.NotCollectedYet, null, null);
        }

        foreach (var item in doc.RootElement.EnumerateArray())
        {
            if (item.ValueKind != JsonValueKind.Object || !item.TryGetProperty("base_backup", out var backup) || backup.ValueKind != JsonValueKind.Object)
            {
                continue;
            }

            if (!backup.TryGetProperty("readable", out var readable) || readable.ValueKind != JsonValueKind.True)
            {
                return new Reading(Kind.Unreadable, null, null);
            }

            var name = backup.TryGetProperty("name", out var n) && n.ValueKind == JsonValueKind.String ? n.GetString() : null;
            if (name is null)
            {
                return new Reading(Kind.NoneSeen, null, null);
            }

            DateTime? modified = backup.TryGetProperty("modified", out var m) && m.ValueKind == JsonValueKind.String
                && DateTime.TryParse(m.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsed)
                ? parsed
                : null;
            return new Reading(Kind.Seen, name, modified);
        }

        return new Reading(Kind.NotCollectedYet, null, null);
    }

    /// <summary>
    /// True when the stored <c>tablespaces</c> JSON holds a measured tablespace list: an array with at least one element that has a <c>name</c>. An array with only the
    /// <c>base_backup</c> element (the tablespace sizing failed or was denied, and the collector added the element to a NULL) is the same as NULL for every reader of the
    /// tablespaces, so a failed sizing never reads as an empty measured list. Every real measurement holds pg_default and pg_global, so a measured list is never empty.
    /// </summary>
    public static bool HasTablespaces(string? tablespacesJson)
    {
        if (string.IsNullOrEmpty(tablespacesJson))
        {
            return false;
        }

        using var doc = JsonDocument.Parse(tablespacesJson);
        if (doc.RootElement.ValueKind != JsonValueKind.Array)
        {
            return false;
        }

        foreach (var item in doc.RootElement.EnumerateArray())
        {
            if (item.ValueKind == JsonValueKind.Object && item.TryGetProperty("name", out _))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The sentence a reader shows for <paramref name="reading"/>, always with the lower-bound wording and, where a file is missing, why that proves nothing.</summary>
    public static string Describe(Reading reading)
    {
        ArgumentNullException.ThrowIfNull(reading);
        return reading.Kind switch
        {
            Kind.Seen => "A base backup was seen at " + (reading.ModifiedUtc is { } at ? at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC" : "an unknown time")
                + " (lower bound): the newest .backup history file in pg_wal is " + reading.FileName + ". A later backup may have left no file here. " + AbsenceProvesNothing,
            Kind.NoneSeen => "No .backup history file is in pg_wal right now. " + AbsenceProvesNothing,
            Kind.Unreadable => UnreadableMessage,
            _ => NotCollectedYetMessage,
        };
    }
}
