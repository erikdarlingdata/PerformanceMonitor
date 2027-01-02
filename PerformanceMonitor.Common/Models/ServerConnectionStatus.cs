/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The runtime connection status of a server. Transient, not persisted.
/// </summary>
public class ServerConnectionStatus
{
    /// <summary>
    /// The server ID this status belongs to.
    /// </summary>
    public string ServerId { get; set; } = string.Empty;

    /// <summary>
    /// Whether the server is currently reachable.
    /// Null means status has not been checked yet.
    /// </summary>
    public bool? IsOnline { get; set; }

    /// <summary>
    /// The last time connectivity was checked.
    /// Null means status has never been checked.
    /// </summary>
    public DateTime? LastChecked { get; set; }

    /// <summary>
    /// The time when the status last changed (online to offline or vice versa).
    /// Used to show "Online since X" or "Offline for X".
    /// </summary>
    public DateTime? StatusChangedAt { get; set; }

    /// <summary>
    /// The previous online status, used to detect status changes.
    /// </summary>
    public bool? PreviousIsOnline { get; set; }

    /// <summary>
    /// Error message if the connection failed.
    /// Null if online or not yet checked.
    /// </summary>
    public string? ErrorMessage { get; set; }

    /// <summary>
    /// The sentence every surface shows when the in-process connection check says the server is down (#7590), the wording
    /// <see cref="ServerHealthClassifier.UnreachableReason"/> gives Darling's stored state. The time is when the status last
    /// changed to offline, or the last check when that was never stamped. Null when online, unchecked, or no time recorded.
    /// </summary>
    public string? UnreachableReason =>
        IsOnline == false && (StatusChangedAt ?? LastChecked) is { } since
            ? ServerHealthClassifier.UnreachableReason(since.ToUniversalTime(), ErrorMessage)
            : null;

    /// <summary>
    /// The SQL Server version string. (Lite) Only populated when server is online.
    /// </summary>
    public string? SqlServerVersion { get; set; }

    /// <summary>
    /// SQL Server major product version (e.g., 13 = 2016, 14 = 2017, 15 = 2019, 16 = 2022). (Lite)
    /// Used for version-gating collectors that require specific DMV columns.
    /// </summary>
    public int SqlMajorVersion { get; set; }

    /// <summary>
    /// SERVERPROPERTY('EngineEdition'): 1=Personal, 2=Standard, 3=Enterprise, 4=Express, 5=Azure SQL DB, 8=Azure MI.
    /// Gates collectors that are incompatible with Azure platforms.
    /// </summary>
    public int SqlEngineEdition { get; set; }

    /// <summary>
    /// Whether this server is an AWS RDS instance (detected by presence of rdsadmin database).
    /// Used for gating features that require msdb permissions unavailable on RDS.
    /// </summary>
    public bool IsAwsRds { get; set; }

    /// <summary>
    /// Whether this server is an AWS RDS instance on the Web or Express edition (#6893), where RDS refuses every Extended
    /// Events session create. Set from <c>SERVERPROPERTY('Edition')</c> because EngineEdition is 2 for both Web and Standard.
    /// </summary>
    public bool IsAwsRdsWebOrExpress { get; set; }

    /// <summary>Whether this server is Google Cloud SQL for SQL Server (the gcloud_cloudsqladmin database exists, #13192).</summary>
    public bool IsCloudSql { get; set; }

    /// <summary>Whether Always On availability groups are enabled (<c>SERVERPROPERTY('IsHadrEnabled')</c>), or null when unknown (#14704).</summary>
    public bool? IsHadrEnabled { get; set; }

    /// <summary>
    /// Whether the connected login has access to msdb. (Lite)
    /// Used for gating collectors that query msdb system tables (e.g., running jobs).
    /// </summary>
    public bool HasMsdbAccess { get; set; } = true;

    /// <summary>
    /// The server's UTC offset in minutes, queried via DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()).
    /// Used to convert UTC-stored collection_time values to server-local time for display.
    /// </summary>
    public int? UtcOffsetMinutes { get; set; }

    /// <summary>
    /// Whether the user cancelled MFA authentication for this server.
    /// When true, background connectivity checks are skipped to avoid repeated authentication popups.
    /// </summary>
    public bool UserCancelledMfa { get; set; }

    /// <summary>
    /// Gets the status display text for the UI.
    /// </summary>
    public string StatusText
    {
        get
        {
            if (!LastChecked.HasValue)
                return "Not checked";

            if (IsOnline == true)
                return "Online";

            return "Offline";
        }
    }
}
