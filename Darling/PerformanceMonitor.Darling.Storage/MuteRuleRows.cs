/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Npgsql;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The <c>config_mute_rules</c> column list and the row-to-<see cref="MuteRule"/> mapping, once (#11361). The mute rule store and the
/// Severe Error coverage resolver both read rules, and two copies of a twenty-column mapping drift when a column is added.
/// Timestamps are stored naive-UTC and tagged UTC on read.
/// </summary>
public static class MuteRuleRows
{
    /// <summary>The columns <see cref="Read"/> expects, in this order.</summary>
    public const string Columns = @"id, enabled, created_at_utc, expires_at_utc, reason,
       server_name, metric_name, database_pattern,
       query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc,
       recur_days, recur_start_time, recur_end_time, recur_time_zone, action";

    /// <summary>Maps the reader's current row, selected with <see cref="Columns"/>, to a rule.</summary>
    public static MuteRule Read(NpgsqlDataReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return new MuteRule
        {
            Id = reader.GetString(0),
            Enabled = reader.GetBoolean(1),
            CreatedAtUtc = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
            ExpiresAtUtc = reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
            Reason = reader.IsDBNull(4) ? null : reader.GetString(4),
            ServerName = reader.IsDBNull(5) ? null : reader.GetString(5),
            MetricName = reader.IsDBNull(6) ? null : reader.GetString(6),
            DatabasePattern = reader.IsDBNull(7) ? null : reader.GetString(7),
            QueryTextPattern = reader.IsDBNull(8) ? null : reader.GetString(8),
            WaitTypePattern = reader.IsDBNull(9) ? null : reader.GetString(9),
            JobNamePattern = reader.IsDBNull(10) ? null : reader.GetString(10),
            ServerId = reader.IsDBNull(11) ? null : reader.GetInt32(11),
            ClientAppPattern = reader.IsDBNull(12) ? null : reader.GetString(12),
            ExternalSource = reader.IsDBNull(13) ? null : reader.GetString(13),
            StartsAtUtc = reader.IsDBNull(14) ? null : DateTime.SpecifyKind(reader.GetDateTime(14), DateTimeKind.Utc),
            RecurDays = reader.IsDBNull(15) ? null : reader.GetInt16(15),
            RecurStartTime = reader.IsDBNull(16) ? null : reader.GetFieldValue<TimeOnly>(16),
            RecurEndTime = reader.IsDBNull(17) ? null : reader.GetFieldValue<TimeOnly>(17),
            RecurTimeZone = reader.IsDBNull(18) ? null : reader.GetString(18),
            Action = MuteRuleActions.Normalize(reader.GetString(19))
        };
    }
}
