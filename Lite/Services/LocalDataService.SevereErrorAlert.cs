/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The DuckDB read of the Severe Error alert (#8890): the <c>error_reported</c> events the system_health collector first stored after
/// the given time, each stored event once (<see cref="StoredEventCopies.RareSystemHealthEvents"/>), shredded and filtered by
/// <see cref="SevereErrorAlertRule"/>, with each database id named as of the error's time. Darling twin: <c>DarlingAlertReadAdapter.GetSevereErrorsAsync</c>.
/// </summary>
public sealed partial class LocalDataService
{
    public async Task<List<SevereErrorEventInfo>> GetSevereErrorAlertEventsAsync(int serverId, DateTime collectedSinceUtc)
    {
        var stored = new List<(string EventXml, DateTime CollectedAtUtc)>();
        using (var connection = await OpenConnectionAsync())
        using (var command = connection.CreateCommand())
        {
            command.CommandText = @"
SELECT
    event_xml,
    collection_time
FROM " + StoredEventCopies.RareSystemHealthEvents("server_id = $1 AND event_type = $2 AND event_xml IS NOT NULL", "$3") + @" AS ev
ORDER BY collection_time";

            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = SystemHealthParser.ErrorReportedEvent });
            command.Parameters.Add(new DuckDBParameter { Value = collectedSinceUtc });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                stored.Add((reader.GetString(0), reader.GetDateTime(1)));
            }
        }

        var errors = SevereErrorAlertRule.FromStoredEvents(stored);
        if (errors.Count == 0)
        {
            return errors;
        }

        /* #5373: each error is named by what its database id carried at the error's own time. The shred is read again for the ids, which the info record
           does not keep. */
        var records = stored
            .Select(s => SystemHealthParser.ParseSevereError(s.EventXml))
            .Where(r => r is not null && SevereErrorAlertRule.Qualifies(r))
            .Select(r => (r!.DatabaseId, r.EventTime))
            .ToList();
        var names = await GetDatabaseNameHistoryAsync(serverId, records);
        return SevereErrorAlertRule.FromStoredEvents(stored, (id, time) => names.Resolve(id, time));
    }

    /// <summary>The severity 19 errors the store holds from the default trace (#14009), each event once. Darling twin:
    /// <c>DarlingAlertReadAdapter.GetSevereTraceErrorsAsync</c>.</summary>
    public async Task<List<SevereErrorEventInfo>> GetSevereTraceErrorsAsync(int serverId, DateTime collectedSinceUtc)
    {
        /* DuckDB runs a filter below the archive view's window only on that window's own keys, and event_time is one of them. The rule drops an older
           event by its UTC time, and no server clock is more than 14 hours from UTC. */
        var eventSinceLocal = collectedSinceUtc - SevereErrorAlertRule.TraceEventReach - TimeSpan.FromHours(14);
        if ((await GetSevereTraceRowsAsync(serverId, collectedSinceUtc, eventSinceLocal)).Count == 0)
        {
            return [];
        }

        /* The wider read finds the first copy of an event that a later run stored again. */
        var rows = await GetSevereTraceRowsAsync(serverId, collectedSinceUtc - SevereErrorAlertRule.TraceEventReach, eventSinceLocal);
        var clock = await GetServerClockAsync(serverId) ?? ServerClock.Utc;
        return SevereErrorAlertRule.FromTraceRows(rows, clock.ToUtc, collectedSinceUtc);
    }

    private async Task<List<SevereErrorTraceRow>> GetSevereTraceRowsAsync(int serverId, DateTime storedSinceUtc, DateTime eventSinceLocal)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT
    event_time,
    error_number,
    severity,
    state,
    text_data,
    database_name,
    event_sequence,
    collection_time
FROM v_default_trace_events
WHERE server_id = $1
AND   collection_time >= $2
AND   event_class = $3
AND   severity = $4
AND   event_time >= $5
AND   error_number IS NOT NULL
ORDER BY collection_time";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = storedSinceUtc });
        command.Parameters.Add(new DuckDBParameter { Value = SevereErrorAlertRule.ErrorLogEventClass });
        command.Parameters.Add(new DuckDBParameter { Value = SevereErrorAlertRule.DefaultTraceSeverity });
        command.Parameters.Add(new DuckDBParameter { Value = eventSinceLocal });

        var rows = new List<SevereErrorTraceRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(new SevereErrorTraceRow(
                reader.GetDateTime(0),
                reader.GetInt32(1),
                reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetInt64(6),
                reader.GetDateTime(7)));
        }

        return rows;
    }
}
