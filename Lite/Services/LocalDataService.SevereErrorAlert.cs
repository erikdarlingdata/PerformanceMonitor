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
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The DuckDB read of the Severe Error alert (#8890): the <c>error_reported</c> events the system_health collector first stored after the given time, each
/// stored event once (<see cref="StoredEventCopies.SystemHealthEvents"/>), shredded and filtered by the shared <see cref="SevereErrorAlertRule"/>, with each
/// database id named as it was at the error's time. Darling's twin is <c>DarlingAlertReadAdapter.GetSevereErrorsAsync</c>.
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
FROM " + StoredEventCopies.SystemHealthEvents("server_id = $1 AND event_type = $2 AND event_xml IS NOT NULL", "$3") + @" AS ev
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
}
