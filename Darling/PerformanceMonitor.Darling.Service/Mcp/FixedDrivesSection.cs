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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The fixed drives that hold no database files (#13309), added to a database size reply as their own list.</summary>
internal static class FixedDrivesSection
{
    internal const string Note =
        "fixed_drives lists the server's fixed drives with no files of online databases on them. SQL Server reports their free space only, so the total size and the percent free are not known.";

    internal const string FailedNote = "The fixed drives with no database files could not be read: ";

    /// <summary>Adds the drives to <paramref name="json"/>. A failed read leaves the reply whole and adds only a note.</summary>
    internal static async Task<string> AddAsync(string json, NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        IReadOnlyList<FixedDriveFreeSpace> drives;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            drives = await FixedDriveReader.ReadNewestAsync(connection, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            return Add(json, [], FailedNote + ex.Message);
        }

        return drives.Count == 0 ? json : Add(json, drives, Note);
    }

    internal static string Add(string json, IReadOnlyList<FixedDriveFreeSpace> drives, string note)
    {
        var root = JsonNode.Parse(json)!.AsObject();
        if (drives.Count > 0)
        {
            root["fixed_drives_captured_at"] = McpHelpers.FormatUtcInstant(drives[0].CollectionTimeUtc);
            root["fixed_drives"] = JsonSerializer.SerializeToNode(
                drives.Select(d => new { drive_path = d.DrivePath, free_mb = d.FreeMb }), McpHelpers.JsonOptions);
        }

        root["fixed_drives_note"] = note;
        return root.ToJsonString(McpHelpers.JsonOptions);
    }
}
