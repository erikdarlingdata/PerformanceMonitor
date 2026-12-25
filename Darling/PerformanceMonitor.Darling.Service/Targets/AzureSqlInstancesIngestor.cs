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
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Azure.Core;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Row = PerformanceMonitor.Collectors.PgInstanceClusterCollector.Row;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The databases of an Azure SQL logical server, or a managed instance, with their state and size, from Azure Resource Manager into
/// <c>collect.instance_cloud_state</c> (#13243). Each run stores a whole snapshot.
/// </summary>
internal sealed class AzureSqlInstancesIngestor
{
    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<TokenCredential> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public AzureSqlInstancesIngestor(NpgsqlDataSource postgres, HttpClient http, Func<TokenCredential> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string host, string? resourceId, string? database, CancellationToken cancellationToken)
    {
        if (AzureMonitorClient.Recheck(resourceId, host, isPostgres: false) is { } refusal)
        {
            throw new AzureMonitorPreconditionException(refusal);
        }

        var id = AzureResourceSettings.Normalize(resourceId)!;
        var client = new AzureMonitorClient(_http, _credential, AzureMonitorClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);
        var now = UtcNow();
        List<Row> rows;
        if (AzureResourceSettings.IsManagedInstanceId(id))
        {
            rows = [ManagedInstanceRow(await client.GetSqlManagedInstanceAsync(token, id, cancellationToken), now)];
        }
        else
        {
            rows = DatabaseRows(await client.GetSqlDatabasesAsync(token, id, cancellationToken), now);
            if (OnlyDatabaseOf(id, database) is { } only)
            {
                rows.RemoveAll(r => !string.Equals(r.ItemId, only, StringComparison.OrdinalIgnoreCase));
                if (rows.Count == 0)
                {
                    throw new AzureMonitorPreconditionException($"The Azure SQL server has no database named {only}.");
                }
            }
        }

        var store = new RdsStorePhase(null);
        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            InstanceCloudStateCollector.Instance, _postgres, _logger, serverId, storageName, rows, "database or instance row(s)", "Azure Resource Manager", cancellationToken));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>The one database that an entry on a logical server is limited to, or null for all. An entry that connects to
    /// <c>master</c> watches the whole server.</summary>
    internal static string? OnlyDatabaseOf(string id, string? database)
    {
        var name = database?.Trim();
        return string.IsNullOrEmpty(name) || IsMaster(name) || !AzureResourceSettings.IsSqlServerId(id) ? null : name;
    }

    /// <summary>One row for each listed database but <c>master</c>, in name order.</summary>
    internal static List<Row> DatabaseRows(IReadOnlyList<string> pages, DateTime now)
        => pages.SelectMany(page => Read(page, root => root.GetProperty("value").EnumerateArray().Select(item => DatabaseRow(item, now)).ToList()))
            .Where(r => !IsMaster(r.ItemId)).OrderBy(r => r.ItemId, StringComparer.OrdinalIgnoreCase).ToList();

    private static Row DatabaseRow(JsonElement item, DateTime now)
    {
        var properties = ObjectOf(item, "properties");
        return Member(
            item, now, TextOf(properties, "secondaryType") is null ? "primary" : "secondary",
            TextOf(properties, "status"), TextOf(properties, "currentServiceObjectiveName") ?? TextOf(ObjectOf(item, "sku"), "name"));
    }

    internal static Row ManagedInstanceRow(string answer, DateTime now) => Read(answer, root =>
    {
        var properties = ObjectOf(root, "properties");
        var size = new[] { TextOf(ObjectOf(root, "sku"), "name"), CoresOf(properties) }.OfType<string>().ToList();
        return Member(root, now, "primary", TextOf(properties, "state"), size.Count == 0 ? null : string.Join(", ", size));
    });

    private static Row Member(JsonElement item, DateTime now, string role, string? state, string? size)
    {
        var redundant = ObjectOf(item, "properties") is { ValueKind: JsonValueKind.Object } properties && properties.TryGetProperty("zoneRedundant", out var flag)
            ? flag.ValueKind : JsonValueKind.Undefined;
        return new Row(PgInstanceClusterCollector.MemberKind, item.GetProperty("name").GetString() ?? throw new KeyNotFoundException(), role, null, now,
            null, null, null, null, null,
            InstanceClass: size, State: state,
            Availability: redundant switch { JsonValueKind.True => "zone-redundant", JsonValueKind.False => "not zone-redundant", _ => null });
    }

    private static bool IsMaster(string name) => string.Equals(name, "master", StringComparison.OrdinalIgnoreCase);

    private static string? CoresOf(JsonElement properties)
        => properties.ValueKind == JsonValueKind.Object && properties.TryGetProperty("vCores", out var cores) && cores.ValueKind == JsonValueKind.Number
            ? cores.GetRawText() + " vCores" : null;

    private static JsonElement ObjectOf(JsonElement item, string property)
        => item.TryGetProperty(property, out var found) && found.ValueKind == JsonValueKind.Object ? found : default;

    private static string? TextOf(JsonElement item, string property)
        => item.ValueKind == JsonValueKind.Object && item.TryGetProperty(property, out var text) && text.ValueKind == JsonValueKind.String
            && text.GetString() is { Length: > 0 } found ? found : null;

    private static T Read<T>(string json, Func<JsonElement, T> read)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            return read(document.RootElement);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or KeyNotFoundException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException("Azure sent an answer that does not describe a database list or a managed instance. The next run retries.");
        }
    }
}
