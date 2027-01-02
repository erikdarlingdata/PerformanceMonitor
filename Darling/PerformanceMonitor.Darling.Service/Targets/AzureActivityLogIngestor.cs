/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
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

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Restarts and changes of an Azure Database for PostgreSQL flexible server or an Azure HorizonDB cluster, from the Azure Activity Log into
/// <c>collect.pg_instance_events</c>, or of an Azure SQL server or managed instance into <c>collect.instance_cloud_events</c>. The log holds actions on the server, not a restart by the platform or a crash.
/// </summary>
internal sealed class AzureActivityLogIngestor
{
    internal const string SourceType = "flexible-server";

    internal const string HorizonDbSourceType = "horizondb-cluster";

    private const string HorizonDbProviderPrefix = "Microsoft.HorizonDb/";
    private const string ClusterPrefix = "clusters/";
    private const string ProviderPrefix = "Microsoft.DBforPostgreSQL/";
    private const string ServerPrefix = "flexibleServers/";
    private const string ConfigurationsSegment = "/configurations/";
    private const int MaxSettingNameChars = 100;

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<TokenCredential> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public AzureActivityLogIngestor(NpgsqlDataSource postgres, HttpClient http, Func<TokenCredential> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string host, string? resourceId, CancellationToken cancellationToken,
        CollectorDefinitionBase<PgInstanceEventsCollector.Row>? into = null, string? database = null)
    {
        into ??= PgInstanceEventsCollector.Instance;
        var isPostgres = into == PgInstanceEventsCollector.Instance;
        if (AzureMonitorClient.Recheck(resourceId, host, isPostgres) is { } refusal)
        {
            throw new AzureMonitorPreconditionException(refusal);
        }

        var id = AzureResourceSettings.Normalize(resourceId)!;
        var sourceId = id[(id.LastIndexOf('/') + 1)..].ToLowerInvariant();
        var client = new AzureMonitorClient(_http, _credential, AzureMonitorClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);

        var store = new RdsStorePhase(null);
        var now = UtcNow();
        /* The newest stored event would grow the window to two weeks on a quiet server, and the log is full of entries that are not kept. */
        var lastRun = await store.TimeAsync(() => GetLastSuccessAsync(_postgres, into, serverId, cancellationToken));
        var start = RdsEventsReader.StartFor(lastRun, now, await store.TimeAsync(() => GetFirstLookbackAsync(_postgres, into, serverId, lastRun, cancellationToken)));
        /* The request carries whole seconds, so the stored keys are read from the same second. */
        var from = new DateTime(start.Ticks - start.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);

        var (pages, note) = await client.GetActivityLogAsync(token, id, from, now, cancellationToken);
        var rows = isPostgres
            ? pages.SelectMany(page => Parse(page, sourceId, AzureResourceSettings.IsHorizonDbId(id))).ToList()
            : AzureSqlEvents.RowsOf(
                pages.SelectMany(FinishedActionsOf).ToList(), id, sourceId, AzureSqlInstancesIngestor.OnlyDatabaseOf(id, database), from, now);

        if (rows.Count > 0)
        {
            var stored = await store.TimeAsync(() => RdsInstanceEventsIngestor.GetStoredKeysAsync(_postgres, into, serverId, from, cancellationToken));
            rows.RemoveAll(r => !stored.Add((r.EventTime, r.SourceId, r.Message)));
        }

        var written = rows.Count == 0
            ? 0
            : await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
                into, _postgres, _logger, serverId, storageName, rows, "instance event(s)", "the Azure Activity Log", cancellationToken));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs, ReadGapNote = CollectorWatchRules.PartReadNote(note) };
    }

    /// <summary>When <paramref name="collector"/> last finished for this server. The Google twin reads it too.</summary>
    internal static async Task<DateTime?> GetLastSuccessAsync(NpgsqlDataSource postgres, ICollectorSchemaInfo collector, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT MAX(collection_time) FROM collect.collection_log WHERE server_id = $1 AND collector_name = $2 AND status = 'SUCCESS'", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(collector.Name);
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime last ? DateTime.SpecifyKind(last, DateTimeKind.Utc) : null;
    }

    /// <summary>How far back a read asks when the log holds no run that worked: as far as a catching-up run for a server with a stored event, since its
    /// runs stopped longer ago than the log goes (#13524), and null, one day, for a new server. The Google twin reads it too.</summary>
    internal static async Task<TimeSpan?> GetFirstLookbackAsync(
        NpgsqlDataSource postgres, ICollectorSchemaInfo collector, int serverId, DateTime? lastRun, CancellationToken cancellationToken)
    {
        if (lastRun is not null)
        {
            return null;
        }

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 FROM collect.{collector.TargetTable} WHERE server_id = $1)", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is true ? CollectorWatchRules.MaxCatchup(collector.Name, azureSqlDatabase: false) : null;
    }

    internal static List<PgInstanceEventsCollector.Row> Parse(string json, string sourceId, bool isHorizonDb = false)
        => FinishedActionsOf(json).ConvertAll(finished =>
        {
            var action = WithoutPrefix(finished.Operation, isHorizonDb ? HorizonDbProviderPrefix : ProviderPrefix);
            var (kind, message) = isHorizonDb ? DescribeHorizonDb(action, finished.Failed) : Describe(action, finished.Failed, finished.Resource);
            return new PgInstanceEventsCollector.Row(
                finished.At, isHorizonDb ? HorizonDbSourceType : SourceType, sourceId, kind, action, message);
        });

    internal sealed record FinishedAction(DateTime At, string Operation, bool Failed, string Resource);

    /// <summary>The finished administrative actions of one answer. An event without one of the asked fields is left out.
    /// A malformed answer throws without quoting it.</summary>
    internal static List<FinishedAction> FinishedActionsOf(string json)
    {
        var actions = new List<FinishedAction>();
        try
        {
            using var document = JsonDocument.Parse(json);
            foreach (var item in document.RootElement.GetProperty("value").EnumerateArray())
            {
                if (ValueOf(item, "category") is not { } category || ValueOf(item, "operationName") is not { } operation
                    || ValueOf(item, "status") is not { } status || TextOf(item, "resourceId") is not { } resource
                    || !DateTime.TryParse(TextOf(item, "eventTimestamp"), CultureInfo.InvariantCulture,
                        DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var at))
                {
                    continue;
                }

                var failed = Same(status, "Failed");
                if (!Same(category, "Administrative") || !(failed || Same(status, "Succeeded"))
                    || operation.EndsWith("/read", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                actions.Add(new FinishedAction(ToMicroseconds(at), operation, failed, resource));
            }
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or KeyNotFoundException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException("Azure sent an answer that is not an activity log list. The next run retries.");
        }

        return actions;
    }

    /// <summary>Azure sends seven decimals and PostgreSQL keeps six, so an uncut time never equals its stored row.</summary>
    private static DateTime ToMicroseconds(DateTime at) => new(at.Ticks - at.Ticks % TimeSpan.TicksPerMicrosecond, DateTimeKind.Utc);

    private static (string Kind, string Message) Describe(string action, bool failed, string resource)
    {
        if (Same(action, "flexibleServers/restart/action"))
        {
            return failed ? ("other", "The restart failed.") : ("restart", "The server was restarted.");
        }

        if (Same(action, "flexibleServers/configurations/write"))
        {
            var setting = SettingOf(resource) is { } name ? "The setting " + name : "A setting";
            return failed ? ("other", setting + " could not be changed.") : ("parameter_change", setting + " was changed.");
        }

        if (Same(action, "flexibleServers/write"))
        {
            return ("other", failed
                ? "Creating or changing the server failed."
                : "The server was created or changed: size, storage or another property.");
        }

        var recorded = "Azure recorded " + WithoutPrefix(action, ServerPrefix);
        return ("other", recorded + (failed ? ", which failed." : "."));
    }

    private static (string Kind, string Message) DescribeHorizonDb(string action, bool failed)
    {
        if (Same(action, "clusters/pools/restart/action"))
        {
            return failed ? ("other", "The restart failed.") : ("restart", "The cluster was restarted.");
        }

        if (Same(action, "clusters/pools/write"))
        {
            return ("other", failed
                ? "Changing the cluster's compute, parameter group or another property failed."
                : "The cluster's compute, parameter group or another property was changed.");
        }

        if (Same(action, "clusters/write"))
        {
            return ("other", failed ? "Creating or changing the cluster failed." : "The cluster was created or changed.");
        }

        return ("other", "Azure recorded " + WithoutPrefix(action, ClusterPrefix) + (failed ? ", which failed." : "."));
    }

    private static string? SettingOf(string resource)
    {
        var at = resource.LastIndexOf(ConfigurationsSegment, StringComparison.OrdinalIgnoreCase);
        var name = at < 0 ? string.Empty : resource[(at + ConfigurationsSegment.Length)..];
        /* Azure logs the name as it was asked for, so a refused request can carry any text here. */
        return name.Length is > 0 and <= MaxSettingNameChars && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '_' or '.') ? name : null;
    }

    private static bool Same(string left, string right) => string.Equals(left, right, StringComparison.OrdinalIgnoreCase);

    private static string WithoutPrefix(string text, string prefix)
        => text.StartsWith(prefix, StringComparison.OrdinalIgnoreCase) ? text[prefix.Length..] : text;

    private static string? ValueOf(JsonElement item, string property)
        => item.TryGetProperty(property, out var holder) && holder.ValueKind == JsonValueKind.Object ? TextOf(holder, "value") : null;

    private static string? TextOf(JsonElement item, string property)
        => item.TryGetProperty(property, out var text) && text.ValueKind == JsonValueKind.String && text.GetString() is { Length: > 0 } found ? found : null;
}
