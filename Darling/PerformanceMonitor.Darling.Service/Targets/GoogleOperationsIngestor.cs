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
using Google.Apis.Auth.OAuth2;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Restarts, failovers, maintenance and changes of a Cloud SQL or AlloyDB instance, from Google's operations list into
/// <c>collect.pg_instance_events</c> (#13213), or <c>collect.instance_cloud_events</c> for a SQL Server. A crash is not an operation, so it is not in the list.
/// </summary>
internal sealed class GoogleOperationsIngestor
{
    internal const string CloudSqlSourceType = "cloudsql-instance";
    internal const string AlloyDbSourceType = "alloydb-instance";
    internal const string AlloyDbClusterSourceType = "alloydb-cluster";

    internal const string CloudSqlRole = "roles/cloudsql.viewer";
    internal const string AlloyDbRole = "roles/alloydb.viewer";

    /* `user` holds an email address, so it is never asked for. */
    private const string CloudSqlFields = "nextPageToken,items(name,operationType,status,insertTime,startTime,endTime,error/errors/code)";

    /* `response` holds addresses, and AlloyDB answers HTTP 400 when `error/code` is asked for. */
    private const string AlloyDbFields = "nextPageToken,operations(name,done,metadata)";

    private static readonly HashSet<string> Routine = new(StringComparer.OrdinalIgnoreCase)
    {
        "BACKUP_VOLUME", "BACKUP", "DELETE_BACKUP", "DELETE_VOLUME", "EXPORT",
        "CREATE_USER", "UPDATE_USER", "DELETE_USER", "CREATE_DATABASE", "DELETE_DATABASE",
    };

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<Task<ITokenAccess>> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public GoogleOperationsIngestor(NpgsqlDataSource postgres, HttpClient http, Func<Task<ITokenAccess>> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string? resourceName, bool isAlloyDb, CancellationToken cancellationToken,
        CollectorDefinitionBase<PgInstanceEventsCollector.Row>? into = null)
    {
        into ??= PgInstanceEventsCollector.Instance;
        if (GoogleCloudClient.Recheck(resourceName, isAlloyDb) is { } refusal)
        {
            throw new GoogleCloudPreconditionException(refusal);
        }

        var name = GoogleResourceSettings.Parse(GoogleResourceSettings.Normalize(resourceName))!;
        var client = new GoogleCloudClient(_http, _credential, GoogleCloudClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);

        var store = new RdsStorePhase(null);
        var now = UtcNow();
        var lastRun = await store.TimeAsync(() => AzureActivityLogIngestor.GetLastSuccessAsync(_postgres, into, serverId, cancellationToken));
        var start = RdsEventsReader.StartFor(
            lastRun, now, await store.TimeAsync(() => AzureActivityLogIngestor.GetFirstLookbackAsync(_postgres, into, serverId, lastRun, cancellationToken)));
        /* The request carries whole seconds, so the stored keys are read from the same second. */
        var from = new DateTime(start.Ticks - start.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);

        var (pages, note) = isAlloyDb
            ? await client.GetPagesAsync(token, AlloyDbUrl(name, from), "AlloyDB's operations list", AlloyDbRole, cancellationToken)
            : await client.GetPagesAsync(token, CloudSqlUrl(name), "Cloud SQL's operations list", CloudSqlRole, cancellationToken);

        var operations = pages.SelectMany(page => isAlloyDb ? ParseAlloyDb(page, name) : ParseCloudSql(page, name)).ToList();
        if (!isAlloyDb && operations.Any(o => o.Asked < from))
        {
            /* The list is newest first and takes no time filter, so an older operation proves that the whole window was read. */
            note = null;
        }

        /* The stored keys start at `from`, so an older row would be stored again on every run. */
        var rows = operations.Where(o => o.Row is { } kept && kept.EventTime >= from).Select(o => o.Row!.Value).ToList();
        if (rows.Count > 0)
        {
            var stored = await store.TimeAsync(() => RdsInstanceEventsIngestor.GetStoredKeysAsync(_postgres, into, serverId, from, cancellationToken));
            rows.RemoveAll(r => !stored.Add((r.EventTime, r.SourceId, r.Message)));
        }

        var written = rows.Count == 0
            ? 0
            : await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
                into, _postgres, _logger, serverId, storageName, rows, "instance event(s)", "the Google Cloud operations list", cancellationToken));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs, ReadGapNote = CollectorWatchRules.PartReadNote(note) };
    }

    private static string CloudSqlUrl(GoogleResourceName name)
        => $"{GoogleCloudClient.CloudSqlHost}/v1/projects/{Uri.EscapeDataString(name.Project)}/operations?instance={Uri.EscapeDataString(name.Instance)}"
            + "&maxResults=100&fields=" + CloudSqlFields;

    private static string AlloyDbUrl(GoogleResourceName name, DateTime from)
        => $"{GoogleCloudClient.AlloyDbHost}/v1/projects/{Uri.EscapeDataString(name.Project)}/locations/{Uri.EscapeDataString(name.Location!)}/operations"
            + "?pageSize=100&fields=" + AlloyDbFields
            + "&filter=" + Uri.EscapeDataString($"metadata.createTime>\"{GoogleCloudClient.Iso(from)}\"");

    /// <summary>One listed operation: when it was asked for, and its row, or null when it is not kept.</summary>
    internal readonly record struct Operation(DateTime? Asked, PgInstanceEventsCollector.Row? Row);

    internal static List<Operation> ParseCloudSql(string json, GoogleResourceName name) => Read(json, "items", item =>
    {
        var asked = TimeOf(item, "insertTime");
        if (TextOf(item, "operationType") is not { } type || Routine.Contains(type) || !Same(TextOf(item, "status"), "DONE")
            || TimeOf(item, "endTime") is not { } ended)
        {
            return new Operation(asked, null);
        }

        var failed = item.TryGetProperty("error", out var error) && error.ValueKind == JsonValueKind.Object;
        var (kind, message) = type.ToUpperInvariant() switch
        {
            "RESTART" => ("restart", failed ? "The restart failed" : "The instance was restarted"),
            "FAILOVER" => ("failover", failed ? "The failover failed" : "The instance failed over"),
            "MAINTENANCE" or "SELF_SERVICE_MAINTENANCE" => ("maintenance", failed ? "The maintenance failed" : "Maintenance was done on the instance"),
            "UPDATE" => ("other", failed
                ? "Changing the instance's settings failed"
                : "The instance's settings were changed: flags, size or another property"),
            _ => ("other", $"Google recorded {type}" + (failed ? ", which failed" : "")),
        };
        return new Operation(asked, new PgInstanceEventsCollector.Row(
            ended, CloudSqlSourceType, name.Instance, failed ? "other" : kind, type, message + Span(TimeOf(item, "startTime") ?? asked, ended)));
    });

    /// <summary>The finished operations on this instance or its cluster. The list covers the whole region. It does not say whether an
    /// operation succeeded, so the messages say that it ended.</summary>
    internal static List<Operation> ParseAlloyDb(string json, GoogleResourceName name)
    {
        var cluster = $"/locations/{name.Location}/clusters/{name.Cluster}";
        return Read(json, "operations", item =>
        {
            if (!item.TryGetProperty("metadata", out var metadata) || metadata.ValueKind != JsonValueKind.Object)
            {
                return default;
            }

            var asked = TimeOf(metadata, "createTime");
            var target = TextOf(metadata, "target") ?? string.Empty;
            var ofInstance = target.EndsWith($"{cluster}/instances/{name.Instance}", StringComparison.Ordinal);
            if (!(ofInstance || target.EndsWith(cluster, StringComparison.Ordinal))
                || !item.TryGetProperty("done", out var done) || done.ValueKind != JsonValueKind.True
                || TextOf(metadata, "verb") is not { } verb || TimeOf(metadata, "endTime") is not { } ended)
            {
                return new Operation(asked, null);
            }

            var what = ofInstance ? "instance" : "cluster";
            var cancelled = metadata.TryGetProperty("requestedCancellation", out var cancel) && cancel.ValueKind == JsonValueKind.True;
            var (kind, message) = verb.ToLowerInvariant() switch
            {
                _ when cancelled => ("other", $"A cancellation was asked for the {verb} of the {what}"),
                "restart" => ("restart", $"A restart of the {what} ended"),
                "failover" => ("failover", $"A failover of the {what} ended"),
                "update" => ("other", $"An update of the {what} ended: flags, size or another property"),
                _ => ("other", $"Google recorded {verb} on the {what}"),
            };
            return new Operation(asked, new PgInstanceEventsCollector.Row(
                ended, ofInstance ? AlloyDbSourceType : AlloyDbClusterSourceType, ofInstance ? name.Instance : name.Cluster!, kind, verb, message + Span(asked, ended)));
        });
    }

    /// <summary>An empty list has no array. A malformed answer throws without quoting it.</summary>
    private static List<Operation> Read(string json, string list, Func<JsonElement, Operation> read)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            return document.RootElement.TryGetProperty(list, out var items) ? items.EnumerateArray().Select(read).ToList() : [];
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException("Google sent an answer that is not an operations list. The next run retries.");
        }
    }

    private static string Span(DateTime? started, DateTime ended)
    {
        var end = ended.ToString("HH:mm:ss", CultureInfo.InvariantCulture);
        return started is not { } start
            ? $" ({end} UTC)."
            : $" ({start.ToString(start.Date == ended.Date ? "HH:mm:ss" : "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)} to {end} UTC).";
    }

    /// <summary>AlloyDB sends nine decimals and PostgreSQL keeps six, so an uncut time never equals its stored row.</summary>
    private static DateTime? TimeOf(JsonElement item, string property)
        => DateTime.TryParse(TextOf(item, property), CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var at)
            ? new DateTime(at.Ticks - at.Ticks % TimeSpan.TicksPerMicrosecond, DateTimeKind.Utc)
            : null;

    private static bool Same(string? left, string right) => string.Equals(left, right, StringComparison.OrdinalIgnoreCase);

    private static string? TextOf(JsonElement item, string property)
        => item.TryGetProperty(property, out var text) && text.ValueKind == JsonValueKind.String && text.GetString() is { Length: > 0 } found ? found : null;
}
