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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Row = PerformanceMonitor.Collectors.PgInstanceClusterCollector.Row;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The instances, roles and maintenance of a Cloud SQL or AlloyDB server, from Google's instance lists into
/// <c>collect.pg_instance_cluster</c> (#13239), or <c>collect.instance_cloud_state</c> for a SQL Server. Each run stores a whole snapshot.
/// </summary>
internal sealed partial class GoogleInstancesIngestor
{
    internal const string ScheduledAction = "scheduled-maintenance";
    internal const string VersionAction = "maintenance-version";

    /* An instance also holds addresses, certificates and a service account, so only these fields are asked for. */
    private const string CloudSqlFields = "nextPageToken,warnings(code),items(name,state,masterInstanceName,maintenanceVersion,availableMaintenanceVersions,"
        + "scheduledMaintenance,settings(tier,availabilityType,dataDiskType))";

    private const string AlloyDbFields = "nextPageToken,unreachable,instances(name,state,instanceType,availabilityType,machineConfig,readPoolConfig)";

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<Task<ITokenAccess>> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public GoogleInstancesIngestor(NpgsqlDataSource postgres, HttpClient http, Func<Task<ITokenAccess>> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string? resourceName, bool isAlloyDb, CancellationToken cancellationToken,
        CollectorDefinitionBase<PgInstanceClusterCollector.Row>? into = null)
    {
        into ??= PgInstanceClusterCollector.Instance;
        if (GoogleCloudClient.Recheck(resourceName, isAlloyDb) is { } refusal)
        {
            throw new GoogleCloudPreconditionException(refusal);
        }

        var name = GoogleResourceSettings.Parse(GoogleResourceSettings.Normalize(resourceName))!;
        var client = new GoogleCloudClient(_http, _credential, GoogleCloudClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);
        var now = UtcNow();

        List<Row> rows;
        if (isAlloyDb)
        {
            var cluster = $"{GoogleCloudClient.AlloyDbHost}/v1/projects/{Uri.EscapeDataString(name.Project)}/locations/{Uri.EscapeDataString(name.Location!)}"
                + $"/clusters/{Uri.EscapeDataString(name.Cluster!)}";
            var instances = await PagesAsync(client, token, cluster + "/instances?pageSize=100&fields=" + AlloyDbFields, "AlloyDB's instance list",
                GoogleOperationsIngestor.AlloyDbRole, cancellationToken);
            var schedule = await PagesAsync(client, token, cluster + "?fields=maintenanceSchedule", "AlloyDB's cluster read",
                GoogleOperationsIngestor.AlloyDbRole, cancellationToken);
            rows = AlloyDbRows(instances, schedule[0], name, now);
        }
        else
        {
            var url = $"{GoogleCloudClient.CloudSqlHost}/v1/projects/{Uri.EscapeDataString(name.Project)}/instances?maxResults=500&fields=" + CloudSqlFields;
            rows = CloudSqlRows(
                await PagesAsync(client, token, url, "Cloud SQL's instance list", GoogleOperationsIngestor.CloudSqlRole, cancellationToken), name, now);
        }

        var store = new RdsStorePhase(null);
        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            into, _postgres, _logger, serverId, storageName, rows, "cluster row(s)", "the Google Cloud instance list", cancellationToken));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>Every page or a fault: a snapshot from half a list would show instances as gone.</summary>
    private static async Task<IReadOnlyList<string>> PagesAsync(
        GoogleCloudClient client, string token, string url, string service, string role, CancellationToken cancellationToken)
    {
        var (pages, note) = await client.GetPagesAsync(token, url, service, role, cancellationToken);
        if (note is not null)
        {
            throw new InvalidOperationException(note);
        }

        return pages.Any(page => Parsed(page, IsPartial))
            ? throw new InvalidOperationException($"{service} left out a region that Google could not reach. Nothing was stored, and the next run retries.")
            : pages;
    }

    /// <summary>Google answers 200 without the instances of a region that it cannot reach. Cloud SQL says so in <c>warnings</c>, AlloyDB in <c>unreachable</c>.</summary>
    private static bool IsPartial(JsonElement root) =>
        (root.TryGetProperty("unreachable", out var places) && places.GetArrayLength() > 0)
        || (root.TryGetProperty("warnings", out var warnings)
            && warnings.EnumerateArray().Any(w => w.TryGetProperty("code", out var code) && code.GetString() == "REGION_UNREACHABLE"));

    private sealed record SqlInstance(
        string Name, string? Master, Row Member, DateTime? Start, DateTime? MovableUntil, string? Running, string? Newest);

    /// <summary>The monitored instance's primary and every replica under it, then their maintenance.</summary>
    internal static List<Row> CloudSqlRows(IReadOnlyList<string> pages, GoogleResourceName name, DateTime now)
    {
        var listed = pages.SelectMany(page => Read(page, "items", item => SqlInstanceOf(item, name.Project, now)))
            .GroupBy(i => i.Name, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.First(), StringComparer.Ordinal);
        if (!listed.ContainsKey(name.Instance))
        {
            throw Absent($"The project has no Cloud SQL instance named {name.Instance}.");
        }

        string RootOf(string instance)
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            while (seen.Add(instance) && listed[instance].Master is { } master && listed.ContainsKey(master))
            {
                instance = master;
            }

            return instance;
        }

        var root = RootOf(name.Instance);
        var members = listed.Values.Where(i => RootOf(i.Name) == root).OrderBy(i => i.Name, StringComparer.Ordinal).ToList();
        var rows = members.Select(i => i.Member).ToList();
        foreach (var member in members)
        {
            if (member.Start is { } start)
            {
                rows.Add(Maintenance(member.Name, ScheduledAction, start, "Google scheduled maintenance for this instance."
                    + (member.MovableUntil is { } until ? $" It can be moved until {until.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)} UTC." : "")));
            }

            if (member.Newest is { } newest && (member.Running is not { } running || string.CompareOrdinal(Sortable(newest), Sortable(running)) > 0))
            {
                rows.Add(Maintenance(member.Name, VersionAction, null, $"Maintenance version {newest} is available."
                    + (member.Running is null ? "" : $" The instance runs {member.Running}.")));
            }
        }

        return rows;
    }

    private static SqlInstance? SqlInstanceOf(JsonElement item, string project, DateTime now)
    {
        if (TextOf(item, "name") is not { } name)
        {
            return null;
        }

        /* A primary in another project keeps its project prefix, so it matches no listed instance. */
        var master = TextOf(item, "masterInstanceName");
        var own = project + ":";
        master = master is not null && master.StartsWith(own, StringComparison.Ordinal) ? master[own.Length..] : master;

        var settings = ObjectOf(item, "settings");
        var scheduled = ObjectOf(item, "scheduledMaintenance");
        var versions = item.TryGetProperty("availableMaintenanceVersions", out var list) && list.ValueKind == JsonValueKind.Array
            ? list.EnumerateArray().Where(v => v.ValueKind == JsonValueKind.String).Select(v => v.GetString()!)
            : [];
        return new SqlInstance(
            name, master,
            new Row(PgInstanceClusterCollector.MemberKind, name, master is null ? "instance" : "replica", null, now, null, null, null, null, null,
                InstanceClass: TextOf(settings, "tier"), StorageType: TextOf(settings, "dataDiskType"),
                State: TextOf(item, "state"), Availability: TextOf(settings, "availabilityType")),
            TimeOf(scheduled, "startTime"),
            scheduled.ValueKind == JsonValueKind.Object && scheduled.TryGetProperty("canReschedule", out var can) && can.ValueKind == JsonValueKind.True
                ? TimeOf(scheduled, "scheduleDeadlineTime") : null,
            TextOf(item, "maintenanceVersion"), versions.MaxBy(Sortable, StringComparer.Ordinal));
    }

    /// <summary>The instances of the cluster, then the cluster's scheduled maintenance.</summary>
    internal static List<Row> AlloyDbRows(IReadOnlyList<string> pages, string clusterAnswer, GoogleResourceName name, DateTime now)
    {
        var rows = pages.SelectMany(page => Read(page, "instances", item => AlloyDbMember(item, now))).OrderBy(r => r.ItemId, StringComparer.Ordinal).ToList();
        if (!rows.Any(r => r.ItemId == name.Instance))
        {
            throw Absent($"The cluster has no AlloyDB instance named {name.Instance}.");
        }

        if (Parsed(clusterAnswer, root => TimeOf(ObjectOf(root, "maintenanceSchedule"), "startTime")) is { } start)
        {
            rows.Add(Maintenance(name.Cluster!, ScheduledAction, start, "Google scheduled maintenance for this cluster."));
        }

        return rows;
    }

    private static Row? AlloyDbMember(JsonElement item, DateTime now)
    {
        if (TextOf(item, "name") is not { } path)
        {
            return null;
        }

        var machine = ObjectOf(item, "machineConfig");
        var size = TextOf(machine, "machineType") ?? (NumberOf(machine, "cpuCount") is { } cpus ? $"{cpus} vCPU" : null);
        if (size is not null && NumberOf(ObjectOf(item, "readPoolConfig"), "nodeCount") is { } nodes)
        {
            size += nodes == 1 ? ", 1 node" : $", {nodes} nodes";
        }

        var type = TextOf(item, "instanceType");
        return new Row(PgInstanceClusterCollector.MemberKind, path[(path.LastIndexOf('/') + 1)..],
            type switch { "PRIMARY" => "writer", "READ_POOL" => "reader", "SECONDARY" => "replica", _ => type?.ToLowerInvariant() },
            null, now, null, null, null, null, null,
            InstanceClass: size, State: TextOf(item, "state"), Availability: TextOf(item, "availabilityType"));
    }

    private static Row Maintenance(string item, string action, DateTime? applies, string description)
        => new(PgInstanceClusterCollector.MaintenanceKind, item, null, null, null, action, description, applies, null, null);

    private static GoogleCloudPreconditionException Absent(string fact)
        => new(fact + " Check the Google resource name on the server's settings.");

    /// <summary>An empty list has no array.</summary>
    private static List<T> Read<T>(string json, string list, Func<JsonElement, T?> read) where T : class => Parsed(json, root =>
        root.TryGetProperty(list, out var items) ? items.EnumerateArray().Select(read).OfType<T>().ToList() : []);

    private static List<Row> Read(string json, string list, Func<JsonElement, Row?> read) => Parsed(json, root =>
        root.TryGetProperty(list, out var items) ? items.EnumerateArray().Select(read).OfType<Row>().ToList() : []);

    /// <summary>A malformed answer throws without quoting it.</summary>
    private static T Parsed<T>(string json, Func<JsonElement, T> read)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            return read(document.RootElement);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException("Google sent an answer that is not an instance list. The next run retries.");
        }
    }

    /// <summary>A version text whose numbers compare as numbers: 17_9 sorts before 17_12.</summary>
    private static string Sortable(string version) => Digits().Replace(version, m => m.Value.PadLeft(12, '0'));

    [GeneratedRegex("[0-9]+")]
    private static partial Regex Digits();

    private static JsonElement ObjectOf(JsonElement item, string property)
        => item.TryGetProperty(property, out var found) && found.ValueKind == JsonValueKind.Object ? found : default;

    private static int? NumberOf(JsonElement item, string property)
        => item.ValueKind == JsonValueKind.Object && item.TryGetProperty(property, out var number)
            && number.ValueKind == JsonValueKind.Number && number.TryGetInt32(out var value) ? value : null;

    private static DateTime? TimeOf(JsonElement item, string property)
        => DateTime.TryParse(TextOf(item, property), CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var at)
            ? at : null;

    private static string? TextOf(JsonElement item, string property)
        => item.ValueKind == JsonValueKind.Object && item.TryGetProperty(property, out var text) && text.ValueKind == JsonValueKind.String
            && text.GetString() is { Length: > 0 } found ? found : null;
}
