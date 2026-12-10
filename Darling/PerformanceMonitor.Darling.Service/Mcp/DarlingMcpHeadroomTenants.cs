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
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10528: the tenants section of <c>get_headroom_projection</c>, "add N databases like the ones I have". The store read is
/// <see cref="DarlingPerfCastTenantReader"/> under its own deadline, and the pure <see cref="TenantGrowthEngine"/> picks the tenant (the
/// median database by CPU, or the template), the busiest tenth's for the band's upper edge, the share of server CPU tied to databases and
/// the per-server check. The tool applies its CPU multipliers through <see cref="CpuHeadroomEngine"/> and its storage additions through
/// <see cref="StorageHeadroomProjection"/>. A read that does not finish leaves every other section at today's queries.
/// </summary>
internal static class DarlingMcpHeadroomTenants
{
    /// <summary>The tenant read's own deadline in seconds.</summary>
    internal const int ReadSeconds = 15;

    /// <summary>The most database names each storage list in the section names. Every count is kept.</summary>
    internal const int NamesShown = 10;

    /// <summary>#10539: the most the tenants section takes, in bytes. A schema's name is up to 257 characters (database.schema), so past
    /// it each name list names one fewer, down to none, every count kept, then the storage sentence, which names units, is left out,
    /// then the long names the section repeats are cut (#10942), and names_note says so.</summary>
    internal const int SectionBytes = 6144;

    internal const string StateOk = "ok";
    internal const string StateNotCollected = "not_collected";
    internal const string StateEmpty = "empty";
    internal const string StateFailed = "failed";
    internal const string StateInvalid = "invalid";

    /// <summary>#10539, #10975: the workload group unit whose window holds only resource_governor_stats runs that failed.</summary>
    internal const string StateUnavailable = "unavailable";

    /// <summary>The one sentence on IO in the database and schema units' section. It says only why IO is not projected, never what the
    /// tenants move, so it holds whether CPU and storage take the tenants or not (#11064): the cpu and storage nodes say that.</summary>
    internal const string IoSentence = "IO is not projected per tenant: the file IO collected per database file is not tied to a growth line yet.";

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    /// <summary>The tenant read and engine for one server. <see cref="Status"/> is ok with <see cref="Result"/>, else not_collected (a
    /// PostgreSQL target), empty (the read found no tenant database), unavailable (the workload group unit's window holds only
    /// resource_governor_stats runs that failed) or failed (the read threw or passed its deadline) with
    /// <see cref="Note"/> saying why the tenants were not applied, or invalid with <see cref="Refusal"/> set, the answer instead (a
    /// template that matches no tenant database, on a server that has one).</summary>
    internal sealed record TenantAnswer(string Status, TenantGrowthResult? Result, PerfCastTenantRead? Read, string? Note, string? Refusal)
    {
        /// <summary>#10539: the unit the tenants are.</summary>
        public TenantUnitKind Unit { get; init; } = TenantUnitKind.Database;

        /// <summary>#10539: the schema read behind a schema unit's answer, null for the database unit.</summary>
        public PerfCastSchemaRead? SchemaRead { get; init; }

        /// <summary>#10539: the workload group read behind a workload group unit's answer, null for the other units.</summary>
        public PerfCastWorkloadGroupRead? GroupRead { get; init; }
    }

    /// <summary>#10539: why the workload group unit carries no storage section. It names only storage, so it holds whether CPU is
    /// offered or not (#11052): the cpu node says what the tenants do to CPU.</summary>
    internal const string GroupStorageSentence = "Workload groups hold no storage, so storage is unchanged.";

    /// <summary>#10539: the workload group unit's one sentence on IO. It says only why IO is not projected, so it holds whether CPU is
    /// offered or not (#11064): the cpu node says what the tenants do to CPU.</summary>
    internal const string GroupIoSentence = "IO is not projected per tenant: no IO is collected per workload group.";

    /// <summary>#10539: what the tenants are asked as. <paramref name="Include"/> and <paramref name="Exclude"/> are names or LIKE
    /// patterns, null when not asked. <paramref name="DatabaseName"/> is the tool's database_name, which for the schema unit limits the
    /// tenant schemas to that database and hosts their storage.</summary>
    internal sealed record TenantAsk(TenantUnitKind Unit, IReadOnlyList<string>? Include, IReadOnlyList<string>? Exclude, string? DatabaseName)
    {
        /// <summary>The #10528 ask: databases, no lists.</summary>
        internal static readonly TenantAsk Databases = new(TenantUnitKind.Database, null, null, null);
    }

    /// <summary>The unit's noun in the section's sentences.</summary>
    internal static string Noun(TenantUnitKind unit) => unit switch
    {
        TenantUnitKind.Schema => "schema",
        TenantUnitKind.WorkloadGroup => "workload group",
        _ => "database",
    };

    /// <summary>The CPU projection's load label for the unit: the CPU tied to databases, schemas or workload groups.</summary>
    internal static CpuLoadLabel LoadLabelFor(TenantUnitKind unit) => unit switch
    {
        TenantUnitKind.Schema => CpuLoadLabel.SchemaCpu,
        TenantUnitKind.WorkloadGroup => CpuLoadLabel.WorkloadGroupCpu,
        _ => CpuLoadLabel.DatabaseCpu,
    };

    /// <summary>
    /// Reads the server's databases' hourly CPU and sizes (or, for the schema unit, its schemas' module CPU and index sizes and the
    /// statement CPU the placement floor divides by) over the lookback ending at <paramref name="windowEnd"/> and runs the engine with
    /// the server's hourly CPU and CPU counts from <paramref name="cpuRead"/>. A PostgreSQL target is not_collected and nothing is read. A
    /// read past <paramref name="deadline"/>, or one that fails, is unavailable with a note. A caller's cancel propagates.
    /// </summary>
    internal static async Task<TenantAnswer> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, HeadroomCpuRead cpuRead, DateTime windowEnd, int lookbackDays,
        int tenantsToAdd, string? template, TenantAsk ask, TimeSpan deadline, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(ask);
        var unit = ask.Unit;
        int seconds = Math.Max(1, (int)Math.Ceiling(deadline.TotalSeconds));
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        linked.CancelAfter(deadline);
        try
        {
            /* #11067: every store read here is waited for only until the deadline, even on an open the store has not answered. */
            var engineKind = await StoreReadDeadline.WithinAsync<string?>(async t =>
            {
                await using var command = postgres.CreateCommand(DarlingSqlLimitsReader.EngineKindSql);
                command.CommandTimeout = seconds;
                command.Parameters.AddWithValue(serverId);
                var value = await command.ExecuteScalarAsync(t);
                return value is null or DBNull ? null : (string)value;
            }, linked.Token);

            if (MonitoredEngineKind.IsPostgres(engineKind))
            {
                string collects = unit switch
                {
                    TenantUnitKind.Schema => "module CPU or index sizes",
                    TenantUnitKind.WorkloadGroup => "Resource Governor workload group CPU",
                    _ => "database CPU or file sizes",
                };
                return new(StateNotCollected, null, null, EngineGapNote(serverName, MonitoredEngineKind.DescribeEngineKind(engineKind), collects, tenantsToAdd), null) { Unit = unit };
            }

            if (unit == TenantUnitKind.WorkloadGroup
                && (await StoreReadDeadline.WithinAsync(t => DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, t), linked.Token)).EngineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition)
            {
                // #10539: the resource_governor_stats collector does not run on an Azure SQL Database (AppliesTo), which has no user groups.
                return new(StateNotCollected, null, null, AzureGroupNote(serverName, tenantsToAdd), null) { Unit = unit };
            }

            var asOf = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
            var lookback = TimeSpan.FromDays(lookbackDays);
            /* #11016: the window the engine divides each edge hour's CPU by is the one the reads count it over, each end cut to the
               microsecond on its own as the SQL and the workload group reader cut it. */
            var cutStart = PerfCastRawCpu.ToMicrosecond(asOf - lookback);
            var cutEnd = PerfCastRawCpu.ToMicrosecond(asOf);
            var templateName = string.IsNullOrWhiteSpace(template) ? null : template.Trim();
            PerfCastTenantRead? read = null;
            PerfCastSchemaRead? schemaRead = null;
            PerfCastWorkloadGroupRead? groupRead = null;
            TenantGrowthRequest request;
            if (unit == TenantUnitKind.WorkloadGroup)
            {
                /* #10539: a group's load is its own Resource Governor CPU. internal and default count toward the CPU tied to workload groups,
                   and default is a tenant only when a tenant_include entry is exactly default. Groups hold no storage, so no size read. */
                groupRead = await StoreReadDeadline.WithinAsync(t => DarlingPerfCastWorkloadGroupReader.ReadAsync(postgres, serverId, lookback, asOf, deadline, t), linked.Token);
                if (groupRead.OnlyPermissionFailures)
                {
                    // The collector ran and was denied, so the gap is a missing grant, not a collector that has not run.
                    return new(StateUnavailable, null, null, GroupPermissionNote(serverName, groupRead.RunsInWindow, tenantsToAdd), null) { Unit = unit, GroupRead = groupRead };
                }

                if (groupRead.OnlyFailedRuns)
                {
                    /* #10975: the collector ran and every run failed, some or all not on permissions, so the gap is its failures, named as
                       the runs logged them, not a collector that has not run or a missing grant. */
                    string logged = string.Join(", ", groupRead.FailedStatuses.Select(s => string.Create(Inv, $"{(s.Status.Length == 0 ? "no status" : s.Status)} ({s.Runs})")));
                    return new(StateUnavailable, null, null, GroupFailedRunsNote(serverName, groupRead.RunsInWindow, logged, tenantsToAdd), null) { Unit = unit, GroupRead = groupRead };
                }

                bool defaultIsTenant = ask.Include?.Any(n => string.Equals(n.Trim(), DarlingPerfCastWorkloadGroupReader.DefaultGroup, StringComparison.OrdinalIgnoreCase)) == true;
                request = new TenantGrowthRequest(groupRead.ToEngineInputs(defaultIsTenant), cpuRead.CpuHours, cpuRead.CpuCounts, asOf, tenantsToAdd, templateName, null,
                    WindowStartUtc: cutStart, WindowEndUtc: cutEnd)
                {
                    Unit = TenantUnitKind.WorkloadGroup,
                    Include = ask.Include,
                    Exclude = ask.Exclude,
                    CollectorRunsInWindow = groupRead.RunsInWindow,
                };
            }
            else if (unit == TenantUnitKind.Schema)
            {
                /* #10539: the schema unit's load is the module CPU procedure stats place in each schema, and the statement CPU the tenant
                   reader reads is only the placement floor's denominator. Sizes come from index_object_stats, so no size inventory. */
                schemaRead = await StoreReadDeadline.WithinAsync(t => DarlingPerfCastSchemaReader.ReadAsync(postgres, serverId, lookback, asOf, deadline, t), linked.Token);
                var (units, statement) = schemaRead.ToEngineInputs();
                request = new TenantGrowthRequest(units, cpuRead.CpuHours, cpuRead.CpuCounts, asOf, tenantsToAdd, templateName, null,
                    WindowStartUtc: cutStart, WindowEndUtc: cutEnd)
                {
                    Unit = TenantUnitKind.Schema,
                    StatementCpuHours = statement,
                    HostDatabaseName = string.IsNullOrWhiteSpace(ask.DatabaseName) ? null : ask.DatabaseName.Trim(),
                    ObservedHostDatabaseNames = schemaRead.ObservedDatabases,
                    NewestIndexRunUtc = schemaRead.NewestIndexRunUtc,
                    Include = ask.Include,
                    Exclude = ask.Exclude,
                };
            }
            else
            {
                read = await StoreReadDeadline.WithinAsync(t => DarlingPerfCastTenantReader.ReadAsync(postgres, serverId, lookback, asOf, deadline, t), linked.Token);
                // #10893: the window the database CPU read takes, (as_of minus the lookback, as_of], so a partial edge hour's CPU is put in
                // percent of its part inside the window.
                request = new TenantGrowthRequest(
                    Inputs(read), cpuRead.CpuHours, cpuRead.CpuCounts, asOf, tenantsToAdd, templateName, read.SizeInventory,
                    WindowStartUtc: cutStart, WindowEndUtc: cutEnd)
                {
                    Include = ask.Include,
                    Exclude = ask.Exclude,
                };
            }

            var result = TenantGrowthEngine.Project(request);
            if (unit == TenantUnitKind.WorkloadGroup && result.RefusalReason is not null && !result.ListMismatch && !result.TemplateMismatch
                && TenantGrowthEngine.GroupNoteNamesEdition(request))
            {
                /* #11073: the edition only words the note of a server whose groups are internal and default alone, so it is read only for
                   that answer, not for a window with no group row, and the engine, which reads nothing, runs again with it. */
                var edition = await ReadEditionOrNoneAsync(postgres, serverId, asOf, seconds, logger, linked.Token, cancellationToken);
                result = TenantGrowthEngine.Project(request with
                {
                    EngineEdition = edition?.EngineEdition,
                    SqlMajorVersion = edition?.MajorVersion,
                    EditionReadFailed = edition is null,
                });
            }

            if (result.RefusalReason is { } reason)
            {
                /* #11073: the template refusal's reason names the template, so the opening does not name it again. */
                /* Only the request's own faults are refused: a template that matches no tenant unit, or an include or exclude list that leaves
                   out every unit or the template. A server with no tenant unit is empty, template or lists or not. */
                if (result.ListMismatch)
                {
                    string param = result.ListMismatchParameter ?? TenantGrowthEngine.IncludeParameter;
                    return new(StateInvalid, null, read, null, McpHelpers.Refusal(param, $"Invalid {param} value. {reason}")) { Unit = unit, SchemaRead = schemaRead, GroupRead = groupRead };
                }
                return result.TemplateMismatch && templateName is not null
                    ? new(StateInvalid, null, read, null, McpHelpers.Refusal("tenant_template", $"Invalid tenant_template value. {reason}")) { Unit = unit, SchemaRead = schemaRead, GroupRead = groupRead }
                    : new(StateEmpty, null, read, $"{EveryAtToday(tenantsToAdd)}{ReasonJoin(reason)}{NewestIndexRunNote(schemaRead)}", null) { Unit = unit, SchemaRead = schemaRead, GroupRead = groupRead };
            }

            return new(StateOk, result, read, null, null) { Unit = unit, SchemaRead = schemaRead, GroupRead = groupRead };
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the tenant read for server {ServerId} failed; the answer goes at today's queries.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(StateFailed, null, null, ReadFailedNote(tenantsToAdd, timedOut, seconds, ex.GetType().Name), null) { Unit = unit };
        }
    }

    /// <summary>#11073: a fault the edition read throws in place of reading the store, for a test. Null outside a test.</summary>
    internal static readonly AsyncLocal<Exception?> EditionReadFaultForTests = new();

    /// <summary>#11073: each edition read this flow makes adds 1 to the box, for a test. Null outside a test.</summary>
    internal static readonly AsyncLocal<StrongBox<int>?> EditionReadsForTests = new();

    /// <summary>#11073: the server's engine edition and major version as of <paramref name="asOf"/> (each null when the store holds no
    /// edition row), or null when the read fails or passes its deadline. The edition only words one sentence of an empty answer, so its
    /// failure gives the sentence that says the edition could not be read, and the section stands. A caller's cancel propagates.</summary>
    private static async Task<(int? EngineEdition, int? MajorVersion)?> ReadEditionOrNoneAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOf, int seconds, ILogger? logger, CancellationToken token, CancellationToken caller)
    {
        try
        {
            if (EditionReadsForTests.Value is { } reads)
                Interlocked.Increment(ref reads.Value);
            if (EditionReadFaultForTests.Value is { } fault)
                throw fault;
            return await StoreReadDeadline.WithinAsync(t => DarlingSqlLimitsReader.ReadEditionAsync(postgres, serverId, asOf, seconds, t), token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !caller.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the edition read for server {ServerId} failed; the empty group note says the edition could not be read.", serverId);
            return null;
        }
    }

    /// <summary>#11054: "the tenant was not applied" for 1 tenant (tenants_to_add), else "the tenants were not applied".</summary>
    internal static string NotApplied(int tenants) => tenants == 1 ? "the tenant was not applied" : "the tenants were not applied";

    /// <summary>#11054: the opening of a note that leaves every section at today's queries, its subject following
    /// <paramref name="tenants"/>.</summary>
    internal static string EveryAtToday(int tenants) =>
        $"{(tenants == 1 ? "The tenant was" : "The tenants were")} not applied, so every section answers at today's queries";

    /// <summary>#11073: the reason after <see cref="EveryAtToday"/>: a clause that opens in lower case follows a colon, and a whole
    /// sentence (an upper-case opening) follows a period, so no capital letter comes after a colon.</summary>
    internal static string ReasonJoin(string reason) =>
        reason.Length > 0 && char.IsUpper(reason[0]) ? ". " + reason : ": " + reason;

    /// <summary>The note for a target whose engine (<paramref name="engine"/>, as DescribeEngineKind names it) collects none of
    /// <paramref name="collects"/>.</summary>
    internal static string EngineGapNote(string serverName, string engine, string collects, int tenants) =>
        $"{serverName} runs {engine}, which collects no SQL Server {collects}, so {NotApplied(tenants)} and every section answers at today's queries. This is a permanent engine gap, not a collection outage.";

    /// <summary>#10539: the note for a workload group unit on an Azure SQL Database, which has no user-configured groups.</summary>
    internal static string AzureGroupNote(string serverName, int tenants) =>
        $"{serverName} is an Azure SQL Database, which has no user-configured Resource Governor workload groups, so {NotApplied(tenants)} and every section answers at today's queries. This is a permanent engine gap, not a collection outage.";

    /// <summary>#10539: the note for a workload group window whose resource_governor_stats runs all failed on permissions.</summary>
    internal static string GroupPermissionNote(string serverName, long runsInWindow, int tenants) => string.Create(Inv,
        $"{EveryAtToday(tenants)}: every resource_governor_stats run for {serverName} in the window ({runsInWindow}) failed on permissions, so no workload group CPU was read. The collector's login needs VIEW SERVER STATE to read the workload group stats, and on SQL Server 2022 and later VIEW SERVER PERFORMANCE STATE is enough.");

    /// <summary>#10975: the note for a workload group window whose resource_governor_stats runs all failed, named as
    /// <paramref name="logged"/> lists them.</summary>
    internal static string GroupFailedRunsNote(string serverName, long runsInWindow, string logged, int tenants) => string.Create(Inv,
        $"{EveryAtToday(tenants)}: every resource_governor_stats run for {serverName} in the window ({runsInWindow}) failed, logged as {logged}, so no workload group CPU was read. The collector ran, so its collection log names why.");

    /// <summary>The note for a tenant read that passed its deadline of <paramref name="seconds"/> or threw <paramref name="exceptionName"/>.</summary>
    internal static string ReadFailedNote(int tenants, bool timedOut, int seconds, string exceptionName)
    {
        string opening = tenants == 1 ? "The tenant was not applied, because its read" : "The tenants were not applied, because their read";
        return timedOut
            ? string.Create(Inv, $"{opening} did not finish within {seconds} s, so every section answers at today's queries.")
            : $"{opening} failed ({exceptionName}), so every section answers at today's queries.";
    }

    /// <summary>The read's databases as the engine takes them: each database's hourly CPU on the read's hour axis, its size now and growth
    /// per day in bytes. master, model, msdb and tempdb, and statement CPU with no database name (read as ''), count toward the CPU tied to
    /// databases and are never a tenant.</summary>
    internal static List<TenantDatabaseInput> Inputs(PerfCastTenantRead read)
    {
        var sizes = new Dictionary<string, PerfCastTenantDatabaseSize>(StringComparer.Ordinal);
        foreach (var s in read.DatabaseSizes)
            sizes.TryAdd(s.DatabaseName, s);
        var cpu = new Dictionary<string, PerfCastTenantDatabaseCpu>(StringComparer.Ordinal);
        foreach (var c in read.DatabaseCpu)
            cpu.TryAdd(c.DatabaseName, c);

        return cpu.Keys.Union(sizes.Keys, StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .Select(name =>
            {
                IReadOnlyList<TenantDatabaseCpuHour> hours = cpu.TryGetValue(name, out var c)
                    ? read.HoursUtc.Select((h, i) => new TenantDatabaseCpuHour(h, i < c.QueryStatsCpuMs.Count ? c.QueryStatsCpuMs[i] : null)).ToList()
                    : [];
                sizes.TryGetValue(name, out var s);
                return new TenantDatabaseInput(
                    name,
                    name.Length == 0 || SystemDatabase.IsName(name),
                    hours,
                    Bytes(s?.SizeBytes ?? s?.DataUsedBytes),
                    s?.DataGrowthBytesPerDay is { } g && double.IsFinite(g) ? g : null,
                    s is null || s.LogFiles > 0);
            })
            .ToList();
    }

    private static long? Bytes(double? value) =>
        value is { } v && double.IsFinite(v) ? (long)Math.Clamp(Math.Round(v), 0, long.MaxValue) : null;

    private const double BytesPerMb = 1048576.0;

    /// <summary>The storage addition the tenants make for the answer (the median tenant, or the template), or null when no database has
    /// a size or growth. Null for added schemas (a host database set): they grow their database's files, not only a volume, and
    /// <see cref="DatabaseAddition"/> carries them. #11051: a size or growth not measured is 0 with SizeKnown or GrowthKnown false, so
    /// the storage assumptions name it as not known. All four builders do the same.</summary>
    internal static StorageVolumeAddition? Addition(TenantStorageGrowth? storage) =>
        storage is null || storage.HostDatabase is not null || (storage.AddedSizeBytes is null && storage.AddedGrowthBytesPerDay is null)
            ? null
            : new StorageVolumeAddition((decimal)((storage.AddedSizeBytes ?? 0) / BytesPerMb), (storage.AddedGrowthBytesPerDay ?? 0) / BytesPerMb, storage.SizeIncludesLog)
            {
                Databases = storage.TenantsAdded,
                SizeKnown = storage.AddedSizeBytes is not null,
                GrowthKnown = storage.AddedGrowthBytesPerDay is not null,
            };

    /// <summary>The storage addition for the band's upper edge (the busiest tenth, or the template).</summary>
    internal static StorageVolumeAddition? UpperAddition(TenantStorageGrowth? storage) =>
        storage is null || storage.HostDatabase is not null || (storage.UpperAddedSizeBytes is null && storage.UpperAddedGrowthBytesPerDay is null)
            ? null
            : new StorageVolumeAddition((decimal)((storage.UpperAddedSizeBytes ?? 0) / BytesPerMb), (storage.UpperAddedGrowthBytesPerDay ?? 0) / BytesPerMb, storage.UpperSizeIncludesLog)
            {
                Databases = storage.TenantsAdded,
                SizeKnown = storage.UpperAddedSizeBytes is not null,
                GrowthKnown = storage.UpperAddedGrowthBytesPerDay is not null,
            };

    /// <summary>#10539: the added schemas' size and growth on their host database's data files (the median schema, or the template), or
    /// null for the database unit or when no tenant schema has a size or growth.</summary>
    internal static StorageDatabaseAddition? DatabaseAddition(TenantStorageGrowth? storage) =>
        storage?.HostDatabase is not { } host || (storage.AddedSizeBytes is null && storage.AddedGrowthBytesPerDay is null)
            ? null
            : new StorageDatabaseAddition(host, (decimal)((storage.AddedSizeBytes ?? 0) / BytesPerMb), (storage.AddedGrowthBytesPerDay ?? 0) / BytesPerMb)
            {
                Schemas = storage.TenantsAdded,
                SizeKnown = storage.AddedSizeBytes is not null,
                GrowthKnown = storage.AddedGrowthBytesPerDay is not null,
            };

    /// <summary>#10539: the same for the band's upper edge (the busiest tenth, or the template).</summary>
    internal static StorageDatabaseAddition? UpperDatabaseAddition(TenantStorageGrowth? storage) =>
        storage?.HostDatabase is not { } host || (storage.UpperAddedSizeBytes is null && storage.UpperAddedGrowthBytesPerDay is null)
            ? null
            : new StorageDatabaseAddition(host, (decimal)((storage.UpperAddedSizeBytes ?? 0) / BytesPerMb), (storage.UpperAddedGrowthBytesPerDay ?? 0) / BytesPerMb)
            {
                Schemas = storage.TenantsAdded,
                SizeKnown = storage.UpperAddedSizeBytes is not null,
                GrowthKnown = storage.UpperAddedGrowthBytesPerDay is not null,
            };

    /// <summary>#10539: the database the storage section reads: the added schemas' host as collected when database_name names it in
    /// another case (the tenant read matches database_name without case, the storage read by the collected name), else database_name.</summary>
    internal static string? StorageDatabaseName(string? databaseName, TenantStorageGrowth? storage) =>
        storage?.HostDatabase is { } host && databaseName is not null && string.Equals(host, databaseName.Trim(), StringComparison.OrdinalIgnoreCase)
            ? host
            : databaseName;

    /// <summary>True when the tenants add a size or growth to storage, on a volume or on a host database's files.</summary>
    internal static bool AddsStorage(TenantStorageGrowth? storage) => Addition(storage) is not null || DatabaseAddition(storage) is not null;

    /// <summary>The tenants applied to CPU: the projection at the tenant multiplier and at the upper multiplier, or null with the reason
    /// CPU is not offered (the tenant check, or the CPU engine's own check on the CPU tied to databases).</summary>
    internal sealed record TenantCpuApplied(CpuProjectionRequest Request, CpuProjection Projection, CpuProjection Upper, bool Clamped, bool UpperClamped);

    /// <summary>Projects the CPU with the tenants, or gives the reason CPU is not offered. Offered only when the tenant check passes
    /// (<see cref="TenantGrowthResult.Cpu"/> set) and the CPU engine's own multiplier check on the CPU tied to databases passes too.
    /// <paramref name="tenants"/> is tenants_to_add, which the reason's subject follows (#11040).</summary>
    internal static (TenantCpuApplied? Applied, string? NotOffered) ApplyCpu(TenantGrowthResult result, CpuProjectionRequest today, int tenants, TenantUnitKind unit = TenantUnitKind.Database)
    {
        if (result.Cpu is not { } cpu)
            return (null, NotOfferedReason(result.CpuNotOfferedReason, tenants));

        var request = today with { LoadHours = cpu.LoadHours, QueriesMultiplier = cpu.Multiplier, LoadLabel = LoadLabelFor(unit) };
        var projection = CpuHeadroomEngine.Project(request);
        if (projection.Multiplier is not { Passed: true })
            return (null, projection.Multiplier?.Sentence is { Length: > 0 } multiplierSentence
                ? $"{NotOfferedSubject(tenants)} not offered for CPU, because the CPU engine's own check on the CPU tied to {Noun(unit)}s did not pass. {multiplierSentence}"
                : $"{NotOfferedSubject(tenants)} not offered for CPU, because the CPU engine's own check on the CPU tied to {Noun(unit)}s did not pass: it has no load hours.");

        var upper = CpuHeadroomEngine.Project(request with { QueriesMultiplier = cpu.UpperMultiplier });
        return (new TenantCpuApplied(request, projection, upper,
            projection.QueriesMultiplierApplied < cpu.Multiplier - 1e-9,
            upper.QueriesMultiplierApplied < cpu.UpperMultiplier - 1e-9), null);
    }

    /// <summary>The tenant check's own reasons, each "The tenant unit is not offered for CPU: ..." (the schema unit's placement floor
    /// says "The schema unit"), read after this prefix.</summary>
    private static readonly string[] CheckReasonPrefixes =
    [
        "The tenant unit is not offered for CPU: ",
        "The schema unit is not offered for CPU: ",
    ];

    /// <summary>#11040: why the tenants are not offered for CPU when the tenant check did not pass: the check's reason after "The tenants
    /// are not offered for CPU: " ("The tenant is" for 1 tenant), its own opening clause dropped. A reason without that opening is quoted
    /// whole after its own sentence.</summary>
    internal static string NotOfferedReason(string? checkReason, int tenants)
    {
        string subject = NotOfferedSubject(tenants);
        if (string.IsNullOrEmpty(checkReason))
            return $"{subject} not offered for CPU, because the tenant check did not pass.";
        foreach (var prefix in CheckReasonPrefixes)
        {
            if (checkReason.StartsWith(prefix, StringComparison.Ordinal))
                return $"{subject} not offered for CPU: {checkReason[prefix.Length..]}";
        }
        return $"{subject} not offered for CPU, because the tenant check did not pass. {checkReason}";
    }

    /// <summary>#11073: check.sentence in the same wording as cpu.reason. A check reason that opens "The tenant unit is not offered for
    /// CPU: " (or the schema unit's) takes the tenants' own opening, as <see cref="NotOfferedReason"/> gives it. Any other sentence, a
    /// passing check's included, is kept as it is.</summary>
    internal static string CheckSentence(string sentence, int tenants)
    {
        foreach (var prefix in CheckReasonPrefixes)
        {
            if (sentence.StartsWith(prefix, StringComparison.Ordinal))
                return $"{NotOfferedSubject(tenants)} not offered for CPU: {sentence[prefix.Length..]}";
        }
        return sentence;
    }

    /// <summary>#11040: "The tenant is" for 1 tenant, else "The tenants are".</summary>
    private static string NotOfferedSubject(int tenants) => tenants == 1 ? "The tenant is" : "The tenants are";

    /// <summary>The CPU assumptions the tenants add: applied (the share, the check and the growth, and the clamp when the multiplier
    /// stopped at the highest load shown), or not applied with why. <paramref name="storageAtTenants"/> is the storage projection with
    /// the tenants, null when it was not made. <paramref name="tenants"/> is tenants_to_add, which the sentences' subject follows (#11040).</summary>
    internal static List<PerfCastAssumption> CpuAssumptions(TenantAnswer? answer, TenantCpuApplied? applied, string? notOffered, StorageHeadroomResult? storageAtTenants, int tenants)
    {
        bool one = tenants == 1;
        var list = new List<PerfCastAssumption>();
        if (answer is null)
            return list;
        if (answer.Result is null)
        {
            list.Add(new("tenants_not_applied", answer.Note ?? $"{(one ? "The tenant was" : "The tenants were")} not applied, so CPU is at today's queries."));
            return list;
        }

        string noun = Noun(answer.Unit);
        if (applied is null)
        {
            /* #10942: "still uses" only when the storage projection placed the addition: it was made, and for added schemas a host data
               file took a part of them. Workload groups hold no storage. */
            string theTenants = one ? "the tenant" : "the tenants";
            string storage = answer.Unit == TenantUnitKind.WorkloadGroup
                ? GroupStorageSentence
                : !AddsStorage(answer.Result.Storage)
                ? $"Storage does not use {theTenants} either: no tenant {noun} has a size or growth measured."
                : storageAtTenants is null
                    ? $"Storage does not use {theTenants} either: the storage projection was not made, as storage_note says."
                    : answer.Unit == TenantUnitKind.Schema && storageAtTenants.FilesTakingDatabaseAddition == 0
                        ? $"Storage does not use {theTenants} either: no data file of the host database took the added {(one ? "schema" : "schemas")}, as storage's added_to_database says."
                        : $"Storage still uses {theTenants}.";
            list.Add(new("tenants_not_applied", $"{notOffered} CPU is projected at today's queries. {storage}"));
        }
        else
        {
            var cpu = answer.Result.Cpu!;
            list.Add(new("tenants", cpu.Sentence));
            if (answer.Result.Share is { } share)
                list.Add(new("tenants_attributed_share", share.Sentence));
            if (applied.Clamped)
            {
                list.Add(new("tenants_clamped", string.Create(Inv,
                    $"{(one ? "The tenant asks" : "The tenants ask")} {cpu.Multiplier:0.00}x the CPU tied to {noun}s, past the highest load the server has shown, so {(one ? "it was" : "they were")} projected only to that edge, at {DarlingMcpHeadroomTools.ShownMultiplierText(applied.Projection.QueriesMultiplierApplied)}x.")));
            }
        }

        if (answer.Unit == TenantUnitKind.Schema)
            list.AddRange(SchemaAssumptions(answer.Result, applied is not null, storageAtTenants?.FilesTakingDatabaseAddition ?? 0));
        return list;
    }

    /// <summary>#10539: the schema unit's stated assumptions. With <paramref name="cpuApplied"/>, where its CPU is placed and how the
    /// statement CPU it cannot place moves (the placed share's sentence). When storage takes the added schemas, applied to CPU or not,
    /// which database they live in, and, only when <paramref name="filesTaking"/> host files took a part of them (#10942), how their size
    /// is split on those files. With no file taking it, storage's added_to_database assumption says the addition was not projected.</summary>
    internal static List<PerfCastAssumption> SchemaAssumptions(TenantGrowthResult result, bool cpuApplied, int filesTaking)
    {
        var list = new List<PerfCastAssumption>();
        if (cpuApplied)
        {
            list.Add(new("tenants_schema_placement",
                "A schema's CPU is the module CPU procedure stats place in the schema of the procedure, trigger or function that runs it, not the schemas of the tables it touches: a procedure in dbo that reads tenant tables is dbo's CPU. A module whose schema did not resolve is read in dbo."));
            if (result.Placed is { } placed)
                list.Add(new("tenants_schema_unplaced", placed.Sentence));
        }

        if (DatabaseAddition(result.Storage) is not null && result.Storage is { HostDatabase: { } host } storage)
        {
            // #11040: the added schemas follow tenants_to_add, "the added schema" for 1.
            bool one = storage.TenantsAdded == 1;
            if (filesTaking > 0)
            {
                list.Add(new("tenants_schema_file_split",
                    $"{(one ? "The added schema's" : "The added schemas'")} size and growth are spread on {host}'s data files in proportion to each file's used size now. SQL Server's proportional fill goes by free space, so a file with more free space can take more than this split gives it."));
            }
            string where = storage.TenantDatabases > 1
                ? string.Create(Inv, $"The tenant schemas live in {storage.TenantDatabases} databases, and {(one ? "the added schema is" : "the added schemas are")} taken to live in {host}, the template's database, else database_name, else the database of the median schema by size.")
                : $"{(one ? "The added schema is" : "The added schemas are")} taken to live in {host}, the database the tenant schemas live in.";
            list.Add(new("tenants_schema_host_database",
                $"{where} Neither the databases-per-instance limit nor a database's size against an Azure SQL Database objective's max size moves with {(one ? "it" : "them")}, so a cap {(one ? "the added schema grows" : "the added schemas grow")} {host} toward is not checked."));
        }
        return list;
    }

    /// <summary>#10942: in the section's cut step, each dot-separated part of a long name is cut to this many characters.</summary>
    internal const int NamePartChars = 16;

    /// <summary>#10942: in the section's cut step, a whole name, its parts cut, is cut to this many characters.</summary>
    internal const int NameChars = 40;

    /// <summary>The section's steps past its bytes, after the lists name none and the storage sentence is out (#10942).</summary>
    private enum NameStep
    {
        Whole,
        Cut,
        NearestDropped,
        AllDropped,
    }

    /// <summary>The tenants section, bounded: every list names at most <see cref="NamesShown"/> units and counts the rest, and the section
    /// takes at most <see cref="SectionBytes"/> (#10539): past it each list names one fewer, down to none, then the storage sentence is
    /// left out, then (#10942) every name the section carries is cut (<see cref="CutName"/>), then the nearest files' database and file
    /// names are left out, then every name and every sentence that carries one. Every count and number is kept, and names_note says
    /// what was cut. When the numbers alone still pass the bytes, the section is a short node of its state and counts.</summary>
    internal static object? Node(
        TenantAnswer? answer, int tenantsToAdd, string? template, TenantCpuApplied? applied, string? notOffered,
        StorageHeadroomResult? storageAtTenants, StorageHeadroomResult? storageAtUpper)
    {
        if (answer?.Result is null)
            return null;

        var node = Node(answer, tenantsToAdd, template, applied, notOffered, storageAtTenants, storageAtUpper, NamesShown, true);
        for (int shown = NamesShown - 1; shown >= 0 && SectionSize(node) > SectionBytes; shown--)
            node = Node(answer, tenantsToAdd, template, applied, notOffered, storageAtTenants, storageAtUpper, shown, true);
        if (SectionSize(node) > SectionBytes)
            node = Node(answer, tenantsToAdd, template, applied, notOffered, storageAtTenants, storageAtUpper, 0, false);
        foreach (var step in new[] { NameStep.Cut, NameStep.NearestDropped, NameStep.AllDropped })
        {
            if (SectionSize(node) <= SectionBytes)
                return node;
            node = Node(answer, tenantsToAdd, template, applied, notOffered, storageAtTenants, storageAtUpper, 0, false, step);
        }
        return SectionSize(node) <= SectionBytes ? node : ShortNode(answer, tenantsToAdd, applied, storageAtTenants);
    }

    /// <summary>#10942: the section when even its numbers pass <see cref="SectionBytes"/>: the unit, whether CPU and storage take the
    /// tenants, the multipliers, the additions and the counts, and no name or sentence.</summary>
    private static object ShortNode(TenantAnswer answer, int tenantsToAdd, TenantCpuApplied? applied, StorageHeadroomResult? storageAtTenants)
    {
        var r = answer.Result!;
        bool schema = answer.Unit == TenantUnitKind.Schema;
        return new
        {
            unit = schema ? "schema" : "database",
            tenants_to_add = tenantsToAdd,
            names_note = string.Create(Inv, $"The tenants section was cut to its {SectionBytes:N0}-byte cap: it keeps its state, multipliers, additions and counts, and names no unit, database or file and carries no sentence."),
            cpu = new
            {
                offered = applied is not null,
                multiplier = applied is null ? (double?)null : Math.Round(r.Cpu!.Multiplier, 4),
                upper_multiplier = applied is null ? (double?)null : Math.Round(r.Cpu!.UpperMultiplier, 4),
                multiplier_applied = applied is null ? (double?)null : Math.Round(applied.Projection.QueriesMultiplierApplied, 4),
                upper_multiplier_applied = applied is null ? (double?)null : Math.Round(applied.Upper.QueriesMultiplierApplied, 4),
            },
            storage = r.Storage is not { } st ? null : new
            {
                added_size_mb = Mb(st.AddedSizeBytes),
                upper_added_size_mb = Mb(st.UpperAddedSizeBytes),
                added_growth_mb_per_day = Mb(st.AddedGrowthBytesPerDay),
                upper_added_growth_mb_per_day = Mb(st.UpperAddedGrowthBytesPerDay),
                applied = storageAtTenants is { FilesMovedByAddition: > 0 },
                without_size_count = st.DatabasesWithoutSize.Count,
                without_growth_count = st.DatabasesWithoutGrowth.Count,
            },
        };
    }

    /// <summary>#10942: <paramref name="name"/> with each dot-separated part cut to <see cref="NamePartChars"/> characters and "...", then
    /// the whole to <see cref="NameChars"/> and "...". A cut lands on a whole text element (<see cref="McpHelpers.TextElementCutLength"/>),
    /// so a letter keeps its accent and a surrogate pair stays whole, and a part or name is cut only when the cut leaves it shorter.</summary>
    internal static string CutName(string name) =>
        CutText(string.Join(".", name.Split('.').Select(part => CutText(part, NamePartChars))), NameChars);

    private static string CutText(string text, int keep) =>
        text.Length <= keep + 3 ? text : text[..McpHelpers.TextElementCutLength(text, keep)] + "...";

    /// <summary>The section's size in bytes, as the reply serializes it.</summary>
    internal static int SectionSize(object? node) => node is null ? 0 : JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length;

    private static object? Node(
        TenantAnswer answer, int tenantsToAdd, string? template, TenantCpuApplied? applied, string? notOffered,
        StorageHeadroomResult? storageAtTenants, StorageHeadroomResult? storageAtUpper, int shown, bool storageSentence, NameStep step = NameStep.Whole)
    {
        var r = answer.Result!;
        bool schema = answer.Unit == TenantUnitKind.Schema;
        bool cutNames = step >= NameStep.Cut;

        /* #10942: the names the section repeats, longest first so a unit name is cut before the host name it starts with. With
           cutNames, T cuts each of them wherever a value or sentence carries it. At AllDropped, T leaves out every name and sentence. */
        var longNames = cutNames
            ? new[] { template, r.Tenant?.DatabaseName, r.UpperTenant?.DatabaseName, r.Placed?.LargestUnitName, r.Storage?.HostDatabase }
                .OfType<string>().Where(n => CutName(n) != n).Distinct(StringComparer.Ordinal).OrderByDescending(n => n.Length).ToList()
            : [];
        string? T(string? s)
        {
            if (step == NameStep.AllDropped)
                return null;
            if (s is null || longNames.Count == 0)
                return s;
            foreach (var n in longNames)
                s = s.Replace(n, CutName(n), StringComparison.Ordinal);
            return s;
        }

        object? Profile(TenantProfile? p) => p is null ? null : answer.Unit == TenantUnitKind.WorkloadGroup
            ? new
            {
                workload_group = p.DatabaseName,
                mean_cpu_percent = Math.Round(p.MeanCpuPercent, 4),
                counted_hours = p.CountedHours,
            }
            : schema
            ? (object)new
            {
                schema = T(p.DatabaseName),
                mean_cpu_percent = Math.Round(p.MeanCpuPercent, 4),
                counted_hours = p.CountedHours,
            }
            : new
            {
                database = T(p.DatabaseName),
                mean_cpu_percent = Math.Round(p.MeanCpuPercent, 4),
                counted_hours = p.CountedHours,
            };

        object Names(IReadOnlyList<string> names) => new
        {
            count = names.Count,
            first = names.Take(shown).ToList(),
        };

        string? namesNote = shown >= NamesShown
            ? null
            : storageSentence
                ? string.Create(Inv, $"Each name list names {(shown == 0 ? "no unit" : shown == 1 ? "1 unit" : $"{shown} units")}, not {NamesShown}, because the tenants section would pass its {SectionBytes:N0} bytes. Every count is kept.")
                : step switch
                {
                    NameStep.Whole => string.Create(Inv, $"Each name list names no unit, not {NamesShown}, and storage.sentence is left out, because the tenants section with them would pass its {SectionBytes:N0} bytes. Every count and number is kept."),
                    NameStep.Cut => string.Create(Inv, $"Each name list names no unit, not {NamesShown}, storage.sentence is left out, and each part of a long name is cut to its first {NamePartChars} characters and \"...\", and the whole name to {NameChars}, wherever the section names it, because the tenants section would pass its {SectionBytes:N0} bytes. Every count and number is kept."),
                    NameStep.NearestDropped => string.Create(Inv, $"Each name list names no unit, not {NamesShown}, storage.sentence is left out, each part of a long name is cut to its first {NamePartChars} characters and \"...\", and the whole name to {NameChars}, and nearest_at_tenants and nearest_at_upper name no database or file, because the tenants section would pass its {SectionBytes:N0} bytes. Every count and number is kept."),
                    _ => string.Create(Inv, $"Each name list names no unit, not {NamesShown}, and every unit, template, host, database and file name and every sentence but io is left out, because the tenants section would pass its {SectionBytes:N0} bytes with its names cut. Every count and number is kept."),
                };

        object? Nearest(StorageHeadroomResult? result)
        {
            var f = result?.Files
                .Where(x => x.Status is StorageProjectionStatus.AtLimit or StorageProjectionStatus.FullBy)
                .OrderBy(x => x.Status == StorageProjectionStatus.AtLimit ? DateTime.MinValue : x.FullByUtc ?? DateTime.MaxValue)
                .ThenBy(x => x.DatabaseName, StringComparer.Ordinal)
                .ThenBy(x => x.FileId)
                .FirstOrDefault();
            // #10942: the database and file names go through the same cut as every other name, and are left out past it.
            return f is null ? null : new
            {
                database = step >= NameStep.NearestDropped ? null : cutNames ? CutName(f.DatabaseName) : f.DatabaseName,
                file_name = step >= NameStep.NearestDropped ? null : cutNames ? CutName(f.FileName) : f.FileName,
                state = Snake(f.Headroom.State.ToString()),
                reached_at_utc = Format(f.Headroom.ReachedAtUtc),
            };
        }

        var upperHeadroom = applied?.Upper.Summary.Headroom;
        object? attributedShare = r.Share is not { } s ? null : new
        {
            share_percent = s.SharePercent,
            counted_hours = s.CountedHours,
            server_cpu_not_counted_hours = s.ServerCpuNotCountedHours,
            database_cpu_not_collected_hours = s.DatabaseCpuNotCollectedHours,
            sentence = T(s.Sentence),
        };
        object? check = r.Check is not { } c ? null : new
        {
            passed = c.Passed,
            hours = c.Hours,
            slope = Math.Round(c.Slope, 4),
            in_sample_fit_error_points = Math.Round(c.InSampleError, 2),
            busy_hour_fit_error_points = Math.Round(c.BusyHourError, 2),
            sentence = T(CheckSentence(c.Sentence, tenantsToAdd)),
        };
        object cpuNode = applied is null
            ? (object)new { offered = false, reason = T(notOffered) }
            : new
            {
                offered = true,
                multiplier = Math.Round(r.Cpu!.Multiplier, 4),
                upper_multiplier = Math.Round(r.Cpu.UpperMultiplier, 4),
                // #11116: to the 4 places multiplier and upper_multiplier beside them show.
                multiplier_applied = Math.Round(applied.Projection.QueriesMultiplierApplied, 4),
                upper_multiplier_applied = Math.Round(applied.Upper.QueriesMultiplierApplied, 4),
                clamped = applied.Clamped,
                upper_clamped = applied.UpperClamped,
                upper_state = upperHeadroom is null ? null : Snake(upperHeadroom.State.ToString()),
                upper_reached_at_utc = Format(upperHeadroom?.ReachedAtUtc),
                upper_projected_weekly_peak_percent = applied.Upper.ProjectedWeeklyPeak,
                sentence = T(r.Cpu.Sentence),
            };

        if (answer.Unit == TenantUnitKind.WorkloadGroup)
        {
            // The workload group unit's collector facts are the resource_governor_stats collector's, and it carries no storage.
            var groupCollector = answer.GroupRead?.Collector;
            double? Requests(TenantProfile? p) => p is null ? null
                : answer.GroupRead?.Groups.FirstOrDefault(g => string.Equals(g.GroupName, p.DatabaseName, StringComparison.Ordinal))?.MeanRequestsPerHour is { } m ? Math.Round(m, 1) : null;
            object groupNode = new
            {
                unit = DarlingMcpHeadroomTools.TenantUnitWorkloadGroup,
                tenants_to_add = tenantsToAdd,
                template = template,
                tenant = Profile(r.Tenant),
                upper_tenant = Profile(r.UpperTenant),
                // Context only: requests are not the load.
                tenant_requests_per_hour = Requests(r.Tenant),
                // The hours with server CPU and no group CPU go under the unit's own key, not the database unit's.
                attributed_share = r.Share is not { } gs ? null : new
                {
                    share_percent = gs.SharePercent,
                    // #11158: the part of share_percent in the groups that can be tenants under this call's include and exclude lists.
                    user_groups_share_percent = gs.UserGroupsSharePercent,
                    counted_hours = gs.CountedHours,
                    server_cpu_not_counted_hours = gs.ServerCpuNotCountedHours,
                    workload_group_cpu_not_collected_hours = gs.DatabaseCpuNotCollectedHours,
                    sentence = T(gs.Sentence),
                },
                collector = groupCollector is null ? null : new
                {
                    collector_name = DarlingPerfCastWorkloadGroupReader.Source,
                    cpu_source = answer.GroupRead?.CpuSource,
                    runs_cut = groupCollector.RunsCut,
                    rows_cut = groupCollector.RowsCut,
                    runs_without_drain_count = groupCollector.RunsWithoutDrainCount,
                    baseline_rows = groupCollector.BaselineRows,
                    negative_delta_rows = groupCollector.NegativeDeltaRows,
                    gap_hours = groupCollector.GapHoursUtc.Count,
                },
                names_note = namesNote,
                check = check,
                cpu = cpuNode,
                storage = (object?)null,
                storage_note = GroupStorageSentence,
                io = GroupIoSentence,
            };
            return groupNode;
        }

        if (!schema)
        {
            /* The database unit's section carries #10528's keys and values. Only past SectionBytes does it gain names_note, saying how
               many names each list keeps. */
            var dbCollector = answer.Read?.Collector;
            var dbNode = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["tenants_to_add"] = tenantsToAdd,
                ["template"] = T(template),
                ["tenant"] = Profile(r.Tenant),
                ["upper_tenant"] = Profile(r.UpperTenant),
                ["attributed_share"] = attributedShare,
                ["collector"] = dbCollector is null ? null : new
                {
                    cpu_source = answer.Read!.CpuSource,
                    runs_cut = dbCollector.RunsCut,
                    rows_cut = dbCollector.RowsCut,
                    runs_at_candidate_cap = dbCollector.RunsAtCandidateCap,
                    runs_without_drain_count = dbCollector.RunsWithoutDrainCount,
                    baseline_rows = dbCollector.BaselineRows,
                    gap_hours = dbCollector.GapHoursUtc.Count,
                    excluded_databases = Names(dbCollector.ExcludedDatabases ?? []),
                    legacy_hourly_hours = dbCollector.LegacyHourlyHoursUtc.Count,
                    sentence = T(CollectorSentence(dbCollector, shown)),
                },
            };
            if (namesNote is not null)
                dbNode["names_note"] = namesNote;
            dbNode["check"] = check;
            dbNode["cpu"] = cpuNode;
            dbNode["storage"] = r.Storage is not { } dst ? null : new
            {
                added_size_mb = Mb(dst.AddedSizeBytes),
                upper_added_size_mb = Mb(dst.UpperAddedSizeBytes),
                added_growth_mb_per_day = Mb(dst.AddedGrowthBytesPerDay),
                upper_added_growth_mb_per_day = Mb(dst.UpperAddedGrowthBytesPerDay),
                // True only when the tenants moved a file: its first limit with them is not its first limit without them.
                applied = storageAtTenants is { FilesMovedByAddition: > 0 },
                nearest_at_tenants = Nearest(storageAtTenants),
                nearest_at_upper = Nearest(storageAtUpper),
                databases_without_size = Names(dst.DatabasesWithoutSize),
                databases_without_growth = Names(dst.DatabasesWithoutGrowth),
                sentence = storageSentence ? T(dst.Sentence) : null,
            };
            dbNode["io"] = IoSentence;
            return dbNode;
        }

        // The schema unit's collector facts are the procedure stats collector's.
        var collector = answer.SchemaRead?.Collector;
        object schemaNode = new
        {
            unit = "schema",
            tenants_to_add = tenantsToAdd,
            template = T(template),
            tenant = Profile(r.Tenant),
            upper_tenant = Profile(r.UpperTenant),
            attributed_share = attributedShare,
            placed_share = r.Placed is not { } pl ? null : new
            {
                placed_share_percent = pl.PlacedSharePercent,
                placed_of_statement_percent = pl.PlacedOfStatementPercent,
                counted_hours = pl.CountedHours,
                floor_percent = TenantGrowthEngine.SchemaPlacedFloorPercent,
                passed = pl.Passed,
                largest_schema = T(pl.LargestUnitName),
                largest_schema_share_percent = pl.LargestUnitSharePercent,
                sentence = T(pl.Sentence),
            },
            unplaced_statement_percent = r.Placed?.UnplacedStatementPercent,
            collector = collector is null ? null : new
            {
                collector_name = "procedure_stats",
                cpu_source = answer.SchemaRead?.CpuSource,
                statement_cpu_source = answer.SchemaRead?.StatementCpuSource,
                runs_cut = collector.RunsCut,
                rows_cut = collector.RowsCut,
                runs_at_candidate_cap = collector.RunsAtCandidateCap,
                runs_without_drain_count = collector.RunsWithoutDrainCount,
                baseline_rows = collector.BaselineRows,
                gap_hours = collector.GapHoursUtc.Count,
                excluded_databases = Names(collector.ExcludedDatabases ?? []),
                legacy_hourly_hours = collector.LegacyHourlyHoursUtc.Count,
                sentence = T(CollectorSentence(collector, shown, TenantUnitKind.Schema)),
            },
            host_database = T(r.Storage?.HostDatabase),
            newest_index_run_utc = Format(answer.SchemaRead?.NewestIndexRunUtc),
            schemas_without_recent_sample = answer.SchemaRead is { } sr ? Names(sr.SchemasWithoutRecentSample) : null,
            names_note = namesNote,
            check = check,
            cpu = cpuNode,
            storage = r.Storage is not { } st ? null : new
            {
                added_size_mb = Mb(st.AddedSizeBytes),
                upper_added_size_mb = Mb(st.UpperAddedSizeBytes),
                added_growth_mb_per_day = Mb(st.AddedGrowthBytesPerDay),
                upper_added_growth_mb_per_day = Mb(st.UpperAddedGrowthBytesPerDay),
                // True only when the tenants moved a file: its first limit with them is not its first limit without them.
                applied = storageAtTenants is { FilesMovedByAddition: > 0 },
                nearest_at_tenants = Nearest(storageAtTenants),
                nearest_at_upper = Nearest(storageAtUpper),
                schemas_without_size = Names(st.DatabasesWithoutSize),
                schemas_without_growth = Names(st.DatabasesWithoutGrowth),
                sentence = storageSentence ? T(st.Sentence) : null,
            },
            io = IoSentence,
        };
        return schemaNode;
    }

    /// <summary>What the attributed share cannot see, or null when the collector excludes no database and no hour came from the legacy
    /// hourly. Names are cut as the section's lists are: <paramref name="shown"/> (<see cref="NamesShown"/> unless the section's bytes
    /// cut it), then how many more. The legacy hourly part names the CPU tied to the <paramref name="unit"/>'s noun (#10942).</summary>
    internal static string? CollectorSentence(PerfCastTenantCollectorFacts collector, int shown = NamesShown, TenantUnitKind unit = TenantUnitKind.Database)
    {
        var parts = new List<string>();
        if (collector.ExcludedDatabases is { Count: > 0 } excluded)
        {
            string names = excluded.Count <= shown
                ? string.Join(", ", excluded)
                : shown == 0
                    ? string.Create(Inv, $"{excluded.Count} of them")
                    : string.Create(Inv, $"{string.Join(", ", excluded.Take(shown))} and {excluded.Count - shown} more");
            parts.Add(string.Create(Inv, $"The share leaves out the server's excluded databases, which the collector never reads ({names})."));
        }

        int legacy = collector.LegacyHourlyHoursUtc.Count;
        if (legacy > 0)
        {
            parts.Add(string.Create(Inv, $"{legacy} hour{(legacy == 1 ? "" : "s")} came from the legacy hourly, whose sums may include baseline rows, so the CPU tied to {Noun(unit)}s in {(legacy == 1 ? "it" : "them")} may run high."));
        }

        return parts.Count == 0 ? null : string.Join(" ", parts);
    }

    private static double? Mb(double? bytes) => bytes is { } b && double.IsFinite(b) ? Math.Round(b / BytesPerMb, 1) : null;

    private static double? Mb(long? bytes) => bytes is { } b ? Math.Round(b / BytesPerMb, 1) : null;

    private static string Snake(string name) => JsonNamingPolicy.SnakeCaseLower.ConvertName(name);

    /// <summary>#10967: the empty schema answer has no tenants section, so its note names the newest index_object_stats run the read
    /// found at or before as_of (before the size window too), or says the read found none. A run can commit after the read, so the
    /// note states what the read saw, not what the store holds. The time is to the second in UTC, as a sentence gives one (#11073). Empty
    /// for the database unit.</summary>
    private static string NewestIndexRunNote(PerfCastSchemaRead? schemaRead) =>
        schemaRead is null
            ? ""
            : schemaRead.NewestIndexRunUtc is { } newest
                ? string.Create(Inv, $" The newest index usage collection at or before as_of ran at {DateTime.SpecifyKind(newest, DateTimeKind.Utc):yyyy-MM-dd HH:mm:ss} UTC.")
                : " The read found no index usage collection at or before as_of.";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;
}
