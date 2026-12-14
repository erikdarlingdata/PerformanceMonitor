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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The store facts the PerfCast SQL Server and edition limits engine reads (#10526). <see cref="Status"/> is <c>ok</c> when the facts
/// are read, <c>not_collected</c> when the server's engine has no SQL Server limits (a PostgreSQL target, or an engine edition the
/// reference has no rows for), and <c>unavailable</c> when the store holds no <c>server_properties</c> row for the server yet.
/// <see cref="Reason"/> says why in a plain sentence for the last two. <see cref="BufferPoolMb"/> is null when no row in the window
/// carries a buffer pool size. Each <c>CollectedAtUtc</c> is the capture time of the row its facts come from, or null when there is none.
/// <see cref="VirtualMachineType"/> is the newest properties row's <c>virtual_machine_type</c> (V341, #10573) on SQL Server, and null on
/// an Azure platform or for a row collected before V341.
/// </summary>
public sealed record SqlLimitsStoreFacts(
    string Status,
    string? Reason,
    SqlServerEditionInfo? Edition,
    int? EngineEdition,
    int? CpuCount,
    double? BufferPoolMb,
    int? DatabaseCount,
    IReadOnlyList<WorkerThreadSample> WorkerSamples,
    IReadOnlyList<DatabaseFileSize> Files,
    IReadOnlyList<IdentityCapacityLink> IdentityColumns,
    int? SocketCount,
    int? CoresPerSocket,
    DateTime? PropertiesCollectedAtUtc,
    DateTime? MemoryCollectedAtUtc,
    DateTime? FilesCollectedAtUtc,
    string? VirtualMachineType = null)
{
    /// <summary>
    /// True when <see cref="DatabaseCount"/> counts only the databases with file rows, because the store holds no recent
    /// <c>database_states</c> snapshot of the instance's databases: an offline or excluded database is then missing from it.
    /// </summary>
    public bool DatabaseCountIsLowerBound { get; init; }

    /// <summary>
    /// True when file rows were read for a database the newest <c>database_states</c> snapshot no longer lists and none is newer than
    /// it, so its rows are left out of <see cref="Files"/> (#10651). With every row left out, <see cref="Files"/> is empty although file
    /// sizes were collected.
    /// </summary>
    public bool FilesLeftOutAsDropped { get; init; }

    /// <summary>
    /// On an Azure SQL Managed Instance, the newest properties row's <c>vcore_count</c> (the instance's vCores), or null on every other
    /// platform or when none above zero is recorded (#10905). <see cref="CpuCount"/> stays the instance's cpu_count.
    /// </summary>
    public int? InstanceVcores { get; init; }

    /// <summary>
    /// On an Azure SQL Managed Instance, the user databases the newest <c>database_states</c> snapshot lists, or null on every other
    /// platform or with no snapshot (#10905). <see cref="DatabaseCount"/> stays that snapshot's databases with the ones whose file rows
    /// are newer than it.
    /// </summary>
    public int? SnapshotUserDatabaseCount { get; init; }

    /// <summary>True when every row of <see cref="Files"/> carries the newest file collection's time, one collection run (#10905).</summary>
    public bool FilesFromOneRun { get; init; }

    /// <summary>
    /// The engine's request from these facts and the CPU slice's figures (#10524): its projected peak cores at the multiplier and its
    /// per-server queries check. Null unless <see cref="Status"/> is <c>ok</c>.
    /// </summary>
    public SqlLimitsRequest? ToRequest(double queriesMultiplier, bool queriesCheckPassed, double? coresNeeded) =>
        Status == DarlingSqlLimitsReader.StatusOk && Edition is not null
            ? new SqlLimitsRequest(Edition, CpuCount, queriesMultiplier, queriesCheckPassed, coresNeeded, BufferPoolMb, DatabaseCount,
                WorkerSamples, Files, IdentityColumns, SocketCount, CoresPerSocket, VirtualMachineType)
            {
                DatabaseCountIsLowerBound = DatabaseCountIsLowerBound,
                InstanceVcores = InstanceVcores,
                SnapshotUserDatabaseCount = SnapshotUserDatabaseCount,
                FilesFromOneRun = FilesFromOneRun,
            }
            : null;
}

/// <summary>
/// The SQL Server and edition limits judged from the store facts (#10526): <see cref="Status"/> is <c>ok</c> with <see cref="Result"/> and
/// one <see cref="Summaries"/> entry per finding, or the read's own word (<c>not_collected</c> or <c>unavailable</c>) with
/// <see cref="Reason"/> its sentence, a null result and no summaries.
/// </summary>
public sealed record SqlLimitsJudged(string Status, string? Reason, SqlLimitsResult? Result, IReadOnlyList<SqlLimitSummary> Summaries);

/// <summary>
/// Judges <see cref="DarlingSqlLimitsReader"/>'s facts with the CPU slice's figures, the one step <c>get_headroom_projection</c>'s limits
/// section and the Viewer's PerfCast limits table both take (#10526, #10529). Pure apart from the CPU re-projection at today's queries
/// when growth was applied.
/// </summary>
public static class SqlLimitsJudge
{
    /// <summary>The reason given when the facts are read but name no edition.</summary>
    public const string NoEditionReason = "The store holds no edition for this server, so no SQL Server limit is stated.";

    /// <summary>
    /// The cores the CPU slice needs at the multiplier it applied: its projected weekly 95th percentile peak in percent of today's CPU
    /// count, times that count, over 100. Null when there is no projection or no CPU count today.
    /// </summary>
    public static double? CoresNeeded(CpuProjection projection) =>
        projection.NoProjectionReason is null && projection.TodayCpuCount is { } count && double.IsFinite(projection.ProjectedWeeklyPeak)
            ? projection.ProjectedWeeklyPeak * count / 100d
            : null;

    /// <summary>
    /// The limits the facts give at the CPU slice's applied multiplier. <paramref name="databaseName"/>, when set, narrows the file,
    /// database size and identity column findings to that database, matched trimmed and then exactly. A limit the multiplier scales is
    /// judged at today's queries too, so one already crossed today never reads as reached with growth.
    /// </summary>
    public static SqlLimitsJudged Judge(SqlLimitsStoreFacts facts, CpuProjectionRequest cpuRequest, CpuProjection projection, string? databaseName)
    {
        ArgumentNullException.ThrowIfNull(facts);
        ArgumentNullException.ThrowIfNull(cpuRequest);
        ArgumentNullException.ThrowIfNull(projection);

        var check = projection.Multiplier;
        var passed = check?.Passed == true;
        var applied = projection.QueriesMultiplierApplied;
        var request = facts.ToRequest(applied, passed, CoresNeeded(projection));
        if (request is null)
        {
            return new SqlLimitsJudged(facts.Status == DarlingSqlLimitsReader.StatusOk ? DarlingSqlLimitsReader.StatusUnavailable : facts.Status,
                facts.Reason ?? NoEditionReason, null, Array.Empty<SqlLimitSummary>());
        }

        // The engine gives a finding for every file, so the MCP section's findings_total counts each file evaluated and its findings_note
        // is the one count of the files it leaves out, and the Viewer's table lists every file. Below 1x on a weak 95th percentile fit the
        // CPU slice's peak is today's, so the cores needed are labeled at today's queries (#10796).
        request = request with { ListEveryFile = true, CoresNeededAtTodaysQueries = passed && !check!.P95FitHolds && applied < 1d };

        // database_name narrows the file, database size and identity column findings. Worker threads, cores, sockets, memory and the
        // databases per instance are the server's and stay, and the database count stays the whole instance's, as does a Managed
        // Instance's storage, which the engine sums from InstanceFiles (#10566). The name is matched
        // trimmed, as the storage section and the reply's database field read it, and then exactly: on an MCP call
        // McpDatabaseNameFilter has already resolved the caller's spelling to the stored one.
        var narrowed = !string.IsNullOrWhiteSpace(databaseName);
        var extra = new List<SqlLimitAssumption>();
        if (narrowed)
        {
            databaseName = databaseName!.Trim();
            var files = request.Files.Where(f => string.Equals(f.DatabaseName, databaseName, StringComparison.Ordinal)).ToList();
            var identity = request.IdentityColumns.Where(c => string.Equals(c.DatabaseName, databaseName, StringComparison.Ordinal)).ToList();
            // With every file row left out as a dropped database's, file sizes were still collected, so the database is the one missing.
            if (files.Count == 0 && (request.Files.Count > 0 || facts.FilesLeftOutAsDropped))
            {
                extra.Add(new("database_not_in_files",
                    string.Create(CultureInfo.InvariantCulture, $"No file size collection of {databaseName} is read: none in the {SqlLimitsEngine.FileSizeDaysBack} days before as_of falls within {StorageHeadroomProjection.RecentSampleDays} days of the newest collection of the databases that remain, or the newest database states snapshot no longer lists it and none is newer than that snapshot, so no file or database size is checked for it.")));
            }

            request = request with { Files = files, IdentityColumns = identity, InstanceFiles = request.Files };
        }
        else if (request.Files.Count == 0 && facts.FilesLeftOutAsDropped)
        {
            extra.Add(new("files_only_dropped_databases",
                string.Create(CultureInfo.InvariantCulture, $"Every database file size collection read in the {SqlLimitsEngine.FileSizeDaysBack} days before as_of is of a database the newest database states snapshot no longer lists, with none newer than that snapshot, so no file or database size is checked.")));
        }

        var result = SqlLimitsEngine.Evaluate(request);
        if (extra.Count > 0)
        {
            // The engine's files_not_collected says no file size was collected in the window, which is not so when file rows were read and
            // the named database is not among them (database_not_in_files), or when every row read was a dropped database's
            // (files_only_dropped_databases).
            result = result with { Assumptions = result.Assumptions.Where(a => a.Key != "files_not_collected").Concat(extra).ToList() };
        }

        // A limit the multiplier scales is judged at today's queries too, so one already crossed today never reads as reached with growth.
        SqlLimitsResult? today = null;
        if (applied > 1d)
        {
            var todayProjection = CpuHeadroomEngine.Project(cpuRequest with { QueriesMultiplier = 1d });
            today = SqlLimitsEngine.Evaluate(request with { QueriesMultiplier = 1d, CoresNeeded = CoresNeeded(todayProjection) });
        }

        var growthHolds = passed && check!.P95FitHolds;
        var highest = passed ? check!.HighestMultiplier : 1d;
        return new SqlLimitsJudged(DarlingSqlLimitsReader.StatusOk, null, result, SqlLimitsSummaries.Map(result, applied, highest, growthHolds, today));
    }

    /// <summary>
    /// The summaries grouped by kind, in the order each kind first appears, and within each kind crossed first, then the measured ones
    /// nearest their limit (used over the limit, highest first), then a file whose use is not known, ties in the engine's order. The order
    /// <c>get_headroom_projection</c>'s limits section lists and caps by, and the Viewer's PerfCast limits table lists in, uncapped.
    /// </summary>
    public static IReadOnlyList<(SqlLimitKind Kind, IReadOnlyList<SqlLimitSummary> Ordered)> Ordered(IEnumerable<SqlLimitSummary> summaries)
    {
        ArgumentNullException.ThrowIfNull(summaries);
        return summaries
            .GroupBy(s => s.Finding.Kind)
            .Select(group => (group.Key, (IReadOnlyList<SqlLimitSummary>)group
                .Select((s, i) => (s, i))
                .OrderByDescending(x => x.s.Finding.Crossed)
                .ThenBy(x => x.s.Finding.UseUnknown)
                .ThenByDescending(x => x.s.Finding.Limit.Value > 0 ? x.s.Finding.Used / x.s.Finding.Limit.Value : 0d)
                .ThenBy(x => x.i)
                .Select(x => x.s)
                .ToList()))
            .ToList();
    }
}

/// <summary>
/// Reads the PerfCast SQL Server and edition limits' facts from the store (#10526): the newest <c>server_properties</c> row (edition,
/// engine edition, product version, service objective, sockets and cores per socket, host type, the database the row was read in, and the CPU count as
/// <see cref="ServerHardwareScope.OwnCpuCount"/> gives it, which is the vcore_count on an Azure SQL Database and none for a DTU-model
/// objective or an elastic pool), worker thread samples from <c>cpu_scheduler_stats</c>, the newest buffer pool size from
/// <c>memory_stats</c>, each file of each database's latest <c>database_size_stats</c> collection (less a database the newest
/// <c>database_states</c> snapshot does not list whose collection is not newer than it, #10651), the database count from those files
/// and that snapshot, on Azure SQL Database the objective's database's create date from <c>database_protection</c>, and the identity
/// columns of the newest scans as <see cref="DarlingIdentityCapacityReader"/> reads them for <c>get_identity_capacity</c>.
/// Every window ends at the <c>asOf</c> the caller passes.
/// </summary>
public static class DarlingSqlLimitsReader
{
    /// <summary>The facts are read.</summary>
    public const string StatusOk = "ok";

    /// <summary>The server's engine has no SQL Server limits, and never will.</summary>
    public const string StatusNotCollected = "not_collected";

    /// <summary>The store holds no server properties row with an engine edition for the server yet.</summary>
    public const string StatusUnavailable = "unavailable";

    /// <summary>The page the <c>SERVERPROPERTY('EngineEdition')</c> values are read from.</summary>
    public const string EngineEditionSourceUrl = "https://learn.microsoft.com/en-us/sql/t-sql/functions/serverproperty-transact-sql";

    /// <summary>The date the engine edition values were checked against <see cref="EngineEditionSourceUrl"/>.</summary>
    public static readonly DateOnly EngineEditionCheckedOn = new(2026, 12, 6);

    /// <summary>The identity window, the default <c>get_identity_capacity</c> reads (seven days).</summary>
    public const int IdentityHoursBack = 168;

    /// <summary>How far back the newest <c>database_size_stats</c> snapshot is looked for.</summary>
    public const int FileSizeDaysBack = SqlLimitsEngine.FileSizeDaysBack;

    /// <summary>$1 server_id.</summary>
    public const string EngineKindSql = @"
SELECT engine_kind
FROM servers
WHERE server_id = $1";

    /// <summary>$1 server_id, $2 as_of.</summary>
    public const string PropertiesSql = @"
SELECT edition, product_version, engine_edition, cpu_count, vcore_count, service_objective, socket_count, cores_per_socket, collection_time,
       virtual_machine_type, database_name, database_guid
FROM server_properties
WHERE server_id = $1
AND   collection_time <= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// $1 server_id, $2 window start (exclusive), $3 as_of (inclusive). A row with no max_workers_count above zero has nothing to compare
    /// with and is left out. A NULL total_work_queue_count stays null: the queue was not collected for that row, which is not the same
    /// as no task waiting, and it never makes a crossing.
    /// </summary>
    public const string WorkersSql = @"
SELECT collection_time, total_current_workers_count, max_workers_count, total_work_queue_count
FROM cpu_scheduler_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   total_current_workers_count IS NOT NULL
AND   max_workers_count > 0
ORDER BY collection_time";

    /// <summary>$1 server_id, $2 window start (exclusive), $3 as_of (inclusive). The column is nullable, and a NULL row is skipped.</summary>
    public const string MemorySql = @"
SELECT buffer_pool_mb, collection_time
FROM memory_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   buffer_pool_mb IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// $1 server_id, $2 window start (exclusive), $3 as_of (inclusive). Each database's files come from that database's own latest
    /// collection in the window, because an Azure SQL Database size run commits each database on its own under one shared stamp, so
    /// during a run some databases hold the new stamp and the rest the one before. The recent-sample rule (a database whose latest
    /// collection is more than <see cref="StorageHeadroomProjection.RecentSampleDays"/> days older than the newest is left out) is
    /// applied in <see cref="ReadAsync"/> after a dropped database is left out, so a dropped database's newer stamp does not hide the
    /// databases that remain (#10651). Volume-only rows carry no file and are left out. The growth columns say whether a file can
    /// autogrow: auto_growth_mb is the increment in MB when is_percent_growth is false, and growth_pct the percent when it is true. A
    /// NULL growth column is not read as growth disabled.
    /// service_objective and max_size_bytes (V343, #10597) are the database's own, stamped on the file rows of the same collection run, so
    /// they come off the very rows of that latest run and are never taken from an older run: a run whose rows carry NULL (a build before V343,
    /// or a stamp that failed) reads as unknown, not as the older run's objective. database_guid (V347, #10935) is the database's
    /// logical_database_guid from the same run, read the same way.
    /// </summary>
    public const string FilesSql = @"
WITH latest AS (
    SELECT database_name, MAX(collection_time) AS collection_time
    FROM database_size_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   database_name IS NOT NULL
    AND   file_name IS NOT NULL
    GROUP BY database_name
)
SELECT d.database_name, d.file_name, d.file_type_desc, d.total_size_mb, d.max_size_mb, d.collection_time,
       d.used_size_mb, d.auto_growth_mb, d.is_percent_growth, d.growth_pct, d.service_objective, d.max_size_bytes, d.database_guid
FROM database_size_stats AS d
JOIN latest AS s ON s.database_name = d.database_name AND s.collection_time = d.collection_time
WHERE d.server_id = $1
AND   d.collection_time > $2
AND   d.collection_time <= $3
AND   d.file_name IS NOT NULL
AND   d.total_size_mb IS NOT NULL
ORDER BY d.database_name, d.file_name";

    /// <summary>
    /// $1 server_id, $2 database_name, $3 window start (exclusive), $4 as_of (inclusive). The create date (UTC) of the database now
    /// under that name, from its newest <c>database_protection</c> row in the window (#10651). A row with no create date is skipped.
    /// </summary>
    public const string CreateDateSql = @"
SELECT create_date
FROM database_protection
WHERE server_id = $1
AND   database_name = $2
AND   collection_time > $3
AND   collection_time <= $4
AND   create_date IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// #10651: true when the database now under a name was created after that name's newest file rows were collected, so the rows may
    /// be a dropped database's. A create date at the rows' own time is not after them. An unknown create date is never "after". The
    /// objective row's read time is compared the same way (#10878).
    /// </summary>
    public static bool FilesPredate(DateTime? createdAt, DateTime filesCollectedAt) =>
        createdAt is { } created && created > filesCollectedAt;

    /// <summary>
    /// #10935: true only when both reads carry a <c>logical_database_guid</c> and the two are equal. A missing guid on either read (a row
    /// collected before V347, another engine, or a refused read) is never the same database. Equal guids are, whatever the create date
    /// says: a cross-tier scale moves create_date and keeps the guid.
    /// </summary>
    public static bool SameDatabase(Guid? objectiveGuid, Guid? filesGuid) =>
        objectiveGuid is { } objective && filesGuid is { } files && objective == files;

    /// <summary>
    /// #10935: what an Azure SQL Database's two reads say about the database now under their name. logical_database_guid stays the same
    /// across every scale, and a copy, a point-in-time restore and a rename swap each read as another guid (the release's Azure check:
    /// scales within a tier and across tiers, a copy, a rename swap of the copy and the original, and a restore). Equal guids on the
    /// objective read and the database's newest files say both describe one database: files that name another objective say it was
    /// scaled since (<c>SameDatabase</c>), and neither read predates the database under the name, whatever the create date says, because
    /// the Azure check saw a cross-tier scale move create_date. Without equal guids nothing says scaled, so files that name another
    /// objective give the hedge that the reads may describe different databases under that name. The create date cannot stand in for a
    /// missing guid there, because a database renamed into the name keeps its own create date. It still sets the predates flags
    /// (<see cref="FilesPredate"/>) when the guids are missing or differ: their effect is the safe one, the files claim no size and the
    /// objective is not credited to the database, each said as "may be a dropped database's". A null read time sets no flag.
    /// </summary>
    public static (bool SameDatabase, bool FilesPredate, bool ObjectivePredates) ReadsAgainstDatabase(
        Guid? objectiveGuid, Guid? filesGuid, DateTime? createdAt, DateTime? filesCollectedAt, DateTime? objectiveReadAt)
    {
        if (SameDatabase(objectiveGuid, filesGuid))
            return (true, false, false);

        return (false,
            filesCollectedAt is { } files && FilesPredate(createdAt, files),
            objectiveReadAt is { } objective && FilesPredate(createdAt, objective));
    }

    /// <summary>
    /// #10991: true when the objective row, read at <paramref name="objectiveReadAt"/>, is newer than the database's newest files,
    /// collected at <paramref name="filesCollectedAt"/>, and the two carry different guids, both present. The objective row is the newest
    /// properties row at or before as_of, so the guid it carries is the newest by stamp the store holds for the name, and files that carry
    /// another one may be another database's: one renamed into the name or created again under it after both reads keeps or takes another
    /// guid, whatever its create date. It is "may": each stamp is its run's start, so the files run may have read last, and withholding the
    /// size is the safe side either way. A properties row at or before the files' time sets nothing: the files are then the newer row, and
    /// the objective's own flags speak for it. A missing guid on either read never sets it.
    /// </summary>
    public static bool FilesOfAnotherDatabase(Guid? objectiveGuid, Guid? filesGuid, DateTime? objectiveReadAt, DateTime? filesCollectedAt) =>
        objectiveGuid is { } objective && filesGuid is { } files && objective != files
        && objectiveReadAt is { } readAt && filesCollectedAt is { } collectedAt && readAt > collectedAt;

    /// <summary>#10935: the one guid every row carries, or null when any row carries none or two rows differ.</summary>
    public static Guid? SingleGuid(IEnumerable<Guid?> guids)
    {
        ArgumentNullException.ThrowIfNull(guids);
        Guid? single = null;
        foreach (var guid in guids)
        {
            if (guid is not { } value || (single is { } seen && seen != value))
                return null;
            single = value;
        }

        return single;
    }

    /// <summary>
    /// #10895: true when an Azure SQL Database's service objective read at <paramref name="objectiveReadAt"/> may not be the one its newest
    /// files, collected at <paramref name="filesCollectedAt"/>, were sized under. An objective read at or after the files is never stale.
    /// One read before them is confirmed when every file row of that run names it (trimmed, case-insensitive), and then it is not stale.
    /// File rows that all name another objective say the database was scaled in between, or the reads may describe different databases under that name
    /// (#10928), and rows with no objective on some row (a build
    /// before V343, or a stamp that failed) or with different objectives settle nothing, so in both cases the older objective is stale.
    /// </summary>
    public static bool ObjectiveStale(string? propertiesObjective, IEnumerable<string?> fileObjectives, DateTime objectiveReadAt, DateTime filesCollectedAt)
    {
        ArgumentNullException.ThrowIfNull(fileObjectives);
        if (objectiveReadAt >= filesCollectedAt)
            return false;
        var objective = propertiesObjective?.Trim();
        if (string.IsNullOrEmpty(objective))
            return true;
        return SqlServerEditionInfo.SingleFileObjective(fileObjectives) is not { } filesObjective
            || !string.Equals(filesObjective, objective, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Where an engine edition runs, from Microsoft's <c>SERVERPROPERTY('EngineEdition')</c> values (<see cref="EngineEditionSourceUrl"/>,
    /// checked <see cref="EngineEditionCheckedOn"/>): 2 Standard (Standard, Standard Developer, Web and Business Intelligence), 3 Enterprise
    /// (Enterprise, Enterprise Developer, Developer and Evaluation) and 4 Express are SQL Server, 5 is SQL Database and 8 is Azure SQL
    /// Managed Instance. 1 (Personal or Desktop Engine, not in SQL Server 2005 and later), 6 (Azure Synapse Analytics), 9 (Azure SQL Edge),
    /// 11 (Azure Synapse serverless SQL pool, or Microsoft Fabric) and 12 (Fabric SQL database) are platforms the limits do not cover, so
    /// they map to null.
    /// </summary>
    public static PerfCastPlatform? PlatformOf(int engineEdition) => engineEdition switch
    {
        2 or 3 or 4 => PerfCastPlatform.SqlServer,
        5 => PerfCastPlatform.AzureSqlDatabase,
        8 => PerfCastPlatform.AzureSqlManagedInstance,
        _ => null,
    };

    /// <summary>The major version from <c>SERVERPROPERTY('ProductVersion')</c> text ("16.0.4135.4" is 16), or null.</summary>
    public static int? MajorVersionOf(string? productVersion)
    {
        if (string.IsNullOrWhiteSpace(productVersion))
            return null;
        var dot = productVersion.IndexOf('.');
        var head = dot < 0 ? productVersion : productVersion[..dot];
        return int.TryParse(head.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var major) ? major : null;
    }

    /// <summary>
    /// The edition or tier the reference is matched on. SQL Server: the stored edition text as it is. Azure SQL Database: the tier inside
    /// the collector's "Azure SQL Database (tier)" text (the service objective then picks the hardware row). Azure SQL Managed Instance:
    /// the tier inside the collector's "Azure SQL Managed Instance (tier)" text (#10566), or null for a row whose tier was not read, whose
    /// edition text is "SQL Azure".
    /// </summary>
    public static string? EditionTextFor(PerfCastPlatform platform, string? edition)
    {
        switch (platform)
        {
            case PerfCastPlatform.SqlServer:
                return string.IsNullOrWhiteSpace(edition) ? null : edition.Trim();
            case PerfCastPlatform.AzureSqlDatabase:
            case PerfCastPlatform.AzureSqlManagedInstance:
                if (string.IsNullOrWhiteSpace(edition))
                    return null;
                var open = edition.IndexOf('(');
                var close = edition.LastIndexOf(')');
                if (open < 0 || close <= open)
                    return null;
                var tier = edition[(open + 1)..close].Trim();
                return tier.Length == 0 ? null : tier;
            default:
                return null;
        }
    }

    /// <summary>
    /// The sentence a PostgreSQL target answers with: the engine it runs and that it collects none of the SQL Server signals these limits
    /// read, a permanent engine gap and not a collection outage.
    /// </summary>
    public static string PostgresReason(string serverName, string? engineKind) =>
        $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}. The SQL Server and edition limits read SQL Server signals " +
        "(server properties, worker threads, database file sizes, identity columns) that this engine does not collect, so PerfCast states " +
        "no SQL Server limit for this server and never will. This is a permanent engine capability gap, not a collection outage.";

    /// <summary>The sentence for an engine edition with no platform in the reference.</summary>
    public static string EngineEditionReason(string serverName, int engineEdition) =>
        $"{serverName} reports EngineEdition {engineEdition.ToString(CultureInfo.InvariantCulture)}, which the PerfCast limits do " +
        "not cover (they cover SQL Server, Azure SQL Database and Azure SQL Managed Instance), so no SQL Server limit is stated for it.";

    /// <summary>
    /// <paramref name="asOf"/> as the store's timestamp columns hold it: UTC with an unspecified kind. A local time converts to UTC first,
    /// and a UTC or unspecified time is taken as UTC.
    /// </summary>
    public static DateTime StoreInstant(DateTime asOf) =>
        DateTime.SpecifyKind(asOf.Kind == DateTimeKind.Local ? asOf.ToUniversalTime() : asOf, DateTimeKind.Unspecified);

    /// <summary>
    /// The facts for one server, with every window ending at <paramref name="asOf"/>: worker threads and memory over the
    /// <paramref name="hoursBack"/> hours before it, the newest file size snapshot in the <see cref="FileSizeDaysBack"/> days before it,
    /// and the identity columns over the <see cref="IdentityHoursBack"/> hours before it. <paramref name="logger"/> gets the WARNING when
    /// a database_states lookup fails open: the inventory behind the databases per instance count (which falls back to a lower bound), and
    /// the identity read's current and not-online database lookups.
    /// </summary>
    public static async Task<SqlLimitsStoreFacts> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime asOf, int hoursBack,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var engineKind = await ReadEngineKindAsync(postgres, serverId, commandTimeoutSeconds, cancellationToken);
        return await ReadForEngineKindAsync(postgres, serverId, serverName, engineKind, asOf, hoursBack, commandTimeoutSeconds, logger, cancellationToken);
    }

    /// <summary>The server's <c>servers.engine_kind</c> (<see cref="EngineKindSql"/>), null when it has none.</summary>
    public static async Task<string?> ReadEngineKindAsync(
        NpgsqlDataSource postgres, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(EngineKindSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is null or DBNull ? null : (string)value;
    }

    /// <summary>#11073: the engine edition and SQL Server major version of the newest server properties row at or before
    /// <paramref name="asOf"/> (<see cref="PropertiesSql"/>), each null when the store has no such row or the row has none.</summary>
    public static async Task<(int? EngineEdition, int? MajorVersion)> ReadEditionAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOf, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(PropertiesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(StoreInstant(asOf));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null);
        }

        int? engineEdition = reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture);
        return (engineEdition, MajorVersionOf(reader.IsDBNull(1) ? null : reader.GetString(1)));
    }

    /// <summary><see cref="ReadAsync"/> for a server whose <paramref name="engineKind"/> the caller already read with
    /// <see cref="ReadEngineKindAsync"/> (#10677), so a caller that needs the kind for another section reads it once.</summary>
    public static async Task<SqlLimitsStoreFacts> ReadForEngineKindAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string? engineKind, DateTime asOf, int hoursBack,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var end = StoreInstant(asOf);
        var start = end.AddHours(-hoursBack);

        if (MonitoredEngineKind.IsPostgres(engineKind))
            return Empty(StatusNotCollected, PostgresReason(serverName, engineKind), null);

        string? edition = null, productVersion = null, serviceObjective = null, virtualMachineType = null, databaseName = null;
        int? engineEdition = null, cpuCount = null, vcoreCount = null, socketCount = null, coresPerSocket = null;
        DateTime? propertiesAt = null;
        Guid? propertiesGuid = null;
        var hasProperties = false;
        await using (var command = postgres.CreateCommand(PropertiesSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(end);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                hasProperties = true;
                edition = reader.IsDBNull(0) ? null : reader.GetString(0);
                productVersion = reader.IsDBNull(1) ? null : reader.GetString(1);
                engineEdition = reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture);
                cpuCount = reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture);
                vcoreCount = reader.IsDBNull(4) ? null : Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture);
                serviceObjective = reader.IsDBNull(5) ? null : reader.GetString(5);
                socketCount = reader.IsDBNull(6) ? null : Convert.ToInt32(reader.GetValue(6), CultureInfo.InvariantCulture);
                coresPerSocket = reader.IsDBNull(7) ? null : Convert.ToInt32(reader.GetValue(7), CultureInfo.InvariantCulture);
                propertiesAt = DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc);
                // V341 (#10573): both NULL on a row collected before the rung.
                virtualMachineType = reader.IsDBNull(9) ? null : reader.GetString(9);
                databaseName = reader.IsDBNull(10) ? null : reader.GetString(10);
                // V347 (#10935): NULL on a row collected before the rung, on every other engine, and where the read was refused.
                propertiesGuid = reader.IsDBNull(11) ? null : reader.GetGuid(11);
            }
        }

        if (!hasProperties || engineEdition is null)
        {
            return Empty(StatusUnavailable,
                $"The store has no server properties row with an engine edition for {serverName} at or before {end.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)} UTC, " +
                "so its edition and platform are not known yet. The server properties collector records them.", engineEdition);
        }

        if (PlatformOf(engineEdition.Value) is not { } platform)
            return Empty(StatusNotCollected, EngineEditionReason(serverName, engineEdition.Value), engineEdition);

        // On Azure SQL Database the service objective describes the database the row was read in (database_name, V341), so the engine
        // checks that database's size against the tier. A row collected before V341 has no name, and the engine checks no database's
        // size against the tier and says so.
        var info = new SqlServerEditionInfo(
            platform,
            platform == PerfCastPlatform.SqlServer ? MajorVersionOf(productVersion) : null,
            EditionTextFor(platform, edition),
            engineEdition,
            platform == PerfCastPlatform.AzureSqlDatabase ? serviceObjective : null,
            DatabaseName: platform == PerfCastPlatform.AzureSqlDatabase ? databaseName : null,
            ObjectiveDatabaseGuid: platform == PerfCastPlatform.AzureSqlDatabase ? propertiesGuid : null);

        var workers = new List<WorkerThreadSample>();
        await using (var command = postgres.CreateCommand(WorkersSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                workers.Add(new WorkerThreadSample(
                    DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                    Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture),
                    Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture),
                    reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture)));
            }
        }

        double? bufferPoolMb = null;
        DateTime? memoryAt = null;
        await using (var command = postgres.CreateCommand(MemorySql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                bufferPoolMb = Convert.ToDouble(reader.GetValue(0), CultureInfo.InvariantCulture);
                memoryAt = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
            }
        }

        var read = new List<(DatabaseFileSize File, DateTime CollectedAt)>();
        var fileGuids = new List<(string DatabaseName, DateTime CollectedAt, Guid? Guid)>();
        await using (var command = postgres.CreateCommand(FilesSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(end.AddDays(-FileSizeDaysBack));
            command.Parameters.AddWithValue(end);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var type = reader.IsDBNull(2) ? null : reader.GetString(2);
                double? growthMb = reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7), CultureInfo.InvariantCulture);
                bool? isPercent = reader.IsDBNull(8) ? null : reader.GetBoolean(8);
                int? growthPct = reader.IsDBNull(9) ? null : Convert.ToInt32(reader.GetValue(9), CultureInfo.InvariantCulture);
                read.Add((new DatabaseFileSize(
                    reader.GetString(0),
                    reader.GetString(1),
                    string.Equals(type, "LOG", StringComparison.OrdinalIgnoreCase),
                    Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture),
                    reader.IsDBNull(4) ? null : Convert.ToDouble(reader.GetValue(4), CultureInfo.InvariantCulture),
                    reader.IsDBNull(6) ? null : Convert.ToDouble(reader.GetValue(6), CultureInfo.InvariantCulture),
                    GrowthDisabled(growthMb, isPercent, growthPct),
                    string.Equals(type, "FILESTREAM", StringComparison.OrdinalIgnoreCase),
                    reader.IsDBNull(10) ? null : reader.GetString(10),
                    reader.IsDBNull(11) ? null : reader.GetInt64(11)),
                    reader.GetDateTime(5)));
                // V347 (#10935): NULL on a row collected before the rung, on every other engine, and where the read was refused.
                fileGuids.Add((reader.GetString(0), reader.GetDateTime(5), reader.IsDBNull(12) ? null : reader.GetGuid(12)));
            }
        }

        // The file rows hold only the databases the size collector read: ONLINE ones outside the exclusion list. The newest
        // database_states snapshot (unfiltered sys.databases, every state) is the instance's whole inventory, so with one the count is
        // complete. Without one the count from the file rows is a lower bound, and the engine gives no databases per instance verdict.
        var inventory = platform == PerfCastPlatform.AzureSqlDatabase
            ? null
            : await CurrentDatabaseScope.ReadSnapshotAsync(postgres, serverId, asOfUtc: end, logger: logger, cancellationToken: cancellationToken);

        // #10651: a database the snapshot does not list is dropped unless its latest file collection is newer than the snapshot (it may
        // have been created since), the rule the identity read gives a scan marker. A collection at the snapshot's own time is not newer,
        // so it is left out, as the identity read leaves out a marker stamped at the snapshot's time. A dropped database is not counted
        // and gets no file or database size finding. Without a snapshot every database with file rows stays. The storage read applies the
        // same rule (CurrentDatabaseScope.DroppedBeforeSnapshot). Each database's rows share its latest collection's time.
        var surviving = read
            .Where(r => !CurrentDatabaseScope.DroppedBeforeSnapshot(inventory, r.File.DatabaseName, r.CollectedAt))
            .ToList();

        // The recent-sample rule, anchored on the newest collection of the databases that remain: a database whose latest collection is
        // more than RecentSampleDays older than that (one no longer collected) is left out.
        var recentFrom = surviving.Count == 0 ? DateTime.MinValue : surviving.Max(n => n.CollectedAt).AddDays(-StorageHeadroomProjection.RecentSampleDays);
        var files = surviving.Where(r => r.CollectedAt >= recentFrom).ToList();

        // Databases can hold different stamps, so the files' time is the newest of the files kept.
        DateTime? filesAt = files.Count == 0 ? null : DateTime.SpecifyKind(files.Max(r => r.CollectedAt), DateTimeKind.Utc);

        // The objective and the files are each the newest at or before as_of, read on their own schedules: server_properties is an on-load
        // snapshot re-read daily and the files are read hourly, so the objective row is older than the files on most reads. The objective
        // describes one database, so it is checked against that database's own newest files, which carry the database's service objective
        // stamped in their own run (V343, #10597). Files that all name the properties row's objective (trimmed, case-insensitive) confirm it,
        // so it is not stale. Files that all name another objective say the database was scaled after the properties read, or the reads
        // may describe different databases under that name (the database guids below tell a scale from another database under the name,
        // #10935), so it is stale.
        // Files with no objective on some row (a build before V343, or a stamp that failed), or whose rows name different objectives, settle
        // nothing, and then an objective row older than them is taken as stale (#10895). Another database's newer files say nothing about
        // this objective. A stale row carries the one objective the files name, if any, and the engine judges the size against that
        // objective's cap (#10906).
        var objectiveDbFiles = info.DatabaseName is { } objectiveDb
            ? files.Where(r => string.Equals(r.File.DatabaseName, objectiveDb, StringComparison.Ordinal)).ToList()
            : new List<(DatabaseFileSize File, DateTime CollectedAt)>();
        DateTime? objectiveDbAt = objectiveDbFiles.Count == 0 ? null : objectiveDbFiles.Max(r => r.CollectedAt);

        // #10935: the guid on that database's newest file rows, when every row of the run carries the same one.
        if (platform == PerfCastPlatform.AzureSqlDatabase && info.DatabaseName is { } guidDb && objectiveDbAt is { } guidAt)
        {
            info = info with
            {
                FilesDatabaseGuid = SingleGuid(fileGuids
                    .Where(g => string.Equals(g.DatabaseName, guidDb, StringComparison.Ordinal) && g.CollectedAt == guidAt)
                    .Select(g => g.Guid)),
            };
        }

        if (platform == PerfCastPlatform.AzureSqlDatabase && objectiveDbAt is { } sizedAt && propertiesAt is { } objectiveAt
            && ObjectiveStale(serviceObjective, objectiveDbFiles.Select(r => r.File.ServiceObjective), objectiveAt, DateTime.SpecifyKind(sizedAt, DateTimeKind.Utc)))
        {
            info = info with
            {
                ObjectiveOlderThanFiles = true,
                FilesObjective = SqlServerEditionInfo.SingleFileObjective(objectiveDbFiles.Select(r => r.File.ServiceObjective)),
            };
        }

        // #10651: the objective row names its database only by name, so a database dropped and created again under the same name pairs
        // the new objective with the old files until the next size collection. The newest database_protection row of that database
        // carries sys.databases.create_date, which ReadsAgainstDatabase weighs with the two reads' guids. That comparison needs only the
        // objective row's time, so it runs with no file rows of the database in reach too (a collection gap, or rows aged out), and only
        // the files' comparison needs them.
        if (platform == PerfCastPlatform.AzureSqlDatabase)
        {
            DateTime? createdAt = null;
            if (info.DatabaseName is { } createdDb && (objectiveDbAt is not null || propertiesAt is not null))
            {
                await using var command = postgres.CreateCommand(CreateDateSql);
                command.CommandTimeout = commandTimeoutSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(createdDb);
                command.Parameters.AddWithValue(end.AddDays(-FileSizeDaysBack));
                command.Parameters.AddWithValue(end);
                await using var createdReader = await command.ExecuteReaderAsync(cancellationToken);
                if (await createdReader.ReadAsync(cancellationToken))
                {
                    createdAt = createdReader.GetDateTime(0);
                }
            }

            var (sameDatabase, filesPredate, objectivePredates) = ReadsAgainstDatabase(
                info.ObjectiveDatabaseGuid, info.FilesDatabaseGuid, createdAt, objectiveDbAt, propertiesAt);
            info = info with
            {
                SameDatabaseGuidOnBothReads = sameDatabase,
                FilesPredateDatabase = filesPredate,
                ObjectivePredatesDatabase = objectivePredates,
                // #10991: a newer properties row with another guid than the files says the name may hold another database now.
                FilesOfAnotherDatabase = FilesOfAnotherDatabase(
                    info.ObjectiveDatabaseGuid, info.FilesDatabaseGuid, propertiesAt,
                    objectiveDbAt is { } filesTime ? DateTime.SpecifyKind(filesTime, DateTimeKind.Utc) : null),
            };
        }

        var names = new HashSet<string>(files.Select(r => r.File.DatabaseName), StringComparer.Ordinal);
        if (inventory is not null)
        {
            names.UnionWith(inventory.Databases);
        }

        // #10566: a Managed Instance's tier caps user databases, so its count leaves the system databases and tempdb out. SQL Server's
        // 32,767 counts every database.
        var counted = platform == PerfCastPlatform.AzureSqlManagedInstance ? UserDatabaseCount(names) : names.Count;
        int? databaseCount = names.Count == 0 ? null : counted;

        var identity = await DarlingIdentityCapacityReader.ReadNewestScansAsync(
            postgres, serverId, DatabaseFilter.All, end.AddHours(-IdentityHoursBack), end, commandTimeoutSeconds,
            logger: logger, cancellationToken: cancellationToken);

        return new SqlLimitsStoreFacts(
            StatusOk,
            null,
            info,
            engineEdition,
            ServerHardwareScope.OwnCpuCount(engineEdition, cpuCount, vcoreCount),
            bufferPoolMb,
            databaseCount,
            workers,
            files.Select(r => r.File).ToList(),
            LinkIdentity(identity),
            platform == PerfCastPlatform.SqlServer ? socketCount : null,
            platform == PerfCastPlatform.SqlServer ? coresPerSocket : null,
            propertiesAt,
            memoryAt,
            filesAt,
            platform == PerfCastPlatform.SqlServer ? virtualMachineType : null)
        {
            DatabaseCountIsLowerBound = inventory is null,
            FilesLeftOutAsDropped = surviving.Count < read.Count,
            InstanceVcores = platform == PerfCastPlatform.AzureSqlManagedInstance && vcoreCount is > 0 ? vcoreCount : null,
            SnapshotUserDatabaseCount = platform == PerfCastPlatform.AzureSqlManagedInstance && inventory is not null
                ? UserDatabaseCount(inventory.Databases)
                : null,
            // A size run stamps every database it reads with one collection time, so rows that all carry the newest time are one run.
            FilesFromOneRun = files.Count > 0 && files.All(r => r.CollectedAt == files[0].CollectedAt),
        };
    }

    /// <summary>
    /// The identity columns as <c>get_identity_capacity</c> reads them, excluded columns left out: percent used and at limit as the read
    /// gives them, the capture time, and the projected exhaustion as the capture time plus the read's own days left.
    /// </summary>
    public static IReadOnlyList<IdentityCapacityLink> LinkIdentity(IdentityCapacityRead read)
    {
        var links = new List<IdentityCapacityLink>();
        foreach (var column in read.Columns)
        {
            if (column.IsExcluded || column.PercentUsed is not double percent)
                continue;
            var capturedAt = DateTime.SpecifyKind(column.CapturedAt, DateTimeKind.Utc);
            DateTime? exhaustion = column.Exhaustion is { } e && e.DaysLeft >= 0 && e.DaysLeft < (DateTime.MaxValue - capturedAt).TotalDays
                ? capturedAt.AddDays(e.DaysLeft)
                : null;
            links.Add(new IdentityCapacityLink(
                column.DatabaseName, column.SchemaName ?? "", column.TableName ?? "", column.ColumnName ?? "", percent, column.AtLimit,
                capturedAt, exhaustion));
        }
        return links;
    }

    /// <summary>
    /// The user databases among <paramref name="names"/> (#10566): every name but master, model, msdb and tempdb, the databases a Managed
    /// Instance's user database cap leaves out. A name is a system database only in its own case, as sys.databases names them.
    /// </summary>
    public static int UserDatabaseCount(IEnumerable<string> names)
    {
        ArgumentNullException.ThrowIfNull(names);
        return names.Count(n => !SystemDatabase.IsName(n));
    }

    /// <summary>
    /// True when a file's growth increment is 0 (FILEGROWTH = 0): growth_pct 0 for a percent growth file, auto_growth_mb 0 otherwise. A
    /// NULL increment is not known, so it is never read as growth disabled.
    /// </summary>
    public static bool GrowthDisabled(double? autoGrowthMb, bool? isPercentGrowth, int? growthPct) =>
        isPercentGrowth == true ? growthPct == 0 : autoGrowthMb == 0d;

    private static SqlLimitsStoreFacts Empty(string status, string reason, int? engineEdition) =>
        new(status, reason, null, engineEdition, null, null, null,
            Array.Empty<WorkerThreadSample>(), Array.Empty<DatabaseFileSize>(), Array.Empty<IdentityCapacityLink>(), null, null, null, null, null);
}
