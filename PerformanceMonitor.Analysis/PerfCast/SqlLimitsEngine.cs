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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// SQL Server's own limits and edition and platform limits for PerfCast (#10526). Pure: it reads no store, and the
/// reference values come from <see cref="PlatformLimitReference"/>. A crossing is stated plainly and PerfCast never
/// prices the next tier.
/// </summary>
public static class SqlLimitsEngine
{
    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    /// <summary>Evaluates every limit the request has inputs for.</summary>
    public static SqlLimitsResult Evaluate(SqlLimitsRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        var findings = new List<SqlLimitFinding>();
        var assumptions = new List<SqlLimitAssumption>();
        var row = PlatformLimitReference.Find(request.Edition.Platform, request.Edition.MajorVersion, request.Edition.Edition);
        if (row is null)
        {
            assumptions.Add(new("edition_not_in_reference",
                $"The reference table has no row for {Describe(request.Edition)}, so no edition or tier limit is stated."));
        }

        WorkerThreads(request, findings, assumptions);
        FileSizes(request.Files, findings);
        DatabaseSizes(request, row, findings);
        EditionCores(request, row, findings, assumptions);
        EditionMemory(request, row, findings, assumptions);
        DatabasesPerInstance(request, row, findings);
        IdentityColumns(request.IdentityColumns, findings);

        return new(row, findings, assumptions);
    }

    private static void WorkerThreads(SqlLimitsRequest r, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (r.WorkerSamples.Count == 0)
        {
            return;
        }

        var peak = r.WorkerSamples.Max(s => s.CurrentWorkers);
        var max = r.WorkerSamples.MaxBy(s => s.SampleTimeUtc)!.MaxWorkers;
        var applied = r.QueriesCheckPassed ? r.QueriesMultiplier : 1d;
        if (!r.QueriesCheckPassed && r.QueriesMultiplier != 1d)
        {
            assumptions.Add(new("worker_threads_multiplier_not_applied",
                "The queries multiplier is not applied to worker threads, because this server fails the queries check."));
        }

        assumptions.Add(new("worker_threads_untested",
            "Worker threads scale with the queries multiplier along a straight line. No lab window has scored that yet, so the worker thread limit is labeled untested."));

        var used = peak * applied;
        var sentence = applied == 1d
            ? $"Worker threads peaked at {peak.ToString("N0", Inv)} of the {max.ToString("N0", Inv)} max worker threads (untested)."
            : $"At {Multiplier(applied)} queries, the peak of {peak.ToString("N0", Inv)} worker threads becomes {Math.Ceiling(used).ToString("N0", Inv)} of the {max.ToString("N0", Inv)} max worker threads (untested).";
        findings.Add(new(
            SqlLimitKind.WorkerThreads,
            "worker threads",
            used,
            new("worker threads", max, "threads", "max_workers_count"),
            used >= max,
            Untested: true,
            sentence,
            null,
            null,
            null));
    }

    private static void FileSizes(IReadOnlyList<DatabaseFileSize> files, List<SqlLimitFinding> findings)
    {
        var dataCap = PlatformLimitReference.EngineCap("data file size")!;
        var logCap = PlatformLimitReference.EngineCap("log file size")!;
        foreach (var f in files)
        {
            var engine = f.IsLog ? logCap : dataCap;
            var ownMax = f.MaxSizeMb is > 0 ? f.MaxSizeMb.Value : (double?)null;
            var useOwn = ownMax is not null && ownMax.Value < engine.Value;
            var cap = useOwn ? ownMax!.Value : engine.Value;
            var kind = f.IsLog ? "log" : "data";
            var basis = useOwn
                ? $"the file's max size of {Mb(cap)}"
                : $"the engine's {Tb(engine.Value)} {kind} file cap";
            findings.Add(new(
                SqlLimitKind.FileSize,
                $"{f.DatabaseName} {f.FileName}",
                f.SizeMb,
                new($"{kind} file size", cap, "MB", basis),
                f.SizeMb >= cap,
                Untested: false,
                $"The {kind} file {f.FileName} in {f.DatabaseName} is {Mb(f.SizeMb)} of {basis}.",
                useOwn ? null : engine.SourceUrl,
                useOwn ? null : engine.CheckedOn,
                null));
        }
    }

    private static void DatabaseSizes(SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings)
    {
        if (row is null || row.MaxDatabaseSizeMb is not { } cap || r.Files.Count == 0)
        {
            return;
        }

        if (row.Platform == PerfCastPlatform.AzureSqlManagedInstance)
        {
            // A managed instance's cap is its instance storage, which every database's files share.
            var total = r.Files.Sum(f => f.SizeMb);
            findings.Add(new(
                SqlLimitKind.DatabaseSize,
                "instance storage",
                total,
                new("instance storage", cap, "MB", $"the most instance storage {row.ProductName} allows"),
                total >= cap,
                Untested: false,
                $"The instance's files total {Mb(total)} of the {Mb(cap)} of instance storage {row.ProductName} allows.",
                row.SourceUrl,
                row.CheckedOn,
                null));
            return;
        }

        foreach (var db in r.Files.Where(f => !f.IsLog).GroupBy(f => f.DatabaseName, StringComparer.Ordinal))
        {
            var size = db.Sum(f => f.SizeMb);
            findings.Add(new(
                SqlLimitKind.DatabaseSize,
                db.Key,
                size,
                new("database size", cap, "MB", $"the largest database {row.ProductName} allows"),
                size >= cap,
                Untested: false,
                $"The data files of {db.Key} total {Mb(size)} of the {Mb(cap)} {row.ProductName} allows.",
                row.SourceUrl,
                row.CheckedOn,
                null));
        }
    }

    private static void EditionCores(
        SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (row is null)
        {
            return;
        }

        if (row.MaxCores is not { } cap)
        {
            assumptions.Add(new("edition_cores_os_maximum",
                $"{row.ProductName} can use the operating system maximum of cores, so no edition core limit applies."));
            return;
        }

        var who = row.Platform == PerfCastPlatform.SqlServer ? "this edition" : "this tier";
        var limit = new SqlLimitValue("cores", cap, "cores", $"the most cores {row.ProductName} can use");

        if (row.Platform == PerfCastPlatform.SqlServer && r.CpuCount is { } cpus && cpus > cap)
        {
            findings.Add(new(
                SqlLimitKind.EditionCores,
                "cores today",
                cpus,
                limit,
                Crossed: true,
                Untested: false,
                $"This server has {cpus.ToString(Inv)} CPUs, and {who} can use {cap.ToString(Inv)}.",
                row.SourceUrl,
                row.CheckedOn,
                null));
        }

        if (r.CoresNeeded is not { } needed)
        {
            return;
        }

        var neededCores = Math.Ceiling(needed);
        var at = r.QueriesMultiplier == 1d ? "At today's queries" : $"At {Multiplier(r.QueriesMultiplier)} queries";
        var crossed = neededCores > cap;
        var sentence = crossed
            ? $"{at}, CPU needs {neededCores.ToString(Inv)} cores, and {who} can use {cap.ToString(Inv)}."
            : $"{at}, CPU needs {neededCores.ToString(Inv)} cores, within the {cap.ToString(Inv)} {who} can use.";
        findings.Add(new(
            SqlLimitKind.EditionCores,
            "cores needed",
            neededCores,
            limit,
            crossed,
            Untested: false,
            sentence,
            row.SourceUrl,
            row.CheckedOn,
            null));
    }

    private static void EditionMemory(
        SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (row is null || row.MaxMemoryMb is not { } cap || r.MemoryInUseMb is not { } used)
        {
            return;
        }

        assumptions.Add(new("edition_memory_today",
            "Memory is compared as used today. PerfCast does not project memory yet."));
        findings.Add(new(
            SqlLimitKind.EditionMemory,
            "buffer pool memory",
            used,
            new("buffer pool memory", cap, "MB", $"the most buffer pool memory {row.ProductName} can use"),
            used >= cap,
            Untested: false,
            $"The server uses {Mb(used)} of memory, and {row.ProductName} can use {Mb(cap)} for the buffer pool.",
            row.SourceUrl,
            row.CheckedOn,
            null));
    }

    private static void DatabasesPerInstance(SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings)
    {
        if (r.DatabaseCount is not { } count || r.Edition.Platform == PerfCastPlatform.AzureSqlDatabase)
        {
            return;
        }

        var engine = PlatformLimitReference.EngineCap("databases per instance")!;
        var fromRow = row?.MaxDatabasesPerInstance is not null;
        var cap = fromRow ? row!.MaxDatabasesPerInstance!.Value : engine.Value;
        var who = fromRow ? row!.ProductName : "SQL Server";
        findings.Add(new(
            SqlLimitKind.DatabasesPerInstance,
            "databases",
            count,
            new("databases per instance", cap, "databases", $"the most databases per instance {who} allows"),
            count >= cap,
            Untested: false,
            $"The instance has {count.ToString("N0", Inv)} databases of the {cap.ToString("N0", Inv)} {who} allows.",
            fromRow ? row!.SourceUrl : engine.SourceUrl,
            fromRow ? row!.CheckedOn : engine.CheckedOn,
            null));
    }

    private static void IdentityColumns(IReadOnlyList<IdentityCapacityLink> links, List<SqlLimitFinding> findings)
    {
        foreach (var c in links)
        {
            var name = $"{c.DatabaseName}.{c.SchemaName}.{c.TableName}.{c.ColumnName}";
            var when = c.ProjectedExhaustionUtc is { } t
                ? $", projected to run out on {t.ToString("yyyy-MM-dd", Inv)}"
                : string.Empty;
            findings.Add(new(
                SqlLimitKind.IdentityColumn,
                name,
                c.PercentUsed,
                new("identity values", 100, "percent", "the projection get_identity_capacity makes"),
                c.PercentUsed >= 100,
                Untested: false,
                $"The identity column {name} is {c.PercentUsed.ToString("0.#", Inv)}% used{when} (from get_identity_capacity).",
                null,
                null,
                c.ProjectedExhaustionUtc));
        }
    }

    private static string Describe(SqlServerEditionInfo e) =>
        e.Platform switch
        {
            PerfCastPlatform.SqlServer => $"SQL Server major version {(e.MajorVersion?.ToString(Inv) ?? "unknown")} edition {e.Edition ?? "unknown"}",
            PerfCastPlatform.AzureSqlDatabase => $"Azure SQL Database tier {e.Edition ?? "unknown"}",
            _ => $"Azure SQL Managed Instance tier {e.Edition ?? "unknown"}",
        };

    private static string Multiplier(double m) => m.ToString("0.##", Inv) + "x";

    private static string Mb(double mb) => mb.ToString("N0", Inv) + " MB";

    private static string Tb(double mb) => (mb / (1024d * 1024d)).ToString("0.#", Inv) + " TB";
}
