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
    /// <summary>How many files below their cap a result lists, nearest their cap first. Every crossed file is listed.</summary>
    public const int NearestFilesListed = 10;

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    /// <summary>Evaluates every limit the request has inputs for.</summary>
    public static SqlLimitsResult Evaluate(SqlLimitsRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        var findings = new List<SqlLimitFinding>();
        var assumptions = new List<SqlLimitAssumption>();
        var e = request.Edition;
        PlatformLimitRow? row = null;
        if (e.Platform == PerfCastPlatform.AzureSqlManagedInstance)
        {
            assumptions.Add(new("managed_instance_tier_not_recorded",
                "The limits of this Azure SQL Managed Instance's service tier are not checked yet, because the store does not record its tier."));
        }
        else
        {
            row = PlatformLimitReference.Find(e.Platform, e.MajorVersion, e.Edition, e.EngineEdition, e.ServiceObjective);
            if (row is null)
            {
                assumptions.Add(new("edition_not_in_reference",
                    $"The reference table has no row for {Describe(e)}, so no edition or tier limit is stated."));
            }
            else if (row.Platform == PerfCastPlatform.AzureSqlDatabase && !PlatformLimitReference.MatchesObjective(row, e.ServiceObjective))
            {
                assumptions.Add(new("service_objective_not_in_reference",
                    $"The reference table has no row for the service objective {e.ServiceObjective ?? "unknown"}, so the lowest limits of the {row.Edition} tier are used."));
            }
        }

        WorkerThreads(request, findings, assumptions);
        FileSizes(request.Files, findings, assumptions);
        DatabaseSizes(request, row, findings);
        EditionCores(request, row, findings, assumptions);
        EditionMemory(request, row, findings, assumptions);
        DatabasesPerInstance(request, findings);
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

    private static void FileSizes(IReadOnlyList<DatabaseFileSize> files, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        var dataCap = PlatformLimitReference.EngineCap("data file size")!;
        var logCap = PlatformLimitReference.EngineCap("log file size")!;
        var ranked = new List<(SqlLimitFinding Finding, double Ratio)>();
        foreach (var f in files)
        {
            var kind = f.IsLog ? "log" : "data";
            var subject = $"{f.DatabaseName} {f.FileName}";
            if (f.MaxSizeMb == 0d)
            {
                // max_size 0 is growth disabled: the file stays at its current size.
                ranked.Add((new(
                    SqlLimitKind.FileSize,
                    subject,
                    f.SizeMb,
                    new($"{kind} file size", f.SizeMb, "MB", "the file's current size, because its growth is disabled"),
                    Crossed: false,
                    Untested: false,
                    $"The {kind} file {f.FileName} in {f.DatabaseName} cannot grow past {Mb(f.SizeMb)}, because its growth is disabled.",
                    null,
                    null,
                    null), 1d));
                continue;
            }

            var engine = f.IsLog ? logCap : dataCap;
            var ownMax = f.MaxSizeMb is > 0 ? f.MaxSizeMb.Value : (double?)null;
            var useOwn = ownMax is not null && ownMax.Value < engine.Value;
            var cap = useOwn ? ownMax!.Value : engine.Value;
            var basis = useOwn
                ? $"the file's max size of {Mb(cap)}"
                : $"the engine's {Tb(engine.Value)} {kind} file cap";
            ranked.Add((new(
                SqlLimitKind.FileSize,
                subject,
                f.SizeMb,
                new($"{kind} file size", cap, "MB", basis),
                f.SizeMb >= cap,
                Untested: false,
                $"The {kind} file {f.FileName} in {f.DatabaseName} is {Mb(f.SizeMb)} of {basis}.",
                useOwn ? null : engine.SourceUrl,
                useOwn ? null : engine.CheckedOn,
                null), f.SizeMb / cap));
        }

        var ordered = ranked.OrderByDescending(x => x.Finding.Crossed).ThenByDescending(x => x.Ratio).Select(x => x.Finding).ToList();
        var listed = ordered.Where(x => x.Crossed).Concat(ordered.Where(x => !x.Crossed).Take(NearestFilesListed)).ToList();
        findings.AddRange(listed);
        var rest = ordered.Count - listed.Count;
        if (rest > 0)
        {
            assumptions.Add(new("files_not_listed",
                $"{rest.ToString("N0", Inv)} more files are further from their caps and are not listed."));
        }
    }

    private static void DatabaseSizes(SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings)
    {
        if (row is null || row.MaxDatabaseSizeMb is not { } cap || r.Files.Count == 0)
        {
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

        if (row.MaxCores is not { } coreCap)
        {
            assumptions.Add(new("edition_cores_os_maximum",
                $"{row.ProductName} can use the operating system maximum of cores, so no edition core limit applies."));
            return;
        }

        var cap = coreCap;
        var basis = $"the most cores {row.ProductName} can use";
        if (row.Platform == PerfCastPlatform.SqlServer
            && row.MaxSockets is { } maxSockets
            && r.SocketCount is { } sockets and > 0
            && r.CoresPerSocket is { } perSocket and > 0
            && maxSockets * perSocket < coreCap)
        {
            // The edition uses the lesser of its sockets and its cores, so on this socket size the socket cap binds first.
            cap = maxSockets * perSocket;
            basis = $"the most cores {row.ProductName} can use on {perSocket.ToString(Inv)} cores per socket";
            var socketsCrossed = sockets > maxSockets;
            findings.Add(new(
                SqlLimitKind.EditionSockets,
                "sockets",
                sockets,
                new("sockets", maxSockets, "sockets", $"the most sockets {row.ProductName} can use"),
                socketsCrossed,
                Untested: false,
                socketsCrossed
                    ? $"This server presents {Count(sockets, "socket")} of {Count(perSocket, "core")}, and {row.ProductName} can use {Count(maxSockets, "socket")}, so it can use {Count(cap, "core")}."
                    : $"This server presents {Count(sockets, "socket")} of {Count(perSocket, "core")}. {row.ProductName} can use {Count(maxSockets, "socket")}, so at this socket size it can use {Count(cap, "core")}.",
                row.SourceUrl,
                row.CheckedOn,
                null));
        }

        var who = row.Platform == PerfCastPlatform.SqlServer ? "this edition" : "this tier";
        var limit = new SqlLimitValue("cores", cap, "cores", basis);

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
        if (row is null || row.MaxMemoryMb is not { } cap)
        {
            return;
        }

        if (r.BufferPoolMb is not { } used)
        {
            assumptions.Add(new("edition_memory_not_read",
                $"No buffer pool size was collected in the window, so memory is not compared with the buffer pool memory {row.ProductName} can use."));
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
            $"The buffer pool uses {Mb(used)}, and {row.ProductName} can use {Mb(cap)} for the buffer pool.",
            row.SourceUrl,
            row.CheckedOn,
            null));
    }

    private static void DatabasesPerInstance(SqlLimitsRequest r, List<SqlLimitFinding> findings)
    {
        if (r.DatabaseCount is not { } count || r.Edition.Platform != PerfCastPlatform.SqlServer)
        {
            return;
        }

        var engine = PlatformLimitReference.EngineCap("databases per instance")!;
        var cap = engine.Value;
        findings.Add(new(
            SqlLimitKind.DatabasesPerInstance,
            "databases",
            count,
            new("databases per instance", cap, "databases", "the most databases per instance SQL Server allows"),
            count >= cap,
            Untested: false,
            $"The instance has {count.ToString("N0", Inv)} databases of the {cap.ToString("N0", Inv)} SQL Server allows.",
            engine.SourceUrl,
            engine.CheckedOn,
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
                c.AtLimit,
                Untested: false,
                $"The identity column {name} is {c.PercentUsed.ToString("0.##", Inv)}% used{when} (from get_identity_capacity).",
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

    private static string Count(int n, string unit) => n.ToString("N0", Inv) + " " + unit + (n == 1 ? string.Empty : "s");

    private static string Multiplier(double m) => m.ToString("0.##", Inv) + "x";

    private static string Mb(double mb) => mb.ToString("N0", Inv) + " MB";

    private static string Tb(double mb) => (mb / (1024d * 1024d)).ToString("0.#", Inv) + " TB";
}
