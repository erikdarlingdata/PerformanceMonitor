/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary><c>get_pg_capacity_forecast</c> (#12770): computed on read from the stored series.</summary>
[McpServerToolType]
public sealed class DarlingMcpPgCapacityForecastTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_capacity_forecast"), Description(
        "When a PostgreSQL server runs out of disk, transaction IDs, MultiXacts, sequence values or connections, soonest first. <<GUIDE>> " +
        "Each resource has its own reason word and sentence: dated, at_limit, more_than_a_year, growth_uneven, not_growing, too_little_history, stale (nothing in 3 days), " +
        "no_data, read_failed, aurora_storage_grows, horizondb_storage_grows, alloydb_storage_grows, no_host_statistics, limit_not_collected, freeze_not_due, freezing_keeping_up, setting_not_collected, no_limit. " +
        "A date is a UTC day, at most 365 days ahead, given only when the short and long lines agree (disk and connections 14 and 30 days, database size 14 and 60). " +
        "A fall of 10% or more between days starts the history again. Disk is used bytes per volume (limit: RDS autoscaling maximum, Azure read-only point, Cloud SQL present disk size), connections the highest daily peak of the last 7 days " +
        "against max_connections less the reserved slots, read at limit_collected (stale after 3 days, too). Transaction IDs and MultiXacts give days_left at the average daily rise, and a date only when a freeze is due and the age is not falling. " +
        "Databases have growth and a size in 90 days, never a full date. Sequences use the get_pg_sequence_capacity rate. Lists are capped at 10 and say how many were left out.")]
    public static async Task<string> GetPgCapacityForecast(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(24, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(
                postgres, resolved.ServerId, resolved.DisplayName, "pg_database_stats", cancellationToken);
            if (notCollected != null) return notCollected;

            var data = await DarlingPgCapacityForecastReader.ReadAsync(postgres, resolved.ServerId, windowEnd, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);
            var forecast = PgCapacityForecast.Build(data, windowEnd);
            return Serialize(resolved.DisplayName, forecast);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_capacity_forecast", ex);
        }
    }

    internal static string Serialize(string server, PgCapacityForecastResult f) =>
        JsonSerializer.Serialize(new
        {
            server,
            as_of = f.AsOfUtc.ToString("o", CultureInfo.InvariantCulture),
            soonest = f.Soonest is null ? null : new
            {
                resource = f.Soonest.Resource,
                name = f.Soonest.Name,
                date = Day(f.Soonest.DateUtc),
                days_left = Round(f.Soonest.DaysLeft),
            },
            disk = new
            {
                reason = f.Disk.Reason,
                sentence = f.Disk.Sentence,
                volumes = f.Disk.Volumes.Select(Series).ToList(),
                volumes_left_out = f.Disk.VolumesLeftOut,
            },
            transaction_ids = Ids(f.TransactionIds),
            multixacts = Ids(f.MultiXacts),
            sequences = new
            {
                reason = f.Sequences.Reason,
                sentence = f.Sequences.Sentence,
                sequences = f.Sequences.Sequences.Select(s => new
                {
                    database = s.DatabaseName,
                    schema = s.SchemaName,
                    sequence = s.SequenceName,
                    reason = s.Reason,
                    date = Day(s.DateUtc),
                    days_left = Round(s.DaysLeft),
                    percent_used = Round(s.PercentUsed),
                }).ToList(),
                sequences_left_out = f.Sequences.SequencesLeftOut,
            },
            connections = Series(f.Connections),
            databases = new
            {
                reason = f.Databases.Reason,
                sentence = f.Databases.Sentence,
                databases = f.Databases.Databases.Select(d => new
                {
                    database = d.DatabaseName,
                    reason = d.Reason,
                    size_bytes = d.SizeBytes,
                    growth_bytes_per_day = Round(d.GrowthBytesPerDay),
                    size_in_90_days_bytes = Round(d.SizeIn90DaysBytes),
                    latest_sample = Instant(d.LatestSampleUtc),
                }).ToList(),
                databases_left_out = f.Databases.DatabasesLeftOut,
            },
        }, McpHelpers.JsonOptions);

    private static object Series(PgSeriesForecast s) => new
    {
        name = s.Name,
        reason = s.Reason,
        sentence = s.Sentence,
        date = Day(s.DateUtc),
        days_left = Round(s.DaysLeft),
        used = Round(s.Used),
        limit = Round(s.Limit),
        growth_per_day = Round(s.GrowthPerDay),
        latest_sample = Instant(s.LatestSampleUtc),
        limit_collected = Instant(s.LimitAtUtc),
    };

    private static object Ids(PgWraparoundForecast w) => new
    {
        reason = w.Reason,
        sentence = w.Sentence,
        date = Day(w.DateUtc),
        days_left = Round(w.DaysLeft),
        burn_per_day = Round(w.BurnPerDay),
        ids_remaining = w.IdsRemaining,
        oldest_database = w.OldestDatabase,
        oldest_age = w.OldestAge,
    };

    private static string? Day(DateTime? date) => date?.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private static string? Instant(DateTime? at) =>
        at is { } t ? DateTime.SpecifyKind(t, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    private static double? Round(double? value) => value is { } v ? Math.Round(v, 4) : null;
}
