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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12362 part C: the vacuum advice of <c>get_pg_autovacuum_health</c>, read from the store and built into recommendations in ONE place, so the
/// MCP tool, the web dashboard (which serves that tool's answer) and the Viewer show the same items from the same rules.
/// </summary>
public static class DarlingPgVacuumAdvice
{
    /// <summary>Tables the advice names at most, worst first. One more is read, so a 51st behind table is reported as <see cref="Section.TablesTruncated"/>.</summary>
    public const int TableCap = 50;

    /// <summary>The advice and whether more tables fell behind than it names.</summary>
    public sealed record Section(PgVacuumRecommendations.Result Result, bool TablesTruncated);

    /// <summary>The engine facts that decide whether the SQL of a recommendation can be applied or needs the provider's parameter group.</summary>
    public sealed record EngineFacts(string? EngineKind, AwsRdsKind AwsRdsKind);

    /// <summary>The relation a due row's freeze item names, as the log names a vacuumed table: the owner of a TOAST table, else the relation itself.</summary>
    private static string RunRelation(DarlingPgWraparoundTablesReader.PgWraparoundTableRow r) =>
        string.Equals(r.RelKind, "t", StringComparison.Ordinal) && !string.IsNullOrEmpty(r.OwnerTable)
            ? $"{r.OwnerSchema}.{r.OwnerTable}"
            : $"{r.SchemaName}.{r.RelationName}";

    /// <summary>A store below the rung that made the table has no such table (SQLSTATE 42P01), which is an expected skip and not a failed read (#12514).</summary>
    private static bool IsMissingTable(Exception ex) => ex is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable };

    /// <summary>
    /// Whether the exception of a skipped source is a failed read (#12514). A cancelled call can fault as a driver or disposed-source exception
    /// and not as a cancellation, so it is an expected skip, and so is a missing table when <paramref name="missingTableIsExpected"/> is set.
    /// </summary>
    internal static bool IsFailedRead(Exception ex, bool missingTableIsExpected, CancellationToken cancellationToken) =>
        !cancellationToken.IsCancellationRequested && !(missingTableIsExpected && IsMissingTable(ex));

    private const string EngineSql = @"
SELECT engine_kind, is_aws_rds, is_aws_rds_web_or_express
FROM servers
WHERE server_id = $1";

    /// <summary>The server's engine kind and Amazon RDS kind from the registry, the facts <see cref="ReadAsync"/> needs. None when the registry has no row.</summary>
    public static async Task<EngineFacts> ReadEngineAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(EngineSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new EngineFacts(null, AwsRdsKind.None);
        }

        var kind = reader.IsDBNull(0) ? null : reader.GetString(0);
        var isAwsRds = !reader.IsDBNull(1) && reader.GetBoolean(1);
        var webOrExpress = !reader.IsDBNull(2) && reader.GetBoolean(2);
        return new EngineFacts(kind, CollectorEngineCapability.AwsRdsKindOf(isAwsRds, webOrExpress));
    }

    /// <summary>
    /// The stored table samples, the table's autovacuum log runs, wraparound ages, worker saturation and worker progress samples turned into advice by
    /// <see cref="PgVacuumRecommendations"/>. Advice only: nothing here runs. A source the store cannot read (a store without the worker table, no
    /// config snapshot) leaves its items out and the result's limits say which. <paramref name="skipped"/> hears each skipped source with its exception
    /// and whether the read failed (true) or is an expected skip (false, #12514): a store without the table, or a cancelled call (<see cref="IsFailedRead"/>).
    /// </summary>
    public static async Task<Section> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end,
        Func<CancellationToken, Task<EngineFacts>> readEngine, Action<string, Exception, bool>? skipped, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(readEngine);

        var behind = await DarlingPgVacuumAdviceReader.ReadTablesAsync(
            postgres, serverId, start, end, PgVacuumRecommendations.MinBehindSamples, PgVacuumRecommendations.MinLiveTuples, TableCap + 1, cancellationToken);
        var tablesTruncated = behind.Count > TableCap;
        var named = behind.Take(TableCap).ToList();

        /* #12362 part B: the table's own automatic vacuum runs from the server log. A read that fails (#12504) or finds no run for these tables leaves
           the advice on the statistics views, and the limits say which. Vacuum runs only, one more than the cap: analyze runs would use up the cap, and
           the extra run is what tells "at least the cap" from an exact count. */
        var runsByTable = new Dictionary<(string? Database, string Relation), List<PgVacuumRecommendations.LogRun>>();
        var logReadFailed = false;
        try
        {
            var runs = await DarlingPgLogEventReader.GetAutovacuumVacuumRunsAsync(
                postgres, serverId, start, end,
                named.Select(r => $"{r.SchemaName}.{r.TableName}").Distinct(StringComparer.Ordinal).ToList(),
                PgVacuumRecommendations.LogRunsReadPerTable + 1, cancellationToken);
            foreach (var run in runs)
            {
                var key = (run.DatabaseName, run.RelationName);
                if (!runsByTable.TryGetValue(key, out var list))
                {
                    runsByTable[key] = list = [];
                }

                list.Add(new PgVacuumRecommendations.LogRun(run.IsAnalyze, run.DurationMs, run.TuplesRemoved, run.WalBytes));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            skipped?.Invoke("the autovacuum log runs could not be read for the recommendations", ex, IsFailedRead(ex, false, cancellationToken));
            runsByTable.Clear();
            logReadFailed = true;
        }

        /* The settings are read once, by whichever part asks first. */
        List<DarlingPgServerConfigReader.PgConfigRow>? config = null;
        async Task<List<DarlingPgServerConfigReader.PgConfigRow>> ReadConfigAsync() =>
            config ??= await DarlingPgServerConfigReader.GetCurrentConfigAsync(postgres, serverId, 2000, cancellationToken);

        /* PostgreSQL 18's cap on a table's trigger line. A server without the setting, or a read that fails, leaves the advice as it is without a cap. */
        long? vacuumMaxThreshold = null;
        if (named.Count > 0)
        {
            try
            {
                var setting = (await ReadConfigAsync()).FirstOrDefault(r => string.Equals(r.Name, "autovacuum_vacuum_max_threshold", StringComparison.Ordinal)).Setting;
                if (long.TryParse(setting, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var max))
                {
                    vacuumMaxThreshold = max;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                skipped?.Invoke("the server settings could not be read for the trigger advice", ex, IsFailedRead(ex, false, cancellationToken));
            }
        }

        /* #14569: an open transaction can keep a table's dead rows. A read that fails leaves the advice without it. */
        var openTransactions = new Dictionary<string, PgVacuumRecommendations.OpenTransactionBasis>(StringComparer.Ordinal);
        if (named.Count > 0)
        {
            try
            {
                foreach (var x in await DarlingPgVacuumAdviceReader.ReadOpenTransactionsAsync(postgres, serverId, start, end, cancellationToken))
                {
                    openTransactions[x.DatabaseName] = new PgVacuumRecommendations.OpenTransactionBasis(
                        x.Pid, x.ApplicationName, x.UserName, x.State, x.DurationMs, x.StartedAtUtc);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                skipped?.Invoke("the open transactions could not be read for the trigger advice", ex, IsFailedRead(ex, false, cancellationToken));
                openTransactions.Clear();
            }
        }

        var tables = named
            .Select(r =>
            {
                var relation = $"{r.SchemaName}.{r.TableName}";
                /* The database the log named first; a run stored before the parser lifted its database matches on the relation alone, as the tool's
                   own run history does. */
                if (!runsByTable.TryGetValue((r.DatabaseName, relation), out var tableRuns))
                {
                    runsByTable.TryGetValue((null, relation), out tableRuns);
                }

                return new PgVacuumRecommendations.TableBasis(
                    r.DatabaseName, r.SchemaName, r.TableName, r.LiveTuples, r.DeadTuples, r.VacuumThreshold,
                    r.InsertsSinceVacuum, r.InsertVacuumThreshold, r.Samples, r.BehindSamples, r.AutovacuumDisabled, tableRuns, vacuumMaxThreshold,
                    r.BehindSinceUtc, r.DatabaseName is { } database ? openTransactions.GetValueOrDefault(database) : null);
            })
            .ToList();

        var wraparound = new List<PgVacuumRecommendations.WraparoundBasis>();
        List<PgVacuumRecommendations.DatabaseAgeBasis>? databaseAges = null;
        /* A missing table (42P01) is an expected skip only on a read of a table a newer rung made: pg_wraparound_tables (V378) here (#12514). */
        var onRungTable = false;
        try
        {
            var databases = (await DarlingPgWraparoundReader.GetPgWraparoundAsync(postgres, serverId, start, end, includeCleared: false, cancellationToken: cancellationToken))
                .Where(r => r.IsCurrent).ToList();
            var freeze = databases.ToDictionary(r => r.DatabaseName, r => r.AutovacuumFreezeMaxAge, StringComparer.Ordinal);
            onRungTable = true;
            var listRows = await DarlingPgWraparoundTablesReader.ReadAsync(postgres, serverId, start, end, null, cancellationToken);
            var due = listRows
                .Where(r => r.XidAge is { } age && r.DatabaseName is { } db && freeze.TryGetValue(db, out var max) && PgFreezeState.IsDue(age, max) && r.IsTemp != true)
                .ToList();

            /* #12430: the newest automatic vacuum run of each due table (its owner for a TOAST table) from the same server log runs the table advice reads. A
               run after the age was sampled means the sampled age is stale, so the table gets no freeze item from it. A log that is not read leaves the item in. */
            var runAt = new Dictionary<(string? Database, string Relation), DateTime>();
            if (due.Count > 0)
            {
                try
                {
                    var runs = await DarlingPgLogEventReader.GetAutovacuumVacuumRunsAsync(
                        postgres, serverId, start, end, due.Select(RunRelation).Distinct(StringComparer.Ordinal).ToList(), 1, cancellationToken);
                    foreach (var run in runs)
                    {
                        var key = (run.DatabaseName, run.RelationName);
                        if (!runAt.TryGetValue(key, out var seen) || run.OccurredAtUtc > seen)
                        {
                            runAt[key] = run.OccurredAtUtc;
                        }
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    skipped?.Invoke("the autovacuum log runs could not be read for the freeze advice", ex, IsFailedRead(ex, false, cancellationToken));
                    runAt.Clear();
                }
            }

            foreach (var r in listRows)
            {
                if (r.XidAge is { } age && r.DatabaseName is { } db && freeze.TryGetValue(db, out var max))
                {
                    DateTime? lastRun = null;
                    var relation = RunRelation(r);
                    if (runAt.TryGetValue((db, relation), out var at) || runAt.TryGetValue((null, relation), out at))
                    {
                        lastRun = at;
                    }

                    wraparound.Add(new PgVacuumRecommendations.WraparoundBasis(
                        db, r.SchemaName, r.RelationName, r.RelKind, r.OwnerSchema, r.OwnerTable, age, max, r.IsTemp == true, r.CapturedAt, lastRun));
                }
            }

            /* #12430: without a capture of the list at all (the hourly collector has not run in the window) there is nothing to compare a database age with. */
            if (listRows.Count > 0)
            {
                var capturedAt = listRows.GroupBy(r => r.DatabaseName).ToDictionary(g => g.Key ?? "", g => g.Max(r => r.CapturedAt), StringComparer.Ordinal);
                databaseAges = databases
                    .Select(d => new PgVacuumRecommendations.DatabaseAgeBasis(
                        d.DatabaseName, d.FrozenXidAge, d.AutovacuumFreezeMaxAge, d.MeasuredAt, capturedAt.TryGetValue(d.DatabaseName, out var c) ? c : null))
                    .ToList();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            skipped?.Invoke("the wraparound ages could not be read for the recommendations", ex, IsFailedRead(ex, onRungTable, cancellationToken));
            databaseAges = null;
        }

        PgVacuumRecommendations.ServerBasis? server = null;
        List<PgVacuumRecommendations.IndexPhaseBasis>? indexPhase = null;
        var rdsSettings = false;
        /* pg_autovacuum_workers (V379) is the rung table here, pg_server_config is not (#12514). */
        onRungTable = true;
        try
        {
            var window = await DarlingPgAutovacuumWorkersReader.ReadWindowAsync(postgres, serverId, start, end, cancellationToken);
            var readable = window.Samples - window.UnreadableSamples;
            if (readable > 0)
            {
                long? maxWorkers = null, costLimit = null, vacuumCostLimit = null;
                onRungTable = false;
                foreach (var row in await ReadConfigAsync())
                {
                    /* RDS for PostgreSQL has no engine kind of its own (it is "postgres", like a self-hosted server), and its endpoint is not stored. Its
                       rds.* settings (rds.extensions and the rest) are in the config snapshot, and ALTER SYSTEM is refused there. */
                    if (row.Name is not null && row.Name.StartsWith("rds.", StringComparison.Ordinal))
                    {
                        rdsSettings = true;
                    }

                    if (row.Setting is null || !long.TryParse(row.Setting, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var value))
                    {
                        continue;
                    }

                    if (string.Equals(row.Name, "autovacuum_max_workers", StringComparison.Ordinal)) maxWorkers = value;
                    else if (string.Equals(row.Name, "autovacuum_vacuum_cost_limit", StringComparison.Ordinal)) costLimit = value;
                    else if (string.Equals(row.Name, "vacuum_cost_limit", StringComparison.Ordinal)) vacuumCostLimit = value;
                }

                onRungTable = true;
                /* A total under the finding's floor holds no run that reaches it, so only a busy server pays for this read. */
                var busyRun = window.SaturatedSamples >= PgTargetScorer.SaturationMinSamples
                    ? await DarlingPgAutovacuumWorkersReader.ReadLongestSaturatedRunAsync(postgres, serverId, start, end, cancellationToken)
                    : window.SaturatedSamples;
                server = new PgVacuumRecommendations.ServerBasis(readable, window.SaturatedSamples, busyRun, maxWorkers, costLimit, vacuumCostLimit);
                indexPhase = (await DarlingPgVacuumAdviceReader.ReadIndexPhaseAsync(postgres, serverId, start, end, cancellationToken))
                    .Select(r => new PgVacuumRecommendations.IndexPhaseBasis(r.DatabaseName, r.Relation, r.Samples, r.IndexPhaseSamples))
                    .ToList();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            skipped?.Invoke("the autovacuum worker samples could not be read for the recommendations", ex, IsFailedRead(ex, onRungTable, cancellationToken));
            server = null;
            indexPhase = null;
        }

        var engine = await readEngine(cancellationToken);
        var managed = rdsSettings || MonitoredEngineKind.IsAurora(engine.EngineKind) || MonitoredEngineKind.IsAzurePostgres(engine.EngineKind)
            || MonitoredEngineKind.IsGooglePostgres(engine.EngineKind) || engine.AwsRdsKind != AwsRdsKind.None;

        var result = PgVacuumRecommendations.Build(
            tables, wraparound, server, indexPhase, managed, (schema, table) => PgIdentifier.Quote(string.IsNullOrEmpty(schema) ? "public" : schema) + "." + PgIdentifier.Quote(table),
            databaseAges, logReadFailed);
        return new Section(result, tablesTruncated);
    }
}
