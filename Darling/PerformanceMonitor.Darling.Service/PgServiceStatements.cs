/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The statements the service sends a PostgreSQL target that are known at startup (#7681), registered before the first collector
/// runs: <see cref="PgOwnStatement"/> only fills as <see cref="PgOwnStatement.Mark"/> runs. Collectors come from
/// <see cref="CollectorCatalog.All"/>. Target-dependent text is registered from the default context and again when first sent
/// (see <c>PgStatementText.UpsertSql</c>).
/// </summary>
internal static class PgServiceStatements
{
    /// <summary>The probe and helper statements outside the collectors, without their markers.</summary>
    internal static IReadOnlyList<string> ProbeTexts { get; } = new[]
    {
        PgFileSettingsCapability.ProbeSql,
        PgLogFormatCapability.ProbeSql,
        PgLogFormatCapability.ErrorVerbositySql,
        PgReadBinaryFileCapability.ProbeSql,
        PgCurrentLogFileCapability.ProbeSql,
        PgControlCheckpointCapability.ProbeSql,
        DarlingCollectorRunner.LogTimezoneReadSql,
        DarlingCollectorRunner.PgExtensionSchemasSql,
        DarlingCollectorRunner.PgSettingExistsSql,
        DarlingServerConnector.PostgresDetectionQueryText,
        DarlingServerConnector.PostgresWaitSamplingProbeQueryText,
        DarlingServerConnector.PostgresIdentityQueryText,
        DarlingServerConnector.PostgresIdentityPrivilegeQueryText,
        PostgresTargetProvider.SearchPathSql,
        HypotheticalIndexExperiment.ExperimentNamesSql,
        /* #9062: the local work_mem statement in front of the statement-statistics read and the text fetch. */
        PgReadWorkMem.SetSql(PgStatementStatsCollector.WorkMemBytesPerEntry),
        PgReadWorkMem.SetSql(PgReadWorkMem.StatementTextBytesPerEntry),
    };

    /// <summary>
    /// Each catalog PostgreSQL collector's statement for a default context. One that needs a target goes to
    /// <paramref name="needsTarget"/> (<c>pg_cpu_utilization</c> has no SQL route, <c>pg_log_events</c> needs the log route and key).
    /// Any other failure goes to <paramref name="unbuildable"/>.
    /// </summary>
    internal static List<string> CollectorTexts(List<string>? unbuildable = null, List<string>? needsTarget = null)
    {
        var texts = new List<string>();
        foreach (var definition in CollectorCatalog.All)
        {
            if (definition.TargetEngine != CollectorTargetEngine.PostgreSql)
            {
                continue;
            }

            try
            {
                var query = definition.BuildQueryUntyped(new CollectorContext
                {
                    ServerId = 0,
                    ServerName = string.Empty,
                    CollectionTime = DateTime.UtcNow,
                    Deltas = new CollectorDeltaCalculator(),
                    Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
                });
                if (query is not null)
                {
                    texts.Add(query.Text);
                }
            }
            catch (Exception ex) when (ex is NotSupportedException or InvalidOperationException)
            {
                needsTarget?.Add(definition.Name);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                unbuildable?.Add(definition.Name);
            }
        }

        return texts;
    }

    /// <summary>Registers every statement above. Called once, before the first collector can run.</summary>
    internal static void Register()
    {
        foreach (var text in CollectorTexts())
        {
            PgOwnStatement.RegisterKnown(text);
        }

        foreach (var text in ProbeTexts)
        {
            PgOwnStatement.RegisterKnown(text);
        }

        /* The named-zone statements are marked where they are declared, so reading the fields registers them. */
        _ = PgLogNamedZone.ResolveSql.Length + PgLogNamedZone.ResolveKnownZoneSql.Length;
    }
}
