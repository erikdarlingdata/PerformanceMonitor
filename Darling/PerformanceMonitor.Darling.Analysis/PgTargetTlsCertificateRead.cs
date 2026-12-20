/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12189: <c>PG_TLS_CERT_EXPIRY</c>. One fact whose value is the days left on the TLS certificate the target last presented to the collector
    /// (negative once it is past <c>NotAfter</c>), read from <c>config.pg_server_certificate</c> against the end of the window. Emitted whenever a
    /// certificate was captured, so <c>get_analysis_facts</c> shows it, and the scorer decides whether it is a finding. <c>not_after_unix</c> and
    /// <c>seen_age_hours</c> ride on the fact, and <c>stale</c> is 1 when the certificate was last seen more than
    /// <see cref="PgTargetScorer.TlsCertStaleHours"/> hours before the end of the window. A server reached without TLS has no certificate and gets no fact. <c>not_yet_valid</c> is 1 when
    /// <c>NotBefore</c> is after the end of the window.
    /// </summary>
    private async Task ReadTlsCertificateFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            var row = await PgServerCertificateTable.ReadAsync(connection, context.ServerId, context.CancellationToken);
            if (row is null || row.State != PgServerCertificateTable.StatePresented || row.NotAfterUtc is not { } notAfter)
            {
                return;
            }

            var now = AsNaive(context.TimeRangeEnd);
            var fact = new Fact
            {
                Source = PgTargetSources.KernelSource,
                Key = PgTargetFactKeys.TlsCertificateExpiry,
                Value = (notAfter - now).TotalDays,
                ServerId = context.ServerId,
            };
            var ageHours = Math.Max(0, (now - row.SeenUtc).TotalHours);
            fact.Metadata[PgTargetScorer.TlsCertNotAfterUnixKey] = new DateTimeOffset(notAfter, TimeSpan.Zero).ToUnixTimeSeconds();
            fact.Metadata[PgTargetScorer.TlsCertSeenAgeHoursKey] = ageHours;
            if (row.NotBeforeUtc is { } notBefore)
            {
                fact.Metadata[PgTargetScorer.TlsCertNotBeforeUnixKey] = new DateTimeOffset(notBefore, TimeSpan.Zero).ToUnixTimeSeconds();
                fact.Metadata[PgTargetScorer.TlsCertNotYetValidKey] = notBefore > now ? 1 : 0;
            }

            fact.Metadata[PgTargetScorer.TlsCertStaleKey] = ageHours > PgTargetScorer.TlsCertStaleHours ? 1 : 0;
            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
