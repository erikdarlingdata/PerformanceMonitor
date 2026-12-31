/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Runs a query with SET STATISTICS XML ON and returns only the actual plan XML, discarding the data result sets.
/// <para>Shared by every edition. It ALWAYS re-runs the query and applies its side effects, so callers must gate it
/// behind informed consent (see <see cref="QueryModificationDetector"/>).</para>
/// </summary>
public static class ActualPlanExecutor
{
    /// <summary>The repro-header product name used when a caller does not pass one (the Dashboard's original value).</summary>
    public const string DefaultProductName = "SQL Server Performance Monitor";

    /// <summary>Executes the query text and captures the actual execution plan XML.</summary>
    /// <param name="connectionString">Connection string to the target server.</param>
    /// <param name="databaseName">Database context for execution.</param>
    /// <param name="queryText">The query text to execute.</param>
    /// <param name="planXml">Optional estimated plan XML, for SET options and parameters.</param>
    /// <param name="isolationLevel">Optional transaction isolation level.</param>
    /// <param name="isAzureSqlDb">If true, skips USE [database] in the repro script.</param>
    /// <param name="timeoutSeconds">Command timeout in seconds (0 = no timeout).</param>
    /// <param name="cancellationToken">Cancellation token for user abort.</param>
    /// <param name="productName">Product name stamped in the repro header (per-edition).</param>
    /// <returns>The actual execution plan XML, or null if no plan was captured.</returns>
    public static async Task<string?> ExecuteForActualPlanAsync(
        string connectionString,
        string databaseName,
        string queryText,
        string? planXml,
        string? isolationLevel,
        bool isAzureSqlDb,
        int timeoutSeconds,
        CancellationToken cancellationToken,
        string productName = DefaultProductName)
    {
        return await ExecuteForActualPlanAsync(
            connectionString, databaseName, queryText, planXml, isolationLevel, isAzureSqlDb, timeoutSeconds,
            productName, RunOnServerAsync, cancellationToken);
    }

    /// <summary>Runs a built batch against the server and returns the captured plan: the production run the
    /// internal overload takes as its seam, so Darling.Tests can see the batch without a SQL Server.</summary>
    private static async Task<string?> RunOnServerAsync(
        string connectionString, string databaseName, string fullScript, bool isAzureSqlDb, int timeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(ConnectionStringFor(connectionString, databaseName, isAzureSqlDb));
        await connection.OpenAsync(cancellationToken);

        using var command = new SqlCommand(fullScript, connection);
        command.CommandTimeout = timeoutSeconds;

        /* Wire cancellation token to SqlCommand.Cancel() for clean abort */
        await using var registration = cancellationToken.Register(() =>
        {
            try { command.Cancel(); } catch { /* best effort */ }
        });

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await CapturePlanXmlAsync(new SqlActualPlanReader(reader), cancellationToken);
    }

    /// <summary>The connection string for a run in <paramref name="databaseName"/>. A blank name keeps the connection's own
    /// database.</summary>
    internal static string ConnectionStringFor(string connectionString, string? databaseName, bool isAzureSqlDb)
    {
        var builder = new SqlConnectionStringBuilder(connectionString);
        if (!string.IsNullOrWhiteSpace(databaseName) && !isAzureSqlDb)
        {
            builder.InitialCatalog = databaseName;
        }

        return builder.ConnectionString;
    }

    /// <summary>The executor with the server run replaced by <paramref name="run"/>; everything before the run (the
    /// refusal check and the batch build) is the production path.</summary>
    internal static async Task<string?> ExecuteForActualPlanAsync(
        string connectionString,
        string databaseName,
        string queryText,
        string? planXml,
        string? isolationLevel,
        bool isAzureSqlDb,
        int timeoutSeconds,
        string productName,
        Func<string, string, string, bool, int, CancellationToken, Task<string?>> run,
        CancellationToken cancellationToken)
    {
        /* #4348: a collector that withheld a statement stored the marker in its place. Re-running that would send
           the marker as a comment, capture no plan, and look like the query ran; say what happened instead. */
        /* An old stored statement the filter would withhold today (a row written before the filter was on) is
           judged the same way and refused with the same sentence: Text returns the same instance for clean text. */
        if (queryText.Trim() == SensitiveStatements.PlaceholderText
            || !ReferenceEquals(SensitiveStatements.Text(queryText), queryText))
        {
            throw new InvalidOperationException(
                "This statement's text was withheld (#4348), so it cannot be run to capture an actual plan.");
        }

        /* Build the repro script (includes SET options from plan XML via #233) */
        var reproScript = ReproScriptBuilder.BuildReproScript(
            queryText, databaseName, planXml, isolationLevel,
            source: "Actual Plan Capture", isAzureSqlDb: isAzureSqlDb,
            productName: productName);

        /* Wrap with SET STATISTICS XML ON/OFF */
        var sb = new StringBuilder();
        sb.AppendLine("SET STATISTICS XML ON;");
        sb.AppendLine(reproScript);
        sb.AppendLine("SET STATISTICS XML OFF;");

        var fullScript = sb.ToString();

        try
        {
            return await run(connectionString, databaseName, fullScript, isAzureSqlDb, timeoutSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && cancellationToken.IsCancellationRequested)
        {
            /* SqlCommand.Cancel ends a run with a SqlException, which the callers would show as a failure (#13989). */
            throw new OperationCanceledException(ex.Message, ex, cancellationToken);
        }
    }

    /// <summary>
    /// The name the server gives the column of a plan result set. A query can return showplan XML of its own, such as
    /// one that reads <c>sys.dm_exec_query_plan</c>, so the text alone does not say a result is a plan of this run.
    /// </summary>
    internal const string PlanColumnName = "Microsoft SQL Server 2005 XML Showplan";

    /// <summary>
    /// Walks every result set of the SET-STATISTICS-XML batch, discarding data rows and capturing the single-column row
    /// that begins with <c>&lt;ShowPlanXML</c> and is named <see cref="PlanColumnName"/>. The last plan result set wins.
    /// Throws when no plan was captured and a one-row result was skipped only for its name. Pure over an
    /// <see cref="IActualPlanResultReader"/> so tests use a scripted reader.
    /// </summary>
    internal static async Task<string?> CapturePlanXmlAsync(IActualPlanResultReader reader, CancellationToken cancellationToken)
    {
        string? capturedPlanXml = null;
        string? otherName = null;

        /* Iterate all result sets. SET STATISTICS XML ON causes SQL Server to append a plan XML result set
           after each statement's data result set. The plan result set has a single row with a single XML
           column. */
        do
        {
            if (reader.FieldCount == 1 && await reader.ReadAsync(cancellationToken))
            {
                var value = reader.GetStringValue(0);
                var isShowPlan = value != null && value.TrimStart().StartsWith("<ShowPlanXML", StringComparison.Ordinal);
                var name = reader.GetName(0);
                if (isShowPlan && name == PlanColumnName)
                {
                    /* This is a plan XML result set — capture it */
                    capturedPlanXml = value;
                }
                else
                {
                    /* Data result set — consume and discard remaining rows */
                    var rows = 1;
                    while (await reader.ReadAsync(cancellationToken)) rows++;
                    if (isShowPlan && rows == 1) otherName ??= name;
                }
            }
            else
            {
                /* Multi-column data result set — consume and discard all rows */
                while (await reader.ReadAsync(cancellationToken)) { }
            }
        }
        while (await reader.NextResultAsync(cancellationToken));

        if (capturedPlanXml == null && otherName != null)
        {
            /* A server that names the column of its plans differently would otherwise give "no plan" with no reason. */
            var named = otherName.Length == 0 ? "has no name" : $"is named \"{otherName}\"";
            throw new InvalidOperationException(
                $"No plan captured. A result holding showplan XML was not taken for one: its column {named}, "
                + $"and a plan's column is named \"{PlanColumnName}\".");
        }

        return capturedPlanXml;
    }

    /// <summary>
    /// The minimal result-set surface <see cref="CapturePlanXmlAsync"/> needs — a seam so the capture loop is
    /// unit-testable without a live SqlDataReader (which is sealed and un-fakeable).
    /// </summary>
    internal interface IActualPlanResultReader
    {
        int FieldCount { get; }

        Task<bool> ReadAsync(CancellationToken cancellationToken);

        Task<bool> NextResultAsync(CancellationToken cancellationToken);

        /// <summary>The ordinal's column name.</summary>
        string GetName(int ordinal);

        /// <summary>The ordinal's value as a string (matches the original <c>GetValue(0)?.ToString()</c>).</summary>
        string? GetStringValue(int ordinal);
    }

    /// <summary>The production adapter over a real <see cref="SqlDataReader"/>.</summary>
    private sealed class SqlActualPlanReader : IActualPlanResultReader
    {
        private readonly SqlDataReader _reader;

        public SqlActualPlanReader(SqlDataReader reader) => _reader = reader;

        public int FieldCount => _reader.FieldCount;

        public Task<bool> ReadAsync(CancellationToken cancellationToken) => _reader.ReadAsync(cancellationToken);

        public Task<bool> NextResultAsync(CancellationToken cancellationToken) => _reader.NextResultAsync(cancellationToken);

        public string GetName(int ordinal) => _reader.GetName(ordinal);

        public string? GetStringValue(int ordinal) => _reader.GetValue(ordinal)?.ToString();
    }
}
