/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.ComponentModel;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The FinOps MCP surface (#4843): one per-server tool whose <c>view</c> parameter picks a closed set of read-only views. Each view's
/// handler is its own partial file and contributes its line to the served description.
/// </summary>
[McpServerToolType]
public sealed partial class DarlingMcpFinOpsTools
{
    /// <summary>The views <c>get_finops</c> accepts, in the order the description lists them.</summary>
    internal static readonly string[] Views =
    [
        // FinOps web parity (#4843), set A: append new FinOps entries below this line only.
        UtilizationView,
        IndexAnalysisView,
        // FinOps web parity (#4843), set A ends.
        // Two series of changes append here, each to its own set only, so they never edit the same lines.
        // A view line is the view name plus one short clause, about 60 characters; field lists go in the view's guide constant.
        //
        //
        //
        // FinOps web parity (#4843), set B: append new FinOps entries below this line only.
        HighImpactView,
        DatabaseResourcesView,
        ApplicationConnectionsView,
        OptimizationView,
        StorageGrowthView,
        DatabaseSizesView,
        // FinOps web parity (#4843), set B ends.
    ];

    // FinOps web parity (#4843), set A: append new FinOps entries below this line only.
    internal const string SetAViewLines = " " + UtilizationViewLine + " " + IndexAnalysisViewLine;
    internal const string SetAValid = UtilizationView + ", " + IndexAnalysisView + ", ";
    internal const string SetAGuides = " " + UtilizationViewGuide + " " + IndexAnalysisViewGuide;
    // FinOps web parity (#4843), set A ends.
    // Two series append here, each to its own set only. View lines and guide tails each start with a space;
    // Valid entries in set A each end with ", ", and set B's are joined with ", " after the first.
    // A view line is the view name plus one short clause, about 60 characters; field lists go in the view's guide constant.
    //
    //
    //
    // FinOps web parity (#4843), set B: append new FinOps entries below this line only.
    internal const string SetBViewLines = " " + HighImpactViewLine + " " + DatabaseResourcesViewLine + " " + ApplicationConnectionsViewLine + " " + OptimizationViewLine + " " + StorageGrowthViewLine;
    internal const string SetBValid = HighImpactView + ", " + DatabaseResourcesView + ", " + ApplicationConnectionsView + ", " + OptimizationView + ", " + StorageGrowthView + ", " + DatabaseSizesView;
    internal const string SetBGuides = " " + HighImpactViewGuide + " " + DatabaseResourcesViewGuide + " " + ApplicationConnectionsViewGuide + " " + OptimizationViewGuide + " " + StorageGrowthViewGuide + " " + DatabaseSizesViewGuide;
    // FinOps web parity (#4843), set B ends.

    private const int DefaultLimit = 10;
    private const int MaxLimit = 50;

    /// <summary>The largest <c>limit</c> a view takes: 500 for database_sizes (files), index_analysis (recommendations) and the databases
    /// level of storage_growth (#5238), the 50 of the other views' top-N lists for the rest. A default <c>limit</c> keeps the size of a
    /// default call. storage_growth's objects level refuses what is over 20 itself, and its indexes level any non-default <c>limit</c>.</summary>
    internal static int MaxLimitFor(string normalizedView) => normalizedView switch
    {
        // Set A (#4843): append set A's arms below this line only.
        IndexAnalysisView => MaxIndexAnalysisRecommendations,
        // Set B (#4843): append set B's arms below this line only.
        DatabaseSizesView => MaxDatabaseSizeRows,
        StorageGrowthView => MaxStorageGrowthDatabaseRows,
        _ => MaxLimit,
    };

    /// <summary>
    /// Notes the window <paramref name="normalizedView"/> reads on the <see cref="ReadScope"/> for its slow-read row (#5814): the
    /// <paramref name="hoursBack"/> hours ending now. index_analysis and database_sizes read the newest snapshot, and storage_growth and
    /// utilization read a span <c>hours_back</c> does not name, so they note their own (<see cref="ReadStorageGrowthAsync"/>,
    /// <see cref="ReadUtilizationAsync"/>).
    /// </summary>
    internal static void NoteViewWindow(string normalizedView, int hoursBack)
    {
        if (normalizedView is StorageGrowthView or UtilizationView or IndexAnalysisView or DatabaseSizesView)
        {
            return;
        }

        var now = DateTime.UtcNow;
        ReadScope.NoteWindow(now.AddHours(-hoursBack), now);
    }

    /// <summary>
    /// The window-floor notice of a view that windows collected data across several tables (#7010): the LATEST of the tables' floors,
    /// because the view is only as complete as its least-covered table. A probe that fails costs the notice, never the rows
    /// (<see cref="DarlingMcpWindowNotice.ReadAsync"/>).
    /// </summary>
    private static Task<McpWindowNotice> ViewWindowNoticeAsync(
        NpgsqlDataSource postgres, string serverName, int hoursBack, string[] tables, string label, bool emptyAnswer, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        var start = now.AddHours(-hoursBack);
        return DarlingMcpWindowNotice.ReadAsync(
            async () =>
            {
                DateTime? latest = null;
                foreach (var table in tables)
                {
                    latest = DarlingMcpWindowNotice.Later(latest, await DarlingMcpWindowNotice.Probe(postgres, table, serverName, start, now, ct));
                }

                return latest;
            },
            start, now, label, emptyAnswer: emptyAnswer, cancellationToken: ct);
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_finops"), Description(
        "FinOps views for one server, picked by view. Windowed over hours_back, UTC; no as_of." + SetAViewLines + SetBViewLines + " An unknown view is refused with the valid list. <<GUIDE>>" + SetAGuides + SetBGuides)]
    public static async Task<string> GetFinOps(
        NpgsqlDataSource postgres,
        [Description("Which view to read. Valid: " + SetAValid + SetBValid + ".")] string view,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours back, default 24 (storage_growth: max 2160).")] int hours_back = 24,
        [Description("Most rows per list (default 10); each view has its own max. high_impact keeps this many on each of its six measures, so its reply can hold up to six times the limit.")] int limit = DefaultLimit,
        [Description("Database to limit the view to (index_analysis, storage_growth).")] string? database_name = null,
        [Description("Return full script and definition text (index_analysis only; default false).")] bool full_text = false,
        [Description("schema.table of one object (storage_growth only, with database_name).")] string? object_name = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        if (string.IsNullOrWhiteSpace(view))
            return McpHelpers.Refusal("view", $"view is required. Valid views: {string.Join(", ", Views)}.");
        var normalized = view.Trim().ToLowerInvariant();
        if (!Views.Contains(normalized))
            return McpHelpers.Refusal("view", $"Invalid view value '{view}'. Valid views: {string.Join(", ", Views)}.");

        /* storage_growth validates its own window (24, or 7 to 90 whole days): the shared ceiling is 168 hours. utilization and
           index_analysis take only 24, so each refuses every other value in its own words. The shared range check would answer
           336 with "exceeds maximum of 168", a value those views then refuse (#6830). */
        var validation = normalized is StorageGrowthView or UtilizationView or IndexAnalysisView ? null : McpHelpers.ValidateHoursBack(hours_back);
        if (validation != null) return validation;
        var maxLimit = MaxLimitFor(normalized);
        if (limit < 1 || limit > maxLimit)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be an integer from 1 to {maxLimit}.");

        database_name = NormalizeOptionalText(database_name);
        object_name = NormalizeOptionalText(object_name);
        var misuse = OptionalParamMisuse(normalized, database_name, full_text, object_name);
        if (misuse is { } m) return McpHelpers.Refusal(m.Parameter, m.Message);
        NoteViewWindow(normalized, hours_back); // #5814: after every check, so a refused call notes nothing

        try
        {
            switch (normalized)
            {
                // FinOps web parity (#4843), set A: append new FinOps entries below this line only.
                case UtilizationView:
                    return await ReadUtilizationAsync(postgres, resolved, hours_back, limit, cancellationToken);
                case IndexAnalysisView:
                    return await ReadIndexAnalysisAsync(postgres, resolved, hours_back, limit, database_name, full_text, cancellationToken, logger);
                // FinOps web parity (#4843), set A ends.
                // Two series append here, each to its own set only, so they never edit the same lines.
                // A view line is the view name plus one short clause, about 60 characters; field lists go in the view's guide constant.
                //
                //
                //
                // FinOps web parity (#4843), set B: append new FinOps entries below this line only.
                case HighImpactView:
                    return await ReadHighImpactAsync(postgres, resolved, hours_back, limit, cancellationToken, logger);
                case DatabaseResourcesView:
                    return await ReadDatabaseResourcesAsync(postgres, resolved, hours_back, limit, cancellationToken, logger);
                case ApplicationConnectionsView:
                    return await ReadApplicationConnectionsAsync(postgres, resolved, hours_back, limit, cancellationToken);
                case OptimizationView:
                    return await ReadOptimizationAsync(postgres, resolved, hours_back, limit, cancellationToken);
                case StorageGrowthView:
                    return await ReadStorageGrowthAsync(postgres, resolved, hours_back, limit, database_name, object_name, cancellationToken);
                case DatabaseSizesView:
                    return await ReadDatabaseSizesAsync(postgres, resolved, limit, cancellationToken);
                // FinOps web parity (#4843), set B ends.
                default:
                    return McpHelpers.Refusal("view", $"Invalid view value '{view}'. Valid views: {string.Join(", ", Views)}.");
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_finops", ex);
        }
    }
}
