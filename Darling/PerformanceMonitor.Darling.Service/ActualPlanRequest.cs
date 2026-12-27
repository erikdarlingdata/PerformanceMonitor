/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;

namespace PerformanceMonitor.Darling.Service;

/// <summary>Which store table the actual-plan request's IDENTIFIER resolves the re-executable query text from.</summary>
public enum ActualPlanSource
{
    /// <summary>No usable identifier — the dispatch fails the request.</summary>
    None,

    /// <summary>Top Queries / Query-Stats history / FinOps High Impact — resolves <c>query_stats</c> by query_hash + database.</summary>
    QueryStats,

    /// <summary>Query Store history — resolves <c>query_store_stats</c> by query_id + database.</summary>
    QueryStore,

    /// <summary>Wait drill-down — resolves <c>query_snapshots</c> by collection_time + session_id + request_id.</summary>
    QuerySnapshot,
}

/// <summary>
/// The parsed <c>execute_actual_plan</c> payload: an identifier only, no SQL text, with exactly one kind set (see
/// <see cref="Source"/>). The service resolves the text and estimated plan from its own store.
/// <para>Identifier-only is a security requirement: the query is re-executed with the service's monitoring credential, so SQL
/// text in the payload would let any writer of <c>config.config_command</c> run arbitrary SQL on every monitored target. A
/// <c>query_stats</c> or snapshot request also carries <see cref="ConfirmedSha256"/>, and the service refuses text that does not
/// match it (#5639, #13498). <see cref="TryParse"/> never throws. Property names parse case-insensitively.</para>
/// </summary>
public sealed record ActualPlanRequest(
    string? QueryHash,
    long? QueryId,
    DateTime? SnapshotCollectionTime,
    int? SnapshotSessionId,
    string? DatabaseName,
    string? ConfirmedSha256 = null,
    int? SnapshotRequestId = null)
{
    /// <summary>Which store table the identifier resolves from (the first populated kind wins — deterministic).</summary>
    public ActualPlanSource Source =>
        !string.IsNullOrWhiteSpace(QueryHash) ? ActualPlanSource.QueryStats
        : QueryId is not null ? ActualPlanSource.QueryStore
        : SnapshotCollectionTime is not null && SnapshotSessionId is not null ? ActualPlanSource.QuerySnapshot
        : ActualPlanSource.None;

    /// <summary>True when a usable stored-row key is present — the dispatch fails a request without one.</summary>
    public bool HasIdentifier => Source != ActualPlanSource.None;

    private static readonly JsonSerializerOptions s_options = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
    };

    /// <summary>
    /// Parses <c>args_json</c> into a request, returning false for null/blank/malformed JSON or a request that
    /// carries no usable identifier. Never throws.
    /// </summary>
    public static bool TryParse(string? argsJson, out ActualPlanRequest request)
    {
        request = new ActualPlanRequest(null, null, null, null, null);
        if (string.IsNullOrWhiteSpace(argsJson))
        {
            return false;
        }

        Dto? dto;
        try
        {
            dto = JsonSerializer.Deserialize<Dto>(argsJson, s_options);
        }
        catch (JsonException)
        {
            return false;
        }

        if (dto is null)
        {
            return false;
        }

        var parsed = new ActualPlanRequest(
            NullIfBlank(dto.QueryHash),
            dto.QueryId,
            dto.SnapshotCollectionTime,
            dto.SnapshotSessionId,
            NullIfBlank(dto.DatabaseName),
            NullIfBlank(dto.ConfirmedSha256),
            dto.SnapshotRequestId);

        if (!parsed.HasIdentifier)
        {
            return false;
        }

        request = parsed;
        return true;
    }

    private static string? NullIfBlank(string? value) => string.IsNullOrWhiteSpace(value) ? null : value;

    /// <summary>The wire shape of <c>args_json</c> — identifiers only; NO query-text field exists by design.</summary>
    private sealed class Dto
    {
        public string? QueryHash { get; set; }
        public long? QueryId { get; set; }
        public DateTime? SnapshotCollectionTime { get; set; }
        public int? SnapshotSessionId { get; set; }
        public int? SnapshotRequestId { get; set; }
        public string? DatabaseName { get; set; }
        public string? ConfirmedSha256 { get; set; }
    }
}
