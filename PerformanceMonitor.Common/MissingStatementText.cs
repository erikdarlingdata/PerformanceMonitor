/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>What a Query Preview cell says when the store holds no text for its query. The row's own text stays empty, so copy, export
/// and the column filter never take these words for a statement.</summary>
public static class MissingStatementText
{
    /// <summary>The words, with the hash when the row has one. Null when the row has a text, a withheld one included.</summary>
    public static string? Note(string? statementText, string? queryHash = null) =>
        !string.IsNullOrWhiteSpace(statementText) ? null
        : string.IsNullOrEmpty(queryHash) ? "Text not stored"
        : $"Text not stored ({queryHash})";
}
