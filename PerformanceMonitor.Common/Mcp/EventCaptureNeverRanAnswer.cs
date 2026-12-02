/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// #10250: the <c>unavailable</c> answer of an event read (deadlocks, blocked process reports) whose collector has no run ever logged for the
/// server. <c>empty</c> says "we looked and there was nothing to find", and nobody looked here, so the answer must not read as an all-clear.
/// One text for Lite and Darling so the two answers match.
/// </summary>
internal static class EventCaptureNeverRanAnswer
{
    /// <summary>The message, named for the server, the collector and what that collector captures ("deadlock graphs").</summary>
    public static string Message(string serverName, string collectorName, string captured) =>
        $"No {captured} have been collected yet for '{serverName}': nothing has been collected yet, the {collectorName} collector has no logged run for this server, " +
        "so this is not an all-clear. Check get_collection_health for the collector, and read again after it has run.";

    /// <summary>True when <paramref name="answerJson"/> is a status envelope whose <c>status</c> is <c>empty</c>: the only word the never-ran answer replaces.</summary>
    public static bool IsEmptyAnswer(string answerJson)
    {
        try
        {
            return System.Text.Json.Nodes.JsonNode.Parse(answerJson) is System.Text.Json.Nodes.JsonObject node
                && node["status"] is System.Text.Json.Nodes.JsonValue status
                && status.TryGetValue<string>(out var word)
                && word == "empty";
        }
        catch (System.Text.Json.JsonException)
        {
            return false;
        }
    }
}
