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
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Common;

/// <summary>
/// What a read of settings.json found. The reason this type exists (#2425): the loaders collapsed
/// <see cref="Absent"/> and <see cref="Unreadable"/> into one bare <c>catch</c>, so a first run with no file and a
/// hand-edit with a trailing comma took the same silent path to defaults. Absent is a legitimate first run.
/// Unreadable is never correct and is always worth saying out loud.
/// </summary>
public enum SettingsFileState
{
    /// <summary>No settings.json. First run, or the file was deliberately removed.</summary>
    Absent,

    /// <summary>Present and parsed to a JSON object.</summary>
    Readable,

    /// <summary>Present, but not usable as a JSON object: malformed, empty, unreadable from disk, or a
    /// root that is an array/string/number/null rather than an object.</summary>
    Unreadable
}

/// <summary>
/// The outcome of <see cref="SettingsFileGuard.Read"/>. <c>Root</c> and <c>Text</c> are non-null only for
/// <see cref="SettingsFileState.Readable"/>, <c>Problem</c> only for <see cref="SettingsFileState.Unreadable"/>.
/// <c>Text</c> lets a caller that wants the <c>JsonDocument</c> reader avoid reading the file twice.
/// </summary>
public readonly record struct SettingsFileRead(
    SettingsFileState State,
    JsonObject? Root,
    string? Text,
    string? Problem);

/// <summary>
/// One top-level member of a settings file whose VALUE the deserializer could not read, and what was wrong
/// with it (#2456). Carried rather than thrown, because the whole point is that the reader gets to name it.
/// </summary>
public readonly record struct SettingsMemberProblem(string Member, string Problem)
{
    /// <summary>One line, ready to put in a log or a dialog.</summary>
    public override string ToString() => $"{Member} ({Problem})";
}

/// <summary>
/// The outcome of <see cref="SettingsFileGuard.ReadObject{T}"/>. A partly recovered file has a <c>Value</c> but stays
/// <see cref="SettingsFileState.Unreadable"/>, so the next save still copies it aside.
/// <para>Invariant: non-empty <c>UnreadableMembers</c> always comes with a non-null <c>Value</c>.
/// <see cref="SettingsFileGuard.DeserializeWithMemberRecovery{T}"/> enforces it.</para>
/// </summary>
public readonly record struct SettingsObjectRead<T>(
    SettingsFileState State,
    T? Value,
    string? Problem,
    IReadOnlyList<SettingsMemberProblem>? UnreadableMembers = null) where T : class;

/// <summary>
/// The outcome of <see cref="SettingsFileGuard.RootForWrite"/>. <c>Problem</c> is null when the file parsed or was
/// absent. When set, <c>QuarantinedTo</c> says where the unreadable original was copied, and a null there means the
/// copy could not be made, which the caller must read as "do not write" to avoid destroying a file nobody understood.
/// </summary>
public readonly record struct SettingsWriteRoot(
    JsonObject Root,
    string? Problem,
    string? QuarantinedTo);

/// <summary>
/// The outcome of <see cref="SettingsFileGuard.PermitReplace"/>: whether a store that REPLACES the whole file may go
/// ahead. <c>Allowed</c> is false only when the file could not be read AND could not be copied aside, and it must be
/// honoured, because the write would end a configuration nobody ever read.
/// </summary>
public readonly record struct SettingsReplacePermit(
    bool Allowed,
    string? Problem,
    string? QuarantinedTo);

/// <summary>
/// Decides whether a JSON settings file can be read, and what to do when it cannot (#2425, #2434). Lite merges a
/// <see cref="JsonObject"/> key by key (<see cref="RootForWrite"/>), the viewer REPLACES the whole file
/// (<see cref="ReadObject{T}"/>, <see cref="PermitReplace"/>).
/// </summary>
public static class SettingsFileGuard
{
    /// <summary>The infix an unreadable file is copied aside under: <c>settings.json.unreadable-20260821-140502</c>.</summary>
    public const string QuarantineInfix = ".unreadable-";

    /// <summary>
    /// Reads settings.json and says which of the three states it is in. Never throws: a caller running before the
    /// logger exists has nowhere to report an exception.
    /// </summary>
    public static SettingsFileRead Read(string settingsPath)
    {
        var text = ReadText(settingsPath, out var state, out var problem);
        if (state != SettingsFileState.Readable)
        {
            return new SettingsFileRead(state, null, text, problem);
        }

        try
        {
            var node = JsonNode.Parse(text!);
            if (node is JsonObject root)
            {
                return new SettingsFileRead(SettingsFileState.Readable, root, text, null);
            }

            /* A root that parses but is not an object is routed here rather than treated as "nothing to
               merge into", because the JSON literal null is the more dangerous of the two shapes: the
               writers' old `JsonNode.Parse(...) ?? new JsonObject()` read it as an empty document and
               rewrote the file from scratch, which is the loss this class exists to prevent. */
            return new SettingsFileRead(SettingsFileState.Unreadable, null, text,
                node is null
                    ? "the file holds the JSON literal null rather than an object"
                    : string.Format(CultureInfo.InvariantCulture,
                        "the file's root is a JSON {0} rather than an object",
                        node.GetValueKind().ToString().ToLowerInvariant()));
        }
        catch (JsonException ex)
        {
            return new SettingsFileRead(SettingsFileState.Unreadable, null, text, Describe(ex));
        }
    }

    /// <summary>
    /// A one-line, actionable rendering of why the file could not be read. A <see cref="JsonException"/>'s line and
    /// position are passed through, one-based (the exception's are zero-based), to match an editor's status bar.
    /// </summary>
    public static string Describe(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        if (ex is JsonException json && json.LineNumber.HasValue && json.BytePositionInLine.HasValue)
        {
            return string.Format(CultureInfo.InvariantCulture, "line {0}, position {1}: {2}",
                json.LineNumber.Value + 1, json.BytePositionInLine.Value + 1, WithoutPathSuffix(json.Message));
        }

        return string.Format(CultureInfo.InvariantCulture, "{0}: {1}",
            ex.GetType().Name, WithoutPathSuffix(ex.Message));
    }

    /// <summary>
    /// Copies an unreadable settings.json aside and returns the path it landed on, or null if no copy could be made.
    /// Copy, not move: the write that follows can fail, so the worst case must be a duplicate rather than a hole.
    /// </summary>
    public static string? Quarantine(string settingsPath, DateTime timestamp)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(settingsPath) || !File.Exists(settingsPath))
            {
                return null;
            }

            var stamp = timestamp.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture);
            var target = settingsPath + QuarantineInfix + stamp;

            /* A second save inside the same second must not overwrite the first save's copy — that would
               destroy precisely the bytes this method exists to keep. */
            for (var attempt = 2; File.Exists(target) && attempt <= 100; attempt++)
            {
                target = string.Format(CultureInfo.InvariantCulture, "{0}{1}{2}-{3}",
                    settingsPath, QuarantineInfix, stamp, attempt);
            }

            if (File.Exists(target))
            {
                return null;
            }

            File.Copy(settingsPath, target);
            return target;
        }
        catch (Exception)
        {
            /* Reported as "no copy was made" rather than thrown, so the caller decides what to do about
               it. The caller's answer is to leave the file alone. */
            return null;
        }
    }

    /// <summary>
    /// The JSON object a settings.json writer should merge into. Every Lite Save is a read-modify-write, so an unparseable
    /// file is copied aside first: "start fresh" would let even an incidental save replace a document nobody understood.
    /// The caller is told whether that copy exists.
    /// </summary>
    public static SettingsWriteRoot RootForWrite(string settingsPath, DateTime timestamp)
    {
        var read = Read(settingsPath);

        if (read.State == SettingsFileState.Readable && read.Root is not null)
        {
            return new SettingsWriteRoot(read.Root, null, null);
        }

        if (read.State == SettingsFileState.Absent)
        {
            return new SettingsWriteRoot(new JsonObject(), null, null);
        }

        return new SettingsWriteRoot(new JsonObject(), read.Problem, Quarantine(settingsPath, timestamp));
    }

    /// <summary>
    /// <see cref="Read"/> for a file that is one serialized value. The typed deserialize is inside the guard because valid
    /// JSON can still fail it and the next Save replaces the file. No root-must-be-an-object rule: the server registry is
    /// an array. One bad member is named and dropped (#2456).
    /// </summary>
    public static SettingsObjectRead<T> ReadObject<T>(string settingsPath, JsonSerializerOptions? options = null)
        where T : class
    {
        var text = ReadText(settingsPath, out var state, out var problem);
        if (state != SettingsFileState.Readable)
        {
            return new SettingsObjectRead<T>(state, null, problem);
        }

        return DeserializeWithMemberRecovery<T>(text!, options);
    }

    /// <summary>
    /// A top-level member name in a <see cref="JsonException.Path"/>: <c>$.AlertCpuThreshold</c> and <c>$.Nested.Deeper</c>
    /// yield the first segment, while <c>$</c>, <c>$[3].DisplayName</c> and <c>$['with space']</c> yield nothing.
    /// Matches everything up to the first <c>.</c> or <c>[</c>, not an ASCII identifier: STJ writes the dot form for
    /// <c>$.with-dash</c> and <c>$.ServerNaïve</c> and bracket-quotes only names that need escaping.
    /// </summary>
    private static readonly Regex s_topLevelMember =
        new(@"^\$\.([^.\[]+)", RegexOptions.CultureInvariant);

    /// <summary>A file cannot lose more members than it has; the cap is a termination guard, not a policy.</summary>
    private const int MaxDroppedMembers = 500;

    /// <summary>
    /// Deserializes <typeparamref name="T"/>, and when one member's value fails, drops that member and retries with the
    /// same options and type (#2456, #2213).
    /// <para>Only a top-level member of a root object: dropping an element of the server registry array would silently
    /// delete a monitored server (#2434).</para>
    /// <para>A partly recovered file stays <see cref="SettingsFileState.Unreadable"/> so
    /// <see cref="PermitReplace{T}"/> copies it aside: the dropped text exists nowhere else.</para>
    /// </summary>
    internal static SettingsObjectRead<T> DeserializeWithMemberRecovery<T>(string text, JsonSerializerOptions? options)
        where T : class
    {
        List<SettingsMemberProblem>? dropped = null;
        var current = text;

        /* The first failure's description, kept because it is the only one whose line and position are
           against the file the user actually has: every later attempt runs over a re-serialized document.
           It is what a whole-file failure reports, however many members had been dropped before it. */
        string? firstProblem = null;

        for (var attempt = 0; attempt <= MaxDroppedMembers; attempt++)
        {
            JsonException failure;
            try
            {
                var value = JsonSerializer.Deserialize<T>(current, options);

                /* The JSON literal null parses and deserializes to null. Reported, because it is the shape
                   that reads as "nothing was configured" to a caller that only null-checks, and the
                   consequence of believing that is a file replaced from defaults. */
                if (value is null)
                {
                    return Unreadable<T>(
                        "the file holds the JSON literal null rather than the settings it should");
                }

                return dropped is null
                    ? new SettingsObjectRead<T>(SettingsFileState.Readable, value, null)
                    : new SettingsObjectRead<T>(SettingsFileState.Unreadable, value, Summarize(dropped), dropped);
            }
            catch (JsonException ex)
            {
                failure = ex;
            }
            catch (Exception ex) when (ex is NotSupportedException or ArgumentException)
            {
                /* Not a member fault and carries no path to attribute one with. */
                return Unreadable<T>(firstProblem ?? Describe(ex));
            }

            firstProblem ??= Describe(failure);

            var member = TopLevelMember(failure);
            var without = member is null ? null : WithoutMember(current, member, options);

            if (member is null || without is null)
            {
                return Unreadable<T>(firstProblem);
            }

            (dropped ??= new List<SettingsMemberProblem>()).Add(
                new SettingsMemberProblem(member, DescribeMemberValue(failure)));
            current = without;
        }

        /* Unreachable for any real file — every pass removes a member that was there — but a loop that
           edits its own input gets a bound rather than a proof. */
        return Unreadable<T>("the file holds more unreadable settings than this reader will drop");
    }

    /// <summary>
    /// A whole-file failure: no value and NO member list, even when members were already dropped. The caller's defaults
    /// replace every setting, so a partial list would tell the reader the rest survived. This is where the
    /// <see cref="SettingsObjectRead{T}"/> invariant is enforced.
    /// </summary>
    private static SettingsObjectRead<T> Unreadable<T>(string? problem) where T : class =>
        new(SettingsFileState.Unreadable, null, problem, null);

    /// <summary>
    /// Why one member's value could not be read, WITHOUT the line and position <see cref="Describe"/> renders. Each retry
    /// re-serializes the document, so after the first member the position describes the re-serialized text, not the user's
    /// file. The member NAME is the locator.
    /// </summary>
    private static string DescribeMemberValue(JsonException failure) =>
        WithoutPathSuffix(failure.Message).Trim();

    /// <summary>The member a <see cref="JsonException"/> stopped on, or null when it stopped on the document
    /// itself (<c>$</c>) or somewhere this reader will not edit.</summary>
    private static string? TopLevelMember(JsonException failure)
    {
        var path = failure.Path;
        if (string.IsNullOrEmpty(path))
        {
            return null;
        }

        var match = s_topLevelMember.Match(path);
        return match.Success ? match.Groups[1].Value : null;
    }

    /// <summary>
    /// The JSON without one top-level member, or null if there is none to take out, which ends the retry loop.
    /// It parses with the caller's leniency: darling.json is JSONC and a strict parse would silently drop member recovery.
    /// </summary>
    private static string? WithoutMember(string text, string member, JsonSerializerOptions? options)
    {
        try
        {
            var documentOptions = new JsonDocumentOptions
            {
                AllowTrailingCommas = options?.AllowTrailingCommas ?? false,
                CommentHandling = options?.ReadCommentHandling ?? JsonCommentHandling.Disallow,
                MaxDepth = options?.MaxDepth ?? 0,
            };

            if (JsonNode.Parse(text, nodeOptions: null, documentOptions) is not JsonObject root
                || !root.Remove(member))
            {
                return null;
            }

            return root.ToJsonString();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// The one-line <c>Problem</c> for a partially-recovered file. Names the members rather than counting
    /// them: a count sends someone to proofread the whole file, which is the message #2444 replaced.
    /// </summary>
    private static string Summarize(List<SettingsMemberProblem> dropped) =>
        string.Format(
            CultureInfo.InvariantCulture,
            "{0} setting{1} could not be read and {2} at {3} default{1}: {4}",
            dropped.Count,
            dropped.Count == 1 ? "" : "s",
            dropped.Count == 1 ? "is" : "are",
            dropped.Count == 1 ? "its" : "their",
            string.Join(", ", dropped.Select(d => d.ToString())));

    /// <summary>
    /// <see cref="RootForWrite"/>'s twin for a store that REPLACES the file. An absent or readable file is a plain yes.
    /// An unreadable one is copied aside first and the answer is yes only if that copy exists. A caller that ignores a no
    /// and writes anyway destroys a file nobody read.
    /// </summary>
    public static SettingsReplacePermit PermitReplace<T>(
        string settingsPath,
        DateTime timestamp,
        JsonSerializerOptions? options = null)
        where T : class
    {
        /* Generic in T, and re-reading rather than being told, so that the question asked here is exactly
           the question the store's own Load asks: can this file still be read as what is about to replace
           it? A permit that judged the file by some other standard would either quarantine healthy files
           or wave through the destruction of one it never understood. */
        var read = ReadObject<T>(settingsPath, options);

        if (read.State != SettingsFileState.Unreadable)
        {
            return new SettingsReplacePermit(true, null, null);
        }

        var quarantinedTo = Quarantine(settingsPath, timestamp);
        return new SettingsReplacePermit(quarantinedTo is not null, read.Problem, quarantinedTo);
    }

    /// <summary>
    /// Checks both readers share: no file is Absent, a file that will not come off disk is Unreadable, and an empty one is
    /// Unreadable rather than Absent, since an interrupted write is the likeliest reason the settings are gone.
    /// </summary>
    private static string? ReadText(string settingsPath, out SettingsFileState state, out string? problem)
    {
        if (string.IsNullOrWhiteSpace(settingsPath) || !File.Exists(settingsPath))
        {
            state = SettingsFileState.Absent;
            problem = null;
            return null;
        }

        string text;
        try
        {
            text = File.ReadAllText(settingsPath);
        }
        catch (Exception ex)
        {
            /* A locked, denied or truncated file is unreadable in exactly the sense that matters: we do
               not know what it says, so it must not be replaced. */
            state = SettingsFileState.Unreadable;
            problem = Describe(ex);
            return null;
        }

        if (string.IsNullOrWhiteSpace(text))
        {
            state = SettingsFileState.Unreadable;
            problem = "the file is empty";
            return text;
        }

        state = SettingsFileState.Readable;
        problem = null;
        return text;
    }

    /* System.Text.Json appends " Path: $ | LineNumber: 41 | BytePositionInLine: 6." to its parse messages.
       Describe has already given the caller the line and position in the form a human reads, so the suffix
       is cut rather than repeated. Cutting on a marker a localized build may not emit is safe: the whole
       message survives when the marker is absent. */
    private static string WithoutPathSuffix(string message)
    {
        if (string.IsNullOrEmpty(message))
        {
            return message;
        }

        var marker = message.IndexOf(" Path: ", StringComparison.Ordinal);
        return marker < 0 ? message : message.Substring(0, marker);
    }
}
