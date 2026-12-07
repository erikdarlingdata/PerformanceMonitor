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
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// The kinds of PerfCast problem a mark of resolved can name (#10531), and the one way a problem key is built. A problem key is
/// <c>kind:detail</c>: its kind is the part before the first colon, and its detail is one or more names joined by <c>:</c>, each escaped by
/// <see cref="Escape"/>. <see cref="Key"/> builds it, for the engines and the mark tools alike. Each kind names the engine that raises it, and
/// an engine wired into <c>get_headroom_projection</c> raises its problems under these spellings. A kind is the engine's limit name in snake case.
/// </summary>
public static class PerfCastProblemKinds
{
    /// <summary>CPU reaching its ceiling, from the CPU headroom engine (#10524). Detail: <c>crossed</c>.</summary>
    public const string Cpu = "cpu";

    /// <summary>A data file at or projected to reach its limit, from the storage projection (#10525). Detail: the database, then the file's
    /// logical name.</summary>
    public const string Storage = "storage";

    /// <summary>The worker thread limit, from the SQL Server limits engine (#10526, <c>SqlLimitKind.WorkerThreads</c>). Detail: <c>instance</c>.</summary>
    public const string WorkerThreads = "worker_threads";

    /// <summary>A file reaching its size cap, from the SQL Server limits engine (#10526, <c>SqlLimitKind.FileSize</c>). Detail: the database, then the file.</summary>
    public const string FileSize = "file_size";

    /// <summary>A database or the instance reaching an edition's size cap, from the SQL Server limits engine (#10526, <c>SqlLimitKind.DatabaseSize</c>).
    /// Detail: the database, or <c>instance</c>.</summary>
    public const string DatabaseSize = "database_size";

    /// <summary>The cores an edition or service tier can use, from the SQL Server limits engine (#10526, <c>SqlLimitKind.EditionCores</c>).
    /// Detail: <c>today</c> or <c>needed</c>.</summary>
    public const string EditionCores = "edition_cores";

    /// <summary>The sockets an edition can use, from the SQL Server limits engine (#10526, <c>SqlLimitKind.EditionSockets</c>). Detail: <c>instance</c>.</summary>
    public const string EditionSockets = "edition_sockets";

    /// <summary>The buffer pool memory an edition or service tier can use, from the SQL Server limits engine (#10526, <c>SqlLimitKind.EditionMemory</c>).
    /// Detail: <c>instance</c>.</summary>
    public const string EditionMemory = "edition_memory";

    /// <summary>The databases an instance or service tier can hold, from the SQL Server limits engine (#10526, <c>SqlLimitKind.DatabasesPerInstance</c>).
    /// Detail: <c>instance</c>.</summary>
    public const string DatabasesPerInstance = "databases_per_instance";

    /// <summary>An identity column running out of values, from the SQL Server limits engine (#10526, <c>SqlLimitKind.IdentityColumn</c>).
    /// Detail: the database, schema, table and column.</summary>
    public const string IdentityColumn = "identity_column";

    /// <summary>A maintenance job crossing or already past its window, from the maintenance window projection (#10527). Detail: the job.</summary>
    public const string Maintenance = "maintenance";

    /// <summary>Every kind, in the order the design lists the limits: resources, SQL Server and edition limits, then maintenance windows.</summary>
    public static IReadOnlyList<string> All { get; } =
    [
        Cpu, Storage, WorkerThreads, FileSize, DatabaseSize, EditionCores, EditionSockets, EditionMemory, DatabasesPerInstance, IdentityColumn, Maintenance,
    ];

    /// <summary><see cref="All"/> as text, for a tool description: a constant, so an attribute can carry it.</summary>
    public const string Listed =
        Cpu + ", " + Storage + ", " + WorkerThreads + ", " + FileSize + ", " + DatabaseSize + ", " + EditionCores + ", " + EditionSockets + ", " +
        EditionMemory + ", " + DatabasesPerInstance + ", " + IdentityColumn + ", " + Maintenance;

    /// <summary>The longest problem key, in characters. <c>config.perfcast_problem_marks</c> keeps <c>problem_key</c> in the btree of its
    /// <c>(server_id, problem_key)</c> unique constraint, whose row limit is about 2,700 bytes. An escaped key is ASCII, so this cap is
    /// 200 bytes and the index takes it with room to spare. A key <see cref="Key"/> would build longer is the hash form instead.</summary>
    public const int MaxKeyLength = 200;

    /// <summary>What stands between the kind and the SHA-256 of an over-cap detail. An escaped detail never holds <c>#</c> (it is
    /// <c>%23</c> there), so a hashed key never equals an escaped one.</summary>
    public const string HashMarker = ":#sha256:";

    /// <summary>The key shape, as text for a message or a tool description.</summary>
    public const string ShapeText =
        "kind:detail, 1-200 characters of A-Za-z0-9._:/- with any other byte of a name as %XX (uppercase hex), or kind:#sha256: and 64 hex digits for a long detail";

    /// <summary>An escaped key (the safe characters, <c>:</c> and <c>%XX</c> with uppercase hex), or the hash form of an over-cap detail.
    /// <c>\z</c> rather than <c>$</c>, so a trailing newline is not admitted.</summary>
    private static readonly Regex Shape = new(
        @"^(?:(?:[A-Za-z0-9._:/-]|%[0-9A-F]{2})+|[A-Za-z0-9._/-]+:#sha256:[0-9a-f]{64})\z", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>True when the key has the shape <see cref="Key"/> builds and is at most <see cref="MaxKeyLength"/> characters. A stray
    /// <c>%</c>, <c>%</c> without two uppercase hex digits, and every other character outside the safe set are refused.</summary>
    public static bool IsWellFormed(string problemKey) =>
        problemKey is { Length: > 0 and <= MaxKeyLength } && Shape.IsMatch(problemKey);

    /// <summary>One name escaped for a key: its UTF-8 bytes, each byte outside <c>A-Za-z0-9._/-</c> as <c>%XX</c> with uppercase hex.
    /// <c>:</c> separates a key's parts, so a <c>:</c> inside a name is <c>%3A</c>. A name of only safe characters comes out unchanged.
    /// A lone surrogate is encoded as U+FFFD, as <see cref="Encoding.UTF8"/> does.</summary>
    public static string Escape(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        var bytes = Encoding.UTF8.GetBytes(name);
        var escaped = new StringBuilder(bytes.Length);
        foreach (var b in bytes)
        {
            if (IsSafe(b))
            {
                escaped.Append((char)b);
            }
            else
            {
                escaped.Append('%').Append(HexUpper[b >> 4]).Append(HexUpper[b & 0xF]);
            }
        }

        return escaped.ToString();
    }

    /// <summary>The problem key of <paramref name="kind"/> and its detail <paramref name="parts"/>: each part escaped by <see cref="Escape"/>,
    /// then the kind and the parts joined by <c>:</c>. A key over <see cref="MaxKeyLength"/> is the kind, <see cref="HashMarker"/> and the
    /// lowercase SHA-256 hex of the escaped detail, so the same names always give the same key.</summary>
    public static string Key(string kind, params string[] parts)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(kind);
        ArgumentNullException.ThrowIfNull(parts);
        // Escape keeps an empty name empty and a non-empty one non-empty, so HasDetail is the one rule for an empty part, here and at the tools.
        var detail = string.Join(':', parts.Select(part => Escape(part ?? "")));
        var key = kind + ":" + detail;
        if (!HasDetail(key))
        {
            throw new ArgumentException("A problem key has a detail of one or more names, none empty.", nameof(parts));
        }

        return key.Length <= MaxKeyLength
            ? key
            : kind + HashMarker + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(detail))).ToLowerInvariant();
    }

    /// <summary>The kind of a problem key: the part before its first colon, or the whole key when it has none.</summary>
    public static string KindOf(string problemKey)
    {
        ArgumentNullException.ThrowIfNull(problemKey);
        var colon = problemKey.IndexOf(':', StringComparison.Ordinal);
        return colon < 0 ? problemKey : problemKey[..colon];
    }

    /// <summary>True when the key's kind is one of <see cref="All"/>, matched exactly.</summary>
    public static bool IsKnown(string problemKey) => All.Contains(KindOf(problemKey), StringComparer.Ordinal);

    /// <summary>True when the key has a detail after its kind: a colon, then one or more parts separated by colons, none empty. It is the
    /// rule <see cref="Key"/> builds by, so <c>cpu:</c>, <c>cpu::</c> and <c>cpu:crossed:</c>, which no call of <see cref="Key"/> gives and
    /// no projection names, are refused.</summary>
    public static bool HasDetail(string problemKey)
    {
        ArgumentNullException.ThrowIfNull(problemKey);
        var colon = problemKey.IndexOf(':', StringComparison.Ordinal);
        return colon >= 0 && problemKey[(colon + 1)..].Split(':').All(part => part.Length > 0);
    }

    /// <summary>The answer to a key whose kind is not one of <see cref="All"/>: it names the kind it read and every allowed kind.</summary>
    public static string RefusalOf(string problemKey) =>
        $"problem_key's kind '{KindOf(problemKey)}' is not a PerfCast problem kind. The kinds are {Listed}. A key is kind:detail. Nothing was changed.";

    /// <summary>The answer to a key that is a bare kind, a kind with an empty detail, or a detail with an empty part.</summary>
    public static string NoDetailRefusalOf(string problemKey) =>
        $"problem_key '{problemKey}' has no detail, or an empty part in it. A key is kind:detail, the kind, a colon and what the problem is about, its parts separated by colons and none empty (e.g. cpu:crossed or worker_threads:instance). Nothing was changed.";

    private const string HexUpper = "0123456789ABCDEF";

    private static bool IsSafe(byte b) =>
        b is >= (byte)'A' and <= (byte)'Z' or >= (byte)'a' and <= (byte)'z' or >= (byte)'0' and <= (byte)'9' or (byte)'.' or (byte)'_' or (byte)'/' or (byte)'-';
}
