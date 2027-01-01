/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using DuckDB.NET.Data;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// #14514: what one MCP call read: the servers it resolved and the commands it created on the store. Flows with the async call, and a
/// flow outside a scope notes nothing.
/// </summary>
internal sealed class StoreReadScope : IDisposable
{
    private static readonly AsyncLocal<StoreReadScope?> s_current = new();

    private readonly StoreReadScope? _outer = s_current.Value;
    private readonly object _gate = new();
    private readonly List<DuckDBCommand> _commands = [];
    private readonly HashSet<int> _serverIds = [];
    private bool _answersFromOwnRecords;

    internal static StoreReadScope Begin()
    {
        var scope = new StoreReadScope();
        s_current.Value = scope;
        return scope;
    }

    internal static void NoteCommand(DuckDBCommand command)
    {
        if (s_current.Value is { } scope)
        {
            lock (scope._gate) scope._commands.Add(command);
        }
    }

    internal static void NoteServer(int serverId)
    {
        if (s_current.Value is { } scope)
        {
            lock (scope._gate) scope._serverIds.Add(serverId);
        }
    }

    /// <summary>Notes that a setting or the store's own record explains the empty answer although the call also asked a collected table:
    /// a capture is off until an operator marks an identity, and the alert log is read beside a probe of how far the store reaches.</summary>
    internal static void NoteAnswersFromOwnRecords()
    {
        if (s_current.Value is { } scope) Volatile.Write(ref scope._answersFromOwnRecords, true);
    }

    internal bool AnswersFromOwnRecords => Volatile.Read(ref _answersFromOwnRecords);

    /// <summary>The one server the call resolved, or null when it resolved none or several.</summary>
    internal int? OnlyServerId
    {
        get
        {
            lock (_gate)
            {
                foreach (var id in _serverIds)
                {
                    return _serverIds.Count == 1 ? id : null;
                }

                return null;
            }
        }
    }

    /// <summary>Whether the text of a command the call created meets <paramref name="test"/>. A disposed command keeps its text.</summary>
    internal bool RanStatement(Func<string, bool> test)
    {
        DuckDBCommand[] commands;
        lock (_gate) commands = [.. _commands];
        return Array.Exists(commands, command => command.CommandText is { Length: > 0 } sql && test(sql));
    }

    public void Dispose() => s_current.Value = _outer;
}

/// <summary>A connection to the store. It notes each command it creates on the current <see cref="StoreReadScope"/>.</summary>
internal sealed class StoreConnection(string connectionString) : DuckDBConnection(connectionString)
{
    public override DuckDBCommand CreateCommand()
    {
        var command = base.CreateCommand();
        StoreReadScope.NoteCommand(command);
        return command;
    }
}
