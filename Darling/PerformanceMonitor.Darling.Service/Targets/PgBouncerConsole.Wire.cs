/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service.Targets;

/* Message framing and the SHOW commands. Every length comes from the network and is checked before it is used. */
internal static partial class PgBouncerConsole
{
    private static string Sql(PgBouncerCommand command) => command switch
    {
        PgBouncerCommand.Version => "SHOW VERSION",
        PgBouncerCommand.Config => "SHOW CONFIG",
        PgBouncerCommand.Databases => "SHOW DATABASES",
        PgBouncerCommand.Pools => "SHOW POOLS",
        PgBouncerCommand.Stats => "SHOW STATS",
        PgBouncerCommand.Clients => "SHOW CLIENTS",
        _ => throw new ArgumentOutOfRangeException(nameof(command), command, "Not a console command."),
    };

    /* The console holds settings with secrets in them (auth_query and others), so only these keys leave this class. */
    private static bool IsWantedSetting(string? key) =>
        key is "default_pool_size" or "max_client_conn" or "query_wait_timeout" or "so_reuseport";

    /// <summary>Runs one SHOW up to ReadyForQuery. The second value is a note for the reading's message, when there is something to say.</summary>
    private static async Task<(PgBouncerResult Result, string? Note)> RunAsync(
        Stream stream, PgBouncerCommand command, PgBouncerLimits limits, ByteBudget budget, CancellationToken total)
    {
        using var timer = CancellationTokenSource.CreateLinkedTokenSource(total);
        timer.CancelAfter(limits.Command);
        var ct = timer.Token;

        await SendAsync(stream, 'Q', NullTerminated(Sql(command)), ct);

        var rows = new List<PgBouncerRow>();
        Dictionary<string, int>? columns = null;
        var fields = 0;
        string? error = null;
        var truncated = false;

        while (true)
        {
            var (type, body) = await ReadMessageAsync(stream, ct);
            switch (type)
            {
                case 'T' when columns is null:
                    (columns, fields) = ParseDescription(body);
                    break;

                case 'D':
                    if (columns is null)
                    {
                        throw Protocol("The server sent a row before its description.");
                    }

                    var values = ParseRow(body, fields);
                    if (truncated || rows.Count >= MaxRows || budget.Used + body.Length > MaxBytes)
                    {
                        /* The rest is read and dropped, so the connection is ready for the next command. */
                        truncated = true;
                        break;
                    }

                    budget.Used += body.Length;
                    var row = new PgBouncerRow(columns, values);
                    if (command != PgBouncerCommand.Config || IsWantedSetting(row.GetText("key")))
                    {
                        rows.Add(row);
                    }

                    break;

                case 'E':
                    var (state, text) = ParseError(body);
                    error = Clean($"{state}: {text}");
                    break;

                case 'C' or 'I' or 'N' or 'S':
                    break;

                case 'Z':
                    var note = truncated
                        ? $"{Sql(command)} was cut off at {MaxRows} rows or {MaxBytes / (1024 * 1024)} MB."
                        : error is null ? null : $"{Sql(command)} failed: {error}";
                    return (new PgBouncerResult(error is null ? rows : [], error, truncated), note);

                default:
                    throw Protocol("The server sent an unexpected message.");
            }
        }
    }

    /* The row bytes every command of one call keeps, counted against one limit. */
    private sealed class ByteBudget
    {
        public long Used { get; set; }
    }

    private static (Dictionary<string, int> Columns, int Fields) ParseDescription(byte[] body)
    {
        var fields = ReadInt16(body, 0);
        var columns = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        var at = 2;
        for (var i = 0; i < fields; i++)
        {
            var end = Array.IndexOf(body, (byte)0, at);
            /* After the name come table, column, type, size, modifier and format: 18 bytes. */
            if (end < 0 || end + 19 > body.Length)
            {
                throw Protocol("The server sent a malformed row description.");
            }

            columns.TryAdd(Encoding.UTF8.GetString(body, at, end - at), i);
            at = end + 19;
        }

        return (columns, Math.Max(0, (int)fields));
    }

    private static string?[] ParseRow(byte[] body, int fields)
    {
        if (ReadInt16(body, 0) != fields)
        {
            throw Protocol("The server sent a row with a different number of fields than its description.");
        }

        var values = new string?[fields];
        var at = 2;
        for (var i = 0; i < fields; i++)
        {
            var length = ReadInt32(body, at);
            at += 4;
            if (length == -1)
            {
                continue;
            }

            if (length < 0 || length > body.Length - at)
            {
                throw Protocol("The server sent a field longer than its message.");
            }

            values[i] = Encoding.UTF8.GetString(body, at, length);
            at += length;
        }

        return values;
    }

    private static (string State, string Text) ParseError(byte[] body)
    {
        var state = "";
        var text = "";
        var at = 0;
        while (at < body.Length && body[at] != 0)
        {
            var field = (char)body[at++];
            var end = Array.IndexOf(body, (byte)0, at);
            if (end < 0)
            {
                break;
            }

            var value = Encoding.UTF8.GetString(body, at, end - at);
            at = end + 1;
            if (field == 'C')
            {
                state = value;
            }
            else if (field == 'M')
            {
                text = value;
            }
        }

        return (state, text);
    }

    private static int ReadInt32(byte[] body, int at) =>
        at + 4 <= body.Length ? BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(at)) : throw Protocol("The server sent a short message.");

    private static short ReadInt16(byte[] body, int at) =>
        at + 2 <= body.Length ? BinaryPrimitives.ReadInt16BigEndian(body.AsSpan(at)) : throw Protocol("The server sent a short message.");

    private static async Task<(char Type, byte[] Body)> ReadMessageAsync(Stream stream, CancellationToken ct)
    {
        var header = new byte[5];
        await stream.ReadExactlyAsync(header, ct);
        var length = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(1));
        if (length < 4 || length > MaxMessageLength)
        {
            throw Protocol("The server sent a message length outside 4 bytes to 1 MB.");
        }

        var body = new byte[length - 4];
        await stream.ReadExactlyAsync(body, ct);
        return ((char)header[0], body);
    }

    private static byte[] NullTerminated(string text) => Encoding.UTF8.GetBytes(text + "\0");

    private static async Task SendAsync(Stream stream, char type, byte[] body, CancellationToken ct)
    {
        var message = new byte[body.Length + 5];
        message[0] = (byte)type;
        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(1), body.Length + 4);
        body.CopyTo(message, 5);
        await stream.WriteAsync(message, ct);
    }

    private static async Task TryTerminateAsync(Stream stream, CancellationToken ct)
    {
        try
        {
            await SendAsync(stream, 'X', [], ct);
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException)
        {
            /* The answers are already read; a server that closed first changes nothing. */
        }
    }
}
