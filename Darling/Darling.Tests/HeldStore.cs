/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace Darling.Tests;

/// <summary>A PostgreSQL server of a few messages: every statement answers with no rows, or with an error when its text holds
/// <see cref="Failing"/>, or a command's result read with <see cref="CommandResult"/>. A statement waits at the gate that was current when it arrived. A cancel request ends that wait.</summary>
internal sealed class HeldStore : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private volatile HeldStoreGate? _gate;
    private int _statements;
    private int _connections;
    private readonly ConcurrentDictionary<int, TaskCompletionSource> _cancels = new();
    private volatile string? _failing;

    public HeldStore()
    {
        _listener.Start();
        ConnectionString = $"Host=127.0.0.1;Port={((IPEndPoint)_listener.LocalEndpoint).Port};Username=nobody;Database=nothing;Timeout=30;Pooling=false;SSL Mode=Disable;Server Compatibility Mode=NoTypeLoading";
        _ = AcceptAsync();
    }

    public string ConnectionString { get; }

    public string? Failing { get => _failing; set => _failing = value; }

    /// <summary>The status and the result status a command's result read answers with. Null: no row.</summary>
    public (string Status, string ResultStatus)? CommandResult { get; set; }

    /// <summary>A statement that fails does not wait at the gate.</summary>
    public bool FailsAtOnce { get; set; }

    /// <summary>Only a statement whose text holds this waits at the gate. Null: every one does.</summary>
    public string? Holding { get; set; }

    /// <summary>A cancelled statement ends with a lost connection, not with the error a server answers a cancel with.</summary>
    public bool HangsUpOnCancel { get; set; }

    /// <summary>How many statements arrived.</summary>
    public int Statements => Volatile.Read(ref _statements);

    /// <summary>The columns and the values of a statement that returns a row. The object growth bounds are aggregates with no GROUP BY, which
    /// always return one: two NULL times.</summary>
    private (byte[] Columns, byte[] Values)? RowOf(string statement) =>
        statement.Contains(DarlingFinOpsStorageGrowthReader.ObjectGrowthBoundsSql, StringComparison.Ordinal)
            ? ([0, 2, .. TimeColumn("latest"), .. TimeColumn("earliest")], [0, 2, 255, 255, 255, 255, 255, 255, 255, 255])
            : CommandResult is { } result && statement.Contains("FROM config_command", StringComparison.Ordinal)
                ? ([0, 3, .. TextColumn("status"), .. TextColumn("result_status"), .. TextColumn("result")],
                    [0, 3, .. TextValue(result.Status), .. TextValue(result.ResultStatus), 255, 255, 255, 255])
                : null;

    public HeldStoreGate Hold() => _gate = new HeldStoreGate();

    public void LetThrough() => _gate = null;

    public void Dispose() => _listener.Stop();

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync().ConfigureAwait(false);
                _ = Task.Run(() => ServeAsync(client));
            }
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
            /* The test ended. */
        }
    }

    private async Task ServeAsync(TcpClient client)
    {
        using var owned = client;
        try
        {
            var stream = client.GetStream();
            var (code, target) = await StartupAsync(stream);
            while (code != 196608)
            {
                if (code == 80877102)
                {
                    if (_cancels.TryGetValue(target, out var waiting))
                    {
                        waiting.TrySetResult();
                    }

                    return;
                }

                await stream.WriteAsync("N"u8.ToArray());
                (code, target) = await StartupAsync(stream);
            }

            var process = Interlocked.Increment(ref _connections);
            var key = new byte[8];
            BinaryPrimitives.WriteInt32BigEndian(key, process);
            await stream.WriteAsync((byte[])[
                .. Message('R', new byte[4]), .. Setting("server_version", "17.0"), .. Setting("server_encoding", "UTF8"), .. Setting("client_encoding", "UTF8"),
                .. Setting("standard_conforming_strings", "on"), .. Setting("integer_datetimes", "on"), .. Setting("TimeZone", "UTC"),
                .. Message('K', key), .. Ready()]);

            var failed = false;
            (byte[] Columns, byte[] Values)? row = null;
            while (true)
            {
                var header = new byte[5];
                await stream.ReadExactlyAsync(header);
                var body = new byte[BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(1)) - 4];
                await stream.ReadExactlyAsync(body);
                var type = (char)header[0];
                if (type == 'X')
                {
                    return;
                }

                if (type == 'P')
                {
                    Interlocked.Increment(ref _statements);
                    var statement = Encoding.UTF8.GetString(body);
                    var fails = Failing is { } failing && statement.Contains(failing, StringComparison.Ordinal);
                    var cancelled = false;
                    if (_gate is { } gate && !(fails && FailsAtOnce) && (Holding is not { } held || statement.Contains(held, StringComparison.Ordinal)))
                    {
                        var cancel = _cancels[process] = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        cancelled = await Task.WhenAny(gate.PassAsync(), cancel.Task) == cancel.Task;
                    }

                    if (cancelled && HangsUpOnCancel)
                    {
                        return;
                    }

                    row = RowOf(statement);
                    if (cancelled)
                    {
                        failed = true;
                        await stream.WriteAsync(Message('E', Encoding.UTF8.GetBytes("SERROR\0VERROR\0C57014\0Mcanceling statement due to user request\0\0")));
                    }

                    if (!failed && fails)
                    {
                        failed = true;
                        await stream.WriteAsync(Message('E', Encoding.UTF8.GetBytes("SERROR\0VERROR\0C42501\0Mheld read refused\0\0")));
                    }
                }

                if (type == 'S')
                {
                    failed = false;
                }

                await stream.WriteAsync(failed ? [] : type switch
                {
                    'P' => Message('1', []),
                    'B' => Message('2', []),
                    'C' => Message('3', []),
                    'D' when body[0] == (byte)'P' => row is { } described ? Message('T', described.Columns) : Message('n', []),
                    'E' when row is { } returned => [.. Message('D', returned.Values), .. Message('C', "SELECT 1\0"u8.ToArray())],
                    'E' => Message('C', "SELECT 0\0"u8.ToArray()),
                    'S' => Ready(),
                    'Q' => [.. Message('C', "SELECT 0\0"u8.ToArray()), .. Ready()],
                    _ => [],
                });
            }
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException)
        {
            /* The client hung up. */
        }
    }

    /// <summary>The code of a startup message, and the process a cancel request names.</summary>
    private static async Task<(int Code, int Process)> StartupAsync(NetworkStream stream)
    {
        var length = new byte[4];
        await stream.ReadExactlyAsync(length);
        var body = new byte[BinaryPrimitives.ReadInt32BigEndian(length) - 4];
        await stream.ReadExactlyAsync(body);
        return (BinaryPrimitives.ReadInt32BigEndian(body), body.Length < 8 ? 0 : BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(4)));
    }

    private static byte[] Setting(string name, string value) => Message('S', Encoding.UTF8.GetBytes(name + "\0" + value + "\0"));

    /// <summary>A column of type timestamp (oid 1114, 8 bytes) in the binary format.</summary>
    private static byte[] TimeColumn(string name) =>
        [.. Encoding.UTF8.GetBytes(name), 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 90, 0, 8, 255, 255, 255, 255, 0, 1];

    /// <summary>A column of type text (oid 25) in the binary format.</summary>
    private static byte[] TextColumn(string name) =>
        [.. Encoding.UTF8.GetBytes(name), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 25, 255, 255, 255, 255, 255, 255, 0, 1];

    private static byte[] TextValue(string value) => [0, 0, 0, (byte)Encoding.UTF8.GetByteCount(value), .. Encoding.UTF8.GetBytes(value)];

    private static byte[] Ready() => Message('Z', "I"u8.ToArray());

    private static byte[] Message(char type, byte[] body)
    {
        var message = new byte[body.Length + 5];
        message[0] = (byte)type;
        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(1), body.Length + 4);
        body.CopyTo(message, 5);
        return message;
    }
}

internal sealed class HeldStoreGate
{
    private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _open = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Ends when the first statement waits here.</summary>
    public Task Reached => _reached.Task;

    public void Open() => _open.TrySetResult();

    public Task PassAsync()
    {
        _reached.TrySetResult();
        return _open.Task;
    }
}
