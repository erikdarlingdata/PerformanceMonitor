/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;

namespace Darling.Tests;

/// <summary>
/// A SQL Server that refuses every login with error 17142 (the service is paused), for a test that only needs the connection to a monitored server to fail.
/// SqlClient retries a refused or dropped connection until its connect timeout, but not an error the server answers with (#13088). 18456 is not used: the tools report it as a failed sign-in.
/// The connection must not require encryption: the server answers that it has none.
/// </summary>
internal static class FastFailingSqlServer
{
    /// <summary>The host of a monitored server entry, with its port.</summary>
    public static string Host { get; } = "127.0.0.1," + Listen();

    private static int Listen()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        /* Its own threads, so a busy thread pool does not delay a failure. They end with the process. */
        new Thread(() =>
        {
            while (true)
            {
                try
                {
                    var client = listener.AcceptTcpClient();
                    new Thread(() => Refuse(client)) { IsBackground = true, Name = "fast-failing-sql-login" }.Start();
                }
                catch (SocketException)
                {
                    /* The client left before it was accepted. The next one still has to be answered. */
                }
            }
        })
        { IsBackground = true, Name = "fast-failing-sql" }.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static void Refuse(TcpClient client)
    {
        try
        {
            using (client)
            {
                var stream = client.GetStream();
                ReadMessage(stream);
                /* The prelogin answer: VERSION, and ENCRYPTION = not supported. */
                Send(stream, [0, 0, 11, 0, 6, 1, 0, 17, 0, 1, 0xFF, 16, 0, 0, 0, 0, 0, 2]);
                ReadMessage(stream);
                Send(stream, Paused());
                /* The client closes first, so the answer is not lost to a reset. */
                stream.ReadByte();
            }
        }
        catch (IOException)
        {
            /* The client went away. */
        }
    }

    /// <summary>An ERROR token (number 17142, state 1, class 14) and a DONE token with the error bit.</summary>
    private static byte[] Paused()
    {
        const string Message = "SQL Server service has been paused.";
        var error = new List<byte>();
        error.AddRange(BitConverter.GetBytes(17142));
        error.AddRange([1, 14, (byte)Message.Length, 0]);
        error.AddRange(Encoding.Unicode.GetBytes(Message));
        error.AddRange([0, 0]); /* no server name, no procedure name */
        error.AddRange(BitConverter.GetBytes(1)); /* line */
        return [0xAA, (byte)error.Count, 0, .. error, 0xFD, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    }

    private static void ReadMessage(NetworkStream stream)
    {
        var header = new byte[8];
        do
        {
            stream.ReadExactly(header);
            stream.ReadExactly(new byte[((header[2] << 8) | header[3]) - header.Length]);
        }
        while ((header[1] & 1) == 0);
    }

    private static void Send(NetworkStream stream, byte[] payload)
    {
        var length = payload.Length + 8;
        stream.Write([4, 1, (byte)(length >> 8), (byte)length, 0, 0, 1, 0, .. payload]);
    }
}
