/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Net;
using System.Net.Sockets;
using System.Threading;

namespace Darling.Tests;

/// <summary>
/// A store that is down, for a test that only needs every connection to fail: one loopback listener per process that accepts a connection
/// and closes it. A port nothing listens on costs about two seconds per attempt on Windows, which retries a refused connection (#9266, #13088).
/// The error is a lost connection, not a refused one, so a test about the refusal itself keeps a closed port.
/// </summary>
internal static class FastFailingStore
{
    public static int Port { get; } = Listen();

    /// <summary>The host and port of a PostgreSQL connection string, with no trailing semicolon.</summary>
    public static string Endpoint { get; } = $"Host=127.0.0.1;Port={Port}";

    private static int Listen()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        /* Its own thread, so a busy thread pool does not delay a failure. It ends with the process. */
        new Thread(() =>
        {
            while (true)
            {
                try
                {
                    listener.AcceptTcpClient().Dispose();
                }
                catch (SocketException)
                {
                    /* The client left before it was accepted. The next one still has to be answered. */
                }
            }
        })
        { IsBackground = true, Name = "fast-failing-store" }.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
