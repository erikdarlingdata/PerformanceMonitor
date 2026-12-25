/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Net.Sockets;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary><see cref="PostgresTransportFault.IsConnectionGone"/> decides which reads of a collector loop run a second time (#13142).</summary>
public class PostgresTransportFaultTests
{
    [Fact]
    public void OnlyAFaultThatEndedTheSession_SaysTheConnectionIsGone()
    {
        Assert.True(PostgresTransportFault.IsConnectionGone(Answer("57P01")));
        Assert.True(PostgresTransportFault.IsConnectionGone(Answer("57P02")));
        Assert.True(PostgresTransportFault.IsConnectionGone(Answer("57P05")));
        Assert.True(PostgresTransportFault.IsConnectionGone(Answer("08006")));
        Assert.True(PostgresTransportFault.IsConnectionGone(new NpgsqlException("read failed", new IOException("reset", new SocketException(10054)))));

        Assert.False(PostgresTransportFault.IsConnectionGone(new NpgsqlException("read failed", new TimeoutException())));
        Assert.False(PostgresTransportFault.IsConnectionGone(Answer("57014")));
        Assert.False(PostgresTransportFault.IsConnectionGone(Answer("42P01")));
        Assert.False(PostgresTransportFault.IsConnectionGone(new OperationCanceledException()));
    }

    private static PostgresException Answer(string sqlState) => new("test", "FATAL", "FATAL", sqlState);
}
