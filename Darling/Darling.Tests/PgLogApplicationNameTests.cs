/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>#12817: the application name of an error line, from each log format the server can write.</summary>
public sealed class PgLogApplicationNameTests
{
    private const string Stamp = "2026-09-18 03:07:12.345 UTC";

    private static string? Stored(PgLogEntry entry)
    {
        Assert.True(new PgErrorEventParser().TryParse(entry, out var logEvent));
        return logEvent.ApplicationName;
    }

    [Fact]
    public void Csvlog_CarriesTheApplicationName()
    {
        var fields = Enumerable.Repeat(string.Empty, 26).ToArray();
        (fields[0], fields[3], fields[5], fields[11], fields[12], fields[13], fields[22]) = (Stamp, "4102", "68cb7a10.1006", "ERROR", "42P01", "boom", "\"web, api\"");
        Assert.Equal("web, api", Stored(Assert.Single(PgServerLogCsvParser.Parse(string.Join(',', fields) + "\n", out _))));
    }

    [Fact]
    public void Jsonlog_CarriesTheApplicationName() =>
        Assert.Equal("web api", Stored(Assert.Single(PgServerLogJsonParser.Parse(
            $$"""{"timestamp":"{{Stamp}}","pid":4102,"session_id":"68cb7a10.1006","error_severity":"ERROR","message":"boom","application_name":"web api"}""" + "\n", out _))));

    /* The last three lines can be split in more than one way, or hold a planted label. */
    [Theory]
    [InlineData("%m [%p] %a ", "[4102] web api ERROR:  boom", "web api")]
    [InlineData("%m [%p]: user=%u,db=%d,app=%a,client=%h ", "[4102]: user=u1,db=shop,app=web api,client=192.0.2.10 ERROR:  boom", "web api")]
    [InlineData("%m [%p] %q%u@%d/%a ", "[4102] u1@shop/web ERROR:  boom", "web")]
    [InlineData("%m [%p] %q%u@%d/%a ", "[4102] ERROR:  boom", null)]
    [InlineData("%m [%p] %a ", "[4102] [unknown] ERROR:  boom", null)]
    [InlineData("%m [%p] %u %a ", "[4102] u1 web api ERROR:  boom", null)]
    [InlineData("%m [%p] user=%u,app=%a,db=%d ", "[4102] user=u1,app=web,db=x,db=shop ERROR:  boom", null)]
    [InlineData("%m [%p] %a ", "[4102] web ERROR:  x ERROR:  boom", null)]
    public void AStderrPrefix_GivesTheNameOnlyWhereItsEndsAreCertain(string prefix, string line, string? expected) =>
        Assert.Equal(expected, Stored(Assert.Single(PgLogEntryAssembler.Assemble(Stamp + " " + line + "\n", true, prefix, out _))));
}
