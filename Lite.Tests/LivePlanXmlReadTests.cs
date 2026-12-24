/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Lite.Tests;

/// <summary>A command over <see cref="FakeRowsReader"/> (#12908).</summary>
internal sealed class FakeRowsCommand : DbCommand
{
    public FakeRowsCommand(params (long Id, string? Text)[] rows) => Reader = new FakeRowsReader(rows);

    public FakeRowsReader Reader { get; }
    public List<CommandBehavior> ReaderBehaviors { get; } = new();
    public int CancelCalls { get; private set; }

    [AllowNull]
    public override string CommandText { get; set; } = string.Empty;
    public override int CommandTimeout { get; set; }
    public override CommandType CommandType { get; set; }
    public override UpdateRowSource UpdatedRowSource { get; set; }
    protected override DbConnection? DbConnection { get; set; }
    protected override DbParameterCollection DbParameterCollection => throw new NotSupportedException();
    protected override DbTransaction? DbTransaction { get; set; }
    public override bool DesignTimeVisible { get; set; }
    public override void Cancel() => CancelCalls++;
    public override int ExecuteNonQuery() => throw new NotSupportedException();
    public override object? ExecuteScalar() => throw new NotSupportedException();
    public override void Prepare() { }
    protected override DbParameter CreateDbParameter() => throw new NotSupportedException();

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        ReaderBehaviors.Add(behavior);
        return Reader;
    }
}

/// <summary>Rows of (id, text) read the way a sequential reader allows: column 0, then column 1 in chunks that follow on.</summary>
internal sealed class FakeRowsReader : DbDataReader
{
    private readonly (long Id, string? Text)[] _rows;
    private int _row;
    private int _calls;
    private int _handedOut;
    private bool _closed;

    public FakeRowsReader((long Id, string? Text)[] rows) => _rows = rows;

    /// <summary>Runs inside each chunk read with the row number and that row's read number, both from 1.</summary>
    public Action<int, int>? DuringChunkRead { get; set; }

    public override bool Read()
    {
        _calls = 0;
        _handedOut = 0;
        return ++_row <= _rows.Length;
    }

    public override long GetInt64(int ordinal) => ordinal == 0 ? _rows[_row - 1].Id : throw new InvalidOperationException("not the id column");

    public override bool IsDBNull(int ordinal) => _rows[_row - 1].Text is null;

    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length)
    {
        Assert.Equal(1, ordinal);
        if (buffer is null)
            return -1;

        DuringChunkRead?.Invoke(_row, ++_calls);
        if (dataOffset != _handedOut)
            throw new InvalidOperationException($"Invalid attempt to read at {dataOffset}: a sequential read continues at {_handedOut}.");

        var text = _rows[_row - 1].Text!;
        var count = Math.Min(length, text.Length - _handedOut);
        text.CopyTo(_handedOut, buffer, bufferOffset, count);
        _handedOut += count;
        return count;
    }

    public override void Close() => _closed = true;
    public override bool IsClosed => _closed;
    public override bool NextResult() => false;
    public override int FieldCount => 2;
    public override bool HasRows => _rows.Length > 0;
    public override int Depth => 0;
    public override int RecordsAffected => -1;
    public override object this[int ordinal] => throw new NotSupportedException();
    public override object this[string name] => throw new NotSupportedException();
    public override bool GetBoolean(int ordinal) => throw new NotSupportedException();
    public override byte GetByte(int ordinal) => throw new NotSupportedException();
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();
    public override char GetChar(int ordinal) => throw new NotSupportedException();
    public override string GetDataTypeName(int ordinal) => throw new NotSupportedException();
    public override DateTime GetDateTime(int ordinal) => throw new NotSupportedException();
    public override decimal GetDecimal(int ordinal) => throw new NotSupportedException();
    public override double GetDouble(int ordinal) => throw new NotSupportedException();
    public override IEnumerator GetEnumerator() => throw new NotSupportedException();
    public override Type GetFieldType(int ordinal) => throw new NotSupportedException();
    public override float GetFloat(int ordinal) => throw new NotSupportedException();
    public override Guid GetGuid(int ordinal) => throw new NotSupportedException();
    public override short GetInt16(int ordinal) => throw new NotSupportedException();
    public override int GetInt32(int ordinal) => throw new NotSupportedException();
    public override string GetName(int ordinal) => throw new NotSupportedException();
    public override int GetOrdinal(string name) => throw new NotSupportedException();
    public override string GetString(int ordinal) => throw new NotSupportedException();
    public override object GetValue(int ordinal) => throw new NotSupportedException();
    public override int GetValues(object[] values) => throw new NotSupportedException();
}
