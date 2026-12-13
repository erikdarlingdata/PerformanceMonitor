using System.Text;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// Wraps a writer so every line starts with the UTC time it began, as <c>HH:mm:ss.fff</c> and a space. A box log of a
/// run then shows where the time goes: the gap between two lines is the time the step between them took. A line is
/// stamped when its first character is written, so a line built from several writes is stamped once. A blank line
/// stays blank. The `export` and `run` verbs wrap Console.Out and Console.Error with this at startup.
/// </summary>
public sealed class TimestampedTextWriter : TextWriter
{
    private readonly TextWriter _inner;
    private readonly Func<DateTime> _utcNow;
    private readonly object _gate = new();
    private bool _atLineStart = true;

    public TimestampedTextWriter(TextWriter inner, Func<DateTime>? utcNow = null)
    {
        _inner = inner;
        NewLine = inner.NewLine;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    public override Encoding Encoding => _inner.Encoding;

    public override void Write(char value) => WriteCore([value]);

    public override void Write(string? value)
    {
        if (!string.IsNullOrEmpty(value))
        {
            WriteCore(value);
        }
    }

    public override void Write(char[] buffer, int index, int count) => WriteCore(buffer.AsSpan(index, count));

    public override void Write(ReadOnlySpan<char> buffer) => WriteCore(buffer);

    public override void Flush()
    {
        lock (_gate)
        {
            _inner.Flush();
        }
    }

    private void WriteCore(ReadOnlySpan<char> text)
    {
        if (text.IsEmpty)
        {
            return;
        }

        lock (_gate)
        {
            var builder = new StringBuilder(text.Length + 16);
            foreach (var c in text)
            {
                if (_atLineStart && c is not ('\n' or '\r'))
                {
                    builder.Append(_utcNow().ToString("HH:mm:ss.fff", System.Globalization.CultureInfo.InvariantCulture)).Append(' ');
                    _atLineStart = false;
                }

                builder.Append(c);
                if (c == '\n')
                {
                    _atLineStart = true;
                }
            }

            _inner.Write(builder.ToString());
        }
    }
}
