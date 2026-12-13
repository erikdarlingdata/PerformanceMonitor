using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

public class TimestampedTextWriterTests
{
    private static readonly DateTime T0 = new(2026, 12, 12, 18, 20, 3, 512, DateTimeKind.Utc);

    private static (TimestampedTextWriter Writer, StringWriter Sink, Action<int> Advance) Create()
    {
        var now = T0;
        var sink = new StringWriter { NewLine = "\n" };
        return (new TimestampedTextWriter(sink, () => now), sink, ms => now = now.AddMilliseconds(ms));
    }

    [Fact]
    public void Each_line_starts_with_the_utc_time_it_began()
    {
        var (writer, sink, advance) = Create();

        writer.WriteLine("Exporting plan_shape...");
        advance(1500);
        writer.WriteLine("  12 rows, 3400 bytes -> x.parquet");

        Assert.Equal("18:20:03.512 Exporting plan_shape...\n18:20:05.012   12 rows, 3400 bytes -> x.parquet\n", sink.ToString());
    }

    [Fact]
    public void A_line_built_from_several_writes_is_stamped_once_at_its_first_character()
    {
        var (writer, sink, advance) = Create();

        writer.Write("a");
        advance(10);
        writer.Write('b');
        writer.Write("c\nd");
        advance(10);
        writer.Write("e\n");

        Assert.Equal("18:20:03.512 abc\n18:20:03.522 de\n", sink.ToString());
    }

    [Fact]
    public void Blank_lines_stay_blank_and_a_multi_line_write_stamps_every_line()
    {
        var (writer, sink, _) = Create();

        writer.Write("one\n\ntwo\r\nthree\n");
        writer.Write(new[] { 'x', 'y', '\n' }, 0, 3);
        writer.Write("z\n".AsSpan());

        Assert.Equal(
            "18:20:03.512 one\n\n18:20:03.512 two\r\n18:20:03.512 three\n18:20:03.512 xy\n18:20:03.512 z\n",
            sink.ToString());
    }

    [Fact]
    public void Formatted_writes_and_the_encoding_of_the_wrapped_writer_pass_through()
    {
        var (writer, sink, _) = Create();

        writer.WriteLine("{0} rows", 5);

        Assert.Equal("18:20:03.512 5 rows\n", sink.ToString());
        Assert.Equal(sink.Encoding, writer.Encoding);
    }
}
