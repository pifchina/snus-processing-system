using System.IO;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace ProcessingSystem;
internal sealed class AsyncJobEventLog
{
    private Channel<string>? _channel;
    private ChannelWriter<string>? _writer;
    private Task? _consumerTask;

    public void StartIfNeeded(string? filePath)
    {
        if (string.IsNullOrWhiteSpace(filePath))
            return;

        if (_writer is not null)
            return;

        _channel = Channel.CreateUnbounded<string>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false
        });

        _writer = _channel.Writer;
        var reader = _channel.Reader;
        var logPath = filePath;

        _consumerTask = Task.Run(async () =>
        {
            while (await reader.WaitToReadAsync().ConfigureAwait(false))
            {
                while (reader.TryRead(out var line))
                    await File.AppendAllTextAsync(logPath, line + Environment.NewLine).ConfigureAwait(false);
            }
        });
    }

    public Task WriteAsync(string line)
    {
        var w = _writer;
        if (w is null)
            return Task.CompletedTask;

        return w.WriteAsync(line).AsTask();
    }

    public Task WriteTimestampedStatusAsync(string status, Guid jobId, string detail)
    {
        var line = $"[{DateTime.Now:yyyy-MM-dd HH:mm}] [{status}] {jobId}, {detail}";
        return WriteAsync(line);
    }

    public void CompleteBlocking()
    {
        FinishWriter();

        if (_consumerTask is not null)
        {
            _consumerTask.GetAwaiter().GetResult();

            _consumerTask = null;
        }

        _channel = null;
    }

    public async Task CompleteAsync()
    {
        FinishWriter();

        if (_consumerTask is not null)
        {
            await _consumerTask.ConfigureAwait(false);

            _consumerTask = null;
        }

        _channel = null;
    }

    private void FinishWriter()
    {
        _writer?.TryComplete();
        _writer = null;
    }
}
