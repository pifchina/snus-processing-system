using System.Globalization;
using System.IO;
using System.Xml.Linq;

namespace ProcessingSystem;

internal sealed class PeriodicJobReportWriter
{
    private readonly object _lock = new();
    private readonly List<JobOutcomeRecord> _outcomes = new();
    private int _reportSequence;

    public string ReportsDirectory { get; set; } = Path.Combine(AppContext.BaseDirectory, "Reports");

    public void RecordOutcome(JobType type, TimeSpan duration, bool succeeded)
    {
        lock (_lock)
            _outcomes.Add(new JobOutcomeRecord(type, duration, succeeded));
    }

    public async Task RunPeriodicLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            using var timer = new PeriodicTimer(TimeSpan.FromMinutes(1));
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                await WriteReportAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task WriteReportAsync(CancellationToken cancellationToken)
    {
        List<JobOutcomeRecord> snapshot;
        lock (_lock)
        {
            snapshot = new List<JobOutcomeRecord>(_outcomes);
            _outcomes.Clear();
        }

        var completed = snapshot.Where(r => r.Succeeded).ToList();
        var failed = snapshot.Where(r => !r.Succeeded).ToList();

        var completedByType = completed
            .GroupBy(r => r.Type)
            .Select(g => new
            {
                Type = g.Key,
                Count = g.Count(),
                AvgMs = g.Average(x => x.Duration.TotalMilliseconds)
            })
            .OrderBy(x => x.Type.ToString())
            .ToList();

        var failedByType = failed
            .GroupBy(r => r.Type)
            .Select(g => new { Type = g.Key, Count = g.Count() })
            .OrderBy(x => x.Type.ToString())
            .ToList();

        var seq = Interlocked.Increment(ref _reportSequence);
        var index = (seq - 1) % 10;

        var root = new XElement(
            "Report",
            new XAttribute("GeneratedAtUtc", DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture)),
            new XElement(
                "Completed",
                completedByType.Select(c =>
                    new XElement(
                        "ByType",
                        new XAttribute("Type", c.Type.ToString()),
                        new XAttribute("Count", c.Count),
                        new XAttribute(
                            "AvgMilliseconds",
                            Math.Round(c.AvgMs, 3).ToString(CultureInfo.InvariantCulture))))),
            new XElement(
                "Failed",
                failedByType.Select(f =>
                    new XElement(
                        "ByType",
                        new XAttribute("Type", f.Type.ToString()),
                        new XAttribute("Count", f.Count)))));

        var doc = new XDocument(new XDeclaration("1.0", "utf-8", "yes"), root);
        var dir = ReportsDirectory;
        Directory.CreateDirectory(dir);
        var path = Path.Combine(dir, $"report_{index}.xml");

        await using var stream = new FileStream(
            path,
            FileMode.Create,
            FileAccess.Write,
            FileShare.Read,
            bufferSize: 4096,
            FileOptions.Asynchronous);

        await doc.SaveAsync(stream, SaveOptions.None, cancellationToken).ConfigureAwait(false);
    }

    private readonly struct JobOutcomeRecord
    {
        public JobOutcomeRecord(JobType type, TimeSpan duration, bool succeeded)
        {
            Type = type;
            Duration = duration;
            Succeeded = succeeded;
        }

        public JobType Type { get; }

        public TimeSpan Duration { get; }

        public bool Succeeded { get; }
    }
}
