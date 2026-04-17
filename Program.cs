using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace ProcessingSystem
{
    internal class Program
    {
        private static Job CreateRandomJob()
        {
            var id = Guid.NewGuid();
            var priority = Random.Shared.Next(1, 11);

            if (Random.Shared.Next(2) == 0)
            {
                var upper = Random.Shared.Next(500, 50_001);
                var threads = Random.Shared.Next(1, 9);
                var payload = $"numbers:{upper},threads:{threads}";
                return new Job(id, JobType.Prime, payload, priority);
            }

            var delayMs = Random.Shared.Next(5, 400);
            var ioPayload = $"delay:{delayMs}";
            return new Job(id, JobType.IO, ioPayload, priority);
        }

        private static async Task RunProducerAsync(ProcessingSystem processing, int producerId, CancellationToken cancellationToken)
        {
            Thread.CurrentThread.Name ??= $"Producer-{producerId}";

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var job = CreateRandomJob();
                    try
                    {
                        _ = processing.Submit(job);
                    }
                    catch (InvalidOperationException)
                    {
                        try
                        {
                            await Task.Delay(Random.Shared.Next(5, 40), cancellationToken).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine(
                            "[producer {0}] Submit failed: {1}",
                            producerId,
                            ex.GetBaseException().Message);
                    }

                        await Task.Delay(Random.Shared.Next(0, 15), cancellationToken).ConfigureAwait(false);

                }
            }
            catch (OperationCanceledException)
            {
            }
        }

        static async Task Main(string[] args)
        {
            var configPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "SystemConfig.xml");

            try
            {
                var config = SystemConfigLoader.Load(configPath);

                var processing = new ProcessingSystem(config);
                var logPath = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "job_events.log");
                processing.JobEventLogFilePath = logPath;

                processing.JobCompleted += e =>
                {
                    Console.WriteLine($"[event] JobCompleted id={e.JobId} result={e.Result}");
                    return Task.CompletedTask;
                };

                processing.JobFailed += e =>
                {
                    Console.WriteLine(
                        $"[event] JobFailed id={e.JobId} attempt={e.AttemptNumber} willRetry={e.WillRetry} error={e.Error.Message}");
                    return Task.CompletedTask;
                };

                try
                {
                    var producerRunSeconds = 65;
                    if (args.Length > 0 && int.TryParse(args[0], out var parsed) && parsed > 0)
                        producerRunSeconds = parsed;

                    using var producers = new CancellationTokenSource();

                    var handles = processing.Start();

                    var producerCount = config.WorkerCount;
                    var producerTasks = new Task[producerCount];
                    for (var i = 0; i < producerCount; i++)
                    {
                        var id = i;
                        producerTasks[id] = Task.Run(
                            () => RunProducerAsync(processing, id, producers.Token),
                            producers.Token);
                    }

                    Console.WriteLine("Job event log (serialized): {0}", logPath);
                    Console.WriteLine(
                        "Producers: {0} tasks submit random jobs (try/catch; backoff when queue is full). After XML jobs finish, run {1}s (override with arg[0]).",
                        producerCount,
                        producerRunSeconds);
                    Console.WriteLine("Awaiting {0} initial job result(s)…", handles.Count);

                    await Task.WhenAll(
                        handles.Select(async handle =>
                        {
                            try
                            {
                                var result = await handle.Result.ConfigureAwait(false);
                                Console.WriteLine("  Job {0} -> result={1}", handle.Id, result);
                            }
                            catch (Exception ex)
                            {
                                Console.WriteLine("  Job {0} -> fault: {1}", handle.Id, ex.GetBaseException().Message);
                            }
                        })).ConfigureAwait(false);

                    producers.CancelAfter(TimeSpan.FromSeconds(producerRunSeconds));

                    try
                    {
                        await Task.Delay(Timeout.Infinite, producers.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                    }

                    await Task.WhenAll(producerTasks).ConfigureAwait(false);
                }
                finally
                {
                    Console.WriteLine("Stopping workers…");
                    await processing.StopAsync().ConfigureAwait(false);
                    Console.WriteLine("Shutdown complete.");
                    if (File.Exists(logPath))
                        Console.WriteLine("Log file size: {0} bytes ({1})", new FileInfo(logPath).Length, logPath);
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine("FAIL: {0}", ex.Message);
                Environment.ExitCode = 1;
            }
        }
    }
}
