using System.Collections.Concurrent;
using ProcessingSystem;
using Xunit;

namespace ProjectSNUS.Tests;

public sealed class ProcessingSystemWorkerTests
{
    private static Job FastPrime(Guid id, int priority = 0) =>
        new(id, JobType.Prime, "numbers:1, threads:1", priority);

    [Fact]
    public async Task Start_fast_prime_initial_jobs_complete_expected_result()
    {
        var id = Guid.NewGuid();
        var config = new SystemConfig(workerCount: 2, maxQueueSize: 8, new[]
        {
            FastPrime(id, priority: 1)
        });

        var sut = new global::ProcessingSystem.ProcessingSystem(config);
        var handles = sut.Start();

        Assert.Single(handles);
        var value = await handles[0].Result;
        Assert.Equal(0, value);

        await sut.StopAsync();
    }

    [Fact]
    public async Task JobCompleted_signals_via_task_completion_source()
    {
        var id = Guid.NewGuid();
        var job = FastPrime(id);
        var config = new SystemConfig(workerCount: 1, maxQueueSize: 4, new[] { job });
        var sut = new global::ProcessingSystem.ProcessingSystem(config);

        var saw = new TaskCompletionSource<(Guid JobId, int Result)>(TaskCreationOptions.RunContinuationsAsynchronously);
        sut.JobCompleted += args =>
        {
            saw.TrySetResult((args.JobId, args.Result));
            return Task.CompletedTask;
        };

        _ = sut.Start();

        var (jobId, result) = await saw.Task;
        Assert.Equal(id, jobId);
        Assert.Equal(0, result);

        await sut.StopAsync();
    }

    [Fact]
    public async Task JobCompleted_handlers_block_on_semaphore_until_released_without_delay_based_wait()
    {
        const int workers = 2;
        var jobs = new[]
        {
            FastPrime(Guid.NewGuid()),
            FastPrime(Guid.NewGuid())
        };

        var config = new SystemConfig(workers, maxQueueSize: 10, jobs);
        var sut = new global::ProcessingSystem.ProcessingSystem(config);

        var entered = new SemaphoreSlim(0, workers);
        var release = new SemaphoreSlim(0, workers);

        sut.JobCompleted += async _ =>
        {
            entered.Release();
            await release.WaitAsync();
            return;
        };

        var handles = sut.Start();

        for (var i = 0; i < workers; i++)
            await entered.WaitAsync();

        release.Release(workers);

        await Task.WhenAll(handles.Select(h => h.Result));
        await sut.StopAsync();
    }
}
