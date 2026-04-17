using ProcessingSystem;
using Xunit;

namespace ProjectSNUS.Tests;

public sealed class ProcessingSystemQueueTests
{
    private static global::ProcessingSystem.ProcessingSystem CreateProcess(int maxQueueSize) =>
        new global::ProcessingSystem.ProcessingSystem(
            new SystemConfig(workerCount: 1, maxQueueSize, Array.Empty<Job>()));

    private static Job PrimeJob(Guid id, int priority) =>
        new(id, JobType.Prime, "numbers:1, threads:1", priority);

    [Fact]
    public void Submit_duplicate_id_returns_same_result_task_and_does_not_fill_queue()
    {
        var sut = CreateProcess(maxQueueSize: 2);
        var id = Guid.NewGuid();
        var first = sut.Submit(PrimeJob(id, priority: 10));
        var second = sut.Submit(new Job(id, JobType.Prime, "numbers:1, threads:2", priority: 1));

        Assert.Same(first.Result, second.Result);

        var thirdId = Guid.NewGuid();
        _ = sut.Submit(PrimeJob(thirdId, priority: 5));

        var queued = sut.GetTopJobs(10).ToList();
        Assert.Equal(2, queued.Count);
    }

    [Fact]
    public void Submit_when_queue_full_throws()
    {
        var sut = CreateProcess(maxQueueSize: 2);
        _ = sut.Submit(PrimeJob(Guid.NewGuid(), 0));
        _ = sut.Submit(PrimeJob(Guid.NewGuid(), 0));

        Assert.Throws<InvalidOperationException>(() => sut.Submit(PrimeJob(Guid.NewGuid(), 0)));
    }

    [Fact]
    public void GetTopJobs_orders_by_priority_then_submission_order()
    {
        var sut = CreateProcess(maxQueueSize: 10);
        var a = Guid.NewGuid();
        var b = Guid.NewGuid();
        var c = Guid.NewGuid();
        _ = sut.Submit(new Job(a, JobType.Prime, "numbers:1, threads:1", priority: 5));
        _ = sut.Submit(new Job(b, JobType.Prime, "numbers:1, threads:1", priority: 1));
        _ = sut.Submit(new Job(c, JobType.Prime, "numbers:1, threads:1", priority: 3));

        var top = sut.GetTopJobs(3).Select(j => j.Id).ToList();
        Assert.Equal(new[] { b, c, a }, top);
    }

    [Fact]
    public void GetTopJobs_equal_priority_preserves_fifo()
    {
        var sut = CreateProcess(maxQueueSize: 10);
        var ids = new[] { Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid() };
        foreach (var id in ids)
            _ = sut.Submit(new Job(id, JobType.Prime, "numbers:1, threads:1", priority: 7));

        var top = sut.GetTopJobs(3).Select(j => j.Id).ToList();
        Assert.Equal(ids, top);
    }

    [Fact]
    public void TryDequeueForWorker_dequeues_in_priority_order()
    {
        var sut = CreateProcess(maxQueueSize: 10);
        var low = Guid.NewGuid();
        var high = Guid.NewGuid();
        _ = sut.Submit(new Job(low, JobType.Prime, "numbers:1, threads:1", priority: 9));
        _ = sut.Submit(new Job(high, JobType.Prime, "numbers:1, threads:1", priority: 2));

        Assert.True(sut.TryDequeueForWorker(out var j1));
        Assert.Equal(high, j1!.Id);
        Assert.True(sut.TryDequeueForWorker(out var j2));
        Assert.Equal(low, j2!.Id);
        Assert.False(sut.TryDequeueForWorker(out _));
    }

    [Fact]
    public void GetJob_returns_registered_job()
    {
        var sut = CreateProcess(maxQueueSize: 5);
        var id = Guid.NewGuid();
        var submitted = new Job(id, JobType.Prime, "numbers:1, threads:1", priority: 4);
        _ = sut.Submit(submitted);

        var fetched = sut.GetJob(id);
        Assert.Same(submitted, fetched);
    }

    [Fact]
    public async Task MarkCompleted_after_manual_dequeue_sets_result()
    {
        var sut = CreateProcess(maxQueueSize: 5);
        var id = Guid.NewGuid();
        var handle = sut.Submit(PrimeJob(id, 0));

        Assert.True(sut.TryDequeueForWorker(out var job));
        Assert.Equal(id, job!.Id);

        sut.MarkCompleted(id, 77);
        Assert.Equal(77, await handle.Result);
    }
}
