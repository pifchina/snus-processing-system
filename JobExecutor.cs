namespace ProcessingSystem;

internal static class JobExecutor
{
    public static readonly TimeSpan ExecutionTimeout = TimeSpan.FromSeconds(2);

    public static async Task<(bool succeeded, int result, Exception? failure)> TryExecuteOnceWithTimeoutAsync(
        Job job,
        CancellationToken shutdownToken)
    {
        Task<int> execution;
        try
        {
            execution = ExecuteAsync(job, shutdownToken);
        }
        catch (Exception ex)
        {
            return (false, 0, ex);
        }

        var timeoutTask = Task.Delay(ExecutionTimeout);
        var winner = await Task.WhenAny(execution, timeoutTask).ConfigureAwait(false);

        if (winner == execution)
        {
            try
            {
                var result = await execution.ConfigureAwait(false);
                return (true, result, null);
            }
            catch (Exception ex)
            {
                return (false, 0, ex);
            }
        }

        ObserveAbandonedExecution(execution);
        return (false, 0, new TimeoutException("Job execution exceeded 2 seconds."));
    }

    private static void ObserveAbandonedExecution(Task<int> execution)
    {
        if (execution.IsCompleted)
            return;

        _ = execution.ContinueWith(
            static t =>
            {
                if (t.IsFaulted)
                    _ = t.Exception;
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private static async Task<int> ExecuteAsync(Job job, CancellationToken ct)
    {
        switch (job.Type)
        {
            case JobType.IO:
            {
                var io = PayloadParsing.ParseIo(job.Payload);
                Thread.Sleep(io.DelayMilliseconds);
                return Random.Shared.Next(0, 101);
            }
            case JobType.Prime:
            {
                var prime = PayloadParsing.ParsePrime(job.Payload);
                var threads = Math.Clamp(prime.ThreadCount, 1, 8);
                return await Task.Run(() => CountPrimesParallel(prime.UpperBoundInclusive, threads), ct)
                    .ConfigureAwait(false);
            }
            default:
                throw new InvalidOperationException($"Unsupported job type: {job.Type}.");
        }
    }

    private static int CountPrimesParallel(int upperInclusive, int maxDegreeOfParallelism)
    {
        if (upperInclusive < 2)
            return 0;

        var options = new ParallelOptions { MaxDegreeOfParallelism = maxDegreeOfParallelism };
        var total = 0;

        Parallel.For(
            2,
            upperInclusive + 1,
            options,
            () => 0,
            (i, state, local) => local + (IsPrime(i) ? 1 : 0),
            local => { Interlocked.Add(ref total, local); });

        return total;
    }

    private static bool IsPrime(int n)
    {
        if (n < 2)
            return false;

        if (n == 2)
            return true;

        if ((n & 1) == 0)
            return false;

        for (var d = 3; d * d <= n; d += 2)
        {
            if (n % d == 0)
                return false;
        }

        return true;
    }
}
