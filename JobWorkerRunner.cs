using System.Diagnostics;

namespace ProcessingSystem;

internal interface IJobWorkerCallbacks
{
    Task AppendJobLogAsync(string status, Guid jobId, string resultText);

    Task RaiseJobCompletedAsync(JobCompletedEventArgs e);

    Task RaiseJobFailedAsync(JobFailedEventArgs e);

    void MarkCompleted(Guid jobId, int result);

    void MarkAborted(Guid jobId, Exception lastError);

    void MarkFaulted(Guid jobId, Exception error);

    void RecordOutcome(JobType type, TimeSpan duration, bool succeeded);
}

internal static class JobWorkerRunner
{
    private const int MaxJobAttempts = 3;

    public static async Task RunWithRetriesAsync(
        Job job,
        CancellationToken shutdownToken,
        IJobWorkerCallbacks callbacks)
    {
        var wallClock = Stopwatch.StartNew();
        for (var attempt = 1; attempt <= MaxJobAttempts; attempt++)
        {
            if (shutdownToken.IsCancellationRequested)
            {
                callbacks.MarkFaulted(job.Id, new OperationCanceledException(shutdownToken));
                return;
            }

            var (succeeded, result, error) =
                await JobExecutor.TryExecuteOnceWithTimeoutAsync(job, shutdownToken).ConfigureAwait(false);

            if (succeeded)
            {
                await callbacks.AppendJobLogAsync("OK", job.Id, result.ToString()).ConfigureAwait(false);
                await callbacks.RaiseJobCompletedAsync(new JobCompletedEventArgs(job.Id, result)).ConfigureAwait(false);
                callbacks.MarkCompleted(job.Id, result);
                callbacks.RecordOutcome(job.Type, wallClock.Elapsed, succeeded: true);
                return;
            }

            var lastError = error ?? new Exception("Unknown failure.");
            var willRetry = attempt < MaxJobAttempts;

            if (willRetry)
            {
                await callbacks.AppendJobLogAsync("FAIL", job.Id, lastError.Message).ConfigureAwait(false);
                await callbacks
                    .RaiseJobFailedAsync(new JobFailedEventArgs(job.Id, lastError, attempt, true))
                    .ConfigureAwait(false);
                continue;
            }

            await callbacks.AppendJobLogAsync("ABORT", job.Id, lastError.Message).ConfigureAwait(false);
            await callbacks
                .RaiseJobFailedAsync(new JobFailedEventArgs(job.Id, lastError, attempt, false))
                .ConfigureAwait(false);
            callbacks.MarkAborted(job.Id, lastError);
            callbacks.RecordOutcome(job.Type, wallClock.Elapsed, succeeded: false);
            return;
        }
    }
}
