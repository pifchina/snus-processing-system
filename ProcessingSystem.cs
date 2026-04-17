using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace ProcessingSystem
{
    public sealed class ProcessingSystem
    {
        private readonly object _gate = new();
        private readonly object _lifecycle = new();
        private readonly int _maxQueueSize;
        private readonly int _workerCount;
        private readonly IReadOnlyList<Job> _initialJobs;
        private readonly Dictionary<Guid, JobEntry> _jobs = new();
        private readonly PriorityQueue<Guid, (int Priority, long EnqueueOrder)> _queue = new();
        private long _nextEnqueueOrder;

        private readonly AsyncJobEventLog _eventLog = new();
        private readonly PeriodicJobReportWriter _reports = new();
        private readonly IJobWorkerCallbacks _workerCallbacks;

        private CancellationTokenSource? _runCts;
        private Task[] _workerTasks = Array.Empty<Task>();
        private Task? _reportTask;
        private bool _started;

        public ProcessingSystem(SystemConfig config)
        {
            if (config == null)
                throw new ArgumentNullException(nameof(config));

            if (config.MaxQueueSize <= 0)
                throw new ArgumentOutOfRangeException(nameof(config), "MaxQueueSize must be positive.");

            if (config.WorkerCount <= 0)
                throw new ArgumentOutOfRangeException(nameof(config), "WorkerCount must be positive.");

            _maxQueueSize = config.MaxQueueSize;
            _workerCount = config.WorkerCount;
            _initialJobs = config.InitialJobs;
            _workerCallbacks = new WorkerCallbacks(this);
        }

        public int MaxQueueSize => _maxQueueSize;

        public string? JobEventLogFilePath { get; set; }

        public string ReportsDirectory
        {
            get => _reports.ReportsDirectory;
            set => _reports.ReportsDirectory = value;
        }

        public event Func<JobCompletedEventArgs, Task>? JobCompleted;

        public event Func<JobFailedEventArgs, Task>? JobFailed;

        public Task WriteJobEventLogAsync(string line) => _eventLog.WriteAsync(line);

        public IReadOnlyList<JobHandle> Start()
        {
            lock (_lifecycle)
            {
                if (_started)
                    throw new InvalidOperationException("ProcessingSystem has already been started.");

                if (_workerCount <= 0)
                    throw new InvalidOperationException("Start requires a positive WorkerCount; use the constructor that accepts SystemConfig.");

                _started = true;
                _runCts = new CancellationTokenSource();
                var token = _runCts.Token;

                try
                {
                    _eventLog.StartIfNeeded(JobEventLogFilePath);

                    var handles = new List<JobHandle>(_initialJobs.Count);
                    foreach (var job in _initialJobs)
                        handles.Add(Submit(job));

                    _workerTasks = new Task[_workerCount];
                    for (var i = 0; i < _workerCount; i++)
                        _workerTasks[i] = WorkerLoopAsync(token);

                    _reportTask = Task.Run(() => _reports.RunPeriodicLoopAsync(token), token);

                    return handles;
                }
                catch
                {
                    _reportTask = null;
                    _runCts.Cancel();
                    _runCts.Dispose();
                    _runCts = null;
                    _workerTasks = Array.Empty<Task>();
                    _started = false;
                    _eventLog.CompleteBlocking();
                    throw;
                }
            }
        }

        public async Task StopAsync()
        {
            CancellationTokenSource? cts;
            Task[] tasks;
            Task? reportTask;

            lock (_lifecycle)
            {
                if (!_started || _runCts == null)
                    return;

                cts = _runCts;
                tasks = _workerTasks;
                reportTask = _reportTask;
            }

            cts.Cancel();

            try
            {
                var toWait = new List<Task>(tasks.Length + 1);
                toWait.AddRange(tasks);
                if (reportTask != null)
                    toWait.Add(reportTask);

                await Task.WhenAll(toWait).ConfigureAwait(false);
            }
            finally
            {
                await _eventLog.CompleteAsync().ConfigureAwait(false);

                cts.Dispose();
                lock (_lifecycle)
                {
                    _started = false;
                    if (ReferenceEquals(_runCts, cts))
                        _runCts = null;

                    _workerTasks = Array.Empty<Task>();
                    _reportTask = null;
                }
            }
        }

        public JobHandle Submit(Job job)
        {
            if (job == null)
                throw new ArgumentNullException(nameof(job));

            lock (_gate)
            {
                if (_jobs.TryGetValue(job.Id, out var existing))
                    return new JobHandle(job.Id, existing.Completion.Task);

                if (CountActiveJobs() >= _maxQueueSize)
                    throw new InvalidOperationException("The processing queue has reached its maximum capacity.");

                var order = _nextEnqueueOrder++;
                var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                var entry = new JobEntry(job, tcs);
                _jobs.Add(job.Id, entry);
                _queue.Enqueue(job.Id, (job.Priority, order));
                return new JobHandle(job.Id, tcs.Task);
            }
        }

        public Job GetJob(Guid id)
        {
            lock (_gate)
            {
                if (!_jobs.TryGetValue(id, out var entry))
                    throw new KeyNotFoundException("No job is registered for the given identifier.");

                return entry.Job;
            }
        }

        public IEnumerable<Job> GetTopJobs(int n)
        {
            if (n <= 0)
                return Array.Empty<Job>();

            List<Job> snapshot;
            lock (_gate)
            {
                var take = Math.Min(n, _queue.Count);
                if (take == 0)
                    return Array.Empty<Job>();

                var buffer = new List<(Guid Id, (int Priority, long EnqueueOrder) Key)>(take);
                for (var i = 0; i < take; i++)
                {
                    if (!_queue.TryDequeue(out var id, out var key))
                        break;

                    buffer.Add((id, key));
                }

                snapshot = new List<Job>(buffer.Count);
                foreach (var item in buffer)
                {
                    snapshot.Add(_jobs[item.Id].Job);
                    _queue.Enqueue(item.Id, item.Key);
                }
            }

            return snapshot;
        }

        public bool TryDequeueForWorker(out Job? job)
        {
            lock (_gate)
            {
                while (_queue.Count > 0)
                {
                    if (!_queue.TryDequeue(out var id, out _))
                        break;

                    if (!_jobs.TryGetValue(id, out var entry))
                        continue;

                    if (entry.State != JobState.Queued)
                        continue;

                    entry.State = JobState.Processing;
                    job = entry.Job;
                    return true;
                }

                job = null;
                return false;
            }
        }

        public void MarkCompleted(Guid jobId, int result)
        {
            lock (_gate)
            {
                if (!_jobs.TryGetValue(jobId, out var entry))
                    return;

                if (entry.State != JobState.Processing)
                    return;

                entry.State = JobState.Completed;
                entry.Completion.TrySetResult(result);
            }
        }

        private async Task WorkerLoopAsync(CancellationToken shutdownToken)
        {
            while (true)
            {
                if (!TryDequeueForWorker(out var job) || job == null)
                {
                    if (shutdownToken.IsCancellationRequested)
                        break;

                    try
                    {
                        await Task.Delay(25, shutdownToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }

                    continue;
                }

                try
                {
                    await JobWorkerRunner.RunWithRetriesAsync(job, shutdownToken, _workerCallbacks).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (shutdownToken.IsCancellationRequested)
                {
                    break;
                }
            }
        }

        private async Task RaiseJobCompletedAsync(JobCompletedEventArgs e)
        {
            var handlers = JobCompleted;
            if (handlers == null)
                return;

            var tasks = handlers.GetInvocationList()
                .Cast<Func<JobCompletedEventArgs, Task>>()
                .Select(fn => fn(e));

            await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        private async Task RaiseJobFailedAsync(JobFailedEventArgs e)
        {
            var handlers = JobFailed;
            if (handlers == null)
                return;

            var tasks = handlers.GetInvocationList()
                .Cast<Func<JobFailedEventArgs, Task>>()
                .Select(fn => fn(e));

            await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        private void MarkFaulted(Guid jobId, Exception error)
        {
            lock (_gate)
            {
                if (!_jobs.TryGetValue(jobId, out var entry))
                    return;

                if (entry.State != JobState.Processing)
                    return;

                entry.State = JobState.Completed;
                entry.Completion.TrySetException(error);
            }
        }

        private void MarkAborted(Guid jobId, Exception lastError)
        {
            lock (_gate)
            {
                if (!_jobs.TryGetValue(jobId, out var entry))
                    return;

                if (entry.State != JobState.Processing)
                    return;

                entry.State = JobState.Completed;
                entry.Completion.TrySetException(new JobAbortedException("Job failed after three attempts; result is ignored.", lastError));
            }
        }

        private int CountActiveJobs()
        {
            var count = 0;
            foreach (var entry in _jobs.Values)
            {
                if (entry.State == JobState.Queued || entry.State == JobState.Processing)
                    count++;
            }

            return count;
        }

        private sealed class WorkerCallbacks : IJobWorkerCallbacks
        {
            private readonly ProcessingSystem _outer;

            public WorkerCallbacks(ProcessingSystem outer) => _outer = outer;

            public Task AppendJobLogAsync(string status, Guid jobId, string resultText) =>
                _outer._eventLog.WriteTimestampedStatusAsync(status, jobId, resultText);

            public Task RaiseJobCompletedAsync(JobCompletedEventArgs e) => _outer.RaiseJobCompletedAsync(e);

            public Task RaiseJobFailedAsync(JobFailedEventArgs e) => _outer.RaiseJobFailedAsync(e);

            public void MarkCompleted(Guid jobId, int result) => _outer.MarkCompleted(jobId, result);

            public void MarkAborted(Guid jobId, Exception lastError) => _outer.MarkAborted(jobId, lastError);

            public void MarkFaulted(Guid jobId, Exception error) => _outer.MarkFaulted(jobId, error);

            public void RecordOutcome(JobType type, TimeSpan duration, bool succeeded) =>
                _outer._reports.RecordOutcome(type, duration, succeeded);
        }

        private enum JobState
        {
            Queued,
            Processing,
            Completed
        }

        private sealed class JobEntry
        {
            public JobEntry(Job job, TaskCompletionSource<int> completion)
            {
                Job = job;
                Completion = completion;
            }

            public Job Job { get; }

            public TaskCompletionSource<int> Completion { get; }

            public JobState State { get; set; } = JobState.Queued;
        }
    }
}
