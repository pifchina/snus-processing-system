using System.Collections.Generic;

namespace ProcessingSystem
{
    public sealed class SystemConfig
    {
        public SystemConfig(int workerCount, int maxQueueSize, IReadOnlyList<Job> initialJobs)
        {
            WorkerCount = workerCount;
            MaxQueueSize = maxQueueSize;
            InitialJobs = initialJobs ?? new Job[0];
        }

        public int WorkerCount { get; }

        public int MaxQueueSize { get; }

        public IReadOnlyList<Job> InitialJobs { get; }
    }
}
