using System;

namespace ProcessingSystem
{
    public sealed class Job
    {
        public Job(Guid id, JobType type, string payload, int priority)
        {
            if (payload == null)
                throw new ArgumentNullException(nameof(payload));

            Id = id;
            Type = type;
            Payload = payload;
            Priority = priority;
        }

        public Guid Id { get; }

        public JobType Type { get; }

        public string Payload { get; }

        public int Priority { get; }
    }
}
