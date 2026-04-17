using System;

namespace ProcessingSystem
{
    public sealed class JobCompletedEventArgs : EventArgs
    {
        public JobCompletedEventArgs(Guid jobId, int result)
        {
            JobId = jobId;
            Result = result;
        }

        public Guid JobId { get; }

        public int Result { get; }
    }

    public sealed class JobFailedEventArgs : EventArgs
    {
        public JobFailedEventArgs(Guid jobId, Exception error, int attemptNumber, bool willRetry)
        {
            JobId = jobId;
            Error = error ?? throw new ArgumentNullException(nameof(error));
            AttemptNumber = attemptNumber;
            WillRetry = willRetry;
        }

        public Guid JobId { get; }

        public Exception Error { get; }

        public int AttemptNumber { get; }

        public bool WillRetry { get; }
    }

    public sealed class JobAbortedException : Exception
    {
        public JobAbortedException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }
}
