using System;
using System.Threading.Tasks;

namespace ProcessingSystem
{
    public sealed class JobHandle
    {
        public JobHandle(Guid id, Task<int> result)
        {
            Id = id;
            Result = result ?? throw new ArgumentNullException(nameof(result));
        }

        public Guid Id { get; }

        public Task<int> Result { get; }
    }
}
