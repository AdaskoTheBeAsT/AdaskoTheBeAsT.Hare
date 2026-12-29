using Xunit;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test;

/// <summary>Tests that measure allocations of the whole process, so nothing else may run at the same time.</summary>
[CollectionDefinition(nameof(AllocationGroup), DisableParallelization = true)]
public sealed class AllocationGroup;
