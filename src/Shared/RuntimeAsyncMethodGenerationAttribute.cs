using System.Diagnostics.CodeAnalysis;

namespace System.Runtime.CompilerServices;

/// <summary>
/// Recognized by the C# compiler. With <see langword="false"/> a method keeps its state machine although the project
/// uses runtime-async, which <see cref="PoolingAsyncValueTaskMethodBuilder"/> needs to avoid an allocation per
/// suspension.
/// </summary>
[ExcludeFromCodeCoverage]
[AttributeUsage(AttributeTargets.Method)]
internal sealed class RuntimeAsyncMethodGenerationAttribute : Attribute
{
    public RuntimeAsyncMethodGenerationAttribute(bool runtimeAsync)
    {
        RuntimeAsync = runtimeAsync;
    }

    public bool RuntimeAsync { get; }
}
