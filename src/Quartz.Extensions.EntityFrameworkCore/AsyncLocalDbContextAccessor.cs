using Microsoft.EntityFrameworkCore;

namespace Quartz.EntityFrameworkCore;

/// <summary>
/// Singleton implementation of <see cref="IDbContextAccessor{TContext}"/> backed by
/// <see cref="AsyncLocal{T}"/>.
/// </summary>
/// <remarks>
/// Because <see cref="AsyncLocal{T}"/> is scoped to the ambient async execution
/// context, concurrent requests each see their own isolated
/// <typeparamref name="TContext"/> value – no locking is required.
/// </remarks>
/// <typeparam name="TContext">The EF Core <see cref="DbContext"/> type.</typeparam>
public sealed class AsyncLocalDbContextAccessor<TContext> : IDbContextAccessor<TContext>
    where TContext : DbContext
{
    // One AsyncLocal per closed generic type, shared across all instances of this class.
    private static readonly AsyncLocal<TContext?> Current = new();

    /// <inheritdoc />
    public TContext? DbContext
    {
        get => Current.Value;
        set => Current.Value = value;
    }
}
