using Microsoft.EntityFrameworkCore;

namespace Quartz.EntityFrameworkCore;

/// <summary>
/// Provides access to the current-scope <typeparamref name="TContext"/> for use by
/// <see cref="DbContextJobStore{TContext}"/>.
/// </summary>
/// <remarks>
/// <para>
/// In a web application, set <see cref="DbContext"/> early in the request pipeline
/// (e.g. via <c>UseDbContextJobStoreAccessor&lt;TContext&gt;</c> middleware) so that
/// every call to the Quartz scheduler within the same request inherits the same
/// <typeparamref name="TContext"/> instance.
/// </para>
/// <para>
/// The value is stored in an <see cref="System.Threading.AsyncLocal{T}"/>, so it
/// propagates naturally through <c>async/await</c> continuations without locking.
/// </para>
/// </remarks>
/// <typeparam name="TContext">The EF Core <see cref="DbContext"/> type.</typeparam>
public interface IDbContextAccessor<TContext> where TContext : DbContext
{
    /// <summary>Gets or sets the current <typeparamref name="TContext"/>.</summary>
    TContext? DbContext { get; set; }
}
