using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Quartz.Configuration;
namespace Quartz.EntityFrameworkCore;

/// <summary>
/// Extension methods for registering the EF Core job-store integration with
/// the Quartz DI container.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Configures Quartz to use <see cref="DbContextJobStore{TContext}"/> so
    /// that job-scheduling operations share the same database connection and
    /// transaction as the application's EF Core <typeparamref name="TContext"/>.
    /// </summary>
    /// <typeparam name="TContext">
    /// The EF Core <see cref="DbContext"/> type; it must be registered in the DI
    /// container and configured with the <em>same</em> connection string as
    /// Quartz.
    /// </typeparam>
    /// <param name="configurator">The Quartz DI configurator.</param>
    /// <param name="configure">
    /// Callback for configuring the persistent store (serializer, driver
    /// delegate, table prefix, etc.).
    /// </param>
    /// <returns>The configurator for chaining.</returns>
    /// <example>
    /// <code>
    /// services.AddQuartz(q =>
    /// {
    ///     q.UseEntityFrameworkCoreJobStore&lt;AppDbContext&gt;(c =>
    ///     {
    ///         c.UseProperties = true;
    ///         c.UseJsonSerializer();
    ///         c.UsePostgres(b =>
    ///         {
    ///             b.UseDriverDelegate&lt;PostgreSQLDelegate&gt;();
    ///             b.ConnectionString = connectionString;
    ///         });
    ///     });
    /// });
    ///
    /// // Add middleware BEFORE the request pipeline so the accessor is set
    /// // for every request:
    /// app.UseDbContextJobStoreAccessor&lt;AppDbContext&gt;();
    /// </code>
    /// </example>
    public static IServiceCollectionQuartzConfigurator UseEntityFrameworkCoreJobStore<TContext>(
        this IServiceCollectionQuartzConfigurator configurator,
        Action<SchedulerBuilder.PersistentStoreOptions> configure)
        where TContext : DbContext
    {
        configurator.Services.TryAddSingleton<
            IDbContextAccessor<TContext>,
            AsyncLocalDbContextAccessor<TContext>>();

        configurator.UsePersistentStore<DbContextJobStore<TContext>>(configure);

        return configurator;
    }
}
