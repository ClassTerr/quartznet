using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Quartz.EntityFrameworkCore;

/// <summary>
/// Middleware that sets the current <typeparamref name="TContext"/> on
/// <see cref="IDbContextAccessor{TContext}"/> for the duration of each HTTP
/// request so that <see cref="DbContextJobStore{TContext}"/> can share the
/// request's database connection.
/// </summary>
/// <typeparam name="TContext">The EF Core <see cref="DbContext"/> type.</typeparam>
internal sealed class DbContextAccessorMiddleware<TContext>(RequestDelegate next)
    where TContext : DbContext
{
    public async Task InvokeAsync(HttpContext context)
    {
        IDbContextAccessor<TContext> accessor =
            context.RequestServices.GetRequiredService<IDbContextAccessor<TContext>>();

        TContext dbContext = context.RequestServices.GetRequiredService<TContext>();

        accessor.DbContext = dbContext;

        await next(context).ConfigureAwait(false);
    }
}

/// <summary>
/// Extension methods for adding the <see cref="DbContextAccessorMiddleware{TContext}"/>
/// to an ASP.NET Core application.
/// </summary>
public static class ApplicationBuilderExtensions
{
    /// <summary>
    /// Registers middleware that populates <see cref="IDbContextAccessor{TContext}"/>
    /// with the request-scoped <typeparamref name="TContext"/> at the start of
    /// every HTTP request.
    /// </summary>
    /// <remarks>
    /// Place this call early in your middleware pipeline – before any code that
    /// calls the Quartz scheduler – so that <see cref="DbContextJobStore{TContext}"/>
    /// can find the correct <typeparamref name="TContext"/> for the current request.
    /// </remarks>
    /// <typeparam name="TContext">The EF Core <see cref="DbContext"/> type.</typeparam>
    /// <param name="app">The application builder.</param>
    /// <returns>The application builder for chaining.</returns>
    public static IApplicationBuilder UseDbContextJobStoreAccessor<TContext>(
        this IApplicationBuilder app)
        where TContext : DbContext
    {
        return app.UseMiddleware<DbContextAccessorMiddleware<TContext>>();
    }
}
