using System.Data;
using System.Data.Common;

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;

using Quartz.Impl.AdoJobStore;

namespace Quartz.EntityFrameworkCore;

/// <summary>
/// A <see cref="JobStoreCMT"/>-derived job store that delegates database
/// connectivity to the current-scope EF Core <typeparamref name="TContext"/> so
/// that Quartz scheduling operations participate in the same local transaction as
/// application code – without promoting it to a distributed transaction.
/// </summary>
/// <remarks>
/// <para>
/// <b>How it works</b><br/>
/// When an ambient <see cref="System.Transactions.TransactionScope"/> or an EF
/// Core <c>Database.BeginTransaction()</c> is in effect, both the application
/// <typeparamref name="TContext"/> and the job-store reuse the <em>same</em>
/// underlying <see cref="DbConnection"/>. Because only one connection is enlisted
/// in the transaction, the runtime never promotes to a distributed (MSDTC/XA)
/// transaction.
/// </para>
/// <para>
/// <b>Background threads</b><br/>
/// The Quartz cluster-manager and misfire-handler run outside any HTTP request
/// and therefore have no ambient <typeparamref name="TContext"/>. For those
/// threads the store falls back to the standard
/// <see cref="JobStoreSupport.GetConnection"/> path: it opens a fresh
/// connection, begins its own transaction, commits/rolls back autonomously, and
/// closes the connection – exactly like <see cref="JobStoreTX"/>.
/// </para>
/// <para>
/// <b>Requirement</b><br/>
/// Both EF Core and Quartz must be configured with the <em>same</em> connection
/// string. If the strings differ the runtime may still promote the transaction to
/// distributed, which is not supported by most PostgreSQL drivers.
/// </para>
/// </remarks>
/// <typeparam name="TContext">The EF Core <see cref="DbContext"/> type.</typeparam>
public class DbContextJobStore<TContext> : JobStoreCMT
    where TContext : DbContext
{
    private readonly IDbContextAccessor<TContext> accessor;

    /// <summary>
    /// Initializes a new instance of <see cref="DbContextJobStore{TContext}"/>.
    /// </summary>
    /// <param name="accessor">
    /// The singleton accessor that carries the per-request
    /// <typeparamref name="TContext"/> via <see cref="AsyncLocal{T}"/>.
    /// </param>
    public DbContextJobStore(IDbContextAccessor<TContext> accessor)
    {
        this.accessor = accessor;
    }

    // -------------------------------------------------------------------------
    // Connection management
    // -------------------------------------------------------------------------

    /// <summary>
    /// Returns the EF Core connection when a <typeparamref name="TContext"/> is
    /// available in the current async context (user request path), or opens a
    /// fresh connection with an explicit transaction for background threads.
    /// </summary>
    protected override async ValueTask<ConnectionAndTransactionHolder> GetNonManagedTXConnection()
    {
        TContext? ctx = accessor.DbContext;
        if (ctx is null)
        {
            // Background thread (no ambient DbContext) – manage own connection.
            return await GetConnection().ConfigureAwait(false);
        }

        // User request path – reuse the EF Core connection so everything shares
        // the same local transaction.
        DbConnection conn = ctx.Database.GetDbConnection();
        if (conn.State != ConnectionState.Open)
        {
            // Opening through EF Core ensures proper TransactionScope enlistment.
            await ctx.Database.OpenConnectionAsync().ConfigureAwait(false);
        }

        // Pass the current EF Core DbTransaction (if any). For ambient
        // TransactionScope the transaction is managed externally so it is null here;
        // Npgsql/SqlClient honour the ambient transaction automatically.
        DbTransaction? tx = ctx.Database.CurrentTransaction?.GetDbTransaction();
        return new ConnectionAndTransactionHolder(conn, tx);
    }

    // -------------------------------------------------------------------------
    // ExecuteInLock – choose CMT vs. TX behaviour based on ambient context
    // -------------------------------------------------------------------------

    /// <summary>
    /// Executes <paramref name="txCallback"/> while holding the named lock.<br/>
    /// When a <typeparamref name="TContext"/> is present (request path) the
    /// surrounding transaction is managed externally (CMT behaviour). When no
    /// context is present (background threads) the method manages its own
    /// connection and transaction (TX behaviour).
    /// </summary>
    protected override ValueTask<T> ExecuteInLock<T>(
        string? lockName,
        Func<ConnectionAndTransactionHolder, ValueTask<T>> txCallback,
        CancellationToken cancellationToken = default)
    {
        if (accessor.DbContext is not null)
        {
            // CMT path: external transaction scope controls commit/rollback.
            return base.ExecuteInLock(lockName, txCallback, cancellationToken);
        }

        // TX path: background thread manages its own connection + transaction.
        return ExecuteInNonManagedTXLock(lockName, txCallback, cancellationToken);
    }

    // -------------------------------------------------------------------------
    // Connection lifecycle overrides – do not close the EF Core connection
    // -------------------------------------------------------------------------

    /// <summary>
    /// Skips closing the connection when it belongs to the current EF Core
    /// <typeparamref name="TContext"/>; the context owns the connection lifecycle.
    /// </summary>
    protected override ValueTask CloseConnection(ConnectionAndTransactionHolder cth)
    {
        TContext? ctx = accessor.DbContext;
        if (ctx is not null && ReferenceEquals(cth.Connection, ctx.Database.GetDbConnection()))
        {
            // Let EF Core close its own connection.
            return ValueTask.CompletedTask;
        }

        return base.CloseConnection(cth);
    }

    /// <summary>
    /// Skips rolling back when the connection belongs to the current EF Core
    /// <typeparamref name="TContext"/>; the surrounding
    /// <see cref="System.Transactions.TransactionScope"/> or EF Core transaction
    /// handles the rollback.
    /// </summary>
    protected override ValueTask RollbackConnection(ConnectionAndTransactionHolder? cth, Exception cause)
    {
        if (cth is null)
        {
            return ValueTask.CompletedTask;
        }

        TContext? ctx = accessor.DbContext;
        if (ctx is not null && ReferenceEquals(cth.Connection, ctx.Database.GetDbConnection()))
        {
            // External transaction manager handles rollback.
            return ValueTask.CompletedTask;
        }

        return base.RollbackConnection(cth, cause);
    }
}
