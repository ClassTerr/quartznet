using System.Net;
using System.Transactions;

using FluentAssertions;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Quartz.EntityFrameworkCore;
using Quartz.Impl.AdoJobStore;
using Quartz.Impl.Matchers;

using Testcontainers.MsSql;
using Testcontainers.PostgreSql;

namespace Quartz.Tests.Integration.EfCore;

// ---------------------------------------------------------------------------
// Domain entities and EF Core context used by the test application
// ---------------------------------------------------------------------------

public class Reservation
{
    public int Id { get; set; }
    public bool BackgroundJobFinished { get; set; }
}

public class ReservationDbContext : DbContext
{
    public ReservationDbContext(DbContextOptions<ReservationDbContext> options) : base(options) { }

    public DbSet<Reservation> Reservations => Set<Reservation>();
}

// ---------------------------------------------------------------------------
// Quartz job (stored but NOT executed during the test)
// ---------------------------------------------------------------------------

[DisallowConcurrentExecution]
public class MarkReservationCompleteJob : IJob
{
    private readonly ReservationDbContext _db;

    public MarkReservationCompleteJob(ReservationDbContext db)
    {
        _db = db;
    }

    public async ValueTask Execute(IJobExecutionContext context)
    {
        int id = int.Parse(context.MergedJobDataMap.GetString("reservationId") ?? "0");
        var reservation = await _db.Reservations.FindAsync(id);
        if (reservation is not null)
        {
            reservation.BackgroundJobFinished = true;
            await _db.SaveChangesAsync();
        }
    }
}

// ---------------------------------------------------------------------------
// TransactionScope middleware – wraps each HTTP request in a transaction
// ---------------------------------------------------------------------------

internal sealed class TransactionScopeMiddleware(RequestDelegate next)
{
    public async Task InvokeAsync(HttpContext context)
    {
        var txOptions = new TransactionOptions { IsolationLevel = IsolationLevel.ReadCommitted };
        using var scope = new TransactionScope(
            TransactionScopeOption.Required,
            txOptions,
            TransactionScopeAsyncFlowOption.Enabled);

        // If the handler throws, the scope is disposed without Complete() → rollback.
        await next(context);

        scope.Complete();
    }
}

// ---------------------------------------------------------------------------
// Database-provider enum and fixture base
// ---------------------------------------------------------------------------

public enum TestDbType
{
    PostgreSql,
    SqlServer
}

/// <summary>
/// Parameterised test fixture: each database provider gets its own container and host.
/// </summary>
[TestFixture(TestDbType.PostgreSql)]
[TestFixture(TestDbType.SqlServer)]
[NonParallelizable]
public class EfCoreAtomicityTests
{
    private readonly TestDbType _dbType;

    private IAsyncDisposable _container = null!;
    private IHost _host = null!;
    private HttpClient _client = null!;

    // Job-store table prefix used by this fixture to avoid collisions with the
    // shared Quartz tables created by TestcontainersDatabaseEnvironment.
    private const string QuartzTablePrefix = "ef_qrtz_";

    // Quartz scheduler instance name for this test run.
    private const string SchedulerName = "EfCoreAtomicityTestScheduler";

    // Job group used for all scheduled jobs.
    private const string JobGroup = "eftest";

    public EfCoreAtomicityTests(TestDbType dbType)
    {
        _dbType = dbType;
    }

    // -----------------------------------------------------------------------
    // Test fixture lifecycle
    // -----------------------------------------------------------------------

    [OneTimeSetUp]
    public async Task SetUp()
    {
        string connectionString = await StartContainerAndGetConnectionStringAsync();

        await CreateSchemasAsync(connectionString);

        _host = BuildHost(connectionString);
        await _host.StartAsync();

        // Pre-initialize the Quartz scheduler so its DB bootstrap does NOT
        // happen inside a request TransactionScope.
        var schedulerFactory = _host.Services.GetRequiredService<ISchedulerFactory>();
        await schedulerFactory.GetScheduler();

        _client = _host.GetTestClient();
    }

    [OneTimeTearDown]
    public async Task TearDown()
    {
        _client.Dispose();
        await _host.StopAsync();
        _host.Dispose();
        await _container.DisposeAsync();
    }

    // -----------------------------------------------------------------------
    // Test cases
    // -----------------------------------------------------------------------

    /// <summary>
    /// API v1 – entity insert precedes job scheduling.
    /// Order: InsertEntity (no SaveChanges) → ScheduleJob → [throw if id%5==0] → SaveChanges → [throw if id%7==0]
    /// </summary>
    [Test]
    [Category("db-efcore")]
    public async Task ApiV1_Entity_Then_Job_Are_Atomic()
    {
        // IDs 1-1000 reserved for v1.
        await RunAtomicityVerification("/api/v1/", offset: 0);
    }

    /// <summary>
    /// API v2 – job scheduling precedes entity insert.
    /// Order: ScheduleJob → [throw if id%5==0] → InsertEntity + SaveChanges → [throw if id%7==0]
    /// </summary>
    [Test]
    [Category("db-efcore")]
    public async Task ApiV2_Job_Then_Entity_Are_Atomic()
    {
        // IDs 2001-3000 reserved for v2 so the two test cases can share the same host/DB.
        await RunAtomicityVerification("/api/v2/", offset: 2000);
    }

    // -----------------------------------------------------------------------
    // Shared verification helper
    // -----------------------------------------------------------------------

    private async Task RunAtomicityVerification(string apiPrefix, int offset)
    {
        const int requestCount = 1000;
        // Limit concurrent DB connections to avoid exhausting the default pool.
        // Each request holds exactly one connection; 50 in-flight requests comfortably
        // fit within the default pool size (100) for both PostgreSQL and SQL Server.
        using var semaphore = new SemaphoreSlim(50);

        var tasks = Enumerable.Range(1, requestCount)
            .Select(async id =>
            {
                await semaphore.WaitAsync();
                try
                {
                    return await _client.GetAsync($"{apiPrefix}{id + offset}");
                }
                finally
                {
                    semaphore.Release();
                }
            })
            .ToList();

        await Task.WhenAll(tasks);

        // Expected: IDs where NEITHER fault fires, i.e. id%5 != 0 AND id%7 != 0.
        // "id" here is the raw query-parameter value (1-1000), not offset-adjusted.
        var expectedIds = Enumerable.Range(1, requestCount)
            .Where(id => id % 5 != 0 && id % 7 != 0)
            .Select(id => id + offset)
            .OrderBy(x => x)
            .ToList();

        using var scope = _host.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<ReservationDbContext>();

        var entityIds = await db.Reservations
            .Where(r => r.Id > offset && r.Id <= offset + requestCount)
            .Select(r => r.Id)
            .OrderBy(x => x)
            .ToListAsync();

        var schedulerFactory = scope.ServiceProvider.GetRequiredService<ISchedulerFactory>();
        var scheduler = await schedulerFactory.GetScheduler();
        var jobKeys = await scheduler.GetJobKeys(GroupMatcher<JobKey>.GroupEquals(JobGroup));
        var jobIds = jobKeys
            .Select(k => int.Parse(k.Name))
            .Where(id => id > offset && id <= offset + requestCount)
            .OrderBy(x => x)
            .ToList();

        entityIds.Should().BeEquivalentTo(expectedIds,
            because: $"EF Core entities must match committed IDs for {apiPrefix}");
        jobIds.Should().BeEquivalentTo(expectedIds,
            because: $"Quartz jobs must match committed IDs for {apiPrefix}");
    }

    // -----------------------------------------------------------------------
    // Host builder
    // -----------------------------------------------------------------------

    private IHost BuildHost(string connectionString)
    {
        return new HostBuilder()
            .ConfigureWebHost(webHost =>
            {
                webHost.UseTestServer();

                webHost.ConfigureServices(services =>
                {
                    // EF Core DbContext (scoped).
                    if (_dbType == TestDbType.PostgreSql)
                    {
                        services.AddDbContext<ReservationDbContext>(opts =>
                            opts.UseNpgsql(connectionString));
                    }
                    else
                    {
                        services.AddDbContext<ReservationDbContext>(opts =>
                            opts.UseSqlServer(connectionString));
                    }

                    // Quartz with DbContextJobStore sharing the same connection.
                    services.AddQuartz(q =>
                    {
                        q.SchedulerName = SchedulerName;

                        q.UseEntityFrameworkCoreJobStore<ReservationDbContext>(store =>
                        {
                            store.UseProperties = true;
                            store.UseSystemTextJsonSerializer();

                            if (_dbType == TestDbType.PostgreSql)
                            {
                                store.UsePostgres("ds", c =>
                                {
                                    c.ConnectionString = connectionString;
                                    c.TablePrefix = QuartzTablePrefix;
                                });
                            }
                            else
                            {
                                store.UseSqlServer("ds", c =>
                                {
                                    c.ConnectionString = connectionString;
                                    c.TablePrefix = QuartzTablePrefix;
                                });
                            }
                        });
                    });

                    // Do NOT add AddQuartzHostedService – the scheduler is
                    // initialised in SetUp but not started, so no triggers fire.
                    services.AddRouting();
                });

                webHost.Configure(app =>
                {
                    // 1. Set the per-request DbContext on the accessor (must come first).
                    app.UseDbContextJobStoreAccessor<ReservationDbContext>();

                    // 2. Wrap every request in a TransactionScope.
                    app.UseMiddleware<TransactionScopeMiddleware>();

                    app.UseRouting();

                    app.UseEndpoints(endpoints =>
                    {
                        // -------------------------------------------------------
                        // API v1: entity insert (no SaveChanges), then schedule job,
                        //         then SaveChanges.
                        // -------------------------------------------------------
                        endpoints.MapGet("/api/v1/{id:int}", async (
                            int id,
                            ReservationDbContext db,
                            ISchedulerFactory schedulerFactory) =>
                        {
                            var scheduler = await schedulerFactory.GetScheduler();

                            // Step 1 – insert entity (no SaveChanges yet).
                            db.Reservations.Add(new Reservation { Id = id });

                            // Step 2 – schedule the background job.
                            var jobKey = new JobKey(id.ToString(), JobGroup);
                            var job = JobBuilder.Create<MarkReservationCompleteJob>()
                                .WithIdentity(jobKey)
                                .UsingJobData("reservationId", id.ToString())
                                .StoreDurably()
                                .Build();
                            var trigger = TriggerBuilder.Create()
                                .WithIdentity($"trigger-{id}", JobGroup)
                                .StartAt(DateTimeOffset.UtcNow.AddYears(10))
                                .Build();
                            await scheduler.ScheduleJob(job, trigger);

                            // Fault injection point 1: after job scheduling.
                            if (id % 5 == 0)
                            {
                                throw new InvalidOperationException($"Injected fault after job scheduling for id={id}");
                            }

                            // Step 3 – persist the entity.
                            await db.SaveChangesAsync();

                            // Fault injection point 2: after EF Core SaveChanges.
                            if (id % 7 == 0)
                            {
                                throw new InvalidOperationException($"Injected fault after SaveChanges for id={id}");
                            }

                            return Results.Ok(id);
                        });

                        // -------------------------------------------------------
                        // API v2: schedule job first, then insert + save entity.
                        // -------------------------------------------------------
                        endpoints.MapGet("/api/v2/{id:int}", async (
                            int id,
                            ReservationDbContext db,
                            ISchedulerFactory schedulerFactory) =>
                        {
                            var scheduler = await schedulerFactory.GetScheduler();

                            // Step 1 – schedule the background job.
                            var jobKey = new JobKey(id.ToString(), JobGroup);
                            var job = JobBuilder.Create<MarkReservationCompleteJob>()
                                .WithIdentity(jobKey)
                                .UsingJobData("reservationId", id.ToString())
                                .StoreDurably()
                                .Build();
                            var trigger = TriggerBuilder.Create()
                                .WithIdentity($"trigger-{id}", JobGroup)
                                .StartAt(DateTimeOffset.UtcNow.AddYears(10))
                                .Build();
                            await scheduler.ScheduleJob(job, trigger);

                            // Fault injection point 1: after job scheduling.
                            if (id % 5 == 0)
                            {
                                throw new InvalidOperationException($"Injected fault after job scheduling for id={id}");
                            }

                            // Step 2 – insert and persist the entity.
                            db.Reservations.Add(new Reservation { Id = id });
                            await db.SaveChangesAsync();

                            // Fault injection point 2: after EF Core SaveChanges.
                            if (id % 7 == 0)
                            {
                                throw new InvalidOperationException($"Injected fault after SaveChanges for id={id}");
                            }

                            return Results.Ok(id);
                        });
                    });
                });
            })
            .Build();
    }

    // -----------------------------------------------------------------------
    // Container startup helpers
    // -----------------------------------------------------------------------

    private async Task<string> StartContainerAndGetConnectionStringAsync()
    {
        if (_dbType == TestDbType.PostgreSql)
        {
            var container = new PostgreSqlBuilder("postgres:15.1")
                .WithDatabase("eftest")
                .WithUsername("eftest")
                .WithPassword("eftest")
                .Build();
            await container.StartAsync();
            _container = container;
            return container.GetConnectionString();
        }
        else
        {
            var container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-CU14-ubuntu-22.04")
                .WithPassword("Quartz!DockerP4ss")
                .Build();
            await container.StartAsync();
            _container = container;

            // SQL Server needs the quartznet database created first.
            var baseCs = container.GetConnectionString();
            var builder = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(baseCs)
            {
                InitialCatalog = "eftest",
                TrustServerCertificate = true
            };
            return builder.ConnectionString;
        }
    }

    private async Task CreateSchemasAsync(string connectionString)
    {
        if (_dbType == TestDbType.PostgreSql)
        {
            await CreatePostgreSqlSchemasAsync(connectionString);
        }
        else
        {
            await CreateSqlServerSchemasAsync(connectionString);
        }
    }

    private static async Task CreatePostgreSqlSchemasAsync(string connectionString)
    {
        // Create the EF Core 'Reservations' table using EnsureCreated.
        var dbOptionsBuilder = new DbContextOptionsBuilder<ReservationDbContext>();
        dbOptionsBuilder.UseNpgsql(connectionString);
        await using var db = new ReservationDbContext(dbOptionsBuilder.Options);
        await db.Database.EnsureCreatedAsync();

        // Create the Quartz tables using the SQL script, adapted for our table prefix.
        string quartzScript = await ReadQuartzScriptAsync("tables_postgres.sql");
        quartzScript = ReplaceTablePrefix(quartzScript, "qrtz_", QuartzTablePrefix);

        await using var conn = new Npgsql.NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new Npgsql.NpgsqlCommand(quartzScript, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task CreateSqlServerSchemasAsync(string connectionString)
    {
        // SQL Server: create the eftest database first, then Reservations table and Quartz tables.
        var masterCs = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(connectionString)
        {
            InitialCatalog = "master",
            TrustServerCertificate = true
        }.ConnectionString;

        await using var masterConn = new Microsoft.Data.SqlClient.SqlConnection(masterCs);
        await masterConn.OpenAsync();
        await using var createDbCmd = new Microsoft.Data.SqlClient.SqlCommand(
            "IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = 'eftest') CREATE DATABASE eftest;",
            masterConn);
        await createDbCmd.ExecuteNonQueryAsync();

        // EF Core table.
        var dbOptionsBuilder = new DbContextOptionsBuilder<ReservationDbContext>();
        dbOptionsBuilder.UseSqlServer(connectionString);
        await using var db = new ReservationDbContext(dbOptionsBuilder.Options);
        await db.Database.EnsureCreatedAsync();

        // Quartz tables.
        string quartzScript = await ReadQuartzScriptAsync("tables_sqlServer.sql");
        quartzScript = ReplaceTablePrefix(quartzScript, "[QRTZ_", "[" + QuartzTablePrefix.TrimEnd('_').ToUpper() + "_");
        quartzScript = quartzScript.Replace("[enter_db_name_here]", "[eftest]");

        // Execute each GO-delimited batch.
        var batches = quartzScript.Split(new[] { "\nGO\n", "\nGO\r\n", "\r\nGO\r\n" }, StringSplitOptions.RemoveEmptyEntries);
        await using var conn = new Microsoft.Data.SqlClient.SqlConnection(connectionString);
        await conn.OpenAsync();
        foreach (var batch in batches)
        {
            string trimmed = batch.Trim();
            if (string.IsNullOrWhiteSpace(trimmed))
            {
                continue;
            }

            try
            {
                await using var cmd = new Microsoft.Data.SqlClient.SqlCommand(trimmed, conn);
                await cmd.ExecuteNonQueryAsync();
            }
            catch
            {
                // Ignore errors from DROP/CREATE that may not apply (e.g. table already exists).
            }
        }
    }

    private static string ReplaceTablePrefix(string script, string oldPrefix, string newPrefix)
    {
        return script.Replace(oldPrefix, newPrefix, StringComparison.OrdinalIgnoreCase);
    }

    private static async Task<string> ReadQuartzScriptAsync(string scriptFileName)
    {
        // Walk up from the test output directory to find the repository root.
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            string candidate = Path.Combine(dir.FullName, "database", "tables", scriptFileName);
            if (File.Exists(candidate))
            {
                return await File.ReadAllTextAsync(candidate);
            }

            dir = dir.Parent;
        }

        throw new FileNotFoundException($"Could not locate Quartz SQL script: {scriptFileName}");
    }
}
