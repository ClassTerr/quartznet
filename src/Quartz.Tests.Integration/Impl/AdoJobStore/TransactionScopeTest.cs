#region License

/*
 * All content copyright Marko Lahma, unless otherwise indicated. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy
 * of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 *
 */

#endregion

using System.Transactions;

using Quartz.Impl;
using Quartz.Impl.AdoJobStore;
using Quartz.Job;
using Quartz.Simpl;
using Quartz.Tests.Integration.Utils;

namespace Quartz.Tests.Integration.Impl.AdoJobStore;

/// <summary>
/// Tests that Quartz scheduling operations participate correctly in an ambient
/// <see cref="TransactionScope"/> for both SQL Server and PostgreSQL.
/// </summary>
[TestFixture(TestConstants.DefaultSqlServerProvider, Category = "db-sqlserver")]
[TestFixture(TestConstants.PostgresProvider, Category = "db-postgres")]
[NonParallelizable]
public class TransactionScopeTest
{
    private readonly string provider;

    public TransactionScopeTest(string provider)
    {
        this.provider = provider;
    }

    /// <summary>
    /// Verifies that scheduling a job inside a completed <see cref="TransactionScope"/>
    /// commits the job to the store.
    /// </summary>
    [Test]
    public async Task ScheduleJob_InsideCompletedTransactionScope_JobIsPersisted()
    {
        IScheduler scheduler = await CreateScheduler("TxScopeCommit");
        try
        {
            await scheduler.Clear();

            var job = JobBuilder.Create<NoOpJob>()
                .WithIdentity("txJob1", "txGroup")
                .StoreDurably()
                .Build();

            var trigger = TriggerBuilder.Create()
                .WithIdentity("txTrigger1", "txGroup")
                .WithCronSchedule("0 0 0 * * ?")
                .Build();

            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await scheduler.ScheduleJob(job, trigger);
                scope.Complete();
            }

            Assert.That(await scheduler.CheckExists(job.Key), Is.True,
                "Job should be persisted after the TransactionScope is committed.");
        }
        finally
        {
            await scheduler.Shutdown(false);
        }
    }

    /// <summary>
    /// Verifies that scheduling a job inside a <see cref="TransactionScope"/> that is
    /// disposed without calling <see cref="TransactionScope.Complete"/> rolls back the
    /// scheduling operation.
    /// </summary>
    [Test]
    public async Task ScheduleJob_InsideRolledBackTransactionScope_JobIsNotPersisted()
    {
        IScheduler scheduler = await CreateScheduler("TxScopeRollback");
        try
        {
            await scheduler.Clear();

            var job = JobBuilder.Create<NoOpJob>()
                .WithIdentity("txJob2", "txGroup")
                .StoreDurably()
                .Build();

            var trigger = TriggerBuilder.Create()
                .WithIdentity("txTrigger2", "txGroup")
                .WithCronSchedule("0 0 0 * * ?")
                .Build();

            // Dispose without calling Complete() → rollback
            using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await scheduler.ScheduleJob(job, trigger);
                // scope.Complete() intentionally omitted
            }

            Assert.That(await scheduler.CheckExists(job.Key), Is.False,
                "Job should not be persisted after the TransactionScope is rolled back.");
        }
        finally
        {
            await scheduler.Shutdown(false);
        }
    }

    private async ValueTask<IScheduler> CreateScheduler(string name)
    {
        DatabaseHelper.RegisterDatabaseSettingsForProvider(provider, out string driverDelegateType, out string dataSourceName);

        var serializer = new SystemTextJsonObjectSerializer();
        serializer.Initialize();
        var jobStore = new JobStoreTX
        {
            DataSource = dataSourceName,
            TablePrefix = "QRTZ_",
            InstanceId = "AUTO",
            DriverDelegateType = driverDelegateType,
            ObjectSerializer = serializer
        };

        string schedulerName = $"TxScope_{provider}_{name}";
        await DirectSchedulerFactory.Instance.CreateScheduler(schedulerName, "AUTO", new DefaultThreadPool(), jobStore);
        return SchedulerRepository.Instance.Lookup(schedulerName);
    }
}
