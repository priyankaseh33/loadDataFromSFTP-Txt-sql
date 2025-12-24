using System;
using System.Collections.Generic;
using System.Configuration;
using System.Data;
using System.Data.SqlClient;
using System.Linq;
using System.Threading.Tasks;
using static JaiDailyReconcile.FileProcessor;

namespace JaiDailyReconcile
{
    public static class JobSchedulerRunner
    {
        public static async Task RunAsync()
        {
            var bootstrapConn = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString
                ?? throw new InvalidOperationException("RECONCILE connection string missing in app.config.");

            var settingsRepo = new AppSettingsRepository(bootstrapConn);
            var appSettings = await settingsRepo.LoadSettingsAsync();

            Logger.Initialize(appSettings["Log_Directory"]);
            Logger.Info("========== Job Scheduler Service Started ==========");

            var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;
            //var sqlConnString = appSettings["Sql_ConnectionString"];

            var fileConfigs = (await GetFileSourceConfigsAsync(sqlConnString)).ToDictionary(c => c.FileSourceId);
            var dueJobs = await GetDueJobsAsync(sqlConnString);

            Logger.Info($"Found {dueJobs.Count} job(s) due for execution.");

            foreach (var job in dueJobs)
            {

                var startTime = DateTime.UtcNow; // Capture start time for accurate logging

                Logger.Info($"--- [JOB START] '{job.JobName}' (Type: {job.JobType}) ---");
                try
                {
                    if (job.JobType.Equals("SFTP", StringComparison.OrdinalIgnoreCase))
                    {
                        if (!job.FileSourceId.HasValue)
                        {
                            Logger.Error($"--> SFTP Job '{job.JobName}' is misconfigured: Missing a FileSourceId link.");
                            continue;
                        }

                        if (fileConfigs.TryGetValue(job.FileSourceId.Value, out var fileConfig))
                        {
                            Logger.Info($"--> File loading step: Processing source '{fileConfig.FileSourceName}'.");
                            await FileProcessor.ProcessFileSourceAsync(fileConfig, appSettings);
                        }
                        else
                        {
                            Logger.Error($"--> Configuration for FileSourceId '{job.FileSourceId.Value}' not found in FileSourceConfig table.");
                            continue;
                        }
                    }

                    if (!string.IsNullOrWhiteSpace(job.ProcedureName))
                    {
                        Logger.Info($"--> SQL step: Executing procedure '{job.ProcedureName}'.");
                        await DbHelper.ExecuteStoredProcedureAsync(sqlConnString, job.ProcedureName);
                        Logger.Info("--> SQL step completed.");
                    }

                    await RescheduleJobAsync(sqlConnString, job.JobId, job.RecurrenceMinutes);
                    Logger.Info($"--- [JOB SUCCESS] '{job.JobName}' finished and rescheduled. ---");

                    // *** Log successful execution to the database ***
                    await DbHelper.LogJobExecutionAsync(sqlConnString, job.JobId, startTime, true, null);

                }
                catch (Exception ex)
                {
                    Logger.Error($"--- [JOB FAILED] An error occurred while running '{job.JobName}'. ---", ex);

                    // *** Log failed execution to the database ***
                    await DbHelper.LogJobExecutionAsync(sqlConnString, job.JobId, startTime, false, ex.ToString());
                }
            }
            Logger.Info("========== Job Scheduler Service Finished ==========");
        }

        public static async Task RunAsync_b2()
        {
            var bootstrapConn = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString
                ?? throw new InvalidOperationException("RECONCILE connection string missing in app.config.");

            var settingsRepo = new AppSettingsRepository(bootstrapConn);
            var appSettings = await settingsRepo.LoadSettingsAsync();

            Logger.Initialize(appSettings["Log_Directory"]);
            Logger.Info("========== Job Scheduler Service Started ==========");

            var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;
            //var sqlConnString = appSettings["Sql_ConnectionString"];
            var fileConfigs = (await GetFileSourceConfigsAsync(sqlConnString)).ToDictionary(c => c.FileSourceId);
            var dueJobs = await GetDueJobsAsync(sqlConnString);

            Logger.Info($"Found {dueJobs.Count} job(s) due for execution.");

            foreach (var job in dueJobs)
            {
                var startTime = DateTime.UtcNow;
                Logger.Info($"--- [JOB START] '{job.JobName}' (Type: {job.JobType}) ---");

                try
                {
                    // The entire job logic is now inside ONE try block.
                    // If any step fails, it jumps to the catch block.

                    // Step 1: File Processing (for SFTP jobs)
                    if (job.JobType.Equals("SFTP", StringComparison.OrdinalIgnoreCase))
                    {
                        if (!job.FileSourceId.HasValue)
                            throw new InvalidOperationException($"SFTP Job '{job.JobName}' is misconfigured: Missing a FileSourceId link.");

                        if (fileConfigs.TryGetValue(job.FileSourceId.Value, out var fileConfig))
                        {
                            Logger.Info($"--> File loading step: Processing source '{fileConfig.FileSourceName}'.");
                            await FileProcessor.ProcessFileSourceAsync(fileConfig, appSettings);
                        }
                        else
                            throw new KeyNotFoundException($"Configuration for FileSourceId '{job.FileSourceId.Value}' not found.");
                    }

                    // Step 2: Stored Procedure Execution
                    if (!string.IsNullOrWhiteSpace(job.ProcedureName))
                    {
                        Logger.Info($"--> SQL step: Executing procedure '{job.ProcedureName}'.");
                        await DbHelper.ExecuteStoredProcedureAsync(sqlConnString, job.ProcedureName);
                        Logger.Info("--> SQL step completed.");
                    }

                    // Step 3: Reschedule and Log Success (only runs if all steps above succeed)
                    await RescheduleJobAsync(sqlConnString, job.JobId, job.RecurrenceMinutes);
                    await DbHelper.LogJobExecutionAsync(sqlConnString, job.JobId, startTime, true, null);
                    Logger.Info($"--- [JOB SUCCESS] '{job.JobName}' finished and rescheduled. ---");
                }
                catch (Exception ex)
                {
                    // If any step in the try block failed, we log the failure and stop processing this job.
                    Logger.Error($"--- [JOB FAILED] An error occurred while running '{job.JobName}'. ---", ex);
                    await DbHelper.LogJobExecutionAsync(sqlConnString, job.JobId, startTime, false, ex.ToString());
                }
            }
            Logger.Info("========== Job Scheduler Service Finished ==========");
        }



        private static async Task<List<ScheduledJob>> GetDueJobsAsync(string connectionString)
        {
            var list = new List<ScheduledJob>();
            using var conn = new SqlConnection(connectionString);
            const string query = "SELECT JobId, JobName, JobType, ProcedureName, FileSourceId, NextRun, RecurrenceMinutes, Enabled FROM [JAI_DAILY_RECONCILE].[dbo].[ScheduledJobs] WHERE [Enabled] = 1 AND [NextRun] <= GETDATE();";
            using var cmd = new SqlCommand(query, conn);
            await conn.OpenAsync();
            using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                list.Add(new ScheduledJob(reader));
            }
            return list;
        }

        private static async Task<List<FileSourceConfig>> GetFileSourceConfigsAsync(string connectionString)
        {
            var configs = new List<FileSourceConfig>();
            using var conn = new SqlConnection(connectionString);
            using var cmd = new SqlCommand("SELECT * FROM dbo.FileSourceConfig WHERE IsEnabled = 1", conn);
            await conn.OpenAsync();
            using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                configs.Add(new FileSourceConfig(reader));
            }
            return configs;
        }

        private static async Task RescheduleJobAsync(string connectionString, int jobId, int recurrenceMinutes)
        {
            if (recurrenceMinutes <= 0) recurrenceMinutes = 1440;
            using var conn = new SqlConnection(connectionString);
            using var cmd = new SqlCommand("UPDATE [dbo].[ScheduledJobs] SET [NextRun] = DATEADD(minute, @m, GETDATE()) WHERE [JobId] = @id;", conn);
            cmd.Parameters.AddWithValue("@m", recurrenceMinutes);
            cmd.Parameters.AddWithValue("@id", jobId);
            await conn.OpenAsync();
            await cmd.ExecuteNonQueryAsync();
        }
    }

    // --- Data Model Classes (Now defined at the namespace level) ---

    public class ScheduledJob
    {
        public int JobId { get; }
        public string JobName { get; }
        public string JobType { get; }
        public string ProcedureName { get; }
        public int? FileSourceId { get; }
        public DateTime? NextRun { get; }
        public int RecurrenceMinutes { get; }
        public bool Enabled { get; }

        public ScheduledJob(IDataReader reader)
        {
            JobId = (int)reader["JobId"];
            JobName = reader["JobName"] as string ?? "";
            JobType = reader["JobType"] as string ?? "ETL";
            ProcedureName = reader["ProcedureName"] as string ?? "";

            // Safely handle nullable integer
            FileSourceId = reader["FileSourceId"] is DBNull ? null : (int?)reader["FileSourceId"];

            // Safely handle nullable DateTime
            NextRun = reader["NextRun"] is DBNull ? null : (DateTime?)reader["NextRun"];

            // *** THE FIX IS HERE ***
            // Safely handle nullable RecurrenceMinutes, providing a default if NULL
            RecurrenceMinutes = reader["RecurrenceMinutes"] is DBNull ? 0 : (int)reader["RecurrenceMinutes"];

            Enabled = (bool)reader["Enabled"];
        }
    }

}
