using System;
using System.Collections.Generic;
using System.Data;
using System.Data.SqlClient;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Globalization;

namespace JaiDailyReconcile
{
    internal class DbHelper
    {

        // --- Add these methods to DbHelper.cs ---

        public static async Task TruncateTableAsync(string connectionString, string tableName)
        {
            // Important: Use with caution. This permanently deletes all rows.
            using var conn = new SqlConnection(connectionString);
            await conn.OpenAsync();
            // Use TRUNCATE TABLE for performance and to reset identity columns if any.
            using var cmd = new SqlCommand($"TRUNCATE TABLE {tableName}", conn);
            await cmd.ExecuteNonQueryAsync();
            Logger.Info($"[DB] Table '{tableName}' has been truncated.");
        }

        public static async Task<string> GetBatchSeqNoAsync(string connectionString)
        {
            using var conn = new SqlConnection(connectionString);
            await conn.OpenAsync();
            using var cmd = new SqlCommand("dbo.GetBatchValue", conn)
            {
                CommandType = CommandType.StoredProcedure
            };

            var outputParam = new SqlParameter("@BatchValue", SqlDbType.NVarChar, 20)
            {
                Direction = ParameterDirection.Output
            };
            cmd.Parameters.Add(outputParam);

            await cmd.ExecuteNonQueryAsync();

            return outputParam.Value.ToString();
        }




        public static async Task BulkInsertAsync(string connectionString, string destinationTable, DataTable data, int batchSize = 5000, int timeoutSeconds = 600)
        {
            using var sqlConn = new SqlConnection(connectionString);
            await sqlConn.OpenAsync();
            using var bulk = new SqlBulkCopy(sqlConn)
            {
                DestinationTableName = destinationTable,
                BatchSize = batchSize,
                BulkCopyTimeout = timeoutSeconds
            };

            foreach (DataColumn col in data.Columns)
            {
                bulk.ColumnMappings.Add(col.ColumnName, col.ColumnName);
            }

            await bulk.WriteToServerAsync(data);
        }

        public static async Task<int> ExecuteStoredProcedureAsync(string connectionString, string procName, int timeoutSeconds = 1800)
        {
            using var sqlConn = new SqlConnection(connectionString);
            await sqlConn.OpenAsync();

            using var cmd = new SqlCommand(procName, sqlConn)
            {
                CommandType = CommandType.StoredProcedure,
                CommandTimeout = timeoutSeconds
            };

            return await cmd.ExecuteNonQueryAsync();
        }



        // In DbHelper.cs

        public static async Task TruncateTableAsync_b(string connectionString, string tableName)
        {
            // Use a separate using block for the connection and command
            using (var conn = new SqlConnection(connectionString))
            {
                await conn.OpenAsync();
                // TRUNCATE TABLE is a DDL command and is very fast for clearing tables.
                using (var cmd = new SqlCommand($"TRUNCATE TABLE {tableName}", conn))
                {
                    await cmd.ExecuteNonQueryAsync();
                }
            }
        }




        // In DbHelper.cs

        // In DbHelper.cs

        public static async Task LogJobExecutionAsync_b(string connectionString, int jobId, DateTime runTime, bool success, string errorMessage)
        {
            // **CORRECTED**: This SQL statement now matches your table schema exactly.
            string sql = @"
        INSERT INTO [JAI_DAILY_RECONCILE].[dbo].[JobExecutionLog] 
        (JobId, RunTime, Success, ErrorMessage)
        VALUES 
        (@JobId, @RunTime, @Success, @ErrorMessage);";

            using (var conn = new SqlConnection(connectionString))
            {
                await conn.OpenAsync();
                using (var cmd = new SqlCommand(sql, conn))
                {
                    cmd.Parameters.AddWithValue("@JobId", jobId);
                    cmd.Parameters.AddWithValue("@RunTime", runTime);
                    cmd.Parameters.AddWithValue("@Success", success);

                    // Only provide an error message if one exists, otherwise insert NULL.
                    if (string.IsNullOrEmpty(errorMessage))
                    {
                        cmd.Parameters.AddWithValue("@ErrorMessage", DBNull.Value);
                    }
                    else
                    {
                        cmd.Parameters.AddWithValue("@ErrorMessage", errorMessage);
                    }

                    await cmd.ExecuteNonQueryAsync();
                }
            }
        }


        public static async Task LogJobExecutionAsync(string connectionString, int jobId, DateTime runTime, bool success, string? errorMessage)
        {
            const string sql = @"
            INSERT INTO [JAI_DAILY_RECONCILE].[dbo].[JobExecutionLog]
                (JobId, RunTime, Success, ErrorMessage)
            VALUES
                (@JobId, @RunTime, @Success, @ErrorMessage);";

            using (var conn = new SqlConnection(connectionString))
            {
                await conn.OpenAsync();
                using (var cmd = new SqlCommand(sql, conn))
                {
                    cmd.Parameters.AddWithValue("@JobId", jobId);
                    cmd.Parameters.AddWithValue("@RunTime", runTime);
                    cmd.Parameters.AddWithValue("@Success", success);

                    // Handle nullable error message
                    if (string.IsNullOrEmpty(errorMessage))
                    {
                        cmd.Parameters.AddWithValue("@ErrorMessage", DBNull.Value);
                    }
                    else
                    {
                        // Truncate error message if it's too long for the database column
                        const int maxErrorLength = 4000; // Assuming NVARCHAR(4000)
                        var truncatedError = errorMessage.Length > maxErrorLength
                            ? errorMessage.Substring(0, maxErrorLength)
                            : errorMessage;
                        cmd.Parameters.AddWithValue("@ErrorMessage", truncatedError);
                    }

                    await cmd.ExecuteNonQueryAsync();
                }
            }
        }

    }


}

