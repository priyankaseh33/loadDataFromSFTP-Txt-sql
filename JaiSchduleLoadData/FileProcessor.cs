using Renci.SshNet;
using System;
using System.Collections.Generic;
using System.Configuration;
using System.Data;
using System.Data.SqlClient;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading.Tasks;

namespace JaiDailyReconcile
{
    public static class FileProcessor
    {
        /// <summary>
        /// Main entry point to process a given file source configuration.
        /// </summary>
        /// 

        public static async Task ProcessFileSourceAsync(FileSourceConfig source, Dictionary<string, string> appSettings)
        {
            var sftpEnabled = string.Equals(appSettings.GetValueOrDefault("SFTP_Enabled", "false"), "true", StringComparison.OrdinalIgnoreCase);

            if (source.SourceType.Equals("SFTP", StringComparison.OrdinalIgnoreCase) && sftpEnabled)
            {
                await DownloadFilesFromSftpAsync(source, appSettings);
            }

            var filesToProcess = Directory.GetFiles(source.LocalDirectory, source.FilePattern).ToList();
            if (!filesToProcess.Any())
            {
                Logger.Info($"No files matching pattern '{source.FilePattern}' found for source '{source.FileSourceName}'.");
                return;
            }

            Logger.Info($"Found {filesToProcess.Count} file(s) to process for '{source.FileSourceName}'.");

            // *** FIX: Truncate ONCE before processing all files ***
            var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;
            await DbHelper.TruncateTableAsync(sqlConnString, source.TargetStagingTable);
            Logger.Info($"[DB] Staging table '{source.TargetStagingTable}' truncated before batch processing.");

            // *** FIX: Get batch number ONCE for all files ***
            var batchSeqNo = await DbHelper.GetBatchSeqNoAsync(sqlConnString);

            foreach (var filePath in filesToProcess)
            {
                // Pass batchSeqNo to ensure all files use the same batch number
                await ProcessSingleFileAsync(filePath, source, appSettings, batchSeqNo);
            }
        }

        // *** Update method signature to accept batchSeqNo ***
        private static async Task ProcessSingleFileAsync(string filePath, FileSourceConfig source, Dictionary<string, string> appSettings, string batchSeqNo)
        {
            var fileName = Path.GetFileName(filePath);
            Logger.Info($"-- Processing file: {fileName}");
            var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;

            try
            {
                // *** REMOVED: Truncate (now done once at the top)
                // await DbHelper.TruncateTableAsync(sqlConnString, source.TargetStagingTable);

                // *** REMOVED: Get batch number (now passed in)
                // var batchSeqNo = await DbHelper.GetBatchSeqNoAsync(sqlConnString);

                // Step 3: Invoke the correct parser method to get data from the file.
                var methodSignature = new Type[] { typeof(string), typeof(string), typeof(bool), typeof(bool) };
                var parserMethod = typeof(FileProcessor).GetMethod(source.ParserMethodName, BindingFlags.NonPublic | BindingFlags.Static, null, methodSignature, null);

                if (parserMethod == null)
                    throw new NotImplementedException($"Parser method '{source.ParserMethodName}' not found.");

                var dt = (DataTable)parserMethod.Invoke(null, new object[] { filePath, source.Delimiter, source.HasHeader, source.HasFooter });

                // Step 4: Add and populate the new auditing columns.
                dt.Columns.Add("create_date", typeof(DateTime));
                dt.Columns.Add("batchSeqNo", typeof(string));

                var createDate = DateTime.UtcNow;
                foreach (DataRow row in dt.Rows)
                {
                    row["create_date"] = createDate;
                    row["batchSeqNo"] = batchSeqNo;
                }

                // Step 5: Bulk insert the prepared data.
                if (dt.Rows.Count > 0)
                {
                    await DbHelper.BulkInsertAsync(sqlConnString, source.TargetStagingTable, dt);
                    Logger.Info($"[DB LOAD] Inserted {dt.Rows.Count} rows from '{fileName}' for batch '{batchSeqNo}'.");
                }
                else
                {
                    Logger.Warn($"[PARSE] File {fileName} contained no valid data rows to load.");
                }

                // Step 6: Archive the file on success.
                ArchiveFile(filePath, appSettings["Local_Backup_Directory"]);
            }
            catch (Exception ex)
            {
                Logger.Error($"[PROCESS FAIL] Failed to process file '{fileName}'.", ex);
                throw; // Propagate the error to the job runner
            }
        }


        public static async Task ProcessFileSourceAsync_b(FileSourceConfig source, Dictionary<string, string> appSettings)
        {
            var sftpEnabled = string.Equals(appSettings.GetValueOrDefault("SFTP_Enabled", "false"), "true", StringComparison.OrdinalIgnoreCase);

            if (source.SourceType.Equals("SFTP", StringComparison.OrdinalIgnoreCase) && sftpEnabled)
            {
                await DownloadFilesFromSftpAsync(source, appSettings);
            }

            var filesToProcess = Directory.GetFiles(source.LocalDirectory, source.FilePattern).ToList();
            if (!filesToProcess.Any())
            {
                Logger.Info($"No files matching pattern '{source.FilePattern}' found for source '{source.FileSourceName}'.");
                return;
            }

            Logger.Info($"Found {filesToProcess.Count} file(s) to process for '{source.FileSourceName}'.");

            foreach (var filePath in filesToProcess)
            {
                // The JobSchedulerRunner's try/catch will handle logging the overall job failure.
                await ProcessSingleFileAsync_b(filePath, source, appSettings);
            }
        }


        public class FileSourceConfig
        {
            // Properties that map directly to the database table columns
            public int FileSourceId { get; }
            public string FileSourceName { get; }
            public bool IsEnabled { get; }
            public string SourceType { get; }
            public string SftpRemoteDirectory { get; }
            public string LocalDirectory { get; }
            public string FilePattern { get; }
            public string TargetStagingTable { get; }
            public string Delimiter { get; }
            public bool HasHeader { get; }
            public bool HasFooter { get; }
            public string ParserMethodName { get; }

            // Constructor that reads from the database and populates the properties
            public FileSourceConfig(IDataReader reader)
            {
                FileSourceId = (int)reader["FileSourceId"];
                FileSourceName = (string)reader["FileSourceName"];
                IsEnabled = (bool)reader["IsEnabled"];
                SourceType = (string)reader["SourceType"];
                SftpRemoteDirectory = reader["SftpRemoteDirectory"] is DBNull ? "" : (string)reader["SftpRemoteDirectory"];
                LocalDirectory = (string)reader["LocalDirectory"];
                FilePattern = (string)reader["FilePattern"];
                TargetStagingTable = (string)reader["TargetStagingTable"];
                Delimiter = (string)reader["Delimiter"];
                HasHeader = (bool)reader["HasHeader"];
                HasFooter = (bool)reader["HasFooter"];
                ParserMethodName = (string)reader["ParserMethodName"];
            }
        }

        /// <summary>
        /// Processes one file: parses it, loads data to staging, and archives it on success.
        /// </summary>
        private static async Task ProcessSingleFileAsync_b(string filePath, FileSourceConfig source, Dictionary<string, string> appSettings)
        {
            var fileName = Path.GetFileName(filePath);
            Logger.Info($"-- Processing file: {fileName}");
            var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;
           // var sqlConnString = appSettings["Sql_ConnectionString"];

            try
            {
                // Step 1: Truncate the staging table before loading new data.
                await DbHelper.TruncateTableAsync(sqlConnString, source.TargetStagingTable);

                // Step 2: Get a unique batch sequence number for this run.
                var batchSeqNo = await DbHelper.GetBatchSeqNoAsync(sqlConnString);

                // Step 3: Invoke the correct parser method to get data from the file.
                var methodSignature = new Type[] { typeof(string), typeof(string), typeof(bool), typeof(bool) };
                var parserMethod = typeof(FileProcessor).GetMethod(source.ParserMethodName, BindingFlags.NonPublic | BindingFlags.Static, null, methodSignature, null);

                if (parserMethod == null)
                    throw new NotImplementedException($"Parser method '{source.ParserMethodName}' not found.");

                var dt = (DataTable)parserMethod.Invoke(null, new object[] { filePath, source.Delimiter, source.HasHeader, source.HasFooter });

                // Step 4: Add and populate the new auditing columns.
                dt.Columns.Add("create_date", typeof(DateTime));
                dt.Columns.Add("batchSeqNo", typeof(string));

                var createDate = DateTime.UtcNow;
                foreach (DataRow row in dt.Rows)
                {
                    row["create_date"] = createDate;
                    row["batchSeqNo"] = batchSeqNo;
                }

                // Step 5: Bulk insert the prepared data.
                if (dt.Rows.Count > 0)
                {
                    await DbHelper.BulkInsertAsync(sqlConnString, source.TargetStagingTable, dt);
                    Logger.Info($"[DB LOAD] Inserted {dt.Rows.Count} rows for batch '{batchSeqNo}'.");
                }
                else
                {
                    Logger.Warn($"[PARSE] File {fileName} contained no valid data rows to load.");
                }

                // Step 6: Archive the file on success.
                ArchiveFile(filePath, appSettings["Local_Backup_Directory"]);
            }
            catch (Exception ex)
            {
                Logger.Error($"[PROCESS FAIL] Failed to process file '{fileName}'.", ex);
                throw; // Propagate the error to the job runner
            }
        }

        #region File Handling (SFTP, Archive)

        private static Task DownloadFilesFromSftpAsync(FileSourceConfig source, Dictionary<string, string> settings)
        {
            return Task.Run(() =>
            {
                using var sftp = CreateSftpClient(settings);
                sftp.Connect();
                var files = sftp.ListDirectory(source.SftpRemoteDirectory)
                    .Where(f => !f.IsDirectory && MatchesPattern(f.Name, source.FilePattern));

                foreach (var file in files)
                {
                    var localPath = Path.Combine(source.LocalDirectory, file.Name);
                    using (var fs = File.OpenWrite(localPath))
                    {
                        sftp.DownloadFile(file.FullName, fs);
                    }
                    Logger.Info($"[SFTP] Downloaded: {file.FullName}");
                }
                sftp.Disconnect();
            });
        }

        private static void ArchiveFile(string sourceFilePath, string backupBaseDir)
        {
            try
            {
                var fileName = Path.GetFileName(sourceFilePath);
                var backupDirWithDate = Path.Combine(backupBaseDir, DateTime.Now.ToString("yyyy-MM-dd"));
                Directory.CreateDirectory(backupDirWithDate);
                var destinationPath = Path.Combine(backupDirWithDate, fileName);

                if (File.Exists(destinationPath))
                {
                    var newFileName = $"{Path.GetFileNameWithoutExtension(fileName)}_{DateTime.Now:HHmmss}{Path.GetExtension(fileName)}";
                    destinationPath = Path.Combine(backupDirWithDate, newFileName);
                }
                File.Move(sourceFilePath, destinationPath);
                Logger.Info($"[ARCHIVE] Successfully moved '{fileName}' to backup.");
            }
            catch (Exception ex)
            {
                Logger.Error($"[ARCHIVE] Failed to move file '{sourceFilePath}' to backup.", ex);
            }
        }

        #endregion

        #region Parsers & DataTables

        // --- REPAYMENT PARSER ---
        // Ensure the Repayment parser and DataTable creator are correct.
        private static DataTable ParseRepaymentFile(string filePath, string delimiter, bool hasHeader, bool hasFooter)
        {
            var dt = CreateRepaymentDataTable();
            var lines = File.ReadAllLines(filePath);
            int startLine = hasHeader ? 1 : 0;
            int endLine = hasFooter ? lines.Length - 1 : lines.Length;

            for (int i = startLine; i < endLine; i++)
            {
                var line = lines[i];
                if (string.IsNullOrWhiteSpace(line)) continue;
                var parts = line.Split(new[] { delimiter }, StringSplitOptions.None);
                if (parts.Length < 5) continue;

                string P(int idx) => parts.Length > idx ? parts[idx].Trim() : "";
                var row = dt.NewRow();
                row["cont_no"] = P(0);
                row["Repayment_date"] = TryParseNullableDate(P(1));
                row["Repayment_by"] = P(2);
                row["Transaction_ID"] = P(3);
                row["Amount"] = TryParseNullableDecimal(P(4));
                dt.Rows.Add(row);
            }
            return dt;
        }

        private static DataTable CreateRepaymentDataTable()
        {
            var dt = new DataTable();
            // These columns MUST match the staging table for BulkInsert to work
            dt.Columns.Add("cont_no", typeof(string));
            dt.Columns.Add("Repayment_date", typeof(DateTime));
            dt.Columns.Add("Repayment_by", typeof(string));
            dt.Columns.Add("Transaction_ID", typeof(string));
            dt.Columns.Add("Amount", typeof(decimal));
            // The 'Create_date' and 'batchSeqNo' columns are added later in ProcessSingleFileAsync
            return dt;
        }
        // --- SALE OF REPO PARSER ---
        private static DataTable ParseSaleOfRepoFile(string filePath, string delimiter, bool hasHeader, bool hasFooter)
        {
            var dt = CreateSaleOfRepoDataTable();
            var lines = File.ReadAllLines(filePath);
            int startLine = hasHeader ? 1 : 0;
            int endLine = hasFooter ? lines.Length - 1 : lines.Length;

            var processingDate = hasHeader && lines.Length > 0 ? ParseHeaderDate(lines[0]) : null;

            for (int i = startLine; i < endLine; i++)
            {
                var line = lines[i];
                if (string.IsNullOrWhiteSpace(line)) continue;
                var parts = line.Split(new[] { delimiter }, StringSplitOptions.None);
                if (parts.Length < 46) continue;

                var row = dt.NewRow();
                row["processing_date"] = (object)processingDate ?? DBNull.Value;
                row["contract_number"] = parts.ElementAtOrDefault(0)?.Trim();
                row["decrease_principal_amount"] = TryParseNullableDecimal(parts.ElementAtOrDefault(1));
                // ... continue mapping for all other 44 fields ...
                row["contract_status"] = parts.ElementAtOrDefault(45)?.Trim();
                dt.Rows.Add(row);
            }
            return dt;
        }

        private static DateTime? ParseHeaderDate(string headerLine)
        {
            if (DateTime.TryParse(headerLine, out var date)) return date;
            return null;
        }

        private static DataTable CreateSaleOfRepoDataTable()
        {
            var dt = new DataTable();
            dt.Columns.Add("processing_date", typeof(DateTime));
            dt.Columns.Add("contract_number", typeof(string));
            var decimalFields = new[] { "decrease_principal_amount", "decrease_unearned_interest_amount", "decrease_unbilled_vat_amount", "decrease_unpaid_bill_vat_amount", "decrease_accrued_penalty_amount", "decrease_collection_fee_amount", "decrease_field_collection_fee_amount", "increase_principal_amount", "increase_unearned_interest_amount", "increase_unbilled_vat_amount", "increase_unpaid_bill_vat_amount", "increase_accrued_penalty_amount", "increase_collection_fee_amount", "increase_field_collection_fee_amount", "clear_pending_principal_amount", "clear_pending_unearned_interest_amount", "clear_pending_unpaid_bill_vat_amount", "clear_pending_accrued_penalty_amount", "clear_pending_collection_fee_amount", "clear_pending_field_collection_fee_amount", "sale_principal_amount", "sale_unearned_interest_amount", "sale_unpaid_bill_vat_amount", "sale_accrued_penalty_amount", "sale_collection_fee_amount", "sale_field_collection_fee_amount", "sale_assets_principal_amount", "sale_assets_unearned_interest_amount", "sale_assets_unpaid_bill_vat_amount", "sale_assets_accrued_penalty_amount", "sale_assets_collection_fee_amount", "sale_assets_field_collection_fee_amount", "after_principal_amount", "after_unearned_interest_amount", "after_unbilled_vat_amount", "after_unpaid_bill_vat_amount", "after_accrued_penalty_amount", "after_collection_fee_amount", "after_field_collection_fee_amount", "after_pending_amount", "refund_amount" };
            foreach (var field in decimalFields) { dt.Columns.Add(field, typeof(decimal)); }
            dt.Columns.Add("source_of_refund", typeof(string));
            dt.Columns.Add("status", typeof(string));
            dt.Columns.Add("error_description", typeof(string));
            dt.Columns.Add("contract_status", typeof(string));
            return dt;
        }

        #endregion

        #region Generic Helpers

        private static SftpClient CreateSftpClient(Dictionary<string, string> settings)
        {
            var host = settings["SFTP_Host"];
            var port = int.Parse(settings["SFTP_Port"]);
            var user = settings["SFTP_Username"];
            settings.TryGetValue("SFTP_Password", out var password);
            settings.TryGetValue("SFTP_PrivateKeyPath", out var keyPath);
            settings.TryGetValue("SFTP_PrivateKeyPassphrase", out var keyPass);

            if (!string.IsNullOrWhiteSpace(keyPath) && File.Exists(keyPath))
            {
                var keyFile = new PrivateKeyFile(keyPath, keyPass ?? "");
                var authMethod = new PrivateKeyAuthenticationMethod(user, keyFile);
                return new SftpClient(new ConnectionInfo(host, port, user, authMethod));
            }
            if (!string.IsNullOrEmpty(password))
            {
                return new SftpClient(host, port, user, password);
            }
            throw new InvalidOperationException("SFTP auth requires a password or private key.");
        }

        private static bool MatchesPattern(string fileName, string pattern)
        {
            var regexPattern = "^" + Regex.Escape(pattern).Replace("\\*", ".*") + "$";
            return Regex.IsMatch(fileName, regexPattern, RegexOptions.IgnoreCase);
        }

        private static object TryParseNullableDecimal(string s) => decimal.TryParse(s, out var v) ? v : DBNull.Value;
        private static object TryParseNullableDate(string s) => DateTime.TryParse(s, out var v) ? v : DBNull.Value;

        #endregion
    }
}

