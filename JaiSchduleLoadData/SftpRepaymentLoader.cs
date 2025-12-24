using Renci.SshNet;
using System;
using System.Collections.Generic;
using System.Configuration;
using System.Data;
using System.Data.SqlClient;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

namespace JaiDailyReconcile
{
    public static class SftpRepaymentLoader
    {

        public static async Task RunAsync(Dictionary<string, string> settings)
        {
            try
            {
                // Settings are now passed in, not loaded from a bootstrap connection
                var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;
                //var sqlConnString = AppSettingsRepository.GetRequired(settings, "Sql_ConnectionString");
                var sftpHost = AppSettingsRepository.GetRequired(settings, "SFTP_Host");
                var sftpPortStr = AppSettingsRepository.GetRequired(settings, "SFTP_Port");
                var sftpUser = AppSettingsRepository.GetRequired(settings, "SFTP_Username");
                var remoteDir = AppSettingsRepository.GetRequired(settings, "SFTP_RemoteDirectory");
                var filePattern = AppSettingsRepository.GetRequired(settings, "SFTP_FilePattern");
                var localDir = AppSettingsRepository.GetRequired(settings, "Local_Download_Directory");
                var targetTable = AppSettingsRepository.GetRequired(settings, "SFTP_TargetTable");

                var delimiter = AppSettingsRepository.GetOptional(settings, "Repayment_FileDelimiter", "|");
                var hasHeader = string.Equals(AppSettingsRepository.GetOptional(settings, "Repayment_HasHeader", "1"), "1", StringComparison.OrdinalIgnoreCase);

                if (delimiter == "\\t") delimiter = "\t";

                settings.TryGetValue("SFTP_PrivateKeyPath", out var privateKeyPath);
                settings.TryGetValue("SFTP_PrivateKeyPassphrase", out var privateKeyPassphrase);
                settings.TryGetValue("SFTP_Password", out var sftpPassword);

                if (!Directory.Exists(localDir))
                    Directory.CreateDirectory(localDir);

                var port = int.TryParse(sftpPortStr, out var p) ? p : 22;

                using var sftp = CreateSftpClient(sftpHost, port, sftpUser, sftpPassword, privateKeyPath, privateKeyPassphrase);
                sftp.Connect();

                var files = sftp.ListDirectory(remoteDir)
                                .Where(f => !f.IsDirectory && MatchesPattern(f.Name, filePattern))
                                .OrderBy(f => f.LastWriteTimeUtc)
                                .ToList();

                if (files.Count == 0)
                {
                    Logger.Warn($"No files found in '{remoteDir}' matching '{filePattern}'. Skipping SFTP load for this job.");
                    return; // Not an error, just no files to process
                }

                var latest = files.Last();
                var localPath = Path.Combine(localDir, latest.Name);

                using (var fs = File.Open(localPath, FileMode.Create, FileAccess.Write, FileShare.None))
                {
                    sftp.DownloadFile(latest.FullName, fs);
                }
                sftp.Disconnect();

                Logger.Info($"[SFTP] Downloaded: {latest.FullName} -> {localPath}");

                var dt = CreateRepaymentDataTable();
                int lineNo = 0;
                foreach (var line in File.ReadLines(localPath))
                {
                    lineNo++;
                    if (lineNo == 1 && hasHeader) continue;
                    if (string.IsNullOrWhiteSpace(line)) continue;

                    var parts = line.Split(new string[] { delimiter }, StringSplitOptions.None);
                    if (parts.Length < 7)
                    {
                        Logger.Warn($"[PARSE] Line {lineNo} in {latest.Name} has {parts.Length} fields, expected 7. Skipping.");
                        continue;
                    }

                    string P(int i) => i < parts.Length ? (parts[i] ?? "").Trim() : "";

                    var row = dt.NewRow();
                    row["running_no"] = TryParseLong(P(0));
                    row["account_number"] = P(1);
                    row["paid_date"] = TryParseNullableDate(P(2));
                    row["paid_channel_title"] = P(3);
                    row["paid_transaction_id"] = P(4);
                    row["paid_amount"] = TryParseNullableDecimal(P(5));
                    row["Create_date"] = TryParseNullableDate(P(6)) ?? DateTime.UtcNow;
                    dt.Rows.Add(row);
                }

                await DbHelper.BulkInsertAsync(sqlConnString, targetTable, dt);
                Logger.Info($"[BULK] Inserted {dt.Rows.Count} rows into {targetTable}");
            }
            catch (Exception ex)
            {
                Logger.Error("[SFTP] Failure during SFTP download or data load", ex);
                throw; // Re-throw to let the job runner know it failed
            }
        }


        private static SftpClient CreateSftpClient(string host, int port, string username, string? password, string? privateKeyPath, string? passphrase)
        {
            if (!string.IsNullOrWhiteSpace(privateKeyPath) && File.Exists(privateKeyPath))
            {
                PrivateKeyFile pk = !string.IsNullOrEmpty(passphrase)
                    ? new PrivateKeyFile(privateKeyPath, passphrase)
                    : new PrivateKeyFile(privateKeyPath);

                var auth = new PrivateKeyAuthenticationMethod(username, pk);
                var connInfo = new Renci.SshNet.ConnectionInfo(host, port, username, auth);
                return new SftpClient(connInfo);
            }

            if (string.IsNullOrEmpty(password))
                throw new InvalidOperationException("SFTP_Password is required when no private key is provided.");

            return new SftpClient(host, port, username, password);
        }

        private static bool MatchesPattern(string fileName, string pattern)
        {
            if (string.IsNullOrWhiteSpace(pattern) || pattern == "*") return true;
            var regex = "^" + System.Text.RegularExpressions.Regex.Escape(pattern).Replace("\\*", ".*") + "$";
            return System.Text.RegularExpressions.Regex.IsMatch(fileName, regex, System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        }

        private static object TryParseNullableDecimal(string s)
        {
            if (decimal.TryParse((s ?? "").Trim(), NumberStyles.Any, CultureInfo.InvariantCulture, out var v))
                return v;
            return DBNull.Value;
        }

        private static object TryParseNullableDate(string s)
        {
            var txt = (s ?? "").Trim();
            string[] formats = { "yyyy-MM-dd", "dd/MM/yyyy", "MM/dd/yyyy", "yyyyMMdd", "ddMMyyyy", "yyyy-MM-dd HH:mm:ss" };
            if (DateTime.TryParseExact(txt, formats, CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal, out var dt))
                return dt;
            if (DateTime.TryParse(txt, CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal, out dt))
                return dt;
            return DBNull.Value;
        }

        private static long TryParseLong(string s)
        {
            if (long.TryParse((s ?? "").Trim(), out var val))
                return val;
            return 0;
        }

        private static DataTable CreateRepaymentDataTable()
        {
            var dt = new DataTable();
            dt.Columns.Add("running_no", typeof(long));
            dt.Columns.Add("account_number", typeof(string));
            dt.Columns.Add("paid_date", typeof(DateTime));
            dt.Columns.Add("paid_channel_title", typeof(string));
            dt.Columns.Add("paid_transaction_id", typeof(string));
            dt.Columns.Add("paid_amount", typeof(decimal));
            dt.Columns.Add("Create_date", typeof(DateTime));
            return dt;
        }


        /// <summary>
        /// Moves a list of files to a specified backup directory.
        /// </summary>
        private static void ArchiveProcessedFiles(List<FileInfo> processedFiles, string backupDirectory)
        {
            if (!Directory.Exists(backupDirectory))
            {
                Directory.CreateDirectory(backupDirectory);
            }

            Logger.Info($"[ARCHIVE] Archiving {processedFiles.Count} processed file(s) to '{backupDirectory}'.");

            foreach (var file in processedFiles)
            {
                try
                {
                    string destinationPath = Path.Combine(backupDirectory, file.Name);

                    // Handle cases where a file with the same name already exists in the backup folder
                    if (File.Exists(destinationPath))
                    {
                        string newFileName = $"{Path.GetFileNameWithoutExtension(file.Name)}_{DateTime.Now:yyyyMMddHHmmss}{file.Extension}";
                        destinationPath = Path.Combine(backupDirectory, newFileName);
                        Logger.Warn($"[ARCHIVE] File '{file.Name}' already exists in backup. Renaming to '{newFileName}'.");
                    }

                    file.MoveTo(destinationPath);
                    Logger.Info($"[ARCHIVE] Successfully moved '{file.Name}' to backup.");
                }
                catch (Exception ex)
                {
                    // Log the error but don't stop the process; the main operation (DB insert) was already successful.
                    Logger.Error($"[ARCHIVE] Failed to move file '{file.FullName}' to backup.", ex);
                }
            }
        }

        private static async Task<string> GetNewBatchSeqNo(string connectionString)
        {
            using (var conn = new SqlConnection(connectionString))
            {
                using (var cmd = new SqlCommand("dbo.GetBatchValue", conn))
                {
                    cmd.CommandType = CommandType.StoredProcedure;
                    var param = new SqlParameter("@BatchValue", SqlDbType.NVarChar, 20) { Direction = ParameterDirection.Output };
                    cmd.Parameters.Add(param);
                    await conn.OpenAsync();
                    await cmd.ExecuteNonQueryAsync();
                    return (string)param.Value;
                }
            }
        }

        
        private static object TryParseDateTime(string val) => DateTime.TryParse(val, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal, out var dt) ? (object)dt : DBNull.Value;
        private static object TryParseDecimal(string val) => decimal.TryParse(val, NumberStyles.Any, CultureInfo.InvariantCulture, out var dec) ? (object)dec : DBNull.Value;

        private static async Task DownloadAllFilesViaSftpAsync(Dictionary<string, string> settings, string localDir, string filePrefix)
        {
            var sftpHost = AppSettingsRepository.GetRequired(settings, "SFTP_Host");
            var sftpPortStr = AppSettingsRepository.GetRequired(settings, "SFTP_Port");
            var sftpUser = AppSettingsRepository.GetRequired(settings, "SFTP_Username");
            var remoteDir = AppSettingsRepository.GetRequired(settings, "SFTP_RemoteDirectory");

            settings.TryGetValue("SFTP_PrivateKeyPath", out var privateKeyPath);
            settings.TryGetValue("SFTP_PrivateKeyPassphrase", out var privateKeyPassphrase);
            settings.TryGetValue("SFTP_Password", out var sftpPassword);

            var port = int.TryParse(sftpPortStr, out var p) ? p : 22;

            using var sftp = CreateSftpClient(sftpHost, port, sftpUser, sftpPassword, privateKeyPath, privateKeyPassphrase);
            sftp.Connect();
            var filesToDownload = sftp.ListDirectory(remoteDir)
                                    .Where(f => !f.IsDirectory && f.Name.StartsWith(filePrefix, StringComparison.OrdinalIgnoreCase))
                                    .ToList();

            if (filesToDownload.Count == 0)
            {
                Logger.Warn($"[SFTP] No files found on the SFTP server in '{remoteDir}' with prefix '{filePrefix}'.");
                sftp.Disconnect();
                return;
            }

            Logger.Info($"[SFTP] Found {filesToDownload.Count} file(s) to download.");
            foreach (var file in filesToDownload)
            {
                var localPath = Path.Combine(localDir, file.Name);
                using (var fs = File.Open(localPath, FileMode.Create, FileAccess.Write, FileShare.None))
                {
                    sftp.DownloadFile(file.FullName, fs);
                }
                Logger.Info($"[SFTP] Downloaded: {file.FullName} -> {localPath}");
            }
            sftp.Disconnect();
        }

        private static SftpClient CreateSftpClient_backup(string host, int port, string username, string? password, string? privateKeyPath, string? passphrase)
        {
            if (!string.IsNullOrWhiteSpace(privateKeyPath) && File.Exists(privateKeyPath))
            {
                var pk = !string.IsNullOrEmpty(passphrase) ? new PrivateKeyFile(privateKeyPath, passphrase) : new PrivateKeyFile(privateKeyPath);
                var auth = new PrivateKeyAuthenticationMethod(username, pk);
                var connInfo = new ConnectionInfo(host, port, username, auth);
                return new SftpClient(connInfo);
            }

            if (string.IsNullOrEmpty(password))
                throw new InvalidOperationException("SFTP_Password is required when no private key is provided.");

            return new SftpClient(host, port, username, password);
        }


        private static DataTable CreateRepaymentDataTable_backup()
        {
            var dt = new DataTable();
            dt.Columns.Add("account_number", typeof(string));
            dt.Columns.Add("paid_date", typeof(DateTime));
            dt.Columns.Add("paid_channel_title", typeof(string));
            dt.Columns.Add("paid_transaction_id", typeof(string));
            dt.Columns.Add("paid_amount", typeof(decimal));
            dt.Columns.Add("Create_date", typeof(DateTime));
            dt.Columns.Add("batchSeqNo", typeof(string));
            return dt;
        }

        public static async Task RunAsync_backup()
        {
            try
            {
                // --- 1. Load All Required Settings ---
                var bootstrapConn = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString
                    ?? throw new InvalidOperationException("RECONCILE connection string missing in app.config.");
                var settingsRepo = new AppSettingsRepository(bootstrapConn);
                var settings = await settingsRepo.LoadSettingsAsync();

                var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;

                //var sqlConnString = AppSettingsRepository.GetRequired(settings, "Sql_ConnectionString");



                var localDir = AppSettingsRepository.GetRequired(settings, "Local_Download_Directory");
                var filePrefix = AppSettingsRepository.GetRequired(settings, "Repayment_File_Prefix");
                var hasHeader = string.Equals(AppSettingsRepository.GetOptional(settings, "Repayment_File_HasHeader", "false"), "true", StringComparison.OrdinalIgnoreCase);
                var hasFooter = string.Equals(AppSettingsRepository.GetOptional(settings, "Repayment_File_HasFooter", "false"), "true", StringComparison.OrdinalIgnoreCase);
                var sftpEnabled = string.Equals(AppSettingsRepository.GetOptional(settings, "SFTP_Enabled", "false"), "true", StringComparison.OrdinalIgnoreCase);

                var logDirectory = AppSettingsRepository.GetRequired(settings, "Log_Directory");
                Logger.Initialize(logDirectory);

                if (!Directory.Exists(localDir))
                {
                    Directory.CreateDirectory(localDir);
                }

                // --- 2. Get Unique Batch Sequence Number for this Run ---
                var batchSeqNo = await GetNewBatchSeqNo(sqlConnString);
                Logger.Info($"[PROCESS] Generated new Batch Sequence Number for this run: {batchSeqNo}");

                // --- 3. Conditionally Download All Matching Files from SFTP ---
                if (sftpEnabled)
                {
                    Logger.Info($"[SFTP] SFTP is enabled. Downloading all files with prefix '{filePrefix}'...");
                    await DownloadAllFilesViaSftpAsync(settings, localDir, filePrefix);
                }
                else
                {
                    Logger.Info("[SFTP] SFTP is disabled, skipping download. Processing local files only.");
                }

                // --- 4. Process ALL Local Files Matching the Prefix ---
                Logger.Info($"[LOCAL] Searching for all local files with prefix '{filePrefix}' to process...");
                var directory = new DirectoryInfo(localDir);
                var filesToProcess = directory.GetFiles($"{filePrefix}*.txt")
                                              .OrderBy(f => f.LastWriteTimeUtc)
                                              .ToList();

                if (!filesToProcess.Any())
                {
                    Logger.Warn($"[PROCESS] No local files found matching prefix '{filePrefix}' in '{localDir}'. Nothing to process.");
                    return;
                }

                Logger.Info($"[PROCESS] Found {filesToProcess.Count} file(s) to process.");

                var dt = CreateRepaymentDataTable();
                var delimiter = AppSettingsRepository.GetOptional(settings, "Repayment_FileDelimiter", "|");

                foreach (var file in filesToProcess)
                {
                    Logger.Info($"[PARSE] Reading file: {file.Name} (Header: {hasHeader}, Footer: {hasFooter})");
                    var allLines = File.ReadAllLines(file.FullName).ToList();

                    if (!allLines.Any())
                    {
                        Logger.Warn($"[PARSE] File {file.Name} is empty. Skipping.");
                        continue;
                    }

                    var dataLines = allLines;
                    if (hasHeader) dataLines = dataLines.Skip(1).ToList();
                    if (hasFooter && dataLines.Any()) dataLines = dataLines.Take(dataLines.Count - 1).ToList();

                    if (!dataLines.Any())
                    {
                        Logger.Warn($"[PARSE] File {file.Name} contains no data rows after removing header/footer. Skipping.");
                        continue;
                    }

                    foreach (var line in dataLines)
                    {
                        if (string.IsNullOrWhiteSpace(line)) continue;

                        var parts = line.Split(new string[] { delimiter }, StringSplitOptions.None);
                        if (parts.Length < 5)
                        {
                            Logger.Warn($"[PARSE] Data line in {file.Name} has {parts.Length} fields, expected 5. Skipping line.");
                            continue;
                        }

                        var row = dt.NewRow();
                        row["account_number"] = parts[0].Trim();
                        row["paid_date"] = TryParseDateTime(parts[1].Trim());
                        row["paid_channel_title"] = parts[2].Trim();
                        row["paid_transaction_id"] = parts[3].Trim();
                        row["paid_amount"] = TryParseDecimal(parts[4].Trim());
                        row["Create_date"] = DateTime.UtcNow;
                        row["batchSeqNo"] = batchSeqNo;
                        dt.Rows.Add(row);
                    }
                }


                // --- Truncate and Bulk Insert Data ---
                string stagingTableName = "[JAI_DAILY_RECONCILE].[dbo].[staging_jai_RePayment]";

                if (dt.Rows.Count > 0)
                {
                    // **NEW STEP**: Truncate the staging table before inserting new data.
                    Logger.Info($"[DB] Preparing to load {dt.Rows.Count} rows. Clearing staging table: {stagingTableName}...");
                    await DbHelper.TruncateTableAsync(sqlConnString, stagingTableName);
                    Logger.Info($"[DB] Staging table cleared successfully.");

                    // Now perform the bulk insert
                    await DbHelper.BulkInsertAsync(sqlConnString, stagingTableName, dt);
                    Logger.Info($"[BULK] Successfully inserted {dt.Rows.Count} total rows with BatchSeqNo '{batchSeqNo}'.");
                }
                else
                {
                    Logger.Info("[BULK] No data was found in any of the files to insert. The staging table was not modified.");
                }


                //// --- 5. Bulk Insert the Combined Data ---
                //if (dt.Rows.Count > 0)
                //{
                //    await DbHelper.BulkInsertAsync(sqlConnString, "[JAI_DAILY_RECONCILE].[dbo].[staging_jai_RePayment]", dt);
                //    Logger.Info($"[BULK] Successfully inserted {dt.Rows.Count} total rows with BatchSeqNo '{batchSeqNo}'.");
                //}
                //else
                //{
                //    Logger.Info("[BULK] No data was found in any of the files to insert.");
                //}


                // --- 5. Archive Processed Files ---
                var backupDir = AppSettingsRepository.GetRequired(settings, "Local_Backup_Directory");
                ArchiveProcessedFiles(filesToProcess, backupDir);

            }
            catch (Exception ex)
            {
                Logger.Error("[PROCESS] A critical error occurred.", ex);
                throw;
            }
        }

    }
}
