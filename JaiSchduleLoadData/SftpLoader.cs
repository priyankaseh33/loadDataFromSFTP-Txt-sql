using Renci.SshNet;
using Renci.SshNet.Async;
using Renci.SshNet.Sftp;
using System;
using System.Collections.Generic;
using System.Configuration;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

namespace JaiDailyReconcile
{
    public static class SftpLoader
    {

        public static async Task RunAsync(Dictionary<string, string> allSettings, string jobName)
        {
            // --- 1. Get All Required Settings ---
            var sftpEnabled = string.Equals(AppSettingsRepository.GetOptional(allSettings, "SFTP_Enabled", "false"), "true", StringComparison.OrdinalIgnoreCase);
            var backupDir = AppSettingsRepository.GetRequired(allSettings, "Local_Backup_Directory");
            var localBaseDir = AppSettingsRepository.GetRequired(allSettings, "Local_Download_Directory");
            var sqlConnString = ConfigurationManager.ConnectionStrings["RECONCILE"]?.ConnectionString;
           // var sqlConnString = AppSettingsRepository.GetRequired(allSettings, "Sql_ConnectionString");

            var filePattern = AppSettingsRepository.GetRequired(allSettings, $"{jobName}_FilePattern");
            var targetTable = AppSettingsRepository.GetRequired(allSettings, $"{jobName}_TargetTable");
            var delimiter = AppSettingsRepository.GetOptional(allSettings, $"{jobName}_Delimiter", "|");
            var hasHeader = string.Equals(AppSettingsRepository.GetOptional(allSettings, $"{jobName}_HasHeader", "1"), "1");

            var jobProcessingDir = Path.Combine(localBaseDir, jobName.Replace(" ", "_"));
            Directory.CreateDirectory(jobProcessingDir);

            // --- 2. Get the List of Files to Process ---
            if (sftpEnabled)
            {
                Logger.Info($"SFTP is ENABLED. Downloading files for job '{jobName}'.");
                // This method no longer needs to be awaited if all internal calls are sync,
                // but we keep await for signature consistency and future-proofing.
                await Task.Run(() => DownloadFilesFromSftp(allSettings, jobName, jobProcessingDir));
            }
            else
            {
                Logger.Info($"SFTP is DISABLED. Processing existing files in '{jobProcessingDir}'.");
            }

            var filesToProcess = Directory.GetFiles(jobProcessingDir, filePattern).ToList();

            if (!filesToProcess.Any())
            {
                Logger.Warn($"No files matching pattern '{filePattern}' found for job '{jobName}'. Nothing to process.");
                return;
            }

            Logger.Info($"Found {filesToProcess.Count} file(s) to process for job '{jobName}'.");

            // --- 3. Process Each File Individually ---
            foreach (var filePath in filesToProcess)
            {
                var fileName = Path.GetFileName(filePath);
                try
                {
                    Logger.Info($"--- Processing file: {fileName} ---");

                    DataTable dt;
                    if (jobName.Equals("Repayment File Load", StringComparison.OrdinalIgnoreCase))
                    {
                        dt = ParseRepaymentFile(filePath, delimiter, hasHeader);
                    }
                    else if (jobName.Equals("Sale of Repo SFTP Load", StringComparison.OrdinalIgnoreCase))
                    {
                        dt = ParseSaleOfRepoFile(filePath, delimiter, hasHeader);
                    }
                    else
                    {
                        throw new NotImplementedException($"No parser implemented for job: {jobName}");
                    }

                    if (dt.Rows.Count > 0)
                    {
                        await DbHelper.BulkInsertAsync(sqlConnString, targetTable, dt);
                        Logger.Info($"[DB LOAD] Successfully inserted {dt.Rows.Count} rows from {fileName} into {targetTable}.");
                    }
                    else
                    {
                        Logger.Warn($"[PARSE] File {fileName} contained no valid data rows.");
                    }

                    ArchiveFile(filePath, backupDir);
                }
                catch (Exception ex)
                {
                    Logger.Error($"[PROCESS FAIL] Failed to process file '{fileName}'. The file will NOT be archived.", ex);
                }
            }
        }

        private static void DownloadFilesFromSftp(Dictionary<string, string> settings, string jobName, string localJobDir)
        {
            var sftpHost = AppSettingsRepository.GetRequired(settings, "SFTP_Host");
            var sftpPortStr = AppSettingsRepository.GetRequired(settings, "SFTP_Port");
            var sftpUser = AppSettingsRepository.GetRequired(settings, "SFTP_Username");
            var remoteDir = AppSettingsRepository.GetRequired(settings, $"SFTP_{jobName}_RemoteDirectory");
            var filePattern = AppSettingsRepository.GetRequired(settings, $"SFTP_{jobName}_FilePattern");

            settings.TryGetValue("SFTP_Password", out var sftpPassword);
            settings.TryGetValue("SFTP_PrivateKeyPath", out var privateKeyPath);
            settings.TryGetValue("SFTP_PrivateKeyPassphrase", out var privateKeyPassphrase);

            var port = int.TryParse(sftpPortStr, out var p) ? p : 22;

            using var sftp = CreateSftpClient(sftpHost, port, sftpUser, sftpPassword, privateKeyPath, privateKeyPassphrase);

            // CORRECTED: Use synchronous methods
            sftp.Connect();

            var files = sftp.ListDirectory(remoteDir)
                .Where(f => !f.IsDirectory && MatchesPattern(f.Name, filePattern));

            foreach (var file in files)
            {
                var localPath = Path.Combine(localJobDir, file.Name);
                using (var fs = File.OpenWrite(localPath))
                {
                    // CORRECTED: Use synchronous DownloadFile
                    sftp.DownloadFile(file.FullName, fs);
                }
                Logger.Info($"[SFTP] Downloaded: {file.FullName} -> {localPath}");
            }

            sftp.Disconnect();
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
                    Logger.Warn($"[ARCHIVE] File '{fileName}' already exists in backup. Renaming to '{newFileName}'.");
                }

                File.Move(sourceFilePath, destinationPath);
                Logger.Info($"[ARCHIVE] Successfully moved '{fileName}' to backup.");
            }
            catch (Exception ex)
            {
                Logger.Error($"[ARCHIVE] Failed to move file '{sourceFilePath}' to backup.", ex);
            }
        }

        private static DataTable ParseRepaymentFile(string filePath, string delimiter, bool hasHeader)
        {
            var dt = CreateRepaymentDataTable();
            int lineNo = 0;
            foreach (var line in File.ReadLines(filePath))
            {
                lineNo++;
                if (string.IsNullOrWhiteSpace(line) || (lineNo == 1 && hasHeader)) continue;
                var parts = line.Split(new[] { delimiter }, StringSplitOptions.None);
                if (parts.Length < 7) continue;
                string P(int i) => parts.Length > i ? parts[i].Trim() : "";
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
            return dt;
        }

        private static DataTable ParseSaleOfRepoFile(string filePath, string delimiter, bool hasHeader)
        {
            var dt = CreateSaleOfRepoDataTable();
            var lines = File.ReadAllLines(filePath);
            if (lines.Length < (hasHeader ? 2 : 1)) return dt;
            int startLine = hasHeader ? 1 : 0;
            int endLine = lines.Length - 1;
            var processingDate = hasHeader ? ParseHeaderDate(lines[0]) : null;
            for (int i = startLine; i < endLine; i++)
            {
                var line = lines[i];
                if (string.IsNullOrWhiteSpace(line)) continue;
                var parts = line.Split(new[] { delimiter }, StringSplitOptions.None);
                if (parts.Length < 46) continue;
                string P(int idx) => parts.Length > idx ? parts[idx].Trim() : "";
                var row = dt.NewRow();
                row["processing_date"] = (object)processingDate ?? DBNull.Value;
                row["contract_number"] = P(0);
                row["decrease_principal_amount"] = TryParseNullableDecimal(P(1));
                row["decrease_unearned_interest_amount"] = TryParseNullableDecimal(P(2));
                //... mapping for all other fields
                row["contract_status"] = P(45);
                dt.Rows.Add(row);
            }
            return dt;
        }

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

                string P(int idx) => parts.ElementAtOrDefault(idx)?.Trim();

                var row = dt.NewRow();
                row["processing_date"] = (object)processingDate ?? DBNull.Value;

                //--- Main Detail ---
                row["contract_number"] = P(0);

                //--- Section ปรับเพิ่ม/ลดหนี้ให้ลูกค้า ---
                row["decrease_principal_amount"] = TryParseNullableDecimal(P(1));
                row["decrease_unearned_interest_amount"] = TryParseNullableDecimal(P(2));
                row["decrease_unbilled_vat_amount"] = TryParseNullableDecimal(P(3));
                row["decrease_unpaid_bill_vat_amount"] = TryParseNullableDecimal(P(4));
                row["decrease_accrued_penalty_amount"] = TryParseNullableDecimal(P(5));
                row["decrease_collection_fee_amount"] = TryParseNullableDecimal(P(6));
                row["decrease_field_collection_fee_amount"] = TryParseNullableDecimal(P(7));
                row["increase_principal_amount"] = TryParseNullableDecimal(P(8));
                row["increase_unearned_interest_amount"] = TryParseNullableDecimal(P(9));
                row["increase_unbilled_vat_amount"] = TryParseNullableDecimal(P(10));
                row["increase_unpaid_bill_vat_amount"] = TryParseNullableDecimal(P(11));
                row["increase_accrued_penalty_amount"] = TryParseNullableDecimal(P(12));
                row["increase_collection_fee_amount"] = TryParseNullableDecimal(P(13));
                row["increase_field_collection_fee_amount"] = TryParseNullableDecimal(P(14));

                //--- Section Clear Pending ---
                row["clear_pending_principal_amount"] = TryParseNullableDecimal(P(15));
                row["clear_pending_unearned_interest_amount"] = TryParseNullableDecimal(P(16));
                row["clear_pending_unpaid_bill_vat_amount"] = TryParseNullableDecimal(P(17));
                row["clear_pending_accrued_penalty_amount"] = TryParseNullableDecimal(P(18));
                row["clear_pending_collection_fee_amount"] = TryParseNullableDecimal(P(19));
                row["clear_pending_field_collection_fee_amount"] = TryParseNullableDecimal(P(20));

                //--- Section Sale Car ---
                row["sale_principal_amount"] = TryParseNullableDecimal(P(21));
                row["sale_unearned_interest_amount"] = TryParseNullableDecimal(P(22));
                row["sale_unpaid_bill_vat_amount"] = TryParseNullableDecimal(P(23));
                row["sale_accrued_penalty_amount"] = TryParseNullableDecimal(P(24));
                row["sale_collection_fee_amount"] = TryParseNullableDecimal(P(25));
                row["sale_field_collection_fee_amount"] = TryParseNullableDecimal(P(26));

                //--- Section Sale of Other Assets ---
                row["sale_assets_principal_amount"] = TryParseNullableDecimal(P(27));
                row["sale_assets_unearned_interest_amount"] = TryParseNullableDecimal(P(28));
                row["sale_assets_unpaid_bill_vat_amount"] = TryParseNullableDecimal(P(29));
                row["sale_assets_accrued_penalty_amount"] = TryParseNullableDecimal(P(30));
                row["sale_assets_collection_fee_amount"] = TryParseNullableDecimal(P(31));
                row["sale_assets_field_collection_fee_amount"] = TryParseNullableDecimal(P(32));

                //--- Section Balance After Processing ---
                row["after_principal_amount"] = TryParseNullableDecimal(P(33));
                row["after_unearned_interest_amount"] = TryParseNullableDecimal(P(34));
                row["after_unbilled_vat_amount"] = TryParseNullableDecimal(P(35));
                row["after_unpaid_bill_vat_amount"] = TryParseNullableDecimal(P(36));
                row["after_accrued_penalty_amount"] = TryParseNullableDecimal(P(37));
                row["after_collection_fee_amount"] = TryParseNullableDecimal(P(38));
                row["after_field_collection_fee_amount"] = TryParseNullableDecimal(P(39));
                row["after_pending_amount"] = TryParseNullableDecimal(P(40));

                //--- Section Refund ---
                row["refund_amount"] = TryParseNullableDecimal(P(41));
                row["source_of_refund"] = P(42);

                //--- Section Result ---
                row["status"] = P(43);
                row["error_description"] = P(44);
                row["contract_status"] = P(45);

                dt.Rows.Add(row);
            }
            return dt;
        }


        private static DateTime? ParseHeaderDate(string headerLine)
        {
            if (DateTime.TryParse(headerLine, out var date)) return date;
            return null;
        }

        private static SftpClient CreateSftpClient(string host, int port, string username, string? password, string? privateKeyPath, string? passphrase)
        {
            // Case 1: Private Key Authentication
            if (!string.IsNullOrWhiteSpace(privateKeyPath) && File.Exists(privateKeyPath))
            {
                var keyFile = new PrivateKeyFile(privateKeyPath, passphrase ?? "");
                var authMethod = new PrivateKeyAuthenticationMethod(username, keyFile);

                // CORRECTED: Create a ConnectionInfo object first
                var connectionInfo = new ConnectionInfo(host, port, username, authMethod);

                // Pass the ConnectionInfo object to the SftpClient constructor
                return new SftpClient(connectionInfo);
            }

            // Case 2: Password Authentication (this part was already correct)
            if (!string.IsNullOrEmpty(password))
            {
                return new SftpClient(host, port, username, password);
            }

            // Case 3: No valid authentication method provided
            throw new InvalidOperationException("SFTP authentication requires either a password or a private key to be configured in settings.");
        }


        private static bool MatchesPattern(string fileName, string pattern)
        {
            if (string.IsNullOrWhiteSpace(pattern) || pattern == "*") return true;
            var regex = "^" + System.Text.RegularExpressions.Regex.Escape(pattern).Replace("\\*", ".*") + "$";
            return System.Text.RegularExpressions.Regex.IsMatch(fileName, regex, System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        }

        private static object TryParseNullableDecimal(string s)
        {
            if (decimal.TryParse(s, NumberStyles.Any, CultureInfo.InvariantCulture, out var v)) return v;
            return DBNull.Value;
        }

        private static object TryParseNullableDate(string s)
        {
            if (DateTime.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal, out var v)) return v;
            return DBNull.Value;
        }

        private static long TryParseLong(string s)
        {
            if (long.TryParse(s, out var v)) return v;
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


       
        // --- Helper Methods ---
        private static DateTime? ParseHeaderDate_backup(string headerLine)
        {
            if (DateTime.TryParse(headerLine, out var date)) return date;
            return null;
        }

        // Include all other private helper methods here:
        // CreateSftpClient, MatchesPattern, TryParse*, and the Create...DataTable methods.
        private static SftpClient CreateSftpClient_backup(string host, int port, string username, string? password, string? privateKeyPath, string? passphrase)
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

        private static bool MatchesPattern_backup(string fileName, string pattern)
        {
            if (string.IsNullOrWhiteSpace(pattern) || pattern == "*") return true;
            var regex = "^" + System.Text.RegularExpressions.Regex.Escape(pattern).Replace("\\*", ".*") + "$";
            return System.Text.RegularExpressions.Regex.IsMatch(fileName, regex, System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        }

        private static object TryParseNullableDecimal_backup(string s)
        {
            if (decimal.TryParse((s ?? "").Trim(), NumberStyles.Any, CultureInfo.InvariantCulture, out var v))
                return v;
            return DBNull.Value;
        }

        private static object TryParseNullableDate_backup(string s)
        {
            var txt = (s ?? "").Trim();
            string[] formats = { "yyyy-MM-dd", "dd/MM/yyyy", "MM/dd/yyyy", "yyyyMMdd", "ddMMyyyy", "yyyy-MM-dd HH:mm:ss" };
            if (DateTime.TryParseExact(txt, formats, CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal, out var dt))
                return dt;
            if (DateTime.TryParse(txt, CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal, out dt))
                return dt;
            return DBNull.Value;
        }

        private static long TryParseLong_backup(string s)
        {
            if (long.TryParse((s ?? "").Trim(), out var val))
                return val;
            return 0;
        }

        private static DataTable CreateRepaymentDataTable_backup()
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

        private static DataTable CreateSaleOfRepoDataTable_backup()
        {
            var dt = new DataTable();
            dt.Columns.Add("processing_date", typeof(DateTime));
            dt.Columns.Add("contract_number", typeof(string));
            // Add all 45 decimal and string columns for sale of repo
            // ... (full implementation from previous answer) ...
            dt.Columns.Add("contract_status", typeof(string));
            return dt;
        }

        private static DataTable ParseSaleOfRepoFile_backup2(string filePath, string delimiter, bool hasHeader)
        {
            var dt = CreateSaleOfRepoDataTable();
            var lines = File.ReadAllLines(filePath);

            // Ignore header (first line) and footer (last line)
            if (lines.Length < 3) return dt;

            var processingDate = ParseHeaderDate(lines[0]); // Assuming first line is date header

            for (int i = 1; i < lines.Length - 1; i++)
            {
                var line = lines[i];
                if (string.IsNullOrWhiteSpace(line)) continue;

                var parts = line.Split(new[] { delimiter }, StringSplitOptions.None);
                if (parts.Length < 46) continue;

                string P(int idx) => parts.Length > idx ? parts[idx].Trim() : "";

                var row = dt.NewRow();
                row["processing_date"] = (object)processingDate ?? DBNull.Value;
                row["contract_number"] = P(0);
                // ... map all 45 other fields from P(1) to P(45) ...
                row["decrease_principal_amount"] = TryParseNullableDecimal(P(1));
                row["decrease_unearned_interest_amount"] = TryParseNullableDecimal(P(2));
                // (Continue mapping for all fields as per spec)
                row["contract_status"] = P(45);
                dt.Rows.Add(row);
            }
            return dt;
        }

        private static DataTable ParseRepaymentFile_backup2(string filePath, string delimiter, bool hasHeader)
        {
            var dt = CreateRepaymentDataTable();
            int lineNo = 0;
            foreach (var line in File.ReadLines(filePath))
            {
                lineNo++;
                if (string.IsNullOrWhiteSpace(line) || (lineNo == 1 && hasHeader)) continue;

                var parts = line.Split(new[] { delimiter }, StringSplitOptions.None);
                if (parts.Length < 7) continue;

                string P(int i) => parts.Length > i ? parts[i].Trim() : "";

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
            return dt;
        }

        


    }
}
