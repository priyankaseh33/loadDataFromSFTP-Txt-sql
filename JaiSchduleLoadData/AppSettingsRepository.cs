using System;
using System.Collections.Generic;
using System.Data;
using System.Data.SqlClient;
using System.Threading.Tasks;

namespace JaiDailyReconcile
{
    internal class AppSettingsRepository
    {
        private readonly string _connectionString;

        public AppSettingsRepository(string bootstrapConnectionString)
        {
            _connectionString = bootstrapConnectionString;
        }

        public async Task<Dictionary<string, string>> LoadSettingsAsync()
        {
            var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            using var conn = new SqlConnection(_connectionString);
            using var cmd = new SqlCommand(@"
            SELECT setting_name, setting_value
            FROM [JAI_DAILY_RECONCILE].[dbo].[staging_jai_settings];", conn);

            await conn.OpenAsync();
            using var rdr = await cmd.ExecuteReaderAsync(CommandBehavior.CloseConnection);
            while (await rdr.ReadAsync())
            {
                var name = rdr.GetString(0)?.Trim();
                var value = rdr.IsDBNull(1) ? string.Empty : rdr.GetString(1);
                if (!string.IsNullOrEmpty(name))
                    dict[name] = value ?? string.Empty;
            }
            return dict;
        }

        public static string GetRequired(Dictionary<string, string> settings, string key)
        {
            if (!settings.TryGetValue(key, out var val) || string.IsNullOrWhiteSpace(val))
                throw new InvalidOperationException($"Required setting '{key}' not found or empty.");
            return val;
        }

        public static string GetOptional(Dictionary<string, string> settings, string key, string defaultValue = "")
        {
            return settings.TryGetValue(key, out var val) && !string.IsNullOrWhiteSpace(val) ? val : defaultValue;
        }
    }


}



