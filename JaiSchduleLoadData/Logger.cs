using System;
using System.IO;
using System.Text;
using System.Threading;

namespace JaiDailyReconcile
{
    public static class Logger
    {
        private static readonly object _sync = new object();
        private static string _logDirectory = "";
        public static void Initialize(string logDirectory)
        {
            if (string.IsNullOrWhiteSpace(logDirectory))
                throw new InvalidOperationException("Log directory is not configured.");
            _logDirectory = logDirectory;
            Directory.CreateDirectory(_logDirectory);
        }

        private static string CurrentLogPath()
        {
            var file = $"Reconcile_{DateTime.Now:yyyyMMdd}.log";
            return Path.Combine(_logDirectory, file);
        }

        private static void Write(string level, string message, Exception ex = null)
        {
            var line = $"{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff} [{level}] [T{Thread.CurrentThread.ManagedThreadId}] {message}";
            if (ex != null)
            {
                line += Environment.NewLine + ex.ToString();
            }

            var path = CurrentLogPath();
            lock (_sync)
            {
                File.AppendAllText(path, line + Environment.NewLine, Encoding.UTF8);
            }
        }

        public static void Info(string message) => Write("INFO", message);
        public static void Warn(string message) => Write("WARN", message);
        public static void Error(string message, Exception ex = null) => Write("ERROR", message, ex);
    }

}
