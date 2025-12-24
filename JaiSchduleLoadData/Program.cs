using System;
using System.Threading.Tasks;
using System.Configuration;

namespace JaiDailyReconcile
{
    internal class Program
    {
        static async Task<int> Main(string[] args)
        {
            try
            {
                // The entire application logic is now driven by the JobSchedulerRunner
                await JobSchedulerRunner.RunAsync();
                return 0; // Success
            }
            catch (Exception ex)
            {
                // Fallback logging in case the logger itself fails to initialize
                Console.Error.WriteLine($"[FATAL] A critical error stopped the application: {ex}");
                return 1; // Failure
            }
        }
    }
}
