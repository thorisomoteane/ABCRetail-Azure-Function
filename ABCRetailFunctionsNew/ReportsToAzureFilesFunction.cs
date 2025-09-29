using Azure.Storage.Files.Shares;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.Extensions.Logging;
using System.Net;
using System.Text;

namespace ABCRetailFunctionsNew
{
    public class ReportsToAzureFilesFunction
    {
        private readonly ILogger<ReportsToAzureFilesFunction> _logger;
        private readonly string _connectionString;

        public ReportsToAzureFilesFunction(ILogger<ReportsToAzureFilesFunction> logger)
        {
            _logger = logger;
            _connectionString = Environment.GetEnvironmentVariable("AzureWebJobsStorage")
                ?? throw new InvalidOperationException("Storage connection string not found");
        }

        [Function("ReportsToAzureFiles")]
        public async Task<HttpResponseData> Run(
            [HttpTrigger(AuthorizationLevel.Function, "get", "post")] HttpRequestData req)
        {
            _logger.LogInformation("ReportsToAzureFiles function triggered - Demo for storing reports in Azure File Share");

            try
            {
                // Create file share for reports
                var shareName = "demo-reports";
                var shareClient = new ShareClient(_connectionString, shareName);
                await shareClient.CreateIfNotExistsAsync();

                // Create a directory for daily reports
                var directoryName = $"daily-reports-{DateTime.UtcNow:yyyy-MM}";
                var directoryClient = shareClient.GetDirectoryClient(directoryName);
                await directoryClient.CreateIfNotExistsAsync();

                // Generate demo CSV report
                var reportName = $"sales-report-{DateTime.UtcNow:yyyyMMdd-HHmmss}.csv";
                var fileClient = directoryClient.GetFileClient(reportName);

                var csvContent = new StringBuilder();
                csvContent.AppendLine("OrderID,CustomerName,Product,Quantity,Price,Date,Status");
                csvContent.AppendLine("ORD-001,John Smith,Winter Jacket,2,189.99,2025-09-28,Completed");
                csvContent.AppendLine("ORD-002,Jane Doe,Running Shoes,1,129.99,2025-09-28,Completed");
                csvContent.AppendLine("ORD-003,Bob Johnson,T-Shirt,3,89.99,2025-09-28,Processing");
                csvContent.AppendLine("ORD-004,Alice Brown,Laptop Bag,1,79.99,2025-09-29,Pending");
                csvContent.AppendLine("ORD-005,Charlie Wilson,Headphones,2,199.99,2025-09-29,Completed");
                csvContent.AppendLine("");
                csvContent.AppendLine($"Report Generated: {DateTime.UtcNow}");
                csvContent.AppendLine($"Total Orders: 5");
                csvContent.AppendLine($"Total Revenue: $889.94");

                // Upload the report
                var reportBytes = Encoding.UTF8.GetBytes(csvContent.ToString());
                using var stream = new MemoryStream(reportBytes);
                await fileClient.CreateAsync(reportBytes.Length);
                await fileClient.UploadAsync(stream);

                // Set file metadata
                var metadata = new Dictionary<string, string>
                {
                    ["reportType"] = "daily-sales",
                    ["generatedBy"] = "azure-function",
                    ["recordCount"] = "5"
                };
                await fileClient.SetMetadataAsync(metadata);

                _logger.LogInformation($"Demo report uploaded to Azure Files: {reportName}");

                // List all files in directory
                var files = directoryClient.GetFilesAndDirectoriesAsync();
                var fileCount = 0;
                await foreach (var file in files)
                {
                    if (!file.IsDirectory)
                        fileCount++;
                }

                var response = req.CreateResponse(HttpStatusCode.OK);
                await response.WriteStringAsync($@"
✅ Azure File Storage  - Report Successfully Generated!

📁 File Share: {shareName}
📂 Directory: {directoryName}
📄 Report Name: {reportName}
📊 Report Type: Daily Sales Report (CSV)
📈 Records: 5 orders
💰 Total Revenue: $889.94
📋 Files in Directory: {fileCount}

This function demonstrates storing reports in Azure File Share.
Perfect for: Business reports, Excel files, shared documents.
Features: SMB protocol support, mountable drives, cross-platform access.

Employees can mount this share as a network drive to access reports directly!
");
                return response;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in ReportsToAzureFiles function");
                var errorResponse = req.CreateResponse(HttpStatusCode.InternalServerError);
                await errorResponse.WriteStringAsync($"Error: {ex.Message}");
                return errorResponse;
            }
        }
    }
}