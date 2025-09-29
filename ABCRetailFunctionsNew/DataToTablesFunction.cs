using Azure.Data.Tables;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.Extensions.Logging;
using System.Net;

namespace ABCRetailFunctionsNew
{
    public class DataToTablesFunction
    {
        private readonly ILogger<DataToTablesFunction> _logger;
        private readonly string _connectionString;

        public DataToTablesFunction(ILogger<DataToTablesFunction> logger)
        {
            _logger = logger;
            _connectionString = Environment.GetEnvironmentVariable("AzureWebJobsStorage")
                ?? throw new InvalidOperationException("Storage connection string not found");
        }

        [Function("DataToTables")]
        public async Task<HttpResponseData> Run(
            [HttpTrigger(AuthorizationLevel.Function, "get", "post")] HttpRequestData req)
        {
            _logger.LogInformation("DataToTables function triggered - Demo for storing structured data in Azure Tables");

            try
            {
                // Demo: Create a sample product inventory table
                var tableClient = new TableClient(_connectionString, "ProductInventory");
                await tableClient.CreateIfNotExistsAsync();

                // Create sample inventory data
                var inventoryItem = new TableEntity("Electronics", $"DEMO-{Guid.NewGuid().ToString().Substring(0, 8)}")
                {
                    ["ProductName"] = "Demo Laptop",
                    ["Category"] = "Electronics",
                    ["Quantity"] = 50,
                    ["Price"] = 999.99,
                    ["LastUpdated"] = DateTime.UtcNow,
                    ["InStock"] = true,
                    ["WarehouseLocation"] = "Warehouse A",
                    ["Description"] = "High-performance laptop for demonstration"
                };

                // Add to table
                await tableClient.AddEntityAsync(inventoryItem);

                _logger.LogInformation($"Demo inventory item added to ProductInventory table with RowKey: {inventoryItem.RowKey}");

                // Retrieve and count all items for demo
                var items = tableClient.QueryAsync<TableEntity>();
                var count = 0;
                await foreach (var item in items)
                {
                    count++;
                }

                var response = req.CreateResponse(HttpStatusCode.OK);
                await response.WriteStringAsync($@"
✅ Azure Table Storage  - Data Successfully Stored!

📊 Table Name: ProductInventory
📦 Item Added: Demo Laptop
🔑 Partition Key: Electronics
🔑 Row Key: {inventoryItem.RowKey}
💰 Price: $999.99
📍 Location: Warehouse A
📈 Total Items in Table: {count}

This function demonstrates storing structured data in Azure Tables.
Perfect for: Inventory management, product catalogs, customer records.
");
                return response;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in DataToTables function");
                var errorResponse = req.CreateResponse(HttpStatusCode.InternalServerError);
                await errorResponse.WriteStringAsync($"Error: {ex.Message}");
                return errorResponse;
            }
        }
    }
}