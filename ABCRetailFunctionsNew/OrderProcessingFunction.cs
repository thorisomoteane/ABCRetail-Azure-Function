using Azure;
using Azure.Data.Tables;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using System.Text.Json;

namespace ABCRetailFunctionsNew
{
    public class OrderProcessingFunction
    {
        private readonly ILogger<OrderProcessingFunction> _logger;
        private readonly string _connectionString;

        public OrderProcessingFunction(ILogger<OrderProcessingFunction> logger)
        {
            _logger = logger;
            _connectionString = Environment.GetEnvironmentVariable("AzureWebJobsStorage")
                ?? throw new InvalidOperationException("Storage connection string not found");
        }

        [Function("ProcessOrderTransaction")]
        public async Task Run([QueueTrigger("order-transactions")] string message)
        {
            _logger.LogInformation($"C# Queue trigger function processed: {message}");

            try
            {
                // Add a small delay to ensure table write is complete
                await Task.Delay(2000);

                // Parse the message with flexible options
                var options = new JsonSerializerOptions
                {
                    PropertyNameCaseInsensitive = true,
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase
                };

                TransactionMessage? transaction = null;
                try
                {
                    transaction = JsonSerializer.Deserialize<TransactionMessage>(message, options);
                }
                catch
                {
                    // Try without options if first attempt fails
                    transaction = JsonSerializer.Deserialize<TransactionMessage>(message);
                }

                if (transaction == null || string.IsNullOrEmpty(transaction.OrderId))
                {
                    _logger.LogError($"Invalid message format: {message}");
                    return;
                }

                _logger.LogInformation($"Processing order: {transaction.OrderId}, Action: {transaction.Action}");

                // Try both table names in case of casing issues
                string tableName = "Orders";
                var tableClient = new TableClient(_connectionString, tableName);

                // Ensure table exists
                await tableClient.CreateIfNotExistsAsync();

                // Retry logic for finding the order
                int retryCount = 0;
                const int maxRetries = 3;
                bool orderProcessed = false;

                while (retryCount < maxRetries && !orderProcessed)
                {
                    try
                    {
                        // Try to get the order entity
                        var response = await tableClient.GetEntityAsync<TableEntity>("Orders", transaction.OrderId);
                        var orderEntity = response.Value;

                        if (orderEntity != null)
                        {
                            _logger.LogInformation($"Found order {transaction.OrderId}, updating status to Completed");

                            // Update the status field
                            orderEntity["Status"] = "Completed";

                            // Save the update
                            await tableClient.UpdateEntityAsync(orderEntity, ETag.All, TableUpdateMode.Replace);

                            _logger.LogInformation($"Successfully updated order {transaction.OrderId} to Completed status");
                            orderProcessed = true;
                        }
                    }
                    catch (RequestFailedException ex) when (ex.Status == 404)
                    {
                        retryCount++;
                        if (retryCount < maxRetries)
                        {
                            _logger.LogWarning($"Order {transaction.OrderId} not found (attempt {retryCount}/{maxRetries}). Retrying in 3 seconds...");
                            await Task.Delay(3000);
                        }
                        else
                        {
                            _logger.LogError($"Order {transaction.OrderId} not found after {maxRetries} attempts. Message will not be retried.");
                            return; // Don't throw, just return so message isn't retried
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, $"Error updating order {transaction.OrderId}");
                        throw; // This will cause retry
                    }
                }
            }
            catch (JsonException jsonEx)
            {
                _logger.LogError(jsonEx, $"Failed to parse JSON message: {message}");
                return; // Don't retry bad JSON
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"Unexpected error processing message");
                throw; // This will cause the message to be retried
            }
        }
    }

    public class TransactionMessage
    {
        public string OrderId { get; set; } = string.Empty;
        public string Action { get; set; } = string.Empty;
        public DateTime Timestamp { get; set; }
    }
}