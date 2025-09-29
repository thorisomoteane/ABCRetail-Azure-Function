using Azure.Storage.Queues;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.Extensions.Logging;

namespace ABCRetailFunctionsNew
{
    public class PoisonQueueProcessor
    {
        private readonly ILogger<PoisonQueueProcessor> _logger;
        private readonly string _connectionString;

        public PoisonQueueProcessor(ILogger<PoisonQueueProcessor> logger)
        {
            _logger = logger;
            _connectionString = Environment.GetEnvironmentVariable("AzureWebJobsStorage")
                ?? throw new InvalidOperationException("Storage connection string not found");
        }

        // Runs every 5 minutes
        [Function("ReprocessPoisonQueueTimer")]
        public async Task RunTimer([TimerTrigger("0 */5 * * * *")] TimerInfo timerInfo)
        {
            _logger.LogInformation($"Timer triggered at: {DateTime.Now}");
            await ReprocessPoisonMessages();
        }

        // Manual HTTP trigger for immediate processing
        [Function("ReprocessPoisonQueueHttp")]
        public async Task<HttpResponseData> RunHttp(
            [HttpTrigger(AuthorizationLevel.Function, "get", "post")] HttpRequestData req)
        {
            _logger.LogInformation("HTTP trigger - Reprocessing poison queue");

            var count = await ReprocessPoisonMessages();

            var response = req.CreateResponse(System.Net.HttpStatusCode.OK);
            await response.WriteStringAsync($"Successfully reprocessed {count} messages from poison queue");
            return response;
        }

        private async Task<int> ReprocessPoisonMessages()
        {
            try
            {
                var queueClient = new QueueClient(_connectionString, "order-transactions");
                var poisonQueueClient = new QueueClient(_connectionString, "order-transactions-poison");

                // Create queues if they don't exist
                await queueClient.CreateIfNotExistsAsync();
                await poisonQueueClient.CreateIfNotExistsAsync();

                // Get messages from poison queue
                var poisonMessages = await poisonQueueClient.ReceiveMessagesAsync(maxMessages: 32, visibilityTimeout: TimeSpan.FromSeconds(30));

                if (poisonMessages.Value == null || poisonMessages.Value.Length == 0)
                {
                    _logger.LogInformation("No messages found in poison queue");
                    return 0;
                }

                _logger.LogInformation($"Found {poisonMessages.Value.Length} messages in poison queue");

                int processedCount = 0;
                foreach (var poisonMessage in poisonMessages.Value)
                {
                    try
                    {
                        // Send message back to main queue
                        await queueClient.SendMessageAsync(poisonMessage.MessageText);

                        // Delete from poison queue after successful send
                        await poisonQueueClient.DeleteMessageAsync(poisonMessage.MessageId, poisonMessage.PopReceipt);

                        processedCount++;
                        _logger.LogInformation($"Message {processedCount} moved from poison to main queue");
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, $"Failed to reprocess message: {poisonMessage.MessageText}");
                    }
                }

                _logger.LogInformation($"Successfully reprocessed {processedCount} messages");
                return processedCount;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in ReprocessPoisonMessages");
                return 0;
            }
        }
    }
}