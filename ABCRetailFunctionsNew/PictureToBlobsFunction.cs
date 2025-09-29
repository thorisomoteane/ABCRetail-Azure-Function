using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Azure.Functions.Worker.Http;
using Microsoft.Extensions.Logging;
using System.Net;
using System.Text;

namespace ABCRetailFunctionsNew
{
    public class PictureToBlobsFunction
    {
        private readonly ILogger<PictureToBlobsFunction> _logger;
        private readonly string _connectionString;

        public PictureToBlobsFunction(ILogger<PictureToBlobsFunction> logger)
        {
            _logger = logger;
            _connectionString = Environment.GetEnvironmentVariable("AzureWebJobsStorage")
                ?? throw new InvalidOperationException("Storage connection string not found");
        }

        [Function("PictureToBlobs")]
        public async Task<HttpResponseData> Run(
            [HttpTrigger(AuthorizationLevel.Function, "get", "post")] HttpRequestData req)
        {
            _logger.LogInformation("PictureToBlobs function triggered - Demo for storing images in Azure Blob Storage");

            try
            {
                // Create container for product images
                var containerName = "demo-product-images";
                var blobServiceClient = new BlobServiceClient(_connectionString);
                var containerClient = blobServiceClient.GetBlobContainerClient(containerName);
                await containerClient.CreateIfNotExistsAsync(PublicAccessType.Blob);

                // Create a demo "image" (actually a text file for demo purposes)
                var demoImageName = $"demo-product-{DateTime.UtcNow:yyyyMMdd-HHmmss}.txt";
                var blobClient = containerClient.GetBlobClient(demoImageName);

                // Demo content (simulating image metadata)
                var demoContent = $@"
=================================
DEMO PRODUCT IMAGE METADATA
=================================
Filename: product-image-12345.jpg
Product: Winter Jacket Deluxe
Category: Clothing
Upload Time: {DateTime.UtcNow}
Size: 2.5 MB
Dimensions: 1920x1080
Format: JPEG
Quality: High
Photographer: ABC Retail Studio
=================================

In a real scenario, this would be an actual product image.
This demo shows how Azure Blob Storage handles:
- Product photos
- Marketing materials  
- User-generated content
- Document storage
";

                // Upload the demo content
                using var stream = new MemoryStream(Encoding.UTF8.GetBytes(demoContent));
                await blobClient.UploadAsync(stream, overwrite: true);

                // Set metadata
                var metadata = new Dictionary<string, string>
                {
                    ["category"] = "clothing",
                    ["product"] = "winter-jacket",
                    ["uploadedBy"] = "demo-function"
                };
                await blobClient.SetMetadataAsync(metadata);

                // Get blob URL
                var blobUrl = blobClient.Uri.ToString();

                _logger.LogInformation($"Demo image uploaded to blob storage: {demoImageName}");

                // Count blobs in container
                var blobs = containerClient.GetBlobsAsync();
                var blobCount = 0;
                await foreach (var blob in blobs)
                {
                    blobCount++;
                }

                var response = req.CreateResponse(HttpStatusCode.OK);
                await response.WriteStringAsync($@"
✅ Azure Blob Storage Demo - Image Successfully Uploaded!

🖼️ Container: {containerName}
📸 File Name: {demoImageName}
🔗 Blob URL: {blobUrl}
📊 Total Files in Container: {blobCount}
🏷️ Metadata Tags: Category=clothing, Product=winter-jacket

This function demonstrates storing images/files in Azure Blob Storage.
Perfect for: Product images, PDFs, videos, customer uploads.
Features: Public URLs, CDN integration, metadata tagging.
");
                return response;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in PictureToBlobs function");
                var errorResponse = req.CreateResponse(HttpStatusCode.InternalServerError);
                await errorResponse.WriteStringAsync($"Error: {ex.Message}");
                return errorResponse;
            }
        }
    }
}