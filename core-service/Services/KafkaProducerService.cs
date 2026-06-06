using Confluent.Kafka;
using System.Text.Json;

namespace core_service.Services
{
    public class KafkaProducerService
    {
        private readonly IProducer<string, string> _producer;
        private readonly ILogger<KafkaProducerService> _logger;

        public KafkaProducerService(IConfiguration configuration, ILogger<KafkaProducerService> logger)
        {
            _logger = logger;
            var bootstrapServers = configuration["Kafka:BootstrapServers"] ?? "localhost:9092";

            var config = new ProducerConfig
            {
                BootstrapServers = bootstrapServers,
                Acks = Acks.All,
                EnableIdempotence = true
            };

            _producer = new ProducerBuilder<string, string>(config).Build();
        }

        public async Task PublishAsync<T>(string topic, T message, string? key = null)
        {
            try
            {
                var jsonMessage = JsonSerializer.Serialize(message);
                var kafkaMessage = new Message<string, string>
                {
                    Key = key ?? Guid.NewGuid().ToString(),
                    Value = jsonMessage
                };

                var result = await _producer.ProduceAsync(topic, kafkaMessage);
                _logger.LogInformation("Published to '{Topic}' [{Partition}] @ offset {Offset}",
                    topic, result.Partition.Value, result.Offset.Value);
            }
            catch (ProduceException<string, string> e)
            {
                _logger.LogError("Publish failed to '{Topic}': {Error}", topic, e.Error.Reason);
                throw;
            }
        }
    }
}
