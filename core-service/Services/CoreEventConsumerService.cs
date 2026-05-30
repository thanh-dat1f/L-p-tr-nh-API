using Confluent.Kafka;
using Microsoft.Extensions.Caching.Memory;
using System.Text.Json;
using shared_models;

namespace core_service.Services
{
    /// <summary>
    /// Background service that consumes raw_events from Kafka,
    /// processes them through spam detection + AI classification + automation rules,
    /// and publishes CommandEvents to reply_commands topic.
    /// </summary>
    public class CoreEventConsumerService : BackgroundService
    {
        private readonly IConfiguration _configuration;
        private readonly ILogger<CoreEventConsumerService> _logger;
        private readonly IServiceProvider _serviceProvider;
        private readonly IMemoryCache _dedupCache;

        public CoreEventConsumerService(
            IConfiguration configuration,
            ILogger<CoreEventConsumerService> logger,
            IServiceProvider serviceProvider,
            IMemoryCache dedupCache)
        {
            _configuration = configuration;
            _logger = logger;
            _serviceProvider = serviceProvider;
            _dedupCache = dedupCache;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await Task.Yield();
            var bootstrapServers = _configuration["Kafka:BootstrapServers"] ?? "localhost:9092";
            var groupId = _configuration["Kafka:GroupId"] ?? "core-event-consumer";

            var config = new ConsumerConfig
            {
                BootstrapServers = bootstrapServers,
                GroupId = groupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false // Manual commit after successful processing
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
            consumer.Subscribe("raw_events");

            _logger.LogInformation("CoreEventConsumerService started. Listening to topic 'raw_events'...");

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var consumeResult = consumer.Consume(stoppingToken);
                        if (consumeResult?.Message == null) continue;

                        var messageValue = consumeResult.Message.Value;
                        _logger.LogInformation("Consumed message from raw_events: {Message}", messageValue);

                        var normalizedEvent = JsonSerializer.Deserialize<NormalizedEvent>(
                            messageValue, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

                        if (normalizedEvent != null)
                        {
                            // Event dedup (idempotent consumer)
                            var dedupKey = $"processed_{normalizedEvent.EventId}";
                            if (_dedupCache.TryGetValue(dedupKey, out _))
                            {
                                _logger.LogInformation("Duplicate event {EventId} detected, skipping.", normalizedEvent.EventId);
                                consumer.Commit(consumeResult);
                                continue;
                            }

                            using var scope = _serviceProvider.CreateScope();
                            var spamService = scope.ServiceProvider.GetRequiredService<SpamDetectionService>();
                            var aiService = scope.ServiceProvider.GetRequiredService<AiClassificationService>();
                            var kafkaProducer = scope.ServiceProvider.GetRequiredService<KafkaProducerService>();

                            await ProcessEventAsync(normalizedEvent, spamService, aiService, kafkaProducer);

                            // Mark as processed for dedup
                            _dedupCache.Set(dedupKey, true, TimeSpan.FromHours(24));
                        }

                        consumer.Commit(consumeResult);
                    }
                    catch (ConsumeException e)
                    {
                        _logger.LogError("Consume error: {Error}", e.Error.Reason);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Unexpected error processing message.");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("CoreEventConsumerService is stopping.");
            }
            finally
            {
                consumer.Close();
            }
        }

        private async Task ProcessEventAsync(
            NormalizedEvent evt,
            SpamDetectionService spam,
            AiClassificationService ai,
            KafkaProducerService kafkaProducer)
        {
            _logger.LogInformation("Processing event {EventId} (type: {EventType})", evt.EventId, evt.EventType);

            // Only process messages and comments through the full pipeline
            if (evt.EventType != "message" && evt.EventType != "comment")
            {
                _logger.LogInformation("Event type '{EventType}' does not require AI processing, skipping.", evt.EventType);
                return;
            }

            // 1. Rate Limiting
            if (spam.IsRateLimited(evt.SenderId))
            {
                _logger.LogWarning("Event {EventId} from {SenderId} is rate-limited → pending_review", evt.EventId, evt.SenderId);
                // Don't call AI, don't auto-reply, just log
                return;
            }

            // 2. Blacklist check
            if (spam.ShouldBlacklist(evt.SenderId))
            {
                _logger.LogWarning("User {SenderId} is blacklisted → publishing block command", evt.SenderId);
                var blockCmd = new CommandEvent
                {
                    EventId = evt.EventId,
                    PageId = evt.PageId,
                    SenderId = evt.SenderId,
                    Action = "block_user",
                    TargetId = evt.SenderId,
                    Intent = "spam",
                    Sentiment = "negative"
                };
                await kafkaProducer.PublishAsync("reply_commands", blockCmd, evt.SenderId);
                return;
            }

            // 3. Spam Detection
            if (spam.IsSpam(evt.Content) || spam.IsDuplicateContent(evt.SenderId, evt.Content))
            {
                if (evt.EventType == "comment")
                {
                    _logger.LogInformation("Spam comment {EventId} detected → publishing hide command", evt.EventId);
                    var hideCmd = new CommandEvent
                    {
                        EventId = evt.EventId,
                        PageId = evt.PageId,
                        SenderId = evt.SenderId,
                        Action = "hide_comment",
                        TargetId = evt.EventId, // commentId
                        Intent = "spam",
                        Sentiment = "negative"
                    };
                    await kafkaProducer.PublishAsync("reply_commands", hideCmd, evt.EventId);
                }
                // For messages, just log and don't reply
                _logger.LogInformation("Spam detected for event {EventId}, no auto-reply.", evt.EventId);
                return;
            }

            // 4. AI Classification
            try
            {
                var analysis = await ai.AnalyzeContentAsync(evt.Content);
                _logger.LogInformation(
                    "AI Analysis for {EventId}: Intent={Intent}, Sentiment={Sentiment}, Confidence={Confidence}, NeedsHumanReview={NeedsHumanReview}",
                    evt.EventId, analysis.Intent, analysis.Sentiment, analysis.Confidence, analysis.NeedsHumanReview);

                // 5. Automation Rules - publish CommandEvent to reply_commands
                if (analysis.NeedsHumanReview)
                {
                    _logger.LogInformation("Event {EventId} needs human review, skipping auto-reply.", evt.EventId);
                    return;
                }

                if (!string.IsNullOrEmpty(analysis.ReplyMessage))
                {
                    string action;
                    string targetId;

                    if (evt.EventType == "message")
                    {
                        action = "reply_message";
                        targetId = evt.SenderId; // recipientId
                    }
                    else // comment
                    {
                        action = "reply_comment";
                        targetId = evt.EventId; // commentId
                    }

                    var replyCmd = new CommandEvent
                    {
                        EventId = evt.EventId,
                        PageId = evt.PageId,
                        SenderId = evt.SenderId,
                        Action = action,
                        TargetId = targetId,
                        Payload = analysis.ReplyMessage,
                        Intent = analysis.Intent,
                        Sentiment = analysis.Sentiment,
                        Confidence = analysis.Confidence,
                        NeedsHumanReview = analysis.NeedsHumanReview
                    };

                    await kafkaProducer.PublishAsync("reply_commands", replyCmd, replyCmd.CommandId);
                    _logger.LogInformation("Published reply command {CommandId} to 'reply_commands'", replyCmd.CommandId);
                }
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "AI API call failed for event {EventId}. Circuit breaker may be open.", evt.EventId);
                // Don't auto-reply if AI fails, just log
            }
        }
    }
}
