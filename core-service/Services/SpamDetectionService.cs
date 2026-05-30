using System.Text.RegularExpressions;
using Microsoft.Extensions.Caching.Memory;

namespace core_service.Services
{
    public class SpamDetectionService
    {
        private readonly IMemoryCache _cache;
        private readonly ILogger<SpamDetectionService> _logger;

        public SpamDetectionService(IMemoryCache cache, ILogger<SpamDetectionService> logger)
        {
            _cache = cache;
            _logger = logger;
        }

        private static readonly string[] SpamKeywords = new[]
        {
            "mua ngay", "giảm giá sốc", "click here", "free money", "casino",
            "bet88", "188bet", "w88", "loan shark", "vay nóng", "kéo baccarat"
        };

        private static readonly Regex UrlRegex = new(
            @"https?:\/\/(www\.)?[-a-zA-Z0-9@:%._\+~#=]{1,256}\.[a-zA-Z0-9()]{1,6}\b([-a-zA-Z0-9()@:%_\+.~#?&//=]*)",
            RegexOptions.IgnoreCase | RegexOptions.Compiled);

        /// <summary>
        /// Check if content is spam (URL, keywords, etc.)
        /// </summary>
        public bool IsSpam(string text)
        {
            if (string.IsNullOrWhiteSpace(text)) return false;

            // Detect links
            if (UrlRegex.IsMatch(text))
            {
                _logger.LogInformation("Spam detected: Contains URL.");
                return true;
            }

            // Detect spam keywords
            var lowerText = text.ToLowerInvariant();
            foreach (var keyword in SpamKeywords)
            {
                if (lowerText.Contains(keyword))
                {
                    _logger.LogInformation("Spam detected: Contains keyword '{Keyword}'.", keyword);
                    return true;
                }
            }

            return false;
        }

        /// <summary>
        /// Check for duplicate content from same sender (lặp nội dung)
        /// </summary>
        public bool IsDuplicateContent(string senderId, string content)
        {
            if (string.IsNullOrWhiteSpace(content)) return false;

            var cacheKey = $"content_{senderId}_{content.GetHashCode()}";
            if (_cache.TryGetValue(cacheKey, out int count))
            {
                count++;
                _cache.Set(cacheKey, count, TimeSpan.FromHours(24));
                if (count >= 2)
                {
                    _logger.LogInformation("Duplicate content detected from {SenderId}: sent {Count} times.", senderId, count);
                    return true;
                }
            }
            else
            {
                _cache.Set(cacheKey, 1, TimeSpan.FromHours(24));
            }
            return false;
        }

        /// <summary>
        /// Track spam count per user and determine if should be blacklisted (3 lần spam trong 24h)
        /// </summary>
        public bool ShouldBlacklist(string senderId)
        {
            var cacheKey = $"spam_count_{senderId}";
            if (_cache.TryGetValue(cacheKey, out int spamCount))
            {
                spamCount++;
                _cache.Set(cacheKey, spamCount, TimeSpan.FromHours(24));

                if (spamCount >= 3)
                {
                    _logger.LogWarning("User {SenderId} blacklisted due to {Count} spam messages in 24h.", senderId, spamCount);
                    return true;
                }
            }
            else
            {
                _cache.Set(cacheKey, 1, TimeSpan.FromHours(24));
            }

            return false;
        }

        /// <summary>
        /// Rate limiting: detect if user is sending too many messages (20 per minute)
        /// </summary>
        public bool IsRateLimited(string senderId)
        {
            var cacheKey = $"rate_{senderId}";
            if (_cache.TryGetValue(cacheKey, out int messageCount))
            {
                messageCount++;
                _cache.Set(cacheKey, messageCount, TimeSpan.FromMinutes(1));

                if (messageCount > 20)
                {
                    _logger.LogWarning("Rate limit exceeded for {SenderId}: {Count} messages in 1 minute.", senderId, messageCount);
                    return true;
                }
            }
            else
            {
                _cache.Set(cacheKey, 1, TimeSpan.FromMinutes(1));
            }

            return false;
        }
    }
}
