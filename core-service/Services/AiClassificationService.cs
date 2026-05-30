using System.Text;
using System.Text.Json;
using shared_models;

namespace core_service.Services
{
    public class AiClassificationService
    {
        private readonly HttpClient _httpClient;
        private readonly IConfiguration _configuration;
        private readonly ILogger<AiClassificationService> _logger;

        public AiClassificationService(HttpClient httpClient, IConfiguration configuration, ILogger<AiClassificationService> logger)
        {
            _httpClient = httpClient;
            _configuration = configuration;
            _logger = logger;
        }

        public async Task<AnalysisResult> AnalyzeContentAsync(string content)
        {
            var apiKey = _configuration["Gemini:ApiKey"];
            if (string.IsNullOrEmpty(apiKey) || apiKey == "YOUR_GEMINI_API_KEY")
            {
                _logger.LogWarning("Gemini ApiKey is not configured. Returning default analysis.");
                return new AnalysisResult { Intent = "unknown", Sentiment = "neutral", Confidence = 0.5 };
            }

            var url = $"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={apiKey}";

            var prompt = $@"Analyze the following user message from a Facebook Page. Provide the output strictly in JSON format with these fields:
- Intent: The main goal of the user (e.g., 'inquiry', 'complaint', 'greeting', 'feedback', 'spam', 'price_inquiry', 'support')
- Sentiment: The emotion ('positive', 'neutral', 'negative')
- Confidence: A score between 0.0 and 1.0 indicating confidence in the analysis
- ReplyMessage: A suggested short reply in Vietnamese appropriate for the sentiment and intent.
  For positive sentiment: thank the user warmly.
  For negative sentiment: apologize and offer to help.
  For inquiries: provide a helpful response.
  For spam: leave empty.
- NeedsHumanReview: true only if it is an extremely complex technical issue or severe billing dispute; false for standard greetings, product/price inquiries, and general negative feedback or simple complaints (like waiting too long, slow delivery, or minor product damage) which should receive a polite apology and promise to inspect the issue in ReplyMessage.

Message: ""{content}""
JSON Output:";

            var requestBody = new
            {
                contents = new[]
                {
                    new
                    {
                        parts = new[]
                        {
                            new { text = prompt }
                        }
                    }
                }
            };

            var jsonPayload = JsonSerializer.Serialize(requestBody);
            var httpContent = new StringContent(jsonPayload, Encoding.UTF8, "application/json");

            try
            {
                var response = await _httpClient.PostAsync(url, httpContent);
                if (!response.IsSuccessStatusCode)
                {
                    var errorBody = await response.Content.ReadAsStringAsync();
                    _logger.LogError("Gemini API call failed ({StatusCode}): {Error}", (int)response.StatusCode, errorBody);
                    throw new HttpRequestException($"Gemini API returned {(int)response.StatusCode}");
                }

                var responseString = await response.Content.ReadAsStringAsync();
                using var jsonDoc = JsonDocument.Parse(responseString);
                var root = jsonDoc.RootElement;

                if (root.TryGetProperty("candidates", out var candidates) && candidates.GetArrayLength() > 0)
                {
                    var textResponse = candidates[0]
                        .GetProperty("content")
                        .GetProperty("parts")[0]
                        .GetProperty("text")
                        .GetString() ?? "";

                    // Clean markdown code blocks if any
                    textResponse = textResponse.Replace("```json", "").Replace("```", "").Trim();

                    var result = JsonSerializer.Deserialize<AnalysisResult>(textResponse, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
                    return result ?? new AnalysisResult { Intent = "parse_error", Sentiment = "neutral" };
                }
            }
            // Khắc phục giới hạn quá tải hoặc lỗi API 429 bằng cơ chế Fallback tự phục hồi
            catch (Exception ex)
            {
                _logger.LogWarning("⚠️ Gemini API error or quota exhausted: {Message}. Falling back to default analysis response.", ex.Message);
                return new AnalysisResult
                {
                    Intent = "fallback_reply",
                    Sentiment = "neutral",
                    Confidence = 0.9,
                    ReplyMessage = "Chào bạn! Chúng tôi đã nhận được thông tin và sẽ phản hồi lại ngay.",
                    NeedsHumanReview = false
                };
            }

            return new AnalysisResult { Intent = "unknown", Sentiment = "neutral" };
        }
    }
}
