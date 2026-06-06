using System.Text;
using System.Text.Json;

namespace backend_api.Services
{
    public class FacebookApiService
    {
        private readonly HttpClient _httpClient;
        private readonly IConfiguration _configuration;
        private readonly ILogger<FacebookApiService> _logger;

        public FacebookApiService(HttpClient httpClient, IConfiguration configuration, ILogger<FacebookApiService> logger)
        {
            _httpClient = httpClient;
            _configuration = configuration;
            _logger = logger;
        }

        private string GetPageAccessToken()
        {
            var token = _configuration["Facebook:PageAccessToken"];
            if (string.IsNullOrEmpty(token))
                throw new InvalidOperationException("PageAccessToken is not configured.");
            return token;
        }

        /// <summary>
        /// Gửi tin nhắn qua Messenger
        /// </summary>
        public async Task SendMessageAsync(string recipientId, string messageText)
        {
            var token = GetPageAccessToken();
            var url = $"https://graph.facebook.com/v25.0/me/messages?access_token={token}";

            var payload = new
            {
                recipient = new { id = recipientId },
                message = new { text = messageText }
            };

            _logger.LogInformation("Sending message to {RecipientId}: \"{Message}\"", recipientId, messageText);
            var response = await PostJsonAsync(url, payload);

            if (!response.IsSuccessStatusCode)
            {
                var error = await response.Content.ReadAsStringAsync();
                _logger.LogError("Failed to send message to {RecipientId}: {StatusCode} {Error}", recipientId, (int)response.StatusCode, error);
                throw new HttpRequestException($"Facebook API error: {(int)response.StatusCode} - {error}");
            }

            _logger.LogInformation("Message sent successfully to {RecipientId}", recipientId);
        }

        /// <summary>
        /// Ẩn bình luận spam
        /// </summary>
        public async Task HideCommentAsync(string commentId)
        {
            var token = GetPageAccessToken();
            var url = $"https://graph.facebook.com/v25.0/{commentId}?access_token={token}";

            var payload = new { is_hidden = true };

            _logger.LogInformation("Hiding comment {CommentId}", commentId);
            var response = await PostJsonAsync(url, payload);

            if (!response.IsSuccessStatusCode)
            {
                var error = await response.Content.ReadAsStringAsync();
                _logger.LogError("Failed to hide comment {CommentId}: {StatusCode} {Error}", commentId, (int)response.StatusCode, error);
                throw new HttpRequestException($"Facebook API error: {(int)response.StatusCode} - {error}");
            }

            _logger.LogInformation("Comment {CommentId} hidden successfully", commentId);
        }

        /// <summary>
        /// Trả lời bình luận
        /// </summary>
        public async Task ReplyToCommentAsync(string commentId, string messageText)
        {
            var token = GetPageAccessToken();
            var url = $"https://graph.facebook.com/v25.0/{commentId}/comments?access_token={token}";

            var payload = new { message = messageText };

            _logger.LogInformation("Replying to comment {CommentId}: \"{Message}\"", commentId, messageText);
            var response = await PostJsonAsync(url, payload);

            if (!response.IsSuccessStatusCode)
            {
                var error = await response.Content.ReadAsStringAsync();
                _logger.LogError("Failed to reply to comment {CommentId}: {StatusCode} {Error}", commentId, (int)response.StatusCode, error);
                throw new HttpRequestException($"Facebook API error: {(int)response.StatusCode} - {error}");
            }

            _logger.LogInformation("Replied to comment {CommentId} successfully", commentId);
        }

        /// <summary>
        /// Lấy danh sách bài viết của Page
        /// </summary>
        public async Task<string> GetPostsAsync()
        {
            var token = GetPageAccessToken();
            var url = $"https://graph.facebook.com/v25.0/me/feed?fields=id,message,created_time,from,type&access_token={token}";

            _logger.LogInformation("Fetching posts from Facebook Page");
            var response = await _httpClient.GetAsync(url);

            if (!response.IsSuccessStatusCode)
            {
                var error = await response.Content.ReadAsStringAsync();
                _logger.LogError("Failed to get posts: {StatusCode} {Error}", (int)response.StatusCode, error);
                throw new HttpRequestException($"Facebook API error: {(int)response.StatusCode} - {error}");
            }

            return await response.Content.ReadAsStringAsync();
        }

        /// <summary>
        /// Đăng bài viết mới
        /// </summary>
        public async Task<string> CreatePostAsync(string message)
        {
            var token = GetPageAccessToken();
            var url = $"https://graph.facebook.com/v25.0/me/feed?access_token={token}";

            var payload = new { message };

            _logger.LogInformation("Creating post: \"{Message}\"", message);
            var response = await PostJsonAsync(url, payload);

            if (!response.IsSuccessStatusCode)
            {
                var error = await response.Content.ReadAsStringAsync();
                _logger.LogError("Failed to create post: {StatusCode} {Error}", (int)response.StatusCode, error);
                throw new HttpRequestException($"Facebook API error: {(int)response.StatusCode} - {error}");
            }

            var result = await response.Content.ReadAsStringAsync();
            _logger.LogInformation("Post created successfully: {Result}", result);
            return result;
        }

        /// <summary>
        /// Lấy bình luận của bài viết
        /// </summary>
        public async Task<string> GetCommentsAsync(string postId)
        {
            var token = GetPageAccessToken();
            var url = $"https://graph.facebook.com/v25.0/{postId}/comments?fields=id,message,from,created_time&access_token={token}";

            _logger.LogInformation("Fetching comments for post {PostId}", postId);
            var response = await _httpClient.GetAsync(url);

            if (!response.IsSuccessStatusCode)
            {
                var error = await response.Content.ReadAsStringAsync();
                _logger.LogError("Failed to get comments for {PostId}: {StatusCode} {Error}", postId, (int)response.StatusCode, error);
                throw new HttpRequestException($"Facebook API error: {(int)response.StatusCode} - {error}");
            }

            return await response.Content.ReadAsStringAsync();
        }

        private async Task<HttpResponseMessage> PostJsonAsync(string url, object payload)
        {
            var jsonPayload = JsonSerializer.Serialize(payload);
            var content = new StringContent(jsonPayload, Encoding.UTF8, "application/json");
            return await _httpClient.PostAsync(url, content);
        }
    }
}
