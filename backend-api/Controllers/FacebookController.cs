using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using System.Text.Json;
using backend_api.Data;
using backend_api.Services;
using shared_models;
using Microsoft.EntityFrameworkCore;

namespace backend_api.Controllers
{
    [ApiController]
    [Route("api")]
    public class FacebookController : ControllerBase
    {
        private readonly FacebookApiService _facebookApi;
        private readonly AppDbContext _dbContext;
        private readonly ILogger<FacebookController> _logger;

        public FacebookController(FacebookApiService facebookApi, AppDbContext dbContext, ILogger<FacebookController> logger)
        {
            _facebookApi = facebookApi;
            _dbContext = dbContext;
            _logger = logger;
        }

        /// <summary>
        /// GET /api/posts — Lấy danh sách bài viết của Page
        /// </summary>
        [HttpGet("posts")]
        public async Task<IActionResult> GetPosts()
        {
            try
            {
                var result = await _facebookApi.GetPostsAsync();
                var jsonData = JsonSerializer.Deserialize<JsonElement>(result);
                return Ok(ApiResponse<JsonElement>.Ok(jsonData));
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "Failed to get posts");
                return StatusCode(502, ApiResponse<object>.Fail("FB_API_ERROR", ex.Message, 502));
            }
        }

        /// <summary>
        /// POST /api/posts — Đăng bài viết mới
        /// </summary>
        [HttpPost("posts")]
        public async Task<IActionResult> CreatePost([FromBody] CreatePostRequest request)
        {
            if (string.IsNullOrWhiteSpace(request?.Message))
                return BadRequest(ApiResponse<object>.Fail("VALIDATION_ERROR", "Message is required", 400));

            try
            {
                var result = await _facebookApi.CreatePostAsync(request.Message);
                var jsonData = JsonSerializer.Deserialize<JsonElement>(result);
                return Ok(ApiResponse<JsonElement>.Ok(jsonData));
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "Failed to create post");
                return StatusCode(502, ApiResponse<object>.Fail("FB_API_ERROR", ex.Message, 502));
            }
        }

        /// <summary>
        /// GET /api/posts/{postId}/comments — Lấy bình luận của bài viết
        /// </summary>
        [HttpGet("posts/{postId}/comments")]
        public async Task<IActionResult> GetComments(string postId)
        {
            try
            {
                var result = await _facebookApi.GetCommentsAsync(postId);
                var jsonData = JsonSerializer.Deserialize<JsonElement>(result);
                return Ok(ApiResponse<JsonElement>.Ok(jsonData));
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "Failed to get comments for post {PostId}", postId);
                return StatusCode(502, ApiResponse<object>.Fail("FB_API_ERROR", ex.Message, 502));
            }
        }

        /// <summary>
        /// POST /api/comments/{commentId}/hide — Ẩn bình luận
        /// </summary>
        [HttpPost("comments/{commentId}/hide")]
        public async Task<IActionResult> HideComment(string commentId)
        {
            try
            {
                await _facebookApi.HideCommentAsync(commentId);
                return Ok(ApiResponse<object>.Ok(new { message = "Comment hidden successfully" }));
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "Failed to hide comment {CommentId}", commentId);
                return StatusCode(502, ApiResponse<object>.Fail("FB_API_ERROR", ex.Message, 502));
            }
        }

        /// <summary>
        /// POST /api/comments/{commentId}/reply — Trả lời bình luận
        /// </summary>
        [HttpPost("comments/{commentId}/reply")]
        public async Task<IActionResult> ReplyToComment(string commentId, [FromBody] ReplyRequest request)
        {
            if (string.IsNullOrWhiteSpace(request?.Message))
                return BadRequest(ApiResponse<object>.Fail("VALIDATION_ERROR", "Message is required", 400));

            try
            {
                await _facebookApi.ReplyToCommentAsync(commentId, request.Message);
                return Ok(ApiResponse<object>.Ok(new { message = "Reply sent successfully" }));
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "Failed to reply to comment {CommentId}", commentId);
                return StatusCode(502, ApiResponse<object>.Fail("FB_API_ERROR", ex.Message, 502));
            }
        }

        /// <summary>
        /// GET /api/events — Lấy event tracking từ DB
        /// </summary>
        [HttpGet("events")]
        public async Task<IActionResult> GetEvents([FromQuery] int page = 1, [FromQuery] int pageSize = 20)
        {
            var events = await _dbContext.EventTrackings
                .OrderByDescending(e => e.UpdatedAt)
                .Skip((page - 1) * pageSize)
                .Take(pageSize)
                .ToListAsync();

            return Ok(ApiResponse<List<EventTracking>>.Ok(events));
        }

        /// <summary>
        /// GET /api/idempotency-keys — Lấy danh sách idempotency keys (debug)
        /// </summary>
        [HttpGet("idempotency-keys")]
        public async Task<IActionResult> GetIdempotencyKeys([FromQuery] int page = 1, [FromQuery] int pageSize = 20)
        {
            var keys = await _dbContext.IdempotencyKeys
                .OrderByDescending(k => k.ProcessedAt)
                .Skip((page - 1) * pageSize)
                .Take(pageSize)
                .ToListAsync();

            return Ok(ApiResponse<List<IdempotencyKey>>.Ok(keys));
        }
    }

    // Request DTOs
    public class CreatePostRequest
    {
        public string Message { get; set; } = string.Empty;
    }

    public class ReplyRequest
    {
        public string Message { get; set; } = string.Empty;
    }
}
