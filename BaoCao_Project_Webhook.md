# BÁO CÁO XÂY DỰNG HỆ THỐNG PHÂN TÁN FACEBOOK WEBHOOK & AI AUTOMATION
> **Môn học**: Kiến Trúc Phần Mềm / Phát Triển Ứng Dụng Phân Tán / Hệ Thống Chịu Tải Cao
> **Dự án**: Distributed Facebook Webhook & Automation Management System

---

## 📑 HƯỚNG DẪN DÀNH CHO SINH VIÊN (Vui lòng đọc trước khi xuất Word)
*   **Mục đích file này**: Đây là khung sườn báo cáo **chi tiết từ A-Z** chuẩn học thuật và doanh nghiệp được viết sẵn nội dung lý thuyết, phân tích hệ thống và mô phỏng logs.
*   **Cách chuyển sang file Word (.docx)**:
    1. Nhấn `Ctrl + A` để chọn toàn bộ nội dung file này, `Ctrl + C` để copy.
    2. Mở Microsoft Word trên máy tính của bạn -> Tạo trang mới -> Nhấn `Ctrl + V` để dán vào.
    3. Định dạng lại Font chữ (Inter/Arial/Times New Roman), cỡ chữ 13, giãn dòng 1.5 line theo quy định của trường.
    4. **Thực hiện các bước Demo** tương ứng với các kịch bản kiểm thử, chụp ảnh màn hình thực tế và dán trực tiếp đè vào các khung tiêu chuẩn **`[📸 ẢNH CHỤP MÀN HÌNH - XXXXX]`** được đánh dấu màu xanh bên dưới.

---

# PHẦN 1: TRANG BÌA & THỦ TỤC HÀNH CHÍNH

### [TRƯỜNG ĐẠI HỌC CỦA BẠN]
### KHOA CÔNG NGHỆ THÔNG TIN
---
<br><br><br>

# BÁO CÁO BÀI TẬP LỚN / ĐỒ ÁN MÔN HỌC
## ĐỀ TÀI: XÂY DỰNG HỆ THỐNG MICROSERVICES PHÂN TÁN PHẢN HỒI WEBHOOK FACEBOOK THỜI GIAN THỰC TÍCH HỢP TRÍ TUỆ NHÂN TẠO GEMINI AI VÀ KAFKA DLQ RESILIENCE

<br><br><br>
**Sinh viên thực hiện**: [Họ và Tên của Bạn]
**Mã số sinh viên**: [Mã Số Sinh Viên của Bạn]
**Lớp**: [Lớp học phần của Bạn]
**Giảng viên hướng dẫn**: [Họ và Tên Giảng Viên]

<br><br><br><br>
### Hà Nội, Năm 2026

---

# DANH MỤC THUẬT NGỮ & TỪ VIẾT TẮT

| Thuật ngữ / Viết tắt | Ý nghĩa đầy đủ | Vai trò trong hệ thống |
| :--- | :--- | :--- |
| **EDA** | Event-Driven Architecture | Kiến trúc phần mềm hướng sự kiện |
| **Kafka** | Apache Kafka | Hàng đợi tin nhắn phân tán chịu tải cao |
| **DLQ** | Dead Letter Queue | Hàng đợi chứa các sự kiện bị lỗi vĩnh viễn |
| **Polly** | Thư viện Resilience cho .NET | Công cụ hiện thực cơ chế Circuit Breaker |
| **Gemini AI** | Google Generative Language | Công cụ phân tích cảm xúc và ý định khách hàng |
| **Idempotency** | Tính nhất quán dữ liệu | Đảm bảo một sự kiện xử lý nhiều lần không đổi trạng thái |
| **Ngrok** | Reverse Proxy Tunnel | Công cụ ánh xạ cổng cục bộ ra Internet HTTPS |

---

# LỜI MỞ ĐẦU

Trong kỷ nguyên số hóa và thương mại điện tử bùng nổ, việc tương tác trực tiếp với khách hàng trên các nền tảng mạng xã hội lớn như Facebook là yếu tố then chốt quyết định sự thành bại của doanh nghiệp. Tuy nhiên, việc vận hành một fanpage quy mô hàng triệu lượt tương tác đặt ra một thách thức công nghệ khổng lồ: **Làm sao để hệ thống vừa phản hồi tức thời thời gian thực, vừa thông minh thấu hiểu tâm lý khách hàng, lại vừa hoạt động bền bỉ 24/7 mà không bị gián đoạn hay mất dữ liệu khi đối mặt với lỗi mạng cục bộ?**

Báo cáo này trình bày giải pháp xây dựng hệ thống **Distributed Facebook Webhook & Automation Management System** sử dụng kiến trúc Microservices phân tán trên nền tảng .NET 8.0, phối hợp với hệ thống truyền thông điệp bất đồng bộ Apache Kafka, cơ sở dữ liệu SQL Server, và mô hình ngôn ngữ lớn Google Gemini AI. Đặc biệt, hệ thống được trang bị các cơ chế kháng lỗi chuẩn Production bao gồm: Thử lại lũy thừa (Exponential Backoff), Cầu chì ngắt mạch (Circuit Breaker) và Xử lý nhất quán (Idempotency), tạo nên một giải pháp tối ưu từ thiết kế đến triển khai thực tế.

---

# CHƯƠNG 1: TỔNG QUAN VỀ HỆ THỐNG PHÂN TÁN VÀ ĐẶT VẤN ĐỀ

## 1.1 Khái niệm về Kiến trúc Hướng sự kiện (Event-Driven Architecture - EDA)
Kiến trúc hướng sự kiện là mô hình kiến trúc phần mềm trong đó các dịch vụ giao tiếp với nhau thông qua việc tạo ra, phát hiện và tiêu thụ các sự kiện (Events). Khác với mô hình Request-Response truyền thống nơi các dịch vụ gọi trực tiếp API của nhau (Synchronous), EDA cho phép các dịch vụ hoạt động hoàn toàn bất đồng bộ (Asynchronous) và phi liên kết (Decoupled). 
*   **Ưu điểm**: Tăng tính cô lập lỗi (Fault Isolation), giúp hệ thống dễ dàng mở rộng quy mô (Horizontal Scaling) và tối ưu hóa hiệu năng xử lý tác vụ chịu tải lớn.

## 1.2 Bài toán tương tác Fanpage mạng xã hội quy mô lớn
Facebook Webhook gửi dữ liệu bình luận dưới dạng các luồng yêu cầu HTTP POST liên tục. Nếu hệ thống xử lý tuần tự (gọi AI, gọi Database, rồi mới trả lời) trên một luồng HTTP duy nhất, thời gian phản hồi (Response Time) sẽ kéo dài lên tới vài giây. Điều này dẫn tới nghẽn luồng kết nối của Facebook, gây tràn bộ nhớ và sập máy chủ.
*   **Giải pháp**: Tách biệt luồng nhận sự kiện (Ingestion) ra khỏi luồng xử lý (Processing) thông qua việc sử dụng Apache Kafka làm vùng đệm dữ liệu.

## 1.3 Thách thức về độ bền bỉ (Resilience) trong hệ thống Microservices
Khi phân rã hệ thống thành nhiều dịch vụ độc lập giao tiếp qua mạng:
1.  **Lỗi mạng tạm thời (Transient Faults)**: Có thể khiến các cuộc gọi API Graph của Facebook hoặc API Gemini của Google bị mất gói tin.
2.  **Sự cố trùng lặp tin nhắn (Message Duplication)**: Do cơ chế phân phối tin nhắn của Kafka đảm bảo phân phối ít nhất một lần (At-least-once).
3.  **Lỗi vĩnh viễn (Poison Pill)**: Những thông điệp chứa nội dung lỗi nghiêm trọng có thể làm treo luồng Consumer vô hạn nếu không được phân tách vào hàng đợi lỗi (Dead Letter Queue).

---

# CHƯƠNG 2: PHÂN TÍCH VÀ THIẾT KẾ KIẾN TRÚC HỆ THỐNG

## 2.1 Sơ đồ kiến trúc tổng thể (Architecture Diagram)

Dưới đây là mô hình phân rã kiến trúc của 4 Microservices tương tác bất đồng bộ qua hệ sinh thái Kafka và SQL Server:

```mermaid
graph TD
    FB[Facebook Page / Messenger] -->|Webhook Event| Ngrok[Ngrok Public Tunnel]
    Ngrok -->|Forward Event| WebhookSvc[webhook-service :3001]
    WebhookSvc -->|Produce raw_events| KafkaRaw[Kafka Topic: raw_events]
    KafkaRaw -->|Consume raw_events| CoreSvc[core-service :3002]
    CoreSvc -->|Analyze Content| Gemini[Google Gemini AI 2.5 Flash]
    Gemini -->|Sentiment / Intent| CoreSvc
    CoreSvc -->|Rate Limit & Spam Check| SpamService[Spam Detection Service]
    CoreSvc -->|Produce reply_command| KafkaReply[Kafka Topic: reply_commands]
    KafkaReply -->|Consume reply_commands| BackendApi[backend-api :3000]
    BackendApi -->|Idempotency Check DB| SQLServer[(SQL Server DB)]
    BackendApi -->|Send Graph API Call| FB
    BackendApi -->|Call Failed| KafkaFailed[Kafka Topic: send_failed]
    KafkaFailed -->|Consume Failed Command| RetrySvc[retry-service :3003]
    RetrySvc -->|Exponential Backoff <= 5 times| KafkaRetry[Kafka Topic: send_retry]
    KafkaRetry -->|Re-consume for retry| BackendApi
    RetrySvc -->|Exceeded 5 Retries| KafkaDLQ[Kafka Topic: dead_letter]
```

## 2.2 Phân tích các Luồng xử lý dữ liệu chính (Dataflows)

### Luồng 1: Tiếp nhận sự kiện Webhook (Ingestion Flow)
*   **Tác nhân**: Facebook -> Webhook Service -> Kafka.
*   **Cơ chế**: `webhook-service` lắng nghe cổng `3001`. Ngay khi nhận được thông điệp bình luận của người dùng từ Ngrok, dịch vụ kiểm tra nhanh tính hợp lệ của gói tin, đóng gói thành đối tượng `FacebookCommentEvent` và đẩy thẳng vào Kafka Topic `raw_events`. Sau đó phản hồi HTTP `200 OK` về cho Facebook trong thời gian **dưới 10 milliseconds**.

### Luồng 2: Phân tích nghiệp vụ thông minh bằng AI (AI Semantic Processing)
*   **Tác nhân**: Kafka -> Core Service -> Gemini AI API.
*   **Cơ chế**: `core-service` tiêu thụ sự kiện từ `raw_events`. Sau đó gọi bất đồng bộ sang **Gemini 2.5 Flash API** để bóc tách ý nghĩa.
*   **Hành động**:
    *   Phát hiện **Cảm xúc Tiêu cực / Khiếu nại thông thường**: Tự động sinh nội dung xin lỗi khách hàng lịch sự bám sát ngữ cảnh nhằm làm dịu tình hình như yêu cầu bài tập (Ví dụ: *"Rất xin lỗi vì trải nghiệm chưa tốt, bên mình sẽ kiểm tra ngay và liên hệ hỗ trợ bạn ạ!"*). Chỉ gán flag `NeedsHumanReview = True` khi gặp khiếu nại cực kỳ nghiêm trọng hoặc phức tạp cần con người can thiệp trực tiếp.
    *   Phát hiện **Spam**: Nếu một tài khoản bình luận quá 3 lần liên tục trong ngày, đưa user vào Blacklist cục bộ, phát hành lệnh khóa tương tác (`block_user`) và ẩn bình luận rác (`hide_comment`).
    *   Bình luận **Tích cực / Trung tính**: Sinh nội dung phản hồi tự động bám sát ngữ cảnh và phát hành lệnh `reply_comment` vào topic `reply_commands`.

### Luồng 3: Thực thi phản hồi và Đảm bảo Idempotency
*   **Tác nhân**: Kafka -> Backend API -> SQL Server -> Facebook Graph API.
*   **Cơ chế**: `backend-api` lấy lệnh từ `reply_commands`.
*   *Đảm bảo tính nhất quán*: Thực hiện truy vấn kiểm tra mã `CommandId` duy nhất trong bảng cơ sở dữ liệu `IdempotencyKeys`. Nếu khóa chưa tồn tại -> gọi API Graph của Facebook để phản hồi khách hàng và lưu lại khóa. Nếu đã tồn tại -> bỏ qua để chặn tin nhắn rác trùng lặp.

### Luồng 4: Tự động phục hồi lỗi phân tán (Failure & Retry Pipeline)
*   **Tác nhân**: Backend API -> Kafka (`send_failed`) -> Retry Service -> Kafka (`send_retry` / `dead_letter`).
*   **Cơ chế**: Khi `backend-api` gọi Facebook thất bại, tin nhắn được cách ly sang topic `send_failed`. `retry-service` nhận tín hiệu lỗi, lập lịch chờ lũy thừa $1s \to 2s \to 4s \to 8s \to 16s$ và đẩy lại vào `send_retry` để `backend-api` thử lại. Sau 5 lần vẫn lỗi -> đưa thông điệp vào Dead Letter Queue (`dead_letter`) để ghi nhận lỗi hệ thống.

---

# CHƯƠNG 3: HIỆN THỰC HÓA CÁC MICROSERVICES VÀ CƠ CHẾ RESILIENCE

*(Dành cho sinh viên: Phần này chứa mô tả chi tiết mã nguồn cốt lõi của dự án)*

## 3.1 Dịch vụ Cổng tiếp nhận (`webhook-service`)
Sử dụng Minimal API của ASP.NET Core để đảm bảo tốc độ phản hồi tối đa:
```csharp
app.MapPost("/api/webhook", async (HttpContext context, [FromServices] IKafkaProducerService kafkaService) => {
    using var reader = new StreamReader(context.Request.Body);
    var payload = await reader.ReadToEndAsync();
    
    // Đẩy bất đồng bộ vào Kafka
    await kafkaService.ProduceAsync("raw_events", payload);
    return Results.Ok(); // Phản hồi lập tức 200 OK
});
```

## 3.2 Bộ não AI phân tích cảm xúc (`core-service`)
Tích hợp HttpClient giao tiếp Generative Language API với cấu hình an toàn:
```csharp
public async Task<AiAnalysisResult> AnalyzeContentAsync(string commentText) {
    var response = await _httpClient.PostAsJsonAsync(
        $"v1beta/models/gemini-2.5-flash:generateContent?key={_apiKey}", 
        BuildPromptPayload(commentText)
    );
    response.EnsureSuccessStatusCode();
    return ParseResponse(await response.Content.ReadAsStringAsync());
}
```

## 3.3 Cơ chế Thử lại lũy thừa (`retry-service`)
Hiện thực thuật toán tính toán độ trễ bất đồng bộ:
```csharp
int delaySeconds = (int)Math.Pow(2, retryCount - 1);
_logger.LogInformation($"Thử lại lần {retryCount}. Đang đợi {delaySeconds} giây...");
await Task.Delay(delaySeconds * 1000);
```

## 3.4 Cơ chế ngắt mạch Circuit Breaker (Polly)
Ngăn chặn hiệu ứng sụp đổ dây chuyền (Cascading Failure):
```csharp
var circuitBreakerPolicy = Policy
    .Handle<HttpRequestException>()
    .CircuitBreakerAsync(
        handledEventsAllowedBeforeBreaking: 5,
        durationOfBreak: TimeSpan.FromSeconds(30),
        onBreak: (exception, timespan) => { LogBreak(); },
        onReset: () => { LogReset(); }
    );
```

---

# CHƯƠNG 4: KẾT QUẢ THỰC NGHIỆM VÀ KỊCH BẢN DEMO BÁO CÁO

---

### 📌 BƯỚC CHUẨN BỊ 1: Khởi động Hạ tầng Docker ảo hóa
Mở terminal và khởi động các container Zookeeper, Kafka, Kafka UI để tạo hệ sinh thái lưu trữ sự kiện:
```powershell
docker-compose up -d zookeeper kafka kafka-ui
```
*   Đảm bảo cổng `8085` và `9092` đã hoạt động bình thường.
*   Mở trình duyệt truy cập: `http://localhost:8085`.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - GIAO DIỆN KAFKA UI BAN ĐẦU KHI CHƯA CHẠY SERVICE]
(Gợi ý: Ảnh chụp màn hình trang chủ Kafka UI xanh tốt, hiển thị 5 topic: raw_events, reply_commands, send_retry, send_failed, dead_letter)
```

---

### 📌 BƯỚC CHUẨN BỊ 2: Tạo cổng mạng công khai bằng Ngrok
Chạy lệnh tạo Tunnel kết nối HTTPS:
```powershell
ngrok http 3001
```

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - CỬA SỔ TERMINAL CHẠY NGROK ĐANG HOẠT ĐỘNG]
(Gợi ý: Ảnh cửa sổ dòng lệnh Ngrok, chứa URL có dạng https://xxx.ngrok-free.app)
```

---

### 📌 BƯỚC CHUẨN BỊ 3: Khởi chạy đồng thời 4 Microservices .NET
Chạy 4 cửa sổ terminal tương ứng với 4 thư mục của dự án và chạy lệnh: `dotnet run`.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - XẾP 4 TERMINAL MICROSERVICES ĐANG CHẠY CẠNH NHAU]
(Gợi ý: Chụp ảnh màn hình máy tính của bạn xếp 4 cửa sổ Terminal của 4 service đang lắng nghe bình thường)
```

---

## 🧪 KỊCH BẢN DEMO 1: Tự động phản hồi bình luận hỏi thông tin (Auto-Reply)
*   **Hành động**: Bạn mở trang Fanpage Facebook của mình, tìm đến một bài viết bất kỳ và gõ bình luận:
    > *"Sản phẩm này còn hàng không shop ơi, tư vấn em giá với?"*

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - BÌNH LUẬN TRÊN FACEBOOK CỦA BẠN]
(Gợi ý: Chụp bình luận của bạn trên bài viết Facebook)
```

*   **Log ghi nhận tại `core-service` và `backend-api`**:
    *   Hệ thống bóc tách thành công ý định hỏi giá và sinh bình luận trả lời tương ứng.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - LOG CỦA CORE-SERVICE HOẶC BACKEND-API XỬ LÝ TRẢ LỜI]
(Gợi ý: Chụp dòng log báo "Phân tích AI thành công" hoặc "Gửi phản hồi Facebook thành công")
```

*   **Kết quả trên Facebook**: Bình luận của Page trả lời tự động xuất hiện.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - PAGE ĐÃ TỰ ĐỘNG BÌNH LUẬN TRẢ LỜI DƯỚI BÀI VIẾT]
(Gợi ý: Chụp hình ảnh thực tế Page đã comment trả lời tự động câu hỏi của bạn trên Facebook)
```

---

## 🧪 KỊCH BẢN DEMO 2: Bình luận Tiêu cực / Khiếu nại - Tự động Phản hồi Xin lỗi (Auto Apology)
*   **Hành động**: Bạn gõ bình luận chê bai hoặc khiếu nại lên Fanpage:
    > *"Giao hàng siêu chậm, sản phẩm bị móp hộp nữa. Mình chờ quá lâu rồi!"*

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - BÌNH LUẬN TIÊU CỰC CỦA KHÁCH HÀNG TRÊN FACEBOOK]
```

*   **Hiện tượng log hệ thống**:
    *   AI bóc tách cảm xúc thành **Negative** và tự động sinh câu trả lời xin lỗi lịch sự bám sát ngữ cảnh.
    *   `core-service` phát lệnh `reply_comment` chứa lời xin lỗi gửi vào Kafka topic `reply_commands`.
    *   `backend-api` tiêu thụ lệnh và gọi API Graph để trả lời khách hàng.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - LOG CỦA CORE-SERVICE PHÁT HIỆN SENTIMENT NEGATIVE VÀ SINH CÂU TRẢ LỜI XIN LỖI]
(Gợi ý: Chụp dòng log in ra trên terminal báo: "AI Analysis: Intent=complaint, Sentiment=negative, ReplyMessage=Rất xin lỗi vì trải nghiệm chưa tốt...")
```

*   **Kết quả trên Facebook**: Bình luận xin lỗi lịch sự của Page tự động hiển thị để xoa dịu khách hàng.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - PAGE PHẢN HỒI XIN LỖI KHÁCH HÀNG THỰC TẾ TRÊN FACEBOOK]
```

---

## 🧪 KỊCH BẢN DEMO 3: Phát hiện Spam (Blacklist & Block)
*   **Hành động**: Bạn dùng tài khoản cá nhân bình luận liên tiếp **3 đến 4 bình luận liên tục** thật nhanh trong vòng 10 giây.
*   **Hiện tượng log hệ thống**:
    *   Hệ thống ghi nhận dấu hiệu spam, đưa user vào Blacklist.
    *   Phát lệnh khóa và ẩn bình luận rác tự động.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - LOG TERMINAL BÁO USER BLACKLISTED VÀ ẨN BÌNH LUẬN]
(Gợi ý: Log của SpamDetectionService hoặc CoreEventConsumerService báo ẩn bình luận)
```

---

## 🧪 KỊCH BẢN DEMO 4: Cơ chế Chịu lỗi Retry & Dead Letter Queue (DLQ)
*(Kịch bản đắt giá chứng minh tính chịu lỗi cực cao của đồ án)*

*   **Hành động mô phỏng lỗi**:
    1. Bạn mở file `backend-api/appsettings.json` ra.
    2. Sửa sai tạm thời **1 ký tự** trong chuỗi `PageAccessToken` để làm lỗi Token -> Lưu file.
    3. Quay lại Facebook viết bình luận tích cực bất kỳ: *"Tư vấn giúp em"*
*   **Hiện tượng hệ thống**:
    *   `backend-api` gọi Facebook API lỗi -> gửi tin sang topic `send_failed`.
    *   `retry-service` bắt đầu thực hiện đếm ngược thử lại lũy thừa 5 lần.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - LOG CỦA RETRY-SERVICE ĐANG ĐẾM NGƯỢC THỬ LẠI LẦN 1 -> LẦN 5]
(Gợi ý: Cửa sổ terminal của retry-service báo log "Thử lại lần 1", "Thử lại lần 2"...)
```

*   **Chuyển vùng lỗi sang Dead Letter Queue (DLQ)**:
    *   Sau 5 lần thử lại thất bại, `retry-service` đẩy thông điệp lỗi sang topic `dead_letter`.
    *   Số lượng tin nhắn trong topic `dead_letter` tăng lên **1** trên bảng điều khiển Kafka UI.

**DÁN 📸 ẢNH CHỤP MÀN HÌNH TẠI ĐÂY:**
```text
[📸 ẢNH CHỤP MÀN HÌNH - KAFKA UI HIỂN THỊ TOPIC DEAD_LETTER TĂNG MESSAGES LÊN 1]
(Gợi ý: Chụp giao diện trang chủ Kafka UI có cột "Number of messages" của topic dead_letter hiển thị giá trị là 1)
```

*(Lưu ý sau khi demo xong: Nhớ sửa lại mã Token chuẩn vào file appsettings.json và lưu lại để hệ thống hoạt động bình thường!)*

---

# KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN

## Kết luận
Đồ án đã hiện thực hóa thành công một hệ thống quản lý tương tác mạng xã hội Facebook phân tán có độ chịu tải cao và tính sẵn sàng vượt trội. Bằng cách áp dụng **kiến trúc hướng sự kiện (EDA)** kết hợp **Apache Kafka**, hệ thống đã giải quyết triệt để bài toán nghẽn luồng kết nối do tác vụ nặng. Các giải pháp chịu lỗi chuyên sâu như **Exponential Backoff**, **Circuit Breaker** và **Idempotent Consumer** đã chứng minh tính hiệu quả vượt trội trong việc bảo toàn tính toàn vẹn của dữ liệu và duy trì sự ổn định tuyệt đối của dịch vụ khi có biến động về mạng lưới bên thứ ba.

## Hướng phát triển tương lai
1.  **Học máy tối ưu hơn (RAG - Retrieval-Augmented Generation)**: Tích hợp cơ sở dữ liệu Vector Database chứa thông tin chi tiết sản phẩm của Shop để AI có thể tự động tra cứu tồn kho, thông số sản phẩm và đưa ra câu trả lời chính xác 100% thay vì câu trả lời chung chung.
2.  **Dashboard Giám sát Đồ họa (Grafana)**: Xây dựng hệ thống bảng biểu trực quan hóa lượng tin nhắn xử lý thành công, tỷ lệ tin nhắn lỗi, lượng người dùng bị blacklist thời gian thực thông qua Prometheus và Grafana.
3.  **Tích hợp Đa kênh (Omnichannel)**: Mở rộng lớp Webhook Gateway để hỗ trợ thêm các nền tảng chat phổ biến khác như Zalo, Instagram và TikTok Shop trên cùng một cấu trúc Kafka Topic nội bộ.
