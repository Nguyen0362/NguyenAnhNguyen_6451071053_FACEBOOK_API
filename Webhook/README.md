# Hướng dẫn & Tài liệu Kiến trúc: Xử lý Thời gian thực với Webhook và Kafka

Dự án này triển khai một hệ thống tiếp nhận, chuẩn hóa và xử lý tự động các bình luận và tin nhắn từ Facebook Fanpage theo thời gian thực sử dụng **Event-Driven Architecture (Node.js, Express, Kafka, Gemini AI)**.

---

## 1. Sơ đồ Kiến trúc Hệ thống (System Architecture)

Dưới đây là luồng đi của dữ liệu từ khi Facebook gửi Webhook cho tới khi hệ thống đưa ra phản hồi:

```mermaid
sequenceDiagram
    autonumber
    actor User as Khách hàng (FB)
    participant FB as Facebook App
    participant WebhookSvc as webhook-service (Port 3001)
    participant Kafka as Kafka Cluster
    participant CoreSvc as core-service (Port 3002)
    participant Gemini as Gemini AI API
    participant BackendAPI as backend-api (Bài trước)

    User->>FB: Gửi tin nhắn / bình luận
    FB->>WebhookSvc: HTTP POST /webhook (kèm chữ ký)
    Note over WebhookSvc: Xác thực chữ ký HMAC-SHA256<br/>Chuẩn hóa Payload thành Schema nội bộ
    WebhookSvc-->>FB: HTTP 200 OK (Trả về ngay lập tức)
    
    rect rgb(240, 248, 255)
        Note over WebhookSvc, Kafka: Xử lý bất đồng bộ (Asynchronous Processing)
        WebhookSvc->>Kafka: Gửi Event chuẩn hóa vào topic "raw_events" (Key: sender_id)
    end

    Kafka->>CoreSvc: Consume từ topic "raw_events"
    
    Note over CoreSvc: Kiểm tra Trùng lặp (Idempotency) bằng event_id
    Note over CoreSvc: Kiểm tra Giới hạn Tần suất (Rate Limiter)
    
    alt Không bị giới hạn
        CoreSvc->>Gemini: Gửi nội dung phân tích Intent & Sentiment
        Gemini-->>CoreSvc: Trả về JSON (hỏi_giá, khiếu_nại...)
        CoreSvc->>CoreSvc: Chạy Rule Engine (Quyết định: REPLY, HIDE, IGNORE)
        
        alt Quyết định là REPLY
            CoreSvc->>Kafka: Publish Command kèm command_id vào topic "reply_commands"
            Kafka->>BackendAPI: Consume từ topic "reply_commands"
            Note over BackendAPI: Kiểm tra command_id trong DB (Dedup)<br/>Gọi Facebook Graph API gửi phản hồi thực tế
        end
    else Bị giới hạn (Spam)
        CoreSvc->>Kafka: Đẩy sự kiện vào topic "review_commands" (Chờ duyệt thủ công)
    end

    alt Xử lý lỗi (Failure Case)
        CoreSvc->>Kafka: Gửi lại vào topic "send_retry" (Delay tăng dần)
        Note over CoreSvc: Nếu vượt quá N lần thử -> Đẩy vào DLQ topic "dead_letter"
    end
```

---

## 2. Các Quy trình Nâng cao & Thiết kế Hệ thống Phân tán (Phần 3)

### 2.1. Tính Idempotency (Chống xử lý trùng lặp)

Trong hệ thống phân tán hướng sự kiện, quy tắc phân phát tin nhắn mặc định của Kafka thường là **At-Least-Once (Ít nhất một lần)**. Điều này có nghĩa là một tin nhắn có thể bị gửi/nhận lại nhiều lần do sự cố mạng, mất kết nối tạm thời giữa consumer và broker, hoặc do broker rebalance.

Hệ thống của chúng ta thiết lập cơ chế **Idempotent Consumer** bằng hai lớp phòng vệ:

1. **Lớp 1 - Tại `core-service`**:
   - Mỗi sự kiện của Facebook đều mang một ID duy nhất (`mid` đối với tin nhắn, hoặc `comment_id` đối với bình luận). Chúng ta ánh xạ ID này thành `event_id` trong schema chuẩn hóa.
   - Trước khi xử lý sự kiện, `core-service` sẽ thực hiện tra cứu nhanh vào kho lưu trữ (trong mã nguồn là giả lập `processedEventCache` bằng `Set`; trong thực tế sẽ là **Redis** với lệnh `SET key value NX PX max_age`).
   - Nếu `event_id` đã tồn tại, sự kiện sẽ bị bỏ qua ngay lập tức, tránh việc gọi AI phân tích lần hai.

2. **Lớp 2 - Tại `backend-api` (Gọi Facebook Graph API)**:
   - Khi `core-service` quyết định trả lời (`REPLY`), nó sẽ tạo ra một khóa định danh lệnh duy nhất `command_id` bằng UUID.
   - Khi `backend-api` tiêu thụ tin nhắn từ topic `reply_commands`, nó sẽ thực hiện ghi `command_id` này vào Database (với trường unique index).
   - Nếu bản ghi trùng lặp, Database sẽ báo lỗi hoặc bỏ qua ghi đè. Điều này ngăn chặn việc gọi API Facebook Graph gửi tin nhắn hai lần tới khách hàng (gây trải nghiệm phiền toái).

---

### 2.2. Cơ chế Tái thử (Retry Service & Exponential Backoff)

Khi kết nối với các dịch vụ bên ngoài như Gemini AI hay database bị lỗi gián đoạn (transient error), chúng ta không được vứt bỏ tin nhắn mà cần áp dụng cơ chế tự động thử lại một cách khoa học:

1. **Exponential Backoff (Thời gian chờ tăng dần)**:
   - Tránh việc spam request liên tục vào dịch vụ đang gặp sự cố, giúp dịch vụ đó có thời gian phục hồi.
   - Công thức tính thời gian trễ: $T_{\text{delay}} = T_{\text{base}} \times 2^{\text{retry\_count}}$ (với $T_{\text{base}} = 1\text{s}$).
   - Lần thử lại 1: chờ 1s. Lần thử lại 2: chờ 2s. Lần thử lại 3: chờ 4s.

2. **Retry Topic & Dead Letter Queue (DLQ)**:
   - Khi có lỗi xảy ra ở `core-service`, nó sẽ bắt lỗi (`catch`), tăng biến `retry_count` lên 1, tính toán `retry_after = Date.now() + delayMs` và gửi vào topic `send_retry`.
   - Một tiến trình chuyên trách sẽ đọc từ `send_retry` và chỉ xử lý lại tin nhắn đó khi thời gian hệ thống đã vượt qua `retry_after`.
   - Nếu số lần thử lại vượt quá giới hạn tối đa ($N = 3$), tin nhắn sẽ được đẩy vào topic `dead_letter` (Dead Letter Queue - DLQ). Đây là nơi lưu trữ các tin nhắn "nhiễm độc" (poison pill) bị lỗi nghiệp vụ hoặc lỗi hệ thống nghiêm trọng không thể tự phục hồi.

---

### 2.3. Mô hình Circuit Breaker (Bộ ngắt mạch)

Để ngăn chặn việc hiệu ứng domino lỗi lan truyền làm nghẽn mạch toàn bộ hệ thống khi gọi các API bên ngoài như Facebook Graph API hoặc Gemini AI:

```text
       ┌─────────── [Lỗi liên tiếp > Ngưỡng] ──────────┐
       ▼                                               │
┌──────────────┐                                ┌──────────────┐
│    CLOSED    │                                │     OPEN     │
│ (Hoạt động   │                                │ (Ngắt mạch,  │
│  bình thường)│                                │  trả lỗi ngay│
└──────────────┘                                └──────────────┘
       ▲                                               │
       │                                               │
  [Thử nghiệm  <─────── [Sau thời gian ───────┘
   thành công]           nghỉ (cool down)]
       │
┌──────────────┐
│  HALF-OPEN   │
│(Cho phép thử │
│ một số ít req)
└──────────────┘
```

- **CLOSED (Đóng mạch - Bình thường)**: Mọi yêu cầu gọi đến Facebook API đều được thực hiện bình thường. Nếu xuất hiện lỗi liên tiếp vượt quá giới hạn (ví dụ: 5 lỗi trong 10 giây), Circuit Breaker chuyển sang trạng thái **OPEN**.
- **OPEN (Hở mạch - Cảnh báo lỗi)**: Hệ thống ngắt kết nối hoàn toàn với Facebook API. Mọi yêu cầu tiếp theo sẽ bị từ chối/báo lỗi ngay lập tức mà không gửi request mạng thật đi. Việc này giải phóng tài nguyên CPU/Socket đang bị treo và bảo vệ hệ thống không bị quá tải.
- **HALF-OPEN (Nửa mở - Thử nghiệm)**: Sau một khoảng thời gian chờ (ví dụ: 30 giây), mạch tự động chuyển sang HALF-OPEN. Cho phép thử một vài request thực tế.
  - Nếu thành công: Mạch đóng lại (**CLOSED**), hệ thống phục hồi bình thường.
  - Nếu thất bại: Mạch tiếp tục mở lại (**OPEN**), thời gian đếm ngược bắt đầu lại.

---

### 2.4. Giám sát & Cảnh báo Dead Letter Queue (DLQ Alerting)

Để đảm bảo các tin nhắn bị lỗi trong `dead_letter` được phát hiện và xử lý kịp thời bởi kỹ sư trực vận hành:

```text
┌──────────────┐    đọc chỉ số offset    ┌────────────┐    bắn Alert    ┌──────────────┐
│ Kafka Topic  │ ──────────────────────> │ Prometheus │ ──────────────> │ Alertmanager │
│ dead_letter  │                         └────────────┘                 └──────────────┘
└──────────────┘                                                               │
                                                                               ▼
                                                                        ┌──────────────┐
                                                                        │ Slack / SMS  │
                                                                        │ (Cảnh báo    │
                                                                        │  vận hành)   │
                                                                        └──────────────┘
```

- **Thu thập chỉ số**: Prometheus sử dụng `kafka_exporter` để thu thập các chỉ số về Kafka, cụ thể là `kafka_topic_partition_current_offset` và `kafka_consumergroup_lag` của topic `dead_letter`.
- **Thiết lập Cảnh báo**: Alertmanager được cấu hình luật cảnh báo:
  ```yaml
  alert: KafkaDLQActiveMessages
  expr: sum(kafka_topic_partition_current_offset{topic="dead_letter"}) > 0
  for: 1m
  labels:
    severity: critical
  annotations:
    summary: "Có tin nhắn lỗi xuất hiện trong Kafka Dead Letter Queue (DLQ)"
    description: "Hệ thống phát hiện có sự kiện không thể xử lý trong topic dead_letter. Yêu cầu kiểm tra ngay."
  ```
- **Kênh cảnh báo**: Khi điều kiện trên thỏa mãn liên tục trong 1 phút, Alertmanager sẽ gửi một payload chứa thông tin chi tiết lỗi (Event ID, Message content, Error trace) về kênh **Slack** `#ops-alerts` hoặc dịch vụ SMS/PagerDuty để kỹ sư trực ca vào cuộc xử lý thủ công (Manual Intervention).

---

## 3. Hướng dẫn Khởi chạy Ứng dụng (Quick Start)

### Bước 1: Khởi động Kafka & Zookeeper bằng Docker
Tại thư mục gốc của dự án, chạy lệnh:
```bash
docker-compose up -d
```
*Lưu ý: Đợi khoảng 10-15 giây để Kafka khởi động hoàn toàn và tạo cổng kết nối `localhost:9092`.*

### Bước 2: Cài đặt và cấu hình Webhook Service
1. Di chuyển vào thư mục dịch vụ:
   ```bash
   cd webhook-service
   ```
2. Cài đặt các gói phụ thuộc:
   ```bash
   npm install
   ```
3. Cấu hình các thông tin bí mật trong file `.env` (nếu cần thay đổi).
4. Khởi chạy dịch vụ ở chế độ dev:
   ```bash
   npm run dev
   ```
   Dịch vụ sẽ khởi chạy tại cổng **3001**.

### Bước 3: Cài đặt và cấu hình Core Service
1. Mở một terminal mới và di chuyển vào thư mục:
   ```bash
   cd core-service
   ```
2. Cài đặt các gói phụ thuộc:
   ```bash
   npm install
   ```
3. Điền khóa API Gemini hợp lệ vào file `.env` ở dòng `GEMINI_API_KEY=YOUR_GEMINI_API_KEY_HERE` (đăng ký lấy key miễn phí tại Google AI Studio).
4. Khởi chạy dịch vụ ở chế độ dev:
   ```bash
   npm run dev
   ```
   Dịch vụ sẽ khởi chạy consumer lắng nghe cổng **3002**.

---

## 4. Kịch bản Kiểm thử luồng End-to-End (Testing Guide)

Vì việc cấu hình Webhook thực tế cần https và cài đặt Facebook App, bạn có thể kiểm thử giả lập cục bộ bằng công cụ REST Client (như Postman hoặc cURL):

### 1. Test xác thực Webhook (GET challenge)
```bash
curl -G "http://localhost:3001/webhook" \
  --data-urlencode "hub.mode=subscribe" \
  --data-urlencode "hub.verify_token=my_secure_verify_token_1234" \
  --data-urlencode "hub.challenge=11223344"
```
*Kết quả mong muốn*: Trả về mã HTTP 200 và chuỗi `11223344`.

### 2. Test gửi sự kiện bình luận (POST comment)
Bạn cần tính toán chữ ký HMAC-SHA256 hoặc tạm thời vô hiệu hóa kiểm tra chữ ký trong môi trường phát triển nếu muốn test nhanh.
Để tạo payload hợp lệ, ta cần gửi request kèm header `x-hub-signature-256`.

Dưới đây là một ví dụ body JSON gửi tin nhắn:
```json
{
  "object": "page",
  "entry": [
    {
      "id": "page_12345",
      "time": 1716434800000,
      "messaging": [
        {
          "sender": {
            "id": "user_customer_999"
          },
          "recipient": {
            "id": "page_12345"
          },
          "timestamp": 1716434800000,
          "message": {
            "mid": "mid.test_msg_unique_001",
            "text": "Sản phẩm này giá bao nhiêu vậy shop ơi?"
          }
        }
      ]
    }
  ]
}
```

*Kết quả trong log console của `webhook-service`:*
```text
[Webhook-Service] Nhận payload webhook mới từ Facebook.
[Webhook-Service] [Kafka] Đang đẩy sự kiện mid.test_msg_unique_001 (loại: message) vào topic "raw_events"
[Webhook-Service] [Kafka] Đẩy thành công sự kiện mid.test_msg_unique_001 vào Kafka.
```

*Kết quả trong log console của `core-service`:*
```text
[Lifecycle] [Event: mid.test_msg_unique_001] Trạng thái: "RECEIVED" | Chi tiết: {"sender_id":"user_customer_999","type":"message","content":"Sản phẩm này giá bao nhiêu vậy"}
[AI-Service] Đang phân tích nội dung qua Gemini AI: "Sản phẩm này giá bao nhiêu vậy shop ơi?..."
[AI-Service] Kết quả phân tích thành công -> Intent: hỏi_giá, Sentiment: trung_tính
[Lifecycle] [Event: mid.test_msg_unique_001] Trạng thái: "PROCESSED" | Chi tiết: {"decision":"REPLY","reason":"Xử lý tự động theo Intent: hỏi_giá và Sentiment: trung_tính"}
[Lifecycle] [Event: mid.test_msg_unique_001] Trạng thái: "REPLIED" | Chi tiết: {"command_id":"38e12154-b52b-47eb-ba68-d0df3f009983","reply":"Dạ shop đã gửi bảng giá chi tiết cùng với thông tin khuyến mãi hiện có vào mục inbox rồi ạ! Bạn check tin nhắn giúp shop nhé."}
```
