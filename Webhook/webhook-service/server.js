require('dotenv').config();
const express = require('express');
const { Kafka, Partitioners } = require('kafkajs');
const { verifyWebhookChallenge, verifySignature } = require('./middlewares/verifyWebhook');
const { normalizeEvent } = require('./utils/normalizer');

const app = express();
const PORT = process.env.PORT || 3001;

// 1. Cấu hình Body Parser để lấy được rawBody phục vụ việc xác thực chữ ký (Signature Verification)
app.use(
  express.json({
    verify: (req, res, buf) => {
      req.rawBody = buf.toString('utf8');
    }
  })
);
app.use(express.urlencoded({ extended: true }));

// 2. Cấu hình Kafka Client và Producer
const kafkaBrokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];
const kafka = new Kafka({
  clientId: 'webhook-service',
  brokers: kafkaBrokers,
  // Thiết lập cơ chế tự động thử lại khi kết nối lỗi
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

// Sử dụng legacyPartitioner để đảm bảo tương thích tốt
const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner
});

// Kết nối Kafka Producer khi khởi động ứng dụng
async function initKafka() {
  try {
    console.log('[Webhook-Service] Đang kết nối tới Kafka Brokers:', kafkaBrokers);
    await producer.connect();
    console.log('[Webhook-Service] Kết nối Kafka Producer thành công!');
  } catch (error) {
    console.error('[Webhook-Service] Lỗi kết nối Kafka Producer:', error.message);
    console.warn('[Webhook-Service] Ứng dụng vẫn chạy tiếp tục, sẽ thử kết nối lại sau.');
  }
}
initKafka();

// 3. Đường dẫn GET `/webhook` dùng để Facebook cấu hình xác thực (Verify Token)
app.get('/webhook', verifyWebhookChallenge);

// Ghi log tất cả các yêu cầu POST đến /webhook để chẩn đoán lỗi
app.post('/webhook', (req, res, next) => {
  try {
    const fs = require('fs');
    const path = require('path');
    const logPath = path.join(__dirname, 'webhook_incoming.log');
    const logEntry = `[${new Date().toLocaleString()}] IP: ${req.ip} | Headers: ${JSON.stringify(req.headers)} | Body: ${JSON.stringify(req.body)}\n`;
    fs.appendFileSync(logPath, logEntry, 'utf8');
  } catch (err) {
    console.error('Lỗi khi ghi file log chẩn đoán:', err.message);
  }
  next();
});

// 4. Đường dẫn POST `/webhook` dùng để tiếp nhận các sự kiện thời gian thực từ Facebook
app.post('/webhook', verifySignature, (req, res) => {
  const payload = req.body;
  console.log('[Webhook-Service] Nhận payload webhook mới từ Facebook.');

  // Chuẩn hóa dữ liệu đầu vào thành Schema nội bộ
  const events = normalizeEvent(payload);

  if (events.length === 0) {
    console.log('[Webhook-Service] Không trích xuất được sự kiện hợp lệ nào (hoặc không phải tin nhắn/bình luận chứa text).');
    return res.status(200).send('EVENT_RECEIVED_BUT_IGNORED');
  }

  // TRẢ VỀ HTTP 200 OK NGAY LẬP TỨC cho Facebook để tránh bị retry (thời gian phản hồi yêu cầu của Facebook rất ngắn, < 3 giây)
  res.status(200).send('EVENT_RECEIVED');

  // Gửi sự kiện vào Kafka bất đồng bộ (Asynchronously)
  // Việc này giúp Webhook Service luôn đáp ứng tải cao và không bị nghẽn bởi các xử lý logic phức tạp phía sau
  setImmediate(async () => {
    for (const event of events) {
      try {
        console.log(`[Webhook-Service] [Kafka] Đang đẩy sự kiện ${event.event_id} (loại: ${event.type}) vào topic "raw_events"`);
        
        // Gửi tin nhắn vào topic 'raw_events'
        // Partitioning key ở đây được chọn là sender_id để đảm bảo toàn bộ tin nhắn từ cùng một người dùng 
        // sẽ đi vào cùng một Partition trong Kafka, giữ đúng thứ tự xử lý (Order Guarantee).
        await producer.send({
          topic: 'raw_events',
          messages: [
            {
              key: event.sender_id,
              value: JSON.stringify(event)
            }
          ]
        });

        console.log(`[Webhook-Service] [Kafka] Đẩy thành công sự kiện ${event.event_id} vào Kafka.`);
      } catch (err) {
        console.error(`[Webhook-Service] [Kafka] Gửi sự kiện ${event.event_id} vào Kafka thất bại:`, err.message);
        // Ở đây có thể tích hợp cơ chế ghi log tập trung hoặc đẩy vào DLQ/Database lưu tạm nếu cần thiết
      }
    }
  });
});

// Endpoint check health
app.get('/health', (req, res) => {
  res.status(200).json({ status: 'UP', service: 'webhook-service' });
});

// Khởi chạy Express Server
const server = app.listen(PORT, () => {
  console.log(`[Webhook-Service] Đang chạy tại port ${PORT}`);
});

// Xử lý tắt ứng dụng an toàn (Graceful Shutdown)
const gracefulShutdown = async () => {
  console.log('[Webhook-Service] Đang tắt ứng dụng an toàn...');
  server.close(async () => {
    console.log('[Webhook-Service] Express Server đã dừng.');
    try {
      await producer.disconnect();
      console.log('[Webhook-Service] Kafka Producer đã ngắt kết nối.');
      process.exit(0);
    } catch (err) {
      console.error('[Webhook-Service] Lỗi khi ngắt kết nối Kafka:', err.message);
      process.exit(1);
    }
  });
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
