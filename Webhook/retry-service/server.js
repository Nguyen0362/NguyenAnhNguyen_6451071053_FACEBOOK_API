require('dotenv').config();
const express = require('express');
const { Kafka, Partitioners } = require('kafkajs');
const { updateEventState } = require('../core-service/utils/eventTracker');

const app = express();
const PORT = process.env.PORT || 3003;
const MAX_RETRIES = parseInt(process.env.MAX_RETRIES || '3', 10);

app.use(express.json());

// Endpoint health check
app.get('/health', (req, res) => {
  res.status(200).json({ status: 'UP', service: 'retry-service' });
});

const server = app.listen(PORT, () => {
  console.log(`[Retry-Service] Đang chạy tại port ${PORT}`);
});

// Cấu hình Kafka
const kafkaBrokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];
const kafka = new Kafka({
  clientId: 'retry-service',
  brokers: kafkaBrokers,
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

const consumer = kafka.consumer({ groupId: 'retry-service-group' });
const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner
});

/**
 * Tính toán thời gian chờ Backoff (1s * 2^retryCount)
 */
function calculateBackoff(retryCount) {
  const baseDelayMs = 1000;
  return baseDelayMs * Math.pow(2, retryCount);
}

/**
 * Khởi chạy Kafka Consumer để xử lý các tin nhắn lỗi gửi từ Backend API (send_failed)
 */
async function startRetryConsumer() {
  try {
    console.log('[Retry-Service] [Kafka] Đang kết nối tới Kafka Brokers...');
    await consumer.connect();
    await producer.connect();
    console.log('[Retry-Service] [Kafka] Kết nối thành công!');

    // Lắng nghe topic 'send_failed'
    await consumer.subscribe({ topic: 'send_failed', fromBeginning: true });
    console.log('[Retry-Service] [Kafka] Đang lắng nghe trên topic "send_failed"...');

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const rawValue = message.value.toString();
        let payload;
        
        try {
          payload = JSON.parse(rawValue);
        } catch (err) {
          console.error('[Retry-Service] Lỗi parse JSON tin nhắn:', err.message);
          return;
        }

        const { event_id, command_id, sender_id, retry_count = 0, last_error, is_recoverable = true } = payload;
        
        console.warn(`[Retry-Service] Nhận tin nhắn lỗi cho command_id ${command_id} (Đang ở lần thử: ${retry_count}, có thể thử lại: ${is_recoverable})`);

        // --- NẾU LỖI KHÔNG THỂ KHÔI PHỤC (invalid token...) -> CHUYỂN THẲNG SANG DLQ ---
        if (!is_recoverable) {
          const dlqPayload = {
            original_event: payload,
            failed_at: new Date().toISOString(),
            error_message: last_error || 'Lỗi không thể khôi phục',
            total_retries: retry_count
          };

          console.error(`[Retry-Service] [DLQ] [LỖI KHÔNG THỂ KHÔI PHỤC] Sự kiện ${event_id} gặp lỗi nghiêm trọng. Đẩy ngay vào DLQ topic "dead_letter".`);

          await producer.send({
            topic: 'dead_letter',
            messages: [{
              key: sender_id || 'unknown_sender',
              value: JSON.stringify(dlqPayload)
            }]
          });

          updateEventState(event_id, 'dlq', { error: dlqPayload.error_message, total_retries: retry_count, is_recoverable: false });
          return;
        }

        if (retry_count >= MAX_RETRIES) {
          // --- VƯỢT QUÁ SỐ LẦN RETRY -> CHUYỂN SANG DEAD LETTER QUEUE (DLQ) ---
          const dlqPayload = {
            original_event: payload,
            failed_at: new Date().toISOString(),
            error_message: last_error || 'Vượt quá số lần thử tối đa',
            total_retries: retry_count
          };

          console.error(`[Retry-Service] [DLQ] Sự kiện ${event_id} thất bại quá ${MAX_RETRIES} lần. Đẩy vào DLQ topic "dead_letter".`);

          await producer.send({
            topic: 'dead_letter',
            messages: [{
              key: sender_id || 'unknown_sender',
              value: JSON.stringify(dlqPayload)
            }]
          });

          // Cập nhật trạng thái sự kiện sang DLQ
          updateEventState(event_id, 'dlq', { error: dlqPayload.error_message, total_retries: retry_count, is_recoverable: true });

        } else {
          // --- TIẾN HÀNH THỬ LẠI (RETRY) ---
          const delayMs = calculateBackoff(retry_count);
          const nextRetryCount = retry_count + 1;
          
          console.log(`[Retry-Service] Trì hoãn ${delayMs}ms trước khi gửi lại (Exponential Backoff)...`);
          await new Promise(resolve => setTimeout(resolve, delayMs));

          const retryPayload = {
            ...payload,
            retry_count: nextRetryCount,
            retry_at: Date.now()
          };

          // Gửi lại tin nhắn vào topic 'send_retry' để Backend API consume và gửi lại
          await producer.send({
            topic: 'send_retry',
            messages: [{
              key: sender_id || 'unknown_sender',
              value: JSON.stringify(retryPayload)
            }]
          });

          console.log(`[Retry-Service] Đã gửi lệnh retry ${command_id} lần thứ ${nextRetryCount} vào topic "send_retry"`);
          updateEventState(event_id, 'retrying_reply', { retry_count: nextRetryCount, next_delay: delayMs });
        }
      }
    });

  } catch (error) {
    console.error('[Retry-Service] [Kafka] Lỗi khởi chạy consumer:', error.message);
  }
}

// Khởi chạy Consumer của Retry Service
startRetryConsumer();

// Graceful Shutdown
const gracefulShutdown = async () => {
  console.log('[Retry-Service] Đang tắt ứng dụng an toàn...');
  server.close(async () => {
    console.log('[Retry-Service] Express Server đã dừng.');
    try {
      await consumer.disconnect();
      await producer.disconnect();
      console.log('[Retry-Service] Đã ngắt kết nối Kafka.');
      process.exit(0);
    } catch (err) {
      console.error('[Retry-Service] Lỗi khi ngắt kết nối Kafka:', err.message);
      process.exit(1);
    }
  });
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
