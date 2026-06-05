const { Kafka, Partitioners } = require('kafkajs');
const { hasCommand, saveCommand } = require('./services/db.service');
const logger = require('./configs/logger');
const crypto = require('crypto');

const kafkaBrokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];

const kafka = new Kafka({
  clientId: 'backend-api',
  brokers: kafkaBrokers,
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

const consumer = kafka.consumer({ groupId: 'backend-api-group' });
const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner
});

const facebookService = require('./services/facebook.service');
const CircuitBreaker = require('./utils/circuitBreaker');

/**
 * Hàm gọi Facebook Graph API (hoặc giả lập nếu chưa có token cấu hình thật)
 * 
 * @param {Object} payload - Dữ liệu yêu cầu gửi tin nhắn
 */
async function callFacebookGraphApi(payload) {
  const { reply_message, content, type, item_id, sender_id } = payload;

  // Kiểm thử lỗi giả lập thông qua các từ khóa trong nội dung tin nhắn gốc
  if (content && content.toLowerCase().includes('trigger_timeout')) {
    throw new Error('ETIMEDOUT: Kết nối tới graph.facebook.com bị hết hạn (Timeout)');
  }

  if (content && content.toLowerCase().includes('trigger_error')) {
    throw new Error('OAuthException (Code 100): Invalid parameter format from Facebook App');
  }

  const pageToken = process.env.FB_PAGE_TOKEN;
  const mockFb = (process.env.MOCK_FACEBOOK || '').trim();
  // Bỏ qua gọi API thật nếu MOCK_FACEBOOK = true
  const isRealTokenConfigured = pageToken && !pageToken.startsWith('YOUR_') && pageToken.length > 50 && mockFb !== 'true';

  if (isRealTokenConfigured) {
    logger.info(`[Facebook-API-Real] Phát hiện Page Token thật. Đang kết nối gửi API thật của Facebook...`);
    if (type === 'comment') {
      return await facebookService.sendCommentReply(item_id, reply_message);
    } else {
      return await facebookService.sendMessageReply(sender_id, reply_message);
    }
  } else {
    logger.info(`[Facebook-API-Mock] (Chưa cấu hình Token thật) Giả lập gọi Facebook API gửi phản hồi: "${reply_message}"`);
    // Trì hoãn ngẫu nhiên từ 500ms - 1500ms để giống thực tế
    await new Promise(resolve => setTimeout(resolve, 500 + Math.random() * 1000));
    logger.info(`[Facebook-API-Mock] Giả lập phản hồi thành công.`);
    return { success: true, message_id: `fb_msg_${crypto.randomBytes(4).toString('hex')}` };
  }
}

const facebookBreaker = new CircuitBreaker(callFacebookGraphApi, {
  failureThreshold: 5,
  cooldownPeriod: 30000
});

/**
 * Khởi chạy Kafka Consumer để xử lý tin nhắn
 */
async function run() {
  try {
    logger.info('[Backend-API] [Kafka] Đang kết nối tới Kafka Brokers...');
    await consumer.connect();
    await producer.connect();
    logger.info('[Backend-API] [Kafka] Đã kết nối Consumer & Producer thành công!');

    // Lắng nghe cả hai topic: 'reply_commands' (lệnh mới) và 'send_retry' (lệnh thử lại)
    await consumer.subscribe({ topic: 'reply_commands', fromBeginning: true });
    await consumer.subscribe({ topic: 'send_retry', fromBeginning: true });

    logger.info('[Backend-API] [Kafka] Đang lắng nghe trên các topic "reply_commands" và "send_retry"...');

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const rawValue = message.value.toString();
        let payload;

        try {
          payload = JSON.parse(rawValue);
        } catch (err) {
          logger.error(`[Backend-API] [Kafka] Lỗi parse JSON tin nhắn nhận được: ${err.message}`);
          return;
        }

        const { command_id, event_id, sender_id, reply_message } = payload;

        logger.info(`[Backend-API] [Kafka] [Topic: ${topic}] Nhận lệnh command_id: ${command_id} cho sự kiện: ${event_id}`);

        // --- KIỂM TRA TÍNH DỘC BẢN (IDEMPOTENCY / DEDUPLICATION) ---
        if (hasCommand(command_id)) {
          logger.warn(`[Backend-API] [Idempotency] Phát hiện trùng lặp! Lệnh ${command_id} đã được gửi thành công trước đó. Bỏ qua.`);
          return;
        }

        try {
          // Gọi Facebook Graph API qua Circuit Breaker
          await facebookBreaker.execute(payload);

          // Nếu thành công -> Lưu vết command_id vào Database (Idempotent DB)
          saveCommand(command_id, payload);

        } catch (error) {
          logger.error(`[Backend-API] [Kafka] Gửi Facebook API thất bại cho command_id ${command_id}: ${error.message}`);

          // Phân biệt lỗi tạm thời với lỗi không thể khôi phục
          const isRecoverable = !error.message.includes('OAuthException') &&
                                !error.message.includes('invalid token') &&
                                !error.message.includes('Code 100') &&
                                !error.message.includes('permission') &&
                                !error.message.includes('CircuitBreaker is OPEN');

          // Publish lỗi sang topic 'send_failed' để Retry Service xử lý tiếp
          const failedPayload = {
            ...payload,
            last_error: error.message,
            is_recoverable: isRecoverable
          };

          try {
            await producer.send({
              topic: 'send_failed',
              messages: [{
                key: sender_id || 'unknown_sender',
                value: JSON.stringify(failedPayload)
              }]
            });
            logger.info(`[Backend-API] [Kafka] Đã đẩy tin nhắn lỗi sang topic "send_failed" cho command_id ${command_id} (is_recoverable: ${isRecoverable})`);
          } catch (sendErr) {
            logger.error(`[Backend-API] [Kafka] Lỗi khi đẩy tin nhắn lỗi sang topic "send_failed": ${sendErr.message}`);
          }
        }
      }
    });

  } catch (error) {
    logger.error(`[Backend-API] [Kafka] Lỗi kết nối Kafka: ${error.message}`);
  }
}

// Hàm ngắt kết nối an toàn khi shutdown
const disconnect = async () => {
  logger.info('[Backend-API] [Kafka] Đang ngắt kết nối an toàn...');
  try {
    await consumer.disconnect();
    await producer.disconnect();
    logger.info('[Backend-API] [Kafka] Đã ngắt kết nối Kafka thành công.');
  } catch (err) {
    logger.error(`[Backend-API] [Kafka] Lỗi khi ngắt kết nối Kafka: ${err.message}`);
  }
};

module.exports = {
  startCommandConsumer: run,
  stopCommandConsumer: disconnect
};
