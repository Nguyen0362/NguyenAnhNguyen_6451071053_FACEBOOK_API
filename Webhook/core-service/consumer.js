require('dotenv').config();
const { Kafka, Partitioners } = require('kafkajs');
const crypto = require('crypto');
const { checkRateLimit } = require('./utils/rateLimiter');
const { analyzeContent } = require('./services/ai.service.js');
const { evaluateRules } = require('./services/automation');
const { updateEventState } = require('./utils/eventTracker');

const kafkaBrokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];

// 1. Khởi tạo Kafka Client
const kafka = new Kafka({
  clientId: 'core-service',
  brokers: kafkaBrokers,
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

// Khởi tạo Consumer và Producer (Sử dụng LegacyPartitioner)
const eventsConsumer = kafka.consumer({ groupId: 'core-events-group' });

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner
});

// Cache lưu giữ các event_id đã được xử lý thành công (Idempotency)
const processedEventCache = new Set();

// Hạn chế kích thước cache để tránh rò rỉ bộ nhớ (Memory Leak)
const MAX_CACHE_SIZE = 10000;
function addToIdempotencyCache(eventId) {
  if (processedEventCache.size >= MAX_CACHE_SIZE) {
    const firstKey = processedEventCache.values().next().value;
    processedEventCache.delete(firstKey);
  }
  processedEventCache.add(eventId);
}

// ==========================================
// 2. KHỞI CHẠY EVENTS CONSUMER (RAW EVENTS)
// ==========================================
async function startEventsConsumer() {
  await eventsConsumer.connect();
  await eventsConsumer.subscribe({ topic: 'raw_events', fromBeginning: true });
  
  console.log('[Core-Service] Lắng nghe trên topic "raw_events"...');

  await eventsConsumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value.toString();
      let event;

      try {
        event = JSON.parse(rawValue);
      } catch (parseErr) {
        console.error('[Core-Service] Lỗi parse JSON tin nhắn nhận được:', parseErr.message);
        return;
      }

      const { event_id, sender_id, content, type, timestamp } = event;

      // VÒNG ĐỜI TRẠNG THÁI: RECEIVED
      updateEventState(event_id, 'received', { sender_id, type, content, timestamp });

      // --- BƯỚC 1: KIỂM TRA CHỐNG TRÙNG LẶP (IDEMPOTENCY) ---
      if (processedEventCache.has(event_id)) {
        console.warn(`[Idempotency] Sự kiện ${event_id} đã được xử lý trước đó. Bỏ qua.`);
        updateEventState(event_id, 'ignored', { reason: 'Duplicate event_id detected by idempotency cache' });
        return;
      }

      try {
        // --- BƯỚC 2: KIỂM TRA RATE LIMIT ---
        const isRateLimited = checkRateLimit(sender_id);

        let aiResult = null;
        // Nếu không bị rate limit, gọi AI phân tích intent & sentiment
        if (!isRateLimited) {
          aiResult = await analyzeContent(content);
        }

        // --- BƯỚC 3: ĐÁNH GIÁ LUẬT (RULE ENGINE) ---
        const ruleResult = evaluateRules(event, aiResult, isRateLimited);

        // VÒNG ĐỜI TRẠNG THÁI: PROCESSED
        updateEventState(event_id, 'processed', { decision: ruleResult.decision, reason: ruleResult.reason });

        // --- BƯỚC 4: THỰC THI QUYẾT ĐỊNH ---
        if (ruleResult.decision === 'REPLY') {
          const commandId = crypto.randomUUID();
          const replyCommandPayload = {
            command_id: commandId,
            event_id: event_id,
            page_id: event.page_id,
            sender_id: sender_id,
            type: type,
            item_id: event.item_id,
            reply_message: ruleResult.replyMessage,
            content: content, // Giữ nội dung gốc phục vụ test mock failures
            timestamp: Date.now(),
            retry_count: 0
          };

          // Gửi lệnh gửi phản hồi vào topic 'reply_commands'
          await producer.send({
            topic: 'reply_commands',
            messages: [{
              key: sender_id,
              value: JSON.stringify(replyCommandPayload)
            }]
          });

          // Đánh dấu là processed thành công và lưu vào cache
          addToIdempotencyCache(event_id);

        } else if (ruleResult.decision === 'HIDE_AND_REVIEW') {
          // Ẩn comment và đẩy sang hàng chờ duyệt thủ công
          await producer.send({
            topic: 'moderation_commands',
            messages: [{
              key: sender_id,
              value: JSON.stringify({ action: 'HIDE', item_id: event.item_id, event_id, reason: ruleResult.reason })
            }]
          });

          await producer.send({
            topic: 'review_commands',
            messages: [{
              key: sender_id,
              value: JSON.stringify({ event_id, sender_id, type, content, reason: ruleResult.reason })
            }]
          });

          updateEventState(event_id, 'pending_review', { reason: ruleResult.reason });
          addToIdempotencyCache(event_id);

        } else if (ruleResult.decision === 'HIDE_COMMENT') {
          await producer.send({
            topic: 'moderation_commands',
            messages: [{
              key: sender_id,
              value: JSON.stringify({ action: 'HIDE', item_id: event.item_id, event_id, reason: ruleResult.reason })
            }]
          });

          updateEventState(event_id, 'hidden', { reason: ruleResult.reason });
          addToIdempotencyCache(event_id);

        } else if (ruleResult.decision === 'BLOCK_USER') {
          // Thực hiện block tài khoản
          await producer.send({
            topic: 'moderation_commands',
            messages: [{
              key: sender_id,
              value: JSON.stringify({ action: 'BLOCK', sender_id, event_id, reason: ruleResult.reason })
            }]
          });

          // Giả lập gọi API block
          console.warn(`[Facebook-API-Mock] [BLOCK] Thực hiện block tài khoản ${sender_id} do vi phạm nhiều lần.`);
          updateEventState(event_id, 'blocked', { reason: ruleResult.reason });
          addToIdempotencyCache(event_id);

        } else if (ruleResult.decision === 'IGNORE') {
          updateEventState(event_id, 'ignored', { reason: ruleResult.reason });
          addToIdempotencyCache(event_id);
        }

      } catch (error) {
        // VÒNG ĐỜI TRẠNG THÁI: FAILED
        console.error(`[Core-Service] Lỗi xử lý sự kiện ${event_id}:`, error.message);
        updateEventState(event_id, 'failed', { error: error.message });
      }
    }
  });
}

// Khởi chạy
async function run() {
  try {
    console.log('[Core-Service] Đang kết nối tới Kafka Brokers...');
    await producer.connect();
    console.log('[Core-Service] Đã kết nối Kafka Producer thành công!');

    // Lắng nghe raw_events
    await startEventsConsumer();

    console.log('[Core-Service] Khởi động Consumer thành công!');
  } catch (error) {
    console.error('[Core-Service] Lỗi kết nối Kafka hoặc khởi chạy Consumer:', error.message);
  }
}

run();

// Graceful Shutdown
const gracefulShutdown = async () => {
  console.log('[Core-Service] Đang ngắt kết nối an toàn...');
  try {
    await eventsConsumer.disconnect();
    await producer.disconnect();
    console.log('[Core-Service] Đã ngắt kết nối Kafka thành công.');
    process.exit(0);
  } catch (err) {
    console.error('[Core-Service] Lỗi khi ngắt kết nối Kafka:', err.message);
    process.exit(1);
  }
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
