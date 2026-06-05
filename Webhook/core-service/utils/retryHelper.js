/**
 * Helper hỗ trợ cơ chế Tái thử lỗi phân tán (Retry Service) và DLQ (Dead Letter Queue)
 */

/**
 * Tính toán thời gian chờ tăng dần (Exponential Backoff): 1s * 2^retry_count
 * 
 * Ví dụ:
 * - Lần 1 (retry_count = 0) -> 1s * 2^0 = 1s = 1000ms
 * - Lần 2 (retry_count = 1) -> 1s * 2^1 = 2s = 2000ms
 * - Lần 3 (retry_count = 2) -> 1s * 2^2 = 4s = 4000ms
 * - Lần N (retry_count = N) -> 1s * 2^N
 * 
 * @param {number} retryCount - Số lần đã thử lại
 * @returns {number} Thời gian delay tương ứng (mili giây)
 */
function calculateBackoff(retryCount) {
  const baseDelayMs = 1000; // 1 giây
  return baseDelayMs * Math.pow(2, retryCount);
}

/**
 * Hàm điều phối xử lý lỗi.
 * Nếu số lần thử lại chưa vượt quá giới hạn -> Đẩy tin nhắn vào topic `send_retry` kèm thời gian chờ tăng dần.
 * Nếu đã vượt quá giới hạn tối đa -> Bắn tin nhắn vào topic `dead_letter` (DLQ) để phục vụ giám sát và xử lý sau.
 * 
 * @param {Object} producer - Kafka Producer instance dùng để phát tin nhắn
 * @param {Object} event - Sự kiện nguyên bản bị xử lý lỗi
 * @param {Error} error - Chi tiết lỗi gặp phải
 * @param {number} maxRetries - Số lần tái thử tối đa trước khi đưa vào DLQ (mặc định: 3)
 */
async function handleRetry(producer, event, error, maxRetries = 3) {
  const retryCount = event.retry_count || 0;
  
  if (retryCount >= maxRetries) {
    // TRƯỜNG HỢP 1: Vượt quá số lần thử lại tối đa -> Đẩy sang Dead Letter Queue (DLQ)
    const dlqPayload = {
      original_event: event,
      failed_at: new Date().toISOString(),
      error_message: error.message,
      stack: error.stack,
      total_retries: retryCount
    };

    console.error(`[RetryHelper] [CRITICAL] Sự kiện ${event.event_id} thất bại ${retryCount} lần. Đẩy vào topic "dead_letter" (DLQ).`);

    try {
      await producer.send({
        topic: 'dead_letter',
        messages: [
          {
            key: event.sender_id || 'unknown_sender',
            value: JSON.stringify(dlqPayload)
          }
        ]
      });
      console.log(`[RetryHelper] Đã lưu thành công sự kiện lỗi ${event.event_id} vào DLQ.`);
    } catch (dlqErr) {
      console.error('[RetryHelper] Thất bại khi đẩy vào DLQ! Lỗi hệ thống Kafka nghiêm trọng:', dlqErr.message);
    }

  } else {
    // TRƯỜNG HỢP 2: Tiến hành thử lại (Retry)
    const nextRetryCount = retryCount + 1;
    const delayMs = calculateBackoff(retryCount);

    const retryPayload = {
      ...event,
      retry_count: nextRetryCount,
      last_error: error.message,
      retry_at: Date.now() + delayMs // Thời điểm được phép xử lý lại
    };

    console.warn(`[RetryHelper] Gặp lỗi khi xử lý sự kiện ${event.event_id}. Sẽ thử lại lần thứ ${nextRetryCount} sau ${delayMs}ms.`);

    try {
      await producer.send({
        topic: 'send_retry',
        messages: [
          {
            key: event.sender_id || 'unknown_sender',
            value: JSON.stringify(retryPayload)
          }
        ]
      });
      console.log(`[RetryHelper] Đã đẩy tin nhắn tái thử ${event.event_id} vào topic "send_retry".`);
    } catch (retrySendErr) {
      console.error('[RetryHelper] Gửi tin nhắn vào topic "send_retry" thất bại:', retrySendErr.message);
    }
  }
}

module.exports = {
  calculateBackoff,
  handleRetry
};
