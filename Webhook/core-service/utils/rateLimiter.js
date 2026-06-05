/**
 * Rate Limiter giả lập lưu trữ bộ nhớ (in-memory Map) để chống spam từ phía người dùng.
 * Sử dụng thuật toán Cửa sổ trượt (Sliding Window Log) để đảm bảo độ chính xác.
 * 
 * Quy định:
 * - Tối đa 20 sự kiện (tin nhắn/bình luận) trong vòng 1 phút từ cùng một `sender_id`.
 * - Nếu vượt quá giới hạn, đánh dấu là bị rate limit và cần `pending_review` (bỏ qua xử lý AI để tránh tốn tài nguyên và chi phí).
 */

const requestTimestamps = new Map(); // Key: sender_id, Value: Array of timestamps (mili giây)

// Khoảng thời gian theo dõi (1 phút = 60000ms)
const WINDOW_MS = 60 * 1000;
// Giới hạn số lượng event tối đa
const LIMIT = 20;

/**
 * Kiểm tra xem một sender_id có đang bị giới hạn tần suất hay không.
 * @param {string} senderId - ID người gửi
 * @returns {boolean} true nếu bị giới hạn (Spam), false nếu hợp lệ
 */
function checkRateLimit(senderId) {
  const now = Date.now();

  // Khởi tạo nếu chưa tồn tại sender_id này
  if (!requestTimestamps.has(senderId)) {
    requestTimestamps.set(senderId, [now]);
    return false;
  }

  let timestamps = requestTimestamps.get(senderId);

  // Lọc và chỉ giữ lại những timestamp nằm trong khoảng 1 phút trở lại đây
  const cutoffTime = now - WINDOW_MS;
  timestamps = timestamps.filter(time => time > cutoffTime);

  // Thêm timestamp của sự kiện hiện tại vào mảng
  timestamps.push(now);
  requestTimestamps.set(senderId, timestamps);

  // Kiểm tra xem số lượng event trong 1 phút qua có vượt ngưỡng không
  if (timestamps.length > LIMIT) {
    console.warn(`[RateLimiter] Cảnh báo: User ${senderId} đã gửi ${timestamps.length} tin nhắn/phút (Vượt ngưỡng ${LIMIT}). Đánh dấu spam.`);
    return true;
  }

  return false;
}

/**
 * Hàm dọn dẹp bộ nhớ định kỳ để tránh rò rỉ bộ nhớ (Memory Leak)
 * Xóa bỏ những sender_id đã lâu không gửi tin nhắn.
 */
setInterval(() => {
  const now = Date.now();
  const cutoffTime = now - WINDOW_MS;

  for (const [senderId, timestamps] of requestTimestamps.entries()) {
    const validTimestamps = timestamps.filter(time => time > cutoffTime);
    if (validTimestamps.length === 0) {
      requestTimestamps.delete(senderId);
    } else {
      requestTimestamps.set(senderId, validTimestamps);
    }
  }
}, 5 * 60 * 1000); // 5 phút dọn dẹp 1 lần

module.exports = {
  checkRateLimit
};
