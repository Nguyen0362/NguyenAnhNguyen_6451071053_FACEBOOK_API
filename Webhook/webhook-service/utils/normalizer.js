/**
 * Hàm chuẩn hóa (Normalize) dữ liệu từ Facebook Webhook Payload về Schema chung của hệ thống.
 * Facebook gửi sự kiện theo cấu trúc mảng lồng nhau (entries, messaging, changes).
 * Hàm này sẽ duyệt qua payload và trích xuất các sự kiện để đưa về định dạng chuẩn:
 * Schema chuẩn nội bộ:
 * {
 *   event_id: string,    // ID duy nhất của sự kiện (dùng để chống trùng lặp - Idempotency)
 *   page_id: string,     // ID của Fanpage nhận tin
 *   sender_id: string,   // ID người dùng gửi tin nhắn/bình luận
 *   type: 'comment' | 'message', // Loại sự kiện
 *   item_id: string,     // ID của tin nhắn hoặc bình luận cụ thể
 *   content: string,     // Nội dung văn bản
 *   timestamp: number    // Thời gian xảy ra sự kiện (tính bằng mili giây)
 * }
 * 
 * @param {Object} fbPayload - Payload gốc từ Facebook Webhook
 * @returns {Array<Object>} Mảng các sự kiện đã được chuẩn hóa
 */
function normalizeEvent(fbPayload) {
  const normalizedEvents = [];

  // Kiểm tra tính hợp lệ của payload từ Facebook
  if (!fbPayload || fbPayload.object !== 'page' || !Array.isArray(fbPayload.entry)) {
    return normalizedEvents;
  }

  for (const entry of fbPayload.entry) {
    const pageId = entry.id;

    // Trường hợp 1: Xử lý TIN NHẮN (Message) - thường nằm trong thuộc tính 'messaging'
    if (Array.isArray(entry.messaging)) {
      for (const msgEvent of entry.messaging) {
        // Chỉ xử lý các sự kiện tin nhắn có chứa text (bỏ qua read, delivery, optin...)
        if (msgEvent.message && msgEvent.message.text) {
          normalizedEvents.push({
            event_id: msgEvent.message.mid || `msg_${msgEvent.sender.id}_${msgEvent.timestamp}`,
            page_id: pageId,
            sender_id: msgEvent.sender.id,
            type: 'message',
            item_id: msgEvent.message.mid,
            content: msgEvent.message.text,
            timestamp: msgEvent.timestamp // Facebook đã trả về mili giây cho messaging timestamp
          });
        }
      }
    }

    // Trường hợp 2: Xử lý BÌNH LUẬN (Comment) - thường nằm trong 'changes' (feed webhook)
    if (Array.isArray(entry.changes)) {
      for (const change of entry.changes) {
        // Kiểm tra xem sự kiện có thuộc trường 'feed' và là hành động thêm bình luận không
        if (change.field === 'feed' && change.value) {
          const value = change.value;
          
          // Chỉ lấy sự kiện comment được add mới (tránh edit/delete nếu không cần thiết)
          if (value.item === 'comment' && (value.verb === 'add' || !value.verb) && value.message) {
            
            // Đối với comment, sender_id có thể nằm ở value.from.id hoặc value.sender_id tùy phiên bản API
            const senderId = value.from ? value.from.id : (value.sender_id || 'unknown_sender');
            
            // Thời gian tạo của comment từ FB thường là giây (Unix timestamp), chuyển thành mili giây
            const timestampMs = value.created_time ? value.created_time * 1000 : Date.now();

            normalizedEvents.push({
              event_id: value.comment_id || `comment_${senderId}_${timestampMs}`,
              page_id: pageId,
              sender_id: senderId,
              type: 'comment',
              item_id: value.comment_id,
              content: value.message,
              timestamp: timestampMs
            });
          }
        }
      }
    }
  }

  return normalizedEvents;
}

module.exports = {
  normalizeEvent
};
