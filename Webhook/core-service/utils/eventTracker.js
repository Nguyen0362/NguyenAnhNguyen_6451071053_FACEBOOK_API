const fs = require('fs');
const path = require('path');

const DB_PATH = path.join(__dirname, '../lifecycle_db.json');

/**
 * Đọc dữ liệu từ file database JSON giả lập.
 */
function readDb() {
  try {
    if (!fs.existsSync(DB_PATH)) {
      return {};
    }
    const data = fs.readFileSync(DB_PATH, 'utf8');
    return JSON.parse(data || '{}');
  } catch (err) {
    console.error('[EventTracker] Lỗi đọc file lifecycle_db.json:', err.message);
    return {};
  }
}

/**
 * Ghi dữ liệu vào file database JSON giả lập.
 */
function writeDb(db) {
  try {
    fs.writeFileSync(DB_PATH, JSON.stringify(db, null, 2), 'utf8');
  } catch (err) {
    console.error('[EventTracker] Lỗi ghi file lifecycle_db.json:', err.message);
  }
}

/**
 * Cập nhật trạng thái vòng đời sự kiện và ghi vào database.
 * 
 * @param {string} eventId - ID của sự kiện
 * @param {string} state - Trạng thái mới (received, processed, replied, hidden, ignored, send_failed, dlq, blocked)
 * @param {Object} extra - Các thông tin bổ sung/chi tiết
 */
function updateEventState(eventId, state, extra = {}) {
  const db = readDb();
  
  if (!db[eventId]) {
    db[eventId] = {
      event_id: eventId,
      current_state: state,
      history: []
    };
  }
  
  db[eventId].current_state = state;
  
  // Ghi nhận các trường thông tin cơ bản nếu có
  if (extra.sender_id) db[eventId].sender_id = extra.sender_id;
  if (extra.type) db[eventId].type = extra.type;
  if (extra.content) db[eventId].content = extra.content;
  if (extra.timestamp) db[eventId].timestamp = extra.timestamp;

  // Lọc bỏ thông tin trùng lặp trong details để lưu trữ sạch hơn
  const details = { ...extra };
  delete details.sender_id;
  delete details.type;
  delete details.content;
  delete details.timestamp;

  db[eventId].history.push({
    state,
    timestamp: Date.now(),
    details: Object.keys(details).length ? details : undefined
  });

  writeDb(db);
  console.log(`[Lifecycle] [Event: ${eventId}] Trạng thái chuyển đổi: "${state.toUpperCase()}"`, Object.keys(details).length ? `| Chi tiết: ${JSON.stringify(details)}` : '');
}

module.exports = {
  updateEventState
};
