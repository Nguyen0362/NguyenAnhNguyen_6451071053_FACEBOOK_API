const fs = require('fs');
const path = require('path');

const DB_PATH = path.join(__dirname, '../facebook_db.json');

/**
 * Kiểm tra xem command_id đã được xử lý thành công trước đó hay chưa.
 * 
 * @param {string} commandId - Khóa định danh duy nhất của lệnh
 * @returns {boolean} True nếu đã được xử lý (trùng lặp), ngược lại False
 */
function hasCommand(commandId) {
  if (!commandId) return false;
  try {
    if (!fs.existsSync(DB_PATH)) {
      return false;
    }
    const data = fs.readFileSync(DB_PATH, 'utf8');
    const db = JSON.parse(data || '{}');
    return !!db[commandId];
  } catch (err) {
    console.error('[Database-Service] Lỗi khi kiểm tra command_id:', err.message);
    return false;
  }
}

/**
 * Lưu command_id đã xử lý thành công vào cơ sở dữ liệu.
 * 
 * @param {string} commandId - Khóa định danh của lệnh
 * @param {Object} payload - Dữ liệu của lệnh
 */
function saveCommand(commandId, payload) {
  if (!commandId) return;
  try {
    let db = {};
    if (fs.existsSync(DB_PATH)) {
      const data = fs.readFileSync(DB_PATH, 'utf8');
      db = JSON.parse(data || '{}');
    }
    
    db[commandId] = {
      processed_at: new Date().toISOString(),
      sender_id: payload.sender_id,
      reply_message: payload.reply_message,
      event_id: payload.event_id
    };
    
    fs.writeFileSync(DB_PATH, JSON.stringify(db, null, 2), 'utf8');
    console.log(`[Database-Service] Đã ghi nhận xử lý thành công command_id: ${commandId}`);
  } catch (err) {
    console.error('[Database-Service] Lỗi khi lưu command_id:', err.message);
  }
}

module.exports = {
  hasCommand,
  saveCommand
};
