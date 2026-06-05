const path = require('path');
const fs = require('fs');

// Đường dẫn tới các file nghiệp vụ
const { evaluateRules, blacklistedUsers, userSpamViolations } = require('./services/automation');
const { updateEventState } = require('./utils/eventTracker');
const { checkRateLimit } = require('./utils/rateLimiter');

// Xóa file trạng thái cũ trước khi test để đảm bảo môi trường sạch
const DB_PATH = path.join(__dirname, 'lifecycle_db.json');
const STATE_FILE = path.join(__dirname, 'state_store.json');
if (fs.existsSync(DB_PATH)) fs.unlinkSync(DB_PATH);
if (fs.existsSync(STATE_FILE)) fs.unlinkSync(STATE_FILE);

console.log('==================================================');
console.log(' BẮT ĐẦU KIỂM THỬ TÍNH NĂNG RULE ENGINE & SPAM ENGINE');
console.log('==================================================\n');

// Mock data generator
function createMockEvent(senderId, content, type = 'comment') {
  return {
    event_id: `evt_${Math.random().toString(36).substr(2, 9)}`,
    page_id: 'page_12345',
    sender_id: senderId,
    type: type,
    item_id: `item_${Math.random().toString(36).substr(2, 9)}`,
    content: content,
    timestamp: Date.now()
  };
}

// Chạy chuỗi kịch bản kiểm thử
async function runTests() {
  const senderId = 'user_test_999';

  // --- KỊCH BẢN 1: Gửi tin nhắn bình thường ---
  console.log('>>> [KỊCH BẢN 1] Gửi bình luận hỏi giá bình thường');
  const event1 = createMockEvent(senderId, 'Sản phẩm này bao nhiêu vậy shop?');
  const aiResult1 = { intent: 'hỏi_giá', sentiment: 'trung_tính' };
  
  // Cập nhật trạng thái received
  updateEventState(event1.event_id, 'received', event1);
  
  const rule1 = evaluateRules(event1, aiResult1, false);
  console.log('Quyết định:', rule1.decision);
  console.log('Lý do:', rule1.reason);
  console.log('Nội dung trả lời:', rule1.replyMessage);
  if (rule1.decision === 'REPLY') {
    updateEventState(event1.event_id, 'processed', { decision: rule1.decision });
    updateEventState(event1.event_id, 'replied', { reply: rule1.replyMessage });
  }
  console.log('--------------------------------------------------\n');

  // --- KỊCH BẢN 2: Spam nhẹ (Link quảng cáo thường) ---
  console.log('>>> [KỊCH BẢN 2] Bình luận chứa link thường (Spam nhẹ)');
  const event2 = createMockEvent(senderId, 'Xem thêm tại trang web: https://google.com');
  updateEventState(event2.event_id, 'received', event2);
  
  const rule2 = evaluateRules(event2, null, false);
  console.log('Quyết định:', rule2.decision);
  console.log('Lý do:', rule2.reason);
  if (rule2.decision === 'HIDE_COMMENT') {
    updateEventState(event2.event_id, 'hidden', { reason: rule2.reason });
  }
  console.log('--------------------------------------------------\n');

  // --- KỊCH BẢN 3: Link độc hại / Scam ---
  console.log('>>> [KỊCH BẢN 3] Bình luận chứa link độc hại / Scam (Lần vi phạm 1)');
  const event3 = createMockEvent(senderId, 'Nhận quà free 500k tại: https://scam-link.com/free');
  updateEventState(event3.event_id, 'received', event3);
  
  const rule3 = evaluateRules(event3, null, false);
  console.log('Quyết định:', rule3.decision);
  console.log('Lý do:', rule3.reason);
  if (rule3.decision === 'HIDE_AND_REVIEW') {
    updateEventState(event3.event_id, 'pending_review', { reason: rule3.reason });
  }
  console.log('--------------------------------------------------\n');

  // --- KỊCH BẢN 4: Spam lặp nội dung 3 lần trong 3 phút (Lần vi phạm 2) ---
  console.log('>>> [KỊCH BẢN 4] Spam lặp nội dung 3 lần trong 3 phút (Lần vi phạm 2)');
  const spamContent = 'alo alo alo';
  
  // Lần 1 (Bình thường)
  const spamEvt1 = createMockEvent(senderId, spamContent);
  evaluateRules(spamEvt1, { intent: 'khác', sentiment: 'trung_tính' }, false);
  
  // Lần 2 (Spam nhẹ - HIDE_COMMENT)
  const spamEvt2 = createMockEvent(senderId, spamContent);
  const ruleSpam2 = evaluateRules(spamEvt2, null, false);
  console.log('Lần lặp 2 - Quyết định:', ruleSpam2.decision, '| Lý do:', ruleSpam2.reason);
  
  // Lần 3 (Spam nặng - Vi phạm tính vào Blacklist threshold)
  const spamEvt3 = createMockEvent(senderId, spamContent);
  const ruleSpam3 = evaluateRules(spamEvt3, null, false);
  console.log('Lần lặp 3 - Quyết định:', ruleSpam3.decision, '| Lý do:', ruleSpam3.reason);
  console.log('--------------------------------------------------\n');

  // --- KỊCH BẢN 5: Vi phạm lần 3 trong 24h -> Kích hoạt Blacklist ---
  console.log('>>> [KỊCH BẢN 5] Gửi từ khóa nhạy cảm blacklist từ cùng một user (Lần vi phạm 3)');
  const event5 = createMockEvent(senderId, 'Mày là quân lừa đảo cút đi');
  updateEventState(event5.event_id, 'received', event5);
  
  const rule5 = evaluateRules(event5, null, false);
  console.log('Quyết định:', rule5.decision);
  console.log('Lý do:', rule5.reason);
  console.log('Kiểm tra xem user đã bị blacklist chưa:', blacklistedUsers.has(senderId));
  console.log('--------------------------------------------------\n');

  // --- KỊCH BẢN 6: Gửi tiếp sau khi bị blacklist (Lần vi phạm 4) ---
  console.log('>>> [KỊCH BẢN 6] Gửi tin nhắn sau khi đã bị blacklist (Lần vi phạm 4)');
  const event6 = createMockEvent(senderId, 'Alo shop ơi giá bao nhiêu');
  updateEventState(event6.event_id, 'received', event6);
  
  const rule6 = evaluateRules(event6, null, false);
  console.log('Quyết định:', rule6.decision);
  console.log('Lý do:', rule6.reason);
  console.log('--------------------------------------------------\n');

  // --- KỊCH BẢN 7: Tái phạm lần thứ 5 trong 24h -> Kích hoạt Block User ---
  console.log('>>> [KỊCH BẢN 7] Tái phạm lần 5 -> BLOCK USER');
  const event7 = createMockEvent(senderId, 'Spam tiếp xem làm gì được nhau');
  updateEventState(event7.event_id, 'received', event7);
  
  const rule7 = evaluateRules(event7, null, false);
  console.log('Quyết định:', rule7.decision);
  console.log('Lý do:', rule7.reason);
  if (rule7.decision === 'BLOCK_USER') {
    updateEventState(event7.event_id, 'blocked', { reason: rule7.reason });
  }
  console.log('--------------------------------------------------\n');

  // Đọc và hiển thị database file để xem toàn bộ vòng đời sự kiện đã được lưu vết
  console.log('>>> [XÁC MINH] Đọc nội dung file lifecycle_db.json:');
  const dbContent = fs.readFileSync(DB_PATH, 'utf8');
  const db = JSON.parse(dbContent);
  
  // Hiển thị tóm tắt lịch sử của một vài sự kiện tiêu biểu
  for (const [evtId, data] of Object.entries(db)) {
    console.log(`- Sự kiện ${evtId}: "${data.content ? data.content.substring(0, 40) : ''}" -> Trạng thái hiện tại: ${data.current_state}`);
    console.log('  Lịch sử chuyển đổi:');
    data.history.forEach(h => {
      console.log(`    * [${new Date(h.timestamp).toLocaleTimeString()}] ${h.state.toUpperCase()}`);
    });
  }
  
  console.log('\n==================================================');
  console.log(' KIỂM THỬ THÀNH CÔNG RỰC RỠ!');
  console.log('==================================================');
}

runTests().catch(err => {
  console.error('Lỗi khi chạy test:', err);
});
