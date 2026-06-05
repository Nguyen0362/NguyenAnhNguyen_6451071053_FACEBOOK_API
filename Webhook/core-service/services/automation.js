const fs = require('fs');
const path = require('path');

const STATE_FILE = path.join(__dirname, '../state_store.json');

// Bộ lọc từ khóa Blacklist nội bộ (các từ nhạy cảm, chửi bậy, đối thủ chơi xấu...)
const KEYWORD_BLACKLIST = [
  'lừa đảo',
  'scam',
  'chất lượng tồi',
  'đm',
  'clm',
  'cút',
  'bán đắt'
];

// Lưu trữ tạm thời tin nhắn gần đây để phát hiện Spam lặp nội dung
const recentUserContents = new Map(); // Key: sender_id, Value: Array of { content, timestamp }
const REPEAT_SPAM_WINDOW_MS = 3 * 60 * 1000; // 3 phút
const REPEAT_LIMIT = 3; // Lặp lại cùng 1 nội dung 3 lần trong 3 phút là spam

// Danh sách đen và lịch sử vi phạm được lưu trữ lâu dài
let blacklistedUsers = new Set();
let userSpamViolations = new Map(); // Key: sender_id, Value: Array of timestamps (ms)
const SPAM_VIOLATION_WINDOW_MS = 24 * 60 * 60 * 1000; // 24 giờ

/**
 * Tải trạng thái spam và blacklist từ file để tránh mất dữ liệu khi restart.
 */
function loadState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      const raw = fs.readFileSync(STATE_FILE, 'utf8');
      const data = JSON.parse(raw);
      if (Array.isArray(data.blacklistedUsers)) {
        blacklistedUsers = new Set(data.blacklistedUsers);
      }
      if (data.userSpamViolations && typeof data.userSpamViolations === 'object') {
        userSpamViolations = new Map(Object.entries(data.userSpamViolations));
      }
      console.log('[SpamEngine] Đã tải thành công file trạng thái state_store.json');
    }
  } catch (err) {
    console.error('[SpamEngine] Lỗi khi tải state_store.json:', err.message);
  }
}

/**
 * Lưu trạng thái hiện tại xuống file.
 */
function saveState() {
  try {
    const data = {
      blacklistedUsers: Array.from(blacklistedUsers),
      userSpamViolations: Object.fromEntries(userSpamViolations)
    };
    fs.writeFileSync(STATE_FILE, JSON.stringify(data, null, 2), 'utf8');
  } catch (err) {
    console.error('[SpamEngine] Lỗi khi ghi state_store.json:', err.message);
  }
}

// Tải trạng thái khi load module
loadState();

/**
 * Ghi nhận một lần vi phạm spam của người dùng.
 * Nếu vi phạm >= 3 lần trong 24 giờ -> Đưa vào blacklist nội bộ.
 * 
 * @param {string} senderId - ID người dùng
 * @returns {number} Số lần vi phạm trong 24 giờ qua
 */
function recordViolation(senderId) {
  const now = Date.now();
  if (!userSpamViolations.has(senderId)) {
    userSpamViolations.set(senderId, []);
  }

  const history = userSpamViolations.get(senderId);
  history.push(now);

  // Lọc bỏ các vi phạm cũ hơn 24 giờ
  const filtered = history.filter(ts => now - ts < SPAM_VIOLATION_WINDOW_MS);
  userSpamViolations.set(senderId, filtered);

  const violationCount = filtered.length;
  console.log(`[SpamEngine] Người dùng ${senderId} có ${violationCount} lần vi phạm trong 24 giờ qua.`);

  if (violationCount >= 3 && !blacklistedUsers.has(senderId)) {
    blacklistedUsers.add(senderId);
    console.warn(`[SpamEngine] [Blacklist] Người dùng ${senderId} đã vi phạm 3 lần trong 24h. Đã đưa vào blacklist nội bộ.`);
  }

  saveState();
  return violationCount;
}

/**
 * Phân tích và quyết định hành động tự động.
 * 
 * @param {Object} event - Sự kiện gốc đã chuẩn hóa
 * @param {Object} aiResult - Kết quả từ dịch vụ AI { intent, sentiment }
 * @param {boolean} isRateLimited - Trạng thái giới hạn tần suất của sender (từ Rate Limiter)
 * @returns {Object} Quyết định xử lý { decision: string, replyMessage?: string, reason: string }
 */
function evaluateRules(event, aiResult, isRateLimited) {
  const { content, sender_id, type } = event;
  const lowerContent = content.toLowerCase().trim();

  // --- LUẬT 1: KIỂM TRA BLACKLIST VÀ TÁI PHẠM NHIỀU LẦN ---
  const isBlacklisted = blacklistedUsers.has(sender_id);
  const violations = userSpamViolations.get(sender_id) || [];
  const now = Date.now();
  const filteredViolations = violations.filter(ts => now - ts < SPAM_VIOLATION_WINDOW_MS);
  const totalViolations = filteredViolations.length;

  if (isBlacklisted || totalViolations >= 3) {
    // Nếu người gửi tiếp tục nhắn tin sau khi đã vi phạm nhiều lần
    const currentViolations = recordViolation(sender_id);

    // Nếu tổng số lần vi phạm trong 24h >= 5 -> Yêu cầu BLOCK TÀI KHOẢN
    if (currentViolations >= 5) {
      return {
        decision: 'BLOCK_USER',
        reason: `Tài khoản ${sender_id} tái phạm cực kỳ nhiều lần (${currentViolations} lần vi phạm trong 24h). Yêu cầu block qua API hoặc thủ công.`
      };
    }

    return {
      decision: 'IGNORE',
      reason: `Tài khoản nằm trong blacklist nội bộ do vi phạm ${totalViolations} lần trong 24h. Không gửi auto reply.`
    };
  }

  // --- LUẬT 2: KIỂM TRA BOT SPAM (RATE LIMIT) ---
  if (isRateLimited) {
    const currentViolations = recordViolation(sender_id);
    if (currentViolations >= 5) {
      return {
        decision: 'BLOCK_USER',
        reason: `Tài khoản ${sender_id} tái phạm nhiều lần qua Rate Limit (${currentViolations} lần vi phạm trong 24h). Yêu cầu block.`
      };
    }
    return {
      decision: 'HIDE_AND_REVIEW',
      reason: 'Phát hiện hành vi bot spam rõ ràng (vượt ngưỡng tần suất Rate Limit). Ẩn bình luận và đẩy sang hàng chờ review.'
    };
  }

  // --- LUẬT 3: KIỂM TRA LINK ĐỘC HẠI, SCAM HOẶC BOT RÕ RÀNG ---
  const linkRegex = /(https?:\/\/[^\s]+|www\.[^\s]+)/gi;
  if (linkRegex.test(content)) {
    // Danh sách từ khóa nghi ngờ scam, độc hại
    const scamKeywords = ['scam', 'lừa đảo', 'quà', 'miễn phí', 'free', 'cờ bạc', 'tài xỉu', 'hack', 'nạp thẻ', 'click', 'giveaway', 'nhận card'];
    const containsScamKeyword = scamKeywords.some(word => lowerContent.includes(word));

    if (containsScamKeyword) {
      const currentViolations = recordViolation(sender_id);
      if (currentViolations >= 5) {
        return {
          decision: 'BLOCK_USER',
          reason: `Tài khoản ${sender_id} liên tục spam link độc hại. Yêu cầu block.`
        };
      }
      return {
        decision: 'HIDE_AND_REVIEW',
        reason: 'Nội dung chứa liên kết quảng cáo nghi ngờ scam/độc hại. Ẩn bình luận và đẩy sang hàng chờ review.'
      };
    } else {
      // Spam nhẹ: Chỉ chứa liên kết thường
      return {
        decision: type === 'comment' ? 'HIDE_COMMENT' : 'IGNORE',
        reason: 'Spam nhẹ: Nội dung chứa liên kết thường.'
      };
    }
  }

  // --- LUẬT 4: KIỂM TRA SPAM LẶP NỘI DUNG LIÊN TỤC ---
  if (!recentUserContents.has(sender_id)) {
    recentUserContents.set(sender_id, [{ content: lowerContent, timestamp: now }]);
  } else {
    let history = recentUserContents.get(sender_id);
    history = history.filter(item => now - item.timestamp < REPEAT_SPAM_WINDOW_MS);
    history.push({ content: lowerContent, timestamp: now });
    recentUserContents.set(sender_id, history);

    // Đếm số lần lặp lại nội dung giống hệt nhau
    const identicalCount = history.filter(item => item.content === lowerContent).length;

    if (identicalCount >= REPEAT_LIMIT) {
      const currentViolations = recordViolation(sender_id);
      if (currentViolations >= 5) {
        return {
          decision: 'BLOCK_USER',
          reason: `Tài khoản ${sender_id} spam lặp nội dung liên tục nhiều lần. Yêu cầu block.`
        };
      }
      return {
        decision: type === 'comment' ? 'HIDE_COMMENT' : 'IGNORE',
        reason: `Spam lặp lại nội dung giống hệt nhau ${identicalCount} lần trong 3 phút.`
      };
    } else if (identicalCount === 2) {
      // Spam nhẹ: lặp lại 2 lần trong 3 phút
      return {
        decision: type === 'comment' ? 'HIDE_COMMENT' : 'IGNORE',
        reason: 'Spam nhẹ: Lặp lại nội dung 2 lần trong 3 phút.'
      };
    }
  }

  // --- LUẬT 5: KIỂM TRA TỪ KHÓA NHẠY CẢM BLACKLIST ---
  const containsBlacklist = KEYWORD_BLACKLIST.some(word => lowerContent.includes(word));
  if (containsBlacklist) {
    const currentViolations = recordViolation(sender_id);
    if (currentViolations >= 5) {
      return {
        decision: 'BLOCK_USER',
        reason: `Tài khoản ${sender_id} liên tục vi phạm bộ từ khóa nhạy cảm. Yêu cầu block.`
      };
    }
    return {
      decision: 'IGNORE',
      reason: 'Vi phạm bộ từ khóa nhạy cảm trong Blacklist.'
    };
  }

  // --- LUẬT 6: NỘI DUNG PHẢN HỒI DỰA TRÊN AI ---
  let replyMessage = '';
  const { intent, sentiment } = aiResult || { intent: 'khác', sentiment: 'trung_tính' };

  if (sentiment === 'tích_cực') {
    replyMessage = 'Cảm ơn bạn đã ủng hộ shop!';
  } else if (sentiment === 'tiêu_cực') {
    replyMessage = 'Rất xin lỗi vì trải nghiệm chưa tốt, bên mình sẽ kiểm tra ngay.';
  } else {
    // sentiment === 'trung_tính' hoặc không xác định, sử dụng phản hồi theo ý định (Intent)
    switch (intent) {
      case 'hỏi_giá':
        replyMessage = 'Dạ shop đã gửi bảng giá chi tiết cùng với thông tin khuyến mãi hiện có vào mục inbox rồi ạ! Bạn check tin nhắn giúp shop nhé.';
        break;
      
      case 'khiếu_nại':
        replyMessage = 'Dạ thành thật xin lỗi bạn về trải nghiệm chưa tốt này. Shop đã chuyển thông tin của bạn tới bộ phận hỗ trợ khách hàng, nhân viên sẽ trực tiếp liên hệ hỗ trợ bạn trong vòng 5 phút nữa ạ!';
        break;

      case 'khen_ngợi':
        replyMessage = 'Cảm ơn bạn rất nhiều vì đã tin dùng sản phẩm của shop! Sự hài lòng của bạn là động lực rất lớn cho đội ngũ của shop. Chúc bạn một ngày tốt lành!';
        break;

      case 'khác':
      default:
        replyMessage = 'Dạ chào bạn, shop có thể hỗ trợ gì cho mình hôm nay ạ? Bạn cứ để lại lời nhắn, shop phản hồi ngay nhé.';
        break;
    }
  }

  return {
    decision: 'REPLY',
    replyMessage,
    reason: `Xử lý tự động theo Intent: ${intent} và Sentiment: ${sentiment}`
  };
}

// Dọn dẹp bộ nhớ định kỳ cho cache spam
setInterval(() => {
  const now = Date.now();
  for (const [senderId, history] of recentUserContents.entries()) {
    const validHistory = history.filter(item => now - item.timestamp < REPEAT_SPAM_WINDOW_MS);
    if (validHistory.length === 0) {
      recentUserContents.delete(senderId);
    } else {
      recentUserContents.set(senderId, validHistory);
    }
  }
}, 10 * 60 * 1000); // 10 phút dọn dẹp 1 lần

module.exports = {
  evaluateRules,
  blacklistedUsers,
  userSpamViolations
};
