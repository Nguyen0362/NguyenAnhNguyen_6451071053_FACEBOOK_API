const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

// 1. Cấu hình đường dẫn
const WEBHOOK_SVC_PORT = 3001;
const LIFECYCLE_DB = path.join(__dirname, 'core-service/lifecycle_db.json');
const FACEBOOK_DB = path.join(__dirname, '../facebook_api/facebook_db.json');
const SLACK_ALERTS_LOG = path.join(__dirname, 'alert-service/logs/slack_alerts.log');

// Đọc FB_APP_SECRET từ file .env của webhook-service
let appSecret = 'mock_secret_key_for_testing_purposes_only'; // Fallback
try {
  const envPath = path.join(__dirname, 'webhook-service/.env');
  if (fs.existsSync(envPath)) {
    const envContent = fs.readFileSync(envPath, 'utf8');
    const match = envContent.match(/^FB_APP_SECRET\s*=\s*(.*)$/m);
    if (match && match[1]) {
      appSecret = match[1].trim();
    }
  }
} catch (err) {
  console.warn('[Test] Không đọc được file .env, dùng APP_SECRET mặc định');
}

/**
 * Gửi webhook giả lập Facebook gửi comment tới webhook-service
 */
function sendWebhookComment(messageText, senderId, commentId) {
  const payload = {
    object: 'page',
    entry: [
      {
        id: 'page_12345',
        time: Date.now(),
        changes: [
          {
            field: 'feed',
            value: {
              item: 'comment',
              verb: 'add',
              comment_id: commentId,
              parent_id: 'post_112233',
              post_id: 'post_112233',
              sender_id: senderId,
              from: {
                id: senderId,
                name: 'Khách Hàng Kiểm Thử'
              },
              message: messageText,
              created_time: Math.floor(Date.now() / 1000)
            }
          }
        ]
      }
    ]
  };

  const bodyStr = JSON.stringify(payload);
  const signature = crypto
    .createHmac('sha256', appSecret)
    .update(bodyStr)
    .digest('hex');

  const options = {
    hostname: 'localhost',
    port: WEBHOOK_SVC_PORT,
    path: '/webhook',
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Hub-Signature-256': `sha256=${signature}`,
      'Content-Length': Buffer.byteLength(bodyStr)
    }
  };

  return new Promise((resolve, reject) => {
    const req = http.request(options, (res) => {
      let data = '';
      res.on('data', (chunk) => data += chunk);
      res.on('end', () => resolve({ statusCode: res.statusCode, body: data }));
    });
    req.on('error', (err) => reject(err));
    req.write(bodyStr);
    req.end();
  });
}

/**
 * Đọc trạng thái sự kiện từ lifecycle_db.json
 */
function getEventFromLifecycleDb(eventId) {
  if (!fs.existsSync(LIFECYCLE_DB)) return null;
  try {
    const data = JSON.parse(fs.readFileSync(LIFECYCLE_DB, 'utf8'));
    return data[eventId] || null;
  } catch (err) {
    return null;
  }
}

/**
 * Đọc phản hồi gửi thành công từ facebook_db.json
 */
function getReplyFromFacebookDb(eventId) {
  if (!fs.existsSync(FACEBOOK_DB)) return null;
  try {
    const data = JSON.parse(fs.readFileSync(FACEBOOK_DB, 'utf8'));
    // Tìm bản ghi có event_id khớp
    const command = Object.values(data).find(cmd => cmd.event_id === eventId);
    return command || null;
  } catch (err) {
    return null;
  }
}

/**
 * Chờ đợi trạng thái vòng đời đạt một trong các trạng thái mong muốn
 */
function waitForEventState(eventId, expectedStates, timeoutMs = 20000) {
  return new Promise((resolve) => {
    const start = Date.now();
    const interval = setInterval(() => {
      const event = getEventFromLifecycleDb(eventId);
      if (event && expectedStates.includes(event.current_state)) {
        clearInterval(interval);
        resolve(event);
      } else if (Date.now() - start > timeoutMs) {
        clearInterval(interval);
        resolve(event);
      }
    }, 500);
  });
}

/**
 * Kiểm tra xem log cảnh báo Slack có chứa thông tin lỗi của eventId hay không
 */
function checkSlackAlertLog(eventId) {
  if (!fs.existsSync(SLACK_ALERTS_LOG)) return false;
  try {
    const content = fs.readFileSync(SLACK_ALERTS_LOG, 'utf8');
    return content.includes(eventId);
  } catch (err) {
    return false;
  }
}

/**
 * Hàm sleep
 */
const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms));

/**
 * HÀM CHẠY KIỂM THỬ E2E CHÍNH
 */
async function runTests() {
  console.log('==================================================================');
  console.log('       KỊCH BẢN KIỂM THỬ E2E TỰ ĐỘNG - BÀI 3 HỆ THỐNG PHÂN TÁN     ');
  console.log('==================================================================\n');

  console.log('Lưu ý: Đảm bảo các service đang chạy: webhook-service, core-service, retry-service, alert-service, backend-api.\n');

  const senderId = `user_test_${Math.random().toString(36).substr(2, 5)}`;
  console.log(`Đang chạy test với Sender ID: ${senderId}\n`);

  // ------------------------------------------------------------
  // CASE 1: CẢM XÚC TÍCH CỰC -> CẢM ƠN
  // ------------------------------------------------------------
  console.log('[CASE 1] Gửi bình luận tích cực: "Shop hỗ trợ rất nhanh, sản phẩm tuyệt vời!"');
  const commentId1 = `comment_pos_${Date.now()}`;
  await sendWebhookComment('Shop hỗ trợ rất nhanh, sản phẩm tuyệt vời!', senderId, commentId1);
  console.log('-> Đã gửi webhook. Đang chờ xử lý...');
  
  let event1 = await waitForEventState(commentId1, ['processed', 'ignored']);
  if (event1 && event1.current_state === 'processed') {
    console.log('✔ Sự kiện đã được xử lý (PROCESSED) trong core-service.');
    // Chờ 2 giây để backend-api consume và lưu DB
    await sleep(2000);
    const fbReply = getReplyFromFacebookDb(commentId1);
    if (fbReply && fbReply.reply_message === 'Cảm ơn bạn đã ủng hộ shop!') {
      console.log(`✔ [Thành công] Backend-API gửi phản hồi: "${fbReply.reply_message}"`);
    } else {
      console.log('❌ [Thất bại] Không tìm thấy phản hồi phù hợp trong facebook_db.json. Phản hồi thực tế:', fbReply);
    }
  } else {
    console.log('❌ [Thất bại] Sự kiện không chuyển sang trạng thái PROCESSED.');
  }
  console.log('------------------------------------------------------------------\n');

  // ------------------------------------------------------------
  // CASE 2: CẢM XÚC TIÊU CỰC -> XIN LỖI
  // ------------------------------------------------------------
  console.log('[CASE 2] Gửi bình luận tiêu cực: "Mình chờ quá lâu rồi, thái độ phục vụ rất tệ"');
  const commentId2 = `comment_neg_${Date.now()}`;
  await sendWebhookComment('Mình chờ quá lâu rồi, thái độ phục vụ rất tệ', senderId, commentId2);
  console.log('-> Đã gửi webhook. Đang chờ xử lý...');
  
  let event2 = await waitForEventState(commentId2, ['processed', 'ignored']);
  if (event2 && event2.current_state === 'processed') {
    console.log('✔ Sự kiện đã được xử lý (PROCESSED) trong core-service.');
    await sleep(2000);
    const fbReply = getReplyFromFacebookDb(commentId2);
    if (fbReply && fbReply.reply_message === 'Rất xin lỗi vì trải nghiệm chưa tốt, bên mình sẽ kiểm tra ngay.') {
      console.log(`✔ [Thành công] Backend-API gửi phản hồi: "${fbReply.reply_message}"`);
    } else {
      console.log('❌ [Thất bại] Không tìm thấy phản hồi phù hợp trong facebook_db.json. Phản hồi thực tế:', fbReply);
    }
  } else {
    console.log('❌ [Thất bại] Sự kiện không chuyển sang trạng thái PROCESSED.');
  }
  console.log('------------------------------------------------------------------\n');

  // ------------------------------------------------------------
  // CASE 3: SPAM BÌNH LUẬN -> ẨN BÌNH LUẬN
  // ------------------------------------------------------------
  console.log('[CASE 3] Gửi bình luận chứa link spam quảng cáo: "Xem ngay clip hot http://scam-link.vn"');
  const commentId3 = `comment_spam_${Date.now()}`;
  await sendWebhookComment('Xem ngay clip hot http://scam-link.vn', senderId, commentId3);
  console.log('-> Đã gửi webhook. Đang chờ xử lý...');
  
  let event3 = await waitForEventState(commentId3, ['hidden', 'pending_review', 'ignored']);
  if (event3 && (event3.current_state === 'hidden' || event3.current_state === 'pending_review')) {
    console.log(`✔ [Thành công] Phát hiện Spam. Bình luận đã được tự động ẩn hoặc đưa vào review (Trạng thái: ${event3.current_state}).`);
    const fbReply = getReplyFromFacebookDb(commentId3);
    if (!fbReply) {
      console.log('✔ [Thành công] Không có phản hồi tự động gửi cho spam.');
    } else {
      console.log('❌ [Thất bại] Phát hiện có phản hồi tự động cho comment spam:', fbReply);
    }
  } else {
    console.log('❌ [Thất bại] Trạng thái thực tế:', event3 ? event3.current_state : 'Không tìm thấy sự kiện');
  }
  console.log('------------------------------------------------------------------\n');

  // ------------------------------------------------------------
  // CASE 4: LỖI TẠM THỜI (TIMEOUT) -> RETRY (1s, 2s, 4s) -> DLQ -> ALERT
  // ------------------------------------------------------------
  console.log('[CASE 4] Gửi bình luận gây lỗi timeout (Recoverable): "Giá bao nhiêu? trigger_timeout"');
  const commentId4 = `comment_timeout_${Date.now()}`;
  
  // Xóa log alert cũ nếu có để tránh nhiễu
  if (fs.existsSync(SLACK_ALERTS_LOG)) {
    try { fs.writeFileSync(SLACK_ALERTS_LOG, '', 'utf8'); } catch (err) {}
  }

  await sendWebhookComment('Giá bao nhiêu? trigger_timeout', senderId, commentId4);
  console.log('-> Đã gửi webhook. Đang chờ tiến trình Retry thực hiện...');

  // Chờ đợi message chạy qua retry (1s, 2s, 4s = tổng ~7s) và chuyển sang DLQ (~15s tối đa)
  let event4 = await waitForEventState(commentId4, ['dlq'], 25000);
  if (event4 && event4.current_state === 'dlq') {
    console.log('✔ [Thành công] Sự kiện đã đi qua các lần thử lại và chuyển sang trạng thái DLQ.');
    
    // Đếm xem có đúng 3 lần retry_reply trong lịch sử hay không
    const retries = event4.history.filter(h => h.state === 'retrying_reply');
    console.log(`✔ Số lần thực hiện Retry: ${retries.length} lần.`);
    retries.forEach((r, idx) => {
      console.log(`  - Lần ${idx + 1}: delay ${r.details.next_delay}ms`);
    });

    // Kiểm tra log Slack alert E2E
    await sleep(1000); // Chờ Alert-Service ghi file
    const alertFired = checkSlackAlertLog(commentId4);
    if (alertFired) {
      console.log('✔ [Thành công] Prometheus & Alertmanager đã phát hiện offset tăng và gửi cảnh báo Slack (Logged E2E).');
    } else {
      console.log('❌ [Thất bại] Không tìm thấy log cảnh báo Slack cho sự kiện này.');
    }
  } else {
    console.log('❌ [Thất bại] Sự kiện không chuyển sang trạng thái DLQ. Trạng thái hiện tại:', event4 ? event4.current_state : 'N/A');
  }
  console.log('------------------------------------------------------------------\n');

  // ------------------------------------------------------------
  // CASE 5: LỖI KHÔNG THỂ KHÔI PHỤC (OAUTH) -> VÀO THẲNG DLQ -> ALERT
  // ------------------------------------------------------------
  console.log('[CASE 5] Gửi bình luận lỗi OAuth (Unrecoverable): "Giá bao nhiêu? trigger_error"');
  const commentId5 = `comment_oauth_${Date.now()}`;
  await sendWebhookComment('Giá bao nhiêu? trigger_error', senderId, commentId5);
  console.log('-> Đã gửi webhook. Đang chờ xử lý...');

  // Lỗi OAuth đi thẳng vào DLQ nên sẽ chuyển trạng thái rất nhanh (< 3 giây)
  let event5 = await waitForEventState(commentId5, ['dlq'], 10000);
  if (event5 && event5.current_state === 'dlq') {
    const retries = event5.history.filter(h => h.state === 'retrying_reply');
    if (retries.length === 0) {
      console.log('✔ [Thành công] Sự kiện đi thẳng vào DLQ mà không qua bất kỳ lần Retry nào (Không retry vô hạn lỗi OAuth).');
      
      const alertFired = checkSlackAlertLog(commentId5);
      if (alertFired) {
        console.log('✔ [Thành công] Đã kích hoạt cảnh báo Slack thành công.');
      } else {
        console.log('❌ [Thất bại] Không thấy log cảnh báo Slack.');
      }
    } else {
      console.log('❌ [Thất bại] Lỗi không thể khôi phục nhưng vẫn bị retry:', retries.length, 'lần.');
    }
  } else {
    console.log('❌ [Thất bại] Sự kiện không nằm trong DLQ.');
  }
  console.log('------------------------------------------------------------------\n');

  // ------------------------------------------------------------
  // CASE 6: CIRCUIT BREAKER (5 LỖI LIÊN TIẾP -> MỞ MẠCH -> CHẶN NGAY -> COOLDOWN -> HALF-OPEN)
  // ------------------------------------------------------------
  console.log('[CASE 6] Kiểm tra Circuit Breaker');
  console.log('1. Gửi liên tiếp 5 request lỗi để kích hoạt Circuit Breaker chuyển sang trạng thái OPEN:');
  
  for (let i = 1; i <= 5; i++) {
    const cid = `comment_cb_err_${i}_${Date.now()}`;
    await sendWebhookComment(`Lỗi thứ ${i} trigger_timeout`, senderId, cid);
    await sleep(800); // Khoảng cách nhỏ giữa các request
  }
  console.log('-> Đã gửi 5 request lỗi.');
  await sleep(2000); // Chờ backend-api xử lý xong 5 lỗi

  console.log('\n2. Gửi request thứ 6 (bình thường): "Shop ơi"');
  const commentId6 = `comment_cb_block_${Date.now()}`;
  await sendWebhookComment('Shop ơi', senderId, commentId6);
  
  // Request thứ 6 sẽ bị Circuit Breaker chặn ngay lập tức. Vì nó bị chặn ở backend-api, nó trả về lỗi và chuyển ngay vào DLQ.
  let event6 = await waitForEventState(commentId6, ['dlq'], 10000);
  if (event6 && event6.current_state === 'dlq') {
    console.log('✔ [Thành công] Request thứ 6 bị chặn ngay lập tức và đưa vào DLQ.');
    if (event6.history[2] && event6.history[2].details && event6.history[2].details.error) {
      const errorMsg = event6.history[2].details.error;
      if (errorMsg.includes('CircuitBreaker is OPEN')) {
        console.log(`✔ [Thành công] Chi tiết lỗi chặn: "${errorMsg}"`);
      } else {
        console.log(`❌ [Cảnh báo] Lỗi thực tế không phải do Circuit Breaker: "${errorMsg}"`);
      }
    }
  } else {
    console.log('❌ [Thất bại] Request thứ 6 không chuyển sang DLQ, trạng thái:', event6 ? event6.current_state : 'N/A');
  }

  console.log('\n3. Chờ 30 giây thời gian cool-down kết thúc...');
  // Chờ 30 giây để Circuit Breaker tự động chuyển sang HALF-OPEN
  await sleep(31000);

  console.log('\n4. Gửi request thứ 7 (bình thường) ở trạng thái HALF-OPEN: "Sản phẩm tốt lắm shop"');
  const commentId7 = `comment_cb_half_${Date.now()}`;
  await sendWebhookComment('Sản phẩm tốt lắm shop', senderId, commentId7);
  console.log('-> Đã gửi. Chờ xử lý...');

  let event7 = await waitForEventState(commentId7, ['processed'], 10000);
  if (event7 && event7.current_state === 'processed') {
    await sleep(2000);
    const fbReply = getReplyFromFacebookDb(commentId7);
    if (fbReply) {
      console.log('✔ [Thành công] Circuit Breaker chuyển sang HALF-OPEN, cho phép thử và thành công -> ĐÓNG MẠCH (CLOSED) lại.');
      console.log(`   Phản hồi gửi thành công: "${fbReply.reply_message}"`);
    } else {
      console.log('❌ [Thất bại] Không tìm thấy phản hồi của request thứ 7 trong facebook_db.json.');
    }
  } else {
    console.log('❌ [Thất bại] Request thứ 7 thất bại hoặc bị chặn, trạng thái:', event7 ? event7.current_state : 'N/A');
  }

  console.log('\n==================================================================');
  console.log('                    KẾT THÚC KỊCH BẢN KIỂM THỬ E2E                ');
  console.log('==================================================================');
}

runTests().catch(err => {
  console.error('[Test] Gặp lỗi nghiêm trọng trong kịch bản kiểm thử:', err);
});
