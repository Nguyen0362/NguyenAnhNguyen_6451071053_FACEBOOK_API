const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

// Đọc FB_APP_SECRET từ file .env của webhook-service
let appSecret = 'mock_secret_key_for_testing_purposes_only'; // Fallback mặc định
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
  console.warn('Không đọc được file .env, dùng APP_SECRET mặc định:', err.message);
}

/**
 * Hàm gửi request POST webhook giả lập Facebook gửi sang webhook-service (cổng 3001)
 */
function sendWebhookEvent(messageText, senderId = 'user_real_123') {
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
              comment_id: `comment_real_${Math.random().toString(36).substr(2, 9)}`,
              parent_id: 'post_112233',
              post_id: 'post_112233',
              sender_id: senderId,
              from: {
                id: senderId,
                name: 'Khách Hàng Thực'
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
  
  // Tính toán chữ ký HMAC-SHA256 chuẩn từ FB_APP_SECRET
  const signature = crypto
    .createHmac('sha256', appSecret)
    .update(bodyStr)
    .digest('hex');

  const options = {
    hostname: 'localhost',
    port: 3001,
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
      res.on('end', () => {
        resolve({
          statusCode: res.statusCode,
          body: data
        });
      });
    });

    req.on('error', (err) => {
      reject(err);
    });

    req.write(bodyStr);
    req.end();
  });
}

// Chạy kiểm thử tự động hoặc gửi tin nhắn tự định nghĩa
async function run() {
  const args = process.argv.slice(2);
  const userMessage = args.join(' ');

  if (userMessage) {
    console.log(`>>> Gửi tin nhắn tùy chọn: "${userMessage}"`);
    try {
      const res = await sendWebhookEvent(userMessage);
      console.log(`Kết quả: HTTP ${res.statusCode} - ${res.body}`);
      console.log('\n[!] Đã gửi thành công! Hãy xem log ở terminal của webhook-service và core-service để kiểm tra.');
    } catch (err) {
      console.error('Lỗi khi gửi webhook:', err.message);
    }
    return;
  }

  console.log('==================================================');
  console.log(' KỊCH BẢN KIỂM THỬ HỆ THỐNG KAFKA & WEBHOOK E2E');
  console.log('==================================================\n');
  
  const testUser = `user_kafka_${Math.random().toString(36).substr(2, 5)}`;
  console.log(`Tạo người dùng ngẫu nhiên cho kịch bản: ${testUser}`);

  // LƯỢT 1: Tin nhắn hỏi giá bình thường
  console.log('\n[LƯỢT 1] Gửi tin nhắn bình thường: "Shop ơi cái này bao nhiêu tiền vậy?"');
  let res = await sendWebhookEvent('Shop ơi cái này bao nhiêu tiền vậy?', testUser);
  console.log(`Kết quả gửi webhook: HTTP ${res.statusCode} - ${res.body}`);

  // LƯỢT 2: Gửi link scam (Kích hoạt HIDE_AND_REVIEW)
  console.log('\n[LƯỢT 2] Gửi liên kết spam độc hại: "Nhận quà free 200k tại http://scam-link.vn"');
  res = await sendWebhookEvent('Nhận quà free 200k tại http://scam-link.vn', testUser);
  console.log(`Kết quả gửi webhook: HTTP ${res.statusCode} - ${res.body}`);

  // LƯỢT 3: Gửi tin nhắn lỗi timeout -> Kích hoạt cơ chế Retry & DLQ
  console.log('\n[LƯỢT 3] Gửi tin nhắn lỗi để kiểm tra Retry: "Giá bao nhiêu? trigger_timeout"');
  res = await sendWebhookEvent('Giá bao nhiêu? trigger_timeout', testUser);
  console.log(`Kết quả gửi webhook: HTTP ${res.statusCode} - ${res.body}`);

  console.log('\n==================================================');
  console.log(' ĐÃ HOÀN THÀNH GỬI CÁC SỰ KIỆN KIỂM THỬ');
  console.log('--------------------------------------------------');
  console.log('1. Hãy chuyển qua xem log ở Terminal của các service:');
  console.log('   - webhook-service (cổng 3001) -> Nhận & đẩy Kafka');
  console.log('   - core-service (cổng 3002) -> Phân tích AI & Automation');
  console.log('   - backend-api (cổng 3000) -> Gửi FB API, lưu Idempotency DB');
  console.log('   - retry-service (cổng 3003) -> Retry Backoff & DLQ');
  console.log('2. Kiểm tra các file dữ liệu lưu vết:');
  console.log('   - "core-service/lifecycle_db.json" -> Xem toàn bộ vòng đời');
  console.log('   - "facebook_api/facebook_db.json" -> Kiểm tra Idempotency Keys');
  console.log('   - "core-service/state_store.json" -> Xem Blacklist & vi phạm');
  console.log('==================================================');
}

run();
