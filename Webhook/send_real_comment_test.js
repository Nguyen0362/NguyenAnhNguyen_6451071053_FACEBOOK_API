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

// Lấy thông tin Page ID thật từ facebook_api/.env
let realPageId = '996159010257094';
try {
  const fbEnvPath = path.join(__dirname, '../facebook_api/.env');
  if (fs.existsSync(fbEnvPath)) {
    const envContent = fs.readFileSync(fbEnvPath, 'utf8');
    const match = envContent.match(/^FB_PAGE_ID\s*=\s*(.*)$/m);
    if (match && match[1]) {
      realPageId = match[1].trim();
    }
  }
} catch (err) {
  console.warn('Không đọc được file .env của facebook_api, dùng Page ID mặc định:', err.message);
}

/**
 * Hàm gửi request POST webhook giả lập Facebook gửi sang webhook-service (cổng 3001)
 * sử dụng ID bình luận thật và ID Page thật.
 */
function sendRealWebhookEvent(commentId, messageText, senderId = 'user_real_123') {
  // Tách post_id từ commentId (commentId có dạng: {post_id}_{comment_id})
  const postId = commentId.split('_')[0] || '122113526210736294';

  const payload = {
    object: 'page',
    entry: [
      {
        id: realPageId,
        time: Date.now(),
        changes: [
          {
            field: 'feed',
            value: {
              item: 'comment',
              verb: 'add',
              comment_id: commentId,
              parent_id: postId,
              post_id: postId,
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

async function run() {
  const args = process.argv.slice(2);
  const commentId = args[0] || '122113526210736294_1236488898434755'; // Sử dụng ID comment thật đã phát hiện
  const messageText = args.slice(1).join(' ') || 'Shop ơi cái này bao nhiêu tiền vậy?';

  console.log('==================================================');
  console.log(' GIẢ LẬP SỰ KIỆN WEBHOOK VỚI COMMENT THẬT');
  console.log('==================================================\n');
  console.log(`Page ID: ${realPageId}`);
  console.log(`Comment ID cần trả lời: ${commentId}`);
  console.log(`Nội dung bình luận giả lập: "${messageText}"`);

  try {
    const res = await sendRealWebhookEvent(commentId, messageText);
    console.log(`\nKết quả gửi webhook tới port 3001: HTTP ${res.statusCode} - ${res.body}`);
    console.log('\n[!] Gửi webhook thành công! Hãy xem các terminal khác để kiểm tra xem bot đã tự động trả lời thật trên Facebook chưa.');
  } catch (err) {
    console.error('Lỗi khi gửi webhook:', err.message);
  }
}

run();
