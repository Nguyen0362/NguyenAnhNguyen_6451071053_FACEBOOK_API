require('dotenv').config();
const axios = require('axios');
const crypto = require('crypto');
const http = require('http');
const { Kafka, Partitioners } = require('kafkajs');

// ==========================================
// CẤU HÌNH
// ==========================================
const FB_PAGE_ID = process.env.FB_PAGE_ID;
const FB_PAGE_TOKEN = process.env.FB_PAGE_TOKEN;
const FB_APP_SECRET = process.env.FB_APP_SECRET;
const POLL_INTERVAL = parseInt(process.env.POLL_INTERVAL_MS) || 5000;
const KAFKA_BROKERS = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];
const FB_API_VERSION = 'v20.0';
const BASE_URL = `https://graph.facebook.com/${FB_API_VERSION}`;

// ==========================================
// KAFKA PRODUCER (đẩy trực tiếp vào raw_events)
// ==========================================
const kafka = new Kafka({
  clientId: 'comment-poller',
  brokers: KAFKA_BROKERS,
  retry: { initialRetryTime: 300, retries: 10 }
});
const producer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });

// ==========================================
// TRẠNG THÁI POLLING
// ==========================================

// Set lưu ID các bình luận đã xử lý để tránh gửi trùng
const processedCommentIds = new Set();
// Giới hạn kích thước Set để tránh rò rỉ bộ nhớ
const MAX_PROCESSED_CACHE = 5000;

// Thời điểm bắt đầu polling (chỉ xử lý comment mới từ lúc service khởi động)
const serviceStartTime = new Date();

// Biến đếm để theo dõi hoạt động
let pollCount = 0;
let totalNewComments = 0;

/**
 * Thêm comment_id vào cache đã xử lý
 */
function markAsProcessed(commentId) {
  if (processedCommentIds.size >= MAX_PROCESSED_CACHE) {
    // Xóa entry cũ nhất
    const firstKey = processedCommentIds.values().next().value;
    processedCommentIds.delete(firstKey);
  }
  processedCommentIds.add(commentId);
}

/**
 * Lấy danh sách bài viết trên Fanpage
 */
async function getPagePosts() {
  const url = `${BASE_URL}/${FB_PAGE_ID}/feed`;
  const response = await axios.get(url, {
    params: {
      access_token: FB_PAGE_TOKEN,
      fields: 'id',
      limit: 10
    }
  });
  return response.data.data || [];
}

/**
 * Lấy danh sách bình luận mới nhất của một bài viết
 */
async function getPostComments(postId) {
  const url = `${BASE_URL}/${postId}/comments`;
  const response = await axios.get(url, {
    params: {
      access_token: FB_PAGE_TOKEN,
      fields: 'id,message,created_time,from',
      order: 'reverse_chronological',
      limit: 25
    }
  });
  return response.data.data || [];
}

/**
 * Tạo payload chuẩn hóa và đẩy vào Kafka topic raw_events
 * (Giống hệt cấu trúc mà normalizer của webhook-service tạo ra)
 */
async function pushCommentToKafka(comment, postId) {
  const senderId = comment.from ? comment.from.id : 'unknown_sender';
  const senderName = comment.from ? comment.from.name : 'Unknown';
  const timestampMs = new Date(comment.created_time).getTime();

  const normalizedEvent = {
    event_id: comment.id,
    page_id: FB_PAGE_ID,
    sender_id: senderId,
    type: 'comment',
    item_id: comment.id,
    content: comment.message,
    timestamp: timestampMs
  };

  await producer.send({
    topic: 'raw_events',
    messages: [{
      key: senderId,
      value: JSON.stringify(normalizedEvent)
    }]
  });

  console.log(`[Comment-Poller] ✅ Đẩy bình luận mới vào Kafka: [${senderName}] "${comment.message}" (ID: ${comment.id})`);
}

/**
 * Hàm polling chính - quét tất cả bài viết và tìm bình luận mới
 */
async function pollForNewComments() {
  pollCount++;

  try {
    // 1. Lấy danh sách bài viết
    const posts = await getPagePosts();

    for (const post of posts) {
      try {
        // 2. Lấy bình luận mới nhất của bài viết
        const comments = await getPostComments(post.id);

        for (const comment of comments) {
          // 3. Bỏ qua nếu đã xử lý rồi
          if (processedCommentIds.has(comment.id)) {
            continue;
          }

          // 4. Bỏ qua bình luận từ chính Page (tránh loop bot tự trả lời chính mình)
          if (comment.from && comment.from.id === FB_PAGE_ID) {
            markAsProcessed(comment.id);
            continue;
          }

          // 5. Bỏ qua bình luận quá cũ (trước khi service khởi động)
          const commentTime = new Date(comment.created_time);
          if (commentTime < serviceStartTime) {
            markAsProcessed(comment.id);
            continue;
          }

          // 6. Bỏ qua bình luận không có nội dung text
          if (!comment.message || comment.message.trim() === '') {
            markAsProcessed(comment.id);
            continue;
          }

          // 7. Đây là bình luận mới! Đẩy vào Kafka
          await pushCommentToKafka(comment, post.id);
          markAsProcessed(comment.id);
          totalNewComments++;
        }
      } catch (commentErr) {
        // Lỗi khi lấy comment của 1 bài viết cụ thể - bỏ qua và tiếp tục
        if (commentErr.response && commentErr.response.status === 400) {
          // Bài viết có thể đã bị xóa hoặc không có quyền đọc comment
        } else {
          console.error(`[Comment-Poller] Lỗi lấy bình luận bài ${post.id}:`, commentErr.message);
        }
      }
    }

    // Log trạng thái mỗi 12 lần poll (khoảng 1 phút)
    if (pollCount % 12 === 0) {
      console.log(`[Comment-Poller] 📊 Đã poll ${pollCount} lần | Tổng comment mới phát hiện: ${totalNewComments} | Cache size: ${processedCommentIds.size}`);
    }

  } catch (error) {
    console.error('[Comment-Poller] ❌ Lỗi polling:', error.message);
  }
}

// ==========================================
// KHỞI ĐỘNG SERVICE
// ==========================================
async function start() {
  console.log('==================================================');
  console.log(' COMMENT POLLING SERVICE');
  console.log('==================================================');
  console.log(`  Page ID: ${FB_PAGE_ID}`);
  console.log(`  Polling interval: ${POLL_INTERVAL}ms (${POLL_INTERVAL / 1000}s)`);
  console.log(`  Kafka Brokers: ${KAFKA_BROKERS.join(', ')}`);
  console.log(`  Bắt đầu từ: ${serviceStartTime.toLocaleString()}`);
  console.log('==================================================\n');

  if (!FB_PAGE_ID || !FB_PAGE_TOKEN) {
    console.error('[Comment-Poller] ❌ Thiếu FB_PAGE_ID hoặc FB_PAGE_TOKEN trong .env');
    process.exit(1);
  }

  // Kết nối Kafka Producer
  try {
    console.log('[Comment-Poller] Đang kết nối Kafka Producer...');
    await producer.connect();
    console.log('[Comment-Poller] ✅ Kết nối Kafka Producer thành công!');
  } catch (err) {
    console.error('[Comment-Poller] ❌ Lỗi kết nối Kafka:', err.message);
    process.exit(1);
  }

  // Pre-load: Đánh dấu tất cả bình luận hiện tại là đã xử lý
  // để tránh trả lời lại các bình luận cũ khi service vừa khởi động
  console.log('[Comment-Poller] Đang tải danh sách bình luận hiện có...');
  try {
    const posts = await getPagePosts();
    for (const post of posts) {
      try {
        const comments = await getPostComments(post.id);
        for (const comment of comments) {
          markAsProcessed(comment.id);
        }
      } catch (e) {
        // Bỏ qua lỗi khi pre-load
      }
    }
    console.log(`[Comment-Poller] ✅ Đã tải ${processedCommentIds.size} bình luận hiện có vào cache.`);
  } catch (err) {
    console.warn('[Comment-Poller] ⚠️ Không thể tải bình luận ban đầu:', err.message);
  }

  // Bắt đầu polling
  console.log(`[Comment-Poller] 🚀 Bắt đầu polling mỗi ${POLL_INTERVAL / 1000} giây...\n`);

  // Chạy poll đầu tiên ngay lập tức
  await pollForNewComments();

  // Lặp polling theo interval
  const intervalId = setInterval(pollForNewComments, POLL_INTERVAL);

  // Graceful Shutdown
  const shutdown = async () => {
    console.log('\n[Comment-Poller] Đang tắt service...');
    clearInterval(intervalId);
    try {
      await producer.disconnect();
      console.log('[Comment-Poller] Đã ngắt kết nối Kafka.');
    } catch (e) {
      // ignore
    }
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

start();
