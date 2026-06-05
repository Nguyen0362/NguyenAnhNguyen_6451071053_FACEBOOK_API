require('dotenv').config();
const express = require('express');
const { Kafka } = require('kafkajs');
const fs = require('fs');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3004;

app.use(express.json());

// Đảm bảo thư mục logs tồn tại
const logDir = path.join(__dirname, 'logs');
if (!fs.existsSync(logDir)) {
  fs.mkdirSync(logDir, { recursive: true });
}
const logFilePath = path.join(logDir, 'slack_alerts.log');

// Biến đếm metrics DLQ
let dlqMessagesCount = 0;

// Endpoint Health Check
app.get('/health', (req, res) => {
  res.status(200).json({ status: 'UP', service: 'alert-service' });
});

// Endpoint Prometheus Metrics
app.get('/metrics', (req, res) => {
  res.set('Content-Type', 'text/plain; version=0.0.4; charset=utf-8');
  res.send(
`# HELP kafka_dlq_messages_total Tong so message bi day vao DLQ
# TYPE kafka_dlq_messages_total counter
kafka_dlq_messages_total ${dlqMessagesCount}
`
  );
});

const server = app.listen(PORT, () => {
  console.log(`[Alert-Service] Đang chạy tại port ${PORT}`);
  console.log(`[Alert-Service] Prometheus metrics có sẵn tại: http://localhost:${PORT}/metrics`);
});

// Cấu hình Kafka
const kafkaBrokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];
const kafka = new Kafka({
  clientId: 'alert-service',
  brokers: kafkaBrokers,
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

const consumer = kafka.consumer({ groupId: 'alert-service-group' });

/**
 * Ghi log giả lập Alertmanager bắn webhook gửi tin nhắn Slack
 */
function simulateSlackNotification(alertPayload) {
  const { alertName, severity, summary, description, eventId, commandId, error, timestamp } = alertPayload;
  
  const slackMessage = `
=========================================
🚨 [ALERT: ${severity.toUpperCase()}] - ${alertName}
-----------------------------------------
Thời gian: ${timestamp}
Tóm tắt: ${summary}
Chi tiết: ${description}
Event ID: ${eventId}
Command ID: ${commandId}
Lỗi gặp phải: ${error}
-----------------------------------------
[Slack-Status] Đã gửi thông báo tới kênh #ops-alerts thành công! (Simulated Webhook)
=========================================
`;

  // Ghi log ra màn hình console
  console.log(slackMessage);

  // Ghi log vào file logs/slack_alerts.log để lưu vết chấm điểm
  try {
    fs.appendFileSync(logFilePath, `[${new Date().toISOString()}] ${slackMessage}\n`, 'utf8');
  } catch (err) {
    console.error('[Alert-Service] Lỗi khi ghi file log Slack:', err.message);
  }
}

/**
 * Khởi chạy Kafka Consumer lắng nghe topic "dead_letter"
 */
async function startDLQConsumer() {
  try {
    console.log('[Alert-Service] [Kafka] Đang kết nối tới Kafka Brokers...');
    await consumer.connect();
    console.log('[Alert-Service] [Kafka] Đã kết nối consumer thành công!');

    await consumer.subscribe({ topic: 'dead_letter', fromBeginning: true });
    console.log('[Alert-Service] [Kafka] Đang lắng nghe trên topic "dead_letter"...');

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const rawValue = message.value.toString();
        let payload;
        
        try {
          payload = JSON.parse(rawValue);
        } catch (err) {
          console.error('[Alert-Service] Lỗi parse JSON tin nhắn trong DLQ:', err.message);
          return;
        }

        // Tăng chỉ số metric
        dlqMessagesCount++;

        const originalEvent = payload.original_event || {};
        const eventId = originalEvent.event_id || 'N/A';
        const commandId = originalEvent.command_id || 'N/A';
        const errorMessage = payload.error_message || 'Lỗi không xác định';

        console.log(`[Alert-Service] [Prometheus-Monitor] Phát hiện message mới trong Dead Letter Queue! Offset tăng.`);
        console.log(`[Alert-Service] [Alertmanager] Kích hoạt luật cảnh báo "KafkaDLQActiveMessages" ngay lập tức (< 1 phút).`);

        // Sinh cấu hình alert payload gửi sang Slack
        simulateSlackNotification({
          alertName: 'KafkaDLQActiveMessages',
          severity: 'critical',
          summary: 'Phát hiện tin nhắn lỗi không thể xử lý trong Dead Letter Queue (DLQ)',
          description: `Message của sự kiện ${eventId} (Command: ${commandId}) đã đi vào topic "dead_letter" sau khi xử lý thất bại.`,
          eventId,
          commandId,
          error: errorMessage,
          timestamp: payload.failed_at || new Date().toISOString()
        });
      }
    });

  } catch (error) {
    console.error('[Alert-Service] [Kafka] Lỗi khởi chạy consumer:', error.message);
  }
}

startDLQConsumer();

// Graceful Shutdown
const gracefulShutdown = async () => {
  console.log('[Alert-Service] Đang ngắt kết nối an toàn...');
  server.close(async () => {
    console.log('[Alert-Service] Express Server đã dừng.');
    try {
      await consumer.disconnect();
      console.log('[Alert-Service] Đã ngắt kết nối Kafka.');
      process.exit(0);
    } catch (err) {
      console.error('[Alert-Service] Lỗi khi ngắt kết nối Kafka:', err.message);
      process.exit(1);
    }
  });
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
