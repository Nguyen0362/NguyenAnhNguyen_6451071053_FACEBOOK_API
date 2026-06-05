// Tải các biến môi trường từ file .env
require('dotenv').config();

const express = require('express');
const facebookRouter = require('./routes/facebook.routes');
const { errorHandler } = require('./middlewares/errorHandler');
const logger = require('./configs/logger');

const app = express();
const PORT = process.env.PORT || 3000;

// Middleware parse dữ liệu JSON từ body request
app.use(express.json());
// Middleware parse dữ liệu urlencoded (Form data)
app.use(express.urlencoded({ extended: true }));

// Log mọi request đi vào hệ thống để tiện theo dõi
app.use((req, res, next) => {
  logger.info(`[Incoming Request] ${req.method} ${req.originalUrl}`);
  next();
});

// Gắn Router facebook dưới tiền tố /api/v1
app.use('/api/v1', facebookRouter);

// Tuyến đường mặc định kiểm tra trạng thái hoạt động của server
app.get('/', (req, res) => {
  res.status(200).json({
    success: true,
    message: 'Facebook API Backend Service (backend-api) is running!'
  });
});

// Xử lý khi truy cập các route không tồn tại (404 Not Found)
app.use((req, res, next) => {
  const err = new Error(`Đường dẫn ${req.originalUrl} không tồn tại.`);
  err.status = 404;
  err.code = 'NOT_FOUND';
  next(err);
});

// Global Error Handler
app.use(errorHandler);

// Khởi chạy server và kết nối Kafka Consumer
const { startCommandConsumer, stopCommandConsumer } = require('./consumer');

const server = app.listen(PORT, () => {
  logger.info(`==================================================`);
  logger.info(` Server đang chạy tại: http://localhost:${PORT}`);
  logger.info(` Môi trường: ${process.env.NODE_ENV || 'development'}`);
  logger.info(`==================================================`);
  
  // Chạy consumer bất đồng bộ
  startCommandConsumer();
});

// Graceful Shutdown
const gracefulShutdown = async () => {
  logger.info('Đang tắt ứng dụng backend-api an toàn...');
  server.close(async () => {
    logger.info('Express Server đã dừng.');
    await stopCommandConsumer();
    process.exit(0);
  });
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

module.exports = app;
