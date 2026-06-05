const winston = require('winston');
const path = require('path');

// Định dạng log cho Console (dễ nhìn, có màu sắc)
const consoleFormat = winston.format.combine(
  winston.format.colorize(),
  winston.format.timestamp({ format: 'YYYY-MM-DD HH:mm:ss' }),
  winston.format.printf(({ timestamp, level, message, ...meta }) => {
    return `[${timestamp}] ${level}: ${message} ${
      Object.keys(meta).length ? JSON.stringify(meta, null, 2) : ''
    }`;
  })
);

// Định dạng log cho File (lưu dạng JSON để dễ dàng phân tích và tích hợp các hệ thống log)
const fileFormat = winston.format.combine(
  winston.format.timestamp({ format: 'YYYY-MM-DD HH:mm:ss' }),
  winston.format.json()
);

const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || 'info',
  transports: [
    // Ghi log ra Console
    new winston.transports.Console({
      format: consoleFormat,
    }),
    // Ghi log vào file logs/facebook-api.log
    new winston.transports.File({
      filename: path.join(__dirname, '../logs/facebook-api.log'),
      format: fileFormat,
      maxsize: 5242880, // 5MB
      maxFiles: 5,
    }),
  ],
});

module.exports = logger;
