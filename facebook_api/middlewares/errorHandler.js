const logger = require('../configs/logger');

/**
 * Hàm helper rỗng để tích hợp đẩy tin nhắn lỗi vào Kafka topic 'send_failed' ở các bài tập sau.
 * @param {Object} failedMessage - Thông tin chi tiết về lỗi cần đẩy vào Kafka
 */
const pushToKafkaSendFailed = async (failedMessage) => {
  // TODO: Tích hợp Kafka Producer để đẩy tin nhắn vào topic 'send_failed' ở bài tập tiếp theo.
  // Ví dụ:
  // const kafka = new Kafka({...});
  // const producer = kafka.producer();
  // await producer.send({ topic: 'send_failed', messages: [{ value: JSON.stringify(failedMessage) }] });
  
  logger.info(`[Kafka Helper Mock] Đã đẩy tin nhắn lỗi vào topic 'send_failed': ${JSON.stringify(failedMessage)}`);
};

/**
 * Global Error Handler Middleware
 * Bắt toàn bộ lỗi xảy ra trong ứng dụng Express, chuẩn hóa response trả về dạng JSON và ghi log.
 */
const errorHandler = (err, req, res, next) => {
  let statusCode = err.status || err.statusCode || 500;
  let errorCode = err.code || 'INTERNAL_SERVER_ERROR';
  let errorMessage = err.message || 'Đã xảy ra lỗi hệ thống, vui lòng thử lại sau.';

  // Kiểm tra xem lỗi có phải trả về từ cuộc gọi Facebook Graph API (Axios error) hay không
  if (err.isAxiosError && err.response && err.response.data && err.response.data.error) {
    const fbError = err.response.data.error;
    const fbErrorCode = fbError.code;
    const fbErrorMessage = fbError.message;
    
    logger.warn(`Phát hiện lỗi trả về từ Facebook API: Code ${fbErrorCode} - Message: ${fbErrorMessage}`);

    // Tiến hành ánh xạ (mapping) mã lỗi Facebook sang mã HTTP tương ứng
    switch (fbErrorCode) {
      case 190: // OAuthException - Access token expired or invalid
      case 102: // Session key expired or invalid
        statusCode = 401;
        errorCode = 'FB_TOKEN_EXPIRED';
        errorMessage = 'Mã truy cập Facebook Page Token đã hết hạn hoặc không hợp lệ. Vui lòng lấy lại Token mới.';
        break;
      case 100: // Invalid parameter
        statusCode = 400;
        errorCode = 'FB_INVALID_PARAMETER';
        errorMessage = `Tham số truyền sang Facebook không hợp lệ: ${fbErrorMessage}`;
        break;
      case 200: // Permissions error (Page permission)
      case 283: // Require manage_pages permission
      case 10:  // Application does not have permission
        statusCode = 403;
        errorCode = 'FB_PERMISSION_DENIED';
        errorMessage = 'Ứng dụng chưa được cấp quyền thực hiện hành động này trên Fanpage.';
        break;
      default:
        // Các lỗi khác từ Facebook API được coi như lỗi phía Gateway và map sang 502 Bad Gateway
        statusCode = err.response.status || 502;
        errorCode = `FB_API_ERROR_${fbErrorCode}`;
        errorMessage = `Lỗi từ Facebook Graph API: ${fbErrorMessage}`;
        break;
    }

    // Tự động gọi helper Kafka để ghi nhận tin nhắn gọi Facebook API thất bại
    pushToKafkaSendFailed({
      timestamp: new Date().toISOString(),
      fbErrorCode,
      fbErrorMessage,
      path: req.originalUrl,
      method: req.method,
      requestBody: req.body,
      query: req.query
    }).catch(kafkaErr => logger.error(`Lỗi khi đẩy tin nhắn lỗi sang Kafka: ${kafkaErr.message}`));
  }

  // Ghi log chi tiết về lỗi
  logger.error(`[Error Handler] ${req.method} ${req.originalUrl} | Status: ${statusCode} | Code: ${errorCode} | Message: ${errorMessage}`);
  
  // Trả về định dạng JSON thất bại chuẩn hóa cho Dashboard Frontend
  return res.status(statusCode).json({
    success: false,
    error: {
      code: errorCode,
      message: errorMessage
    }
  });
};

module.exports = {
  errorHandler,
  pushToKafkaSendFailed
};
