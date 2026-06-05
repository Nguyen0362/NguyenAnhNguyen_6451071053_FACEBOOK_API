const jwt = require('jsonwebtoken');
const logger = require('../configs/logger');

/**
 * Middleware xác thực token JWT và kiểm tra quyền hạn Admin
 */
const requireAdmin = (req, res, next) => {
  try {
    const authHeader = req.headers['authorization'];
    if (!authHeader) {
      logger.warn('Yêu cầu bị từ chối: Thiếu header Authorization');
      return res.status(401).json({
        success: false,
        error: {
          code: 'UNAUTHORIZED',
          message: 'Không tìm thấy token xác thực. Vui lòng cung cấp Header Authorization.'
        }
      });
    }

    // Token thường có dạng: Bearer <token>
    const parts = authHeader.split(' ');
    if (parts.length !== 2 || parts[0] !== 'Bearer') {
      logger.warn('Yêu cầu bị từ chối: Định dạng token không hợp lệ, phải là Bearer <token>');
      return res.status(401).json({
        success: false,
        error: {
          code: 'INVALID_TOKEN_FORMAT',
          message: 'Định dạng mã xác thực không hợp lệ. Định dạng chuẩn: Bearer <token>'
        }
      });
    }

    const token = parts[1];
    
    // Giải mã và verify token
    jwt.verify(token, process.env.JWT_SECRET, (err, decoded) => {
      if (err) {
        logger.error(`Xác thực token thất bại: ${err.message}`);
        return res.status(401).json({
          success: false,
          error: {
            code: 'INVALID_TOKEN',
            message: 'Mã xác thực không hợp lệ hoặc đã hết hạn.'
          }
        });
      }

      // Kiểm tra thuộc tính role có phải là admin hay không
      if (!decoded || decoded.role !== 'admin') {
        logger.warn(`Từ chối truy cập: Tài khoản không có quyền Admin. Email: ${decoded?.email || 'N/A'}, Role: ${decoded?.role || 'N/A'}`);
        return res.status(403).json({
          success: false,
          error: {
            code: 'FORBIDDEN',
            message: 'Bạn không có quyền truy cập tài nguyên này. Yêu cầu tài khoản Admin.'
          }
        });
      }

      // Lưu thông tin user giải mã được vào request để các controller sau có thể sử dụng
      req.user = decoded;
      logger.info(`Xác thực admin thành công cho user: ${decoded.email || decoded.id || 'N/A'}`);
      next();
    });
  } catch (error) {
    logger.error(`Lỗi hệ thống trong middleware requireAdmin: ${error.message}`);
    next(error);
  }
};

module.exports = {
  requireAdmin
};
