const facebookService = require('../services/facebook.service');
const logger = require('../configs/logger');

/**
 * Lấy danh sách bài viết từ Fanpage Facebook (Công khai)
 */
const getPosts = async (req, res, next) => {
  try {
    logger.info('Bắt đầu xử lý API lấy danh sách bài viết...');
    const feed = await facebookService.getFeed();
    
    // Trả về response chuẩn hóa thành công
    return res.status(200).json({
      success: true,
      data: feed.data || []
    });
  } catch (error) {
    logger.error(`Lỗi trong getPosts controller: ${error.message}`);
    // Đẩy lỗi sang tầng global error handler middleware
    next(error);
  }
};

/**
 * Tạo bài viết mới lên Fanpage Facebook (Chỉ Admin)
 */
const createPost = async (req, res, next) => {
  try {
    const { message } = req.body;
    logger.info('Bắt đầu xử lý API tạo bài viết mới...');

    if (!message || message.trim() === '') {
      const badRequestError = new Error('Nội dung bài viết (message) là bắt buộc và không được để trống.');
      badRequestError.status = 400;
      badRequestError.code = 'INVALID_INPUT';
      throw badRequestError;
    }

    const postResult = await facebookService.createPost(message);

    // Trả về response chuẩn hóa thành công
    return res.status(201).json({
      success: true,
      data: {
        id: postResult.id,
        message: message,
        created: true
      }
    });
  } catch (error) {
    logger.error(`Lỗi trong createPost controller: ${error.message}`);
    next(error);
  }
};

/**
 * Lấy danh sách bình luận của một bài viết cụ thể (Công khai)
 */
const getComments = async (req, res, next) => {
  try {
    const postId = req.query.post_id;
    logger.info(`Bắt đầu xử lý API lấy danh sách bình luận cho bài viết ID: ${postId || 'N/A'}...`);

    if (!postId || postId.trim() === '') {
      const badRequestError = new Error('Mã bài viết (post_id) là tham số query bắt buộc.');
      badRequestError.status = 400;
      badRequestError.code = 'INVALID_INPUT';
      throw badRequestError;
    }

    const commentsData = await facebookService.getComments(postId);

    // Trả về response chuẩn hóa thành công
    return res.status(200).json({
      success: true,
      data: commentsData.data || []
    });
  } catch (error) {
    logger.error(`Lỗi trong getComments controller: ${error.message}`);
    next(error);
  }
};

module.exports = {
  getPosts,
  createPost,
  getComments
};
