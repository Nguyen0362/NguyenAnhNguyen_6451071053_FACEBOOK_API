const express = require('express');
const router = express.Router();
const facebookController = require('../controllers/facebook.controller');
const { requireAdmin } = require('../middlewares/auth');

/**
 * @route   GET /api/v1/posts
 * @desc    Lấy danh sách các bài viết trên Fanpage Facebook (Công khai)
 * @access  Public
 */
router.get('/posts', facebookController.getPosts);

/**
 * @route   GET /api/v1/comments
 * @desc    Lấy các bình luận của một bài viết cụ thể trên Fanpage (Công khai, truyền ?post_id=xxxx)
 * @access  Public
 */
router.get('/comments', facebookController.getComments);

/**
 * @route   POST /api/v1/post
 * @desc    Đăng bài viết mới lên Fanpage Facebook (Bắt buộc quyền Admin)
 * @access  Private (Admin only)
 */
router.post('/post', requireAdmin, facebookController.createPost);

module.exports = router;
