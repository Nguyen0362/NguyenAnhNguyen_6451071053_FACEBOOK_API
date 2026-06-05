const axios = require('axios');
const logger = require('../configs/logger');

// Phiên bản Facebook Graph API được sử dụng
const FB_API_VERSION = 'v20.0';
const BASE_URL = `https://graph.facebook.com/${FB_API_VERSION}`;

/**
 * Hàm phụ trợ để rút gọn dữ liệu Body phục vụ cho việc Logging, tránh ghi log quá dài
 */
const getShortBody = (body) => {
  if (!body) return 'Empty Body';
  const stringified = typeof body === 'object' ? JSON.stringify(body) : String(body);
  return stringified.length > 150 ? `${stringified.substring(0, 150)}...` : stringified;
};

/**
 * Lấy Page ID và Page Access Token từ biến môi trường
 */
const getFbConfig = () => {
  const pageId = process.env.FB_PAGE_ID;
  const pageToken = process.env.FB_PAGE_TOKEN;

  if (!pageId || !pageToken) {
    const errMsg = 'Cấu hình Facebook Page ID hoặc Page Access Token bị thiếu trong file .env';
    logger.error(errMsg);
    throw new Error(errMsg);
  }

  return { pageId, pageToken };
};

/**
 * Hàm lấy danh sách bài viết từ Fanpage
 * Endpoint: GET /:pageId/feed
 */
const getFeed = async () => {
  const { pageId, pageToken } = getFbConfig();
  const url = `${BASE_URL}/${pageId}/feed`;
  const params = {
    access_token: pageToken,
    fields: 'id,message,created_time,permalink_url,full_picture',
    limit: 10 // Giới hạn lấy 10 bài viết gần nhất
  };

  logger.info(`[Facebook API Request] Method: GET | URL: ${url} | Params: ${getShortBody({ fields: params.fields, limit: params.limit })}`);

  try {
    const response = await axios.get(url, { params });
    
    logger.info(`[Facebook API Response] Status: ${response.status} | Data count: ${response.data?.data?.length || 0}`);
    return response.data;
  } catch (error) {
    const statusCode = error.response?.status || 'N/A';
    const errorData = error.response?.data || error.message;
    logger.error(`[Facebook API Error] Method: GET | URL: ${url} | Status: ${statusCode} | Details: ${JSON.stringify(errorData)}`);
    throw error;
  }
};

/**
 * Hàm đăng bài viết mới lên Fanpage
 * Endpoint: POST /:pageId/feed
 */
const createPost = async (message) => {
  if (!message) {
    throw new Error('Nội dung bài viết (message) không được để trống.');
  }

  const { pageId, pageToken } = getFbConfig();
  const url = `${BASE_URL}/${pageId}/feed`;
  const body = {
    message,
    access_token: pageToken
  };

  logger.info(`[Facebook API Request] Method: POST | URL: ${url} | Body: ${getShortBody({ message })}`);

  try {
    const response = await axios.post(url, body);
    
    logger.info(`[Facebook API Response] Status: ${response.status} | Post ID created: ${response.data?.id}`);
    return response.data;
  } catch (error) {
    const statusCode = error.response?.status || 'N/A';
    const errorData = error.response?.data || error.message;
    logger.error(`[Facebook API Error] Method: POST | URL: ${url} | Status: ${statusCode} | Details: ${JSON.stringify(errorData)}`);
    throw error;
  }
};

/**
 * Hàm lấy danh sách bình luận của một bài viết cụ thể
 * Endpoint: GET /:postId/comments
 */
const getComments = async (postId) => {
  if (!postId) {
    throw new Error('Mã bài viết (postId) là tham số bắt buộc.');
  }

  const { pageToken } = getFbConfig();
  const url = `${BASE_URL}/${postId}/comments`;
  const params = {
    access_token: pageToken,
    fields: 'id,message,created_time,from',
    order: 'reverse_chronological', // Bình luận mới nhất lên đầu
    limit: 20
  };

  logger.info(`[Facebook API Request] Method: GET | URL: ${url} | Params: ${getShortBody({ fields: params.fields, limit: params.limit, postId })}`);

  try {
    const response = await axios.get(url, { params });
    
    logger.info(`[Facebook API Response] Status: ${response.status} | Comments count: ${response.data?.data?.length || 0}`);
    return response.data;
  } catch (error) {
    const statusCode = error.response?.status || 'N/A';
    const errorData = error.response?.data || error.message;
    logger.error(`[Facebook API Error] Method: GET | URL: ${url} | Status: ${statusCode} | Details: ${JSON.stringify(errorData)}`);
    throw error;
  }
};

/**
 * Hàm gửi bình luận phản hồi (Comment Reply)
 * Endpoint: POST /:commentId/comments
 */
const sendCommentReply = async (commentId, messageText) => {
  if (!commentId || !messageText) {
    throw new Error('Mã bình luận (commentId) và nội dung phản hồi là bắt buộc.');
  }

  const { pageToken } = getFbConfig();
  const url = `${BASE_URL}/${commentId}/comments`;
  const body = {
    message: messageText
  };

  logger.info(`[Facebook API Request] Method: POST | URL: ${url} | Message: ${messageText}`);

  try {
    const response = await axios.post(url, body, {
      params: { access_token: pageToken }
    });
    logger.info(`[Facebook API Response] Status: ${response.status} | Reply ID: ${response.data?.id}`);
    return response.data;
  } catch (error) {
    const statusCode = error.response?.status || 'N/A';
    const errorData = error.response?.data || error.message;
    logger.error(`[Facebook API Error] Method: POST | URL: ${url} | Status: ${statusCode} | Details: ${JSON.stringify(errorData)}`);
    throw error;
  }
};

/**
 * Hàm gửi tin nhắn phản hồi (Message Reply)
 * Endpoint: POST /v20.0/me/messages
 */
const sendMessageReply = async (recipientId, messageText) => {
  if (!recipientId || !messageText) {
    throw new Error('Mã người nhận (recipientId) và nội dung tin nhắn là bắt buộc.');
  }

  const { pageToken } = getFbConfig();
  const url = `${BASE_URL}/me/messages`;
  const body = {
    recipient: { id: recipientId },
    message: { text: messageText }
  };

  logger.info(`[Facebook API Request] Method: POST | URL: ${url} | Recipient: ${recipientId}`);

  try {
    const response = await axios.post(url, body, {
      params: { access_token: pageToken }
    });
    logger.info(`[Facebook API Response] Status: ${response.status} | Message ID: ${response.data?.message_id}`);
    return response.data;
  } catch (error) {
    const statusCode = error.response?.status || 'N/A';
    const errorData = error.response?.data || error.message;
    logger.error(`[Facebook API Error] Method: POST | URL: ${url} | Status: ${statusCode} | Details: ${JSON.stringify(errorData)}`);
    throw error;
  }
};

module.exports = {
  getFeed,
  createPost,
  getComments,
  sendCommentReply,
  sendMessageReply
};
