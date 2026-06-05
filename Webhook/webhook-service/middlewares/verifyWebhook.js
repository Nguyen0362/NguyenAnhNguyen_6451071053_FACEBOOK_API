const crypto = require('crypto');

/**
 * Xử lý phương thức GET `/webhook` để cấu hình xác thực (Verify Token) với Facebook App.
 * Khi bạn thêm địa chỉ webhook trên Facebook Developer Portal, Facebook sẽ gửi một request GET
 * kèm theo các tham số truy vấn để xác nhận server của bạn thuộc quyền sở hữu của bạn.
 */
function verifyWebhookChallenge(req, res) {
  const mode = req.query['hub.mode'];
  const token = req.query['hub.verify_token'];
  const challenge = req.query['hub.challenge'];

  const verifyToken = process.env.FB_VERIFY_TOKEN;

  // Kiểm tra chế độ subscribe và verify token có trùng khớp không
  if (mode === 'subscribe' && token === verifyToken) {
    console.log('[Webhook-Service] Xác thực Webhook thành công!');
    return res.status(200).send(challenge);
  } else {
    console.error('[Webhook-Service] Xác thực Webhook thất bại: Token không trùng khớp.');
    return res.sendStatus(403);
  }
}

function verifySignature(req, res, next) {
  const signatureHeader = req.headers['x-hub-signature-256'];

  if (!signatureHeader) {
    console.warn('[Webhook-Service] Cảnh báo: Thiếu header x-hub-signature-256.');
    return res.status(401).send('Signature is missing');
  }

  const parts = signatureHeader.split('=');
  if (parts.length !== 2 || parts[0] !== 'sha256') {
    console.warn('[Webhook-Service] Định dạng chữ ký không hợp lệ.');
    return res.status(400).send('Invalid signature format');
  }

  const signatureHash = parts[1];

  if (!req.rawBody) {
    console.error('[Webhook-Service] Không tìm thấy rawBody của request để kiểm tra chữ ký.');
    return res.status(500).send('Raw body parser is not configured');
  }

  const expectedHash = crypto
    .createHmac('sha256', process.env.FB_APP_SECRET)
    .update(req.rawBody)
    .digest('hex');

  try {
    const bufferSignature = Buffer.from(signatureHash, 'utf8');
    const bufferExpected = Buffer.from(expectedHash, 'utf8');

    if (bufferSignature.length === bufferExpected.length &&
      crypto.timingSafeEqual(bufferSignature, bufferExpected)) {
      return next();
    }
  } catch (error) {
    console.error('[Webhook-Service] Lỗi trong quá trình so sánh chữ ký:', error.message);
  }

  console.warn('[Webhook-Service] Xác thực chữ ký thất bại. Chữ ký không khớp.');
  return res.status(403).send('Signature verification failed');
}

module.exports = {
  verifyWebhookChallenge,
  verifySignature
};
