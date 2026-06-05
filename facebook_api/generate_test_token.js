const jwt = require('jsonwebtoken');
require('dotenv').config();

const secret = process.env.JWT_SECRET || 'super_secret_key_for_jwt_token_validation_12345';

// 1. Sinh Token Admin
const adminPayload = {
  id: 'admin_123',
  email: 'admin@automation.com',
  role: 'admin'
};
const adminToken = jwt.sign(adminPayload, secret, { expiresIn: '1d' });

// 2. Sinh Token User thường
const userPayload = {
  id: 'user_456',
  email: 'user@automation.com',
  role: 'user'
};
const userToken = jwt.sign(userPayload, secret, { expiresIn: '1d' });

console.log('========================================================================');
console.log('TẠO JWT TOKEN ĐỂ KIỂM THỬ HỆ THỐNG');
console.log('========================================================================');
console.log('\n1. ADMIN TOKEN (Dùng để test POST /api/v1/post):');
console.log(`Bearer ${adminToken}`);
console.log('\n2. REGULAR USER TOKEN (Dùng để test trường hợp bị từ chối 403):');
console.log(`Bearer ${userToken}`);
console.log('========================================================================');
