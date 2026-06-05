const logger = require('../configs/logger');

class CircuitBreaker {
  constructor(requestFunction, options = {}) {
    this.requestFunction = requestFunction;
    this.failureThreshold = options.failureThreshold || 5;
    this.cooldownPeriod = options.cooldownPeriod || 30000; // 30s
    this.state = 'CLOSED'; // 'CLOSED', 'OPEN', 'HALF_OPEN'
    this.failureCount = 0;
    this.nextAttempt = Date.now();
  }

  async execute(...args) {
    if (this.state === 'OPEN') {
      if (Date.now() >= this.nextAttempt) {
        this.state = 'HALF_OPEN';
        logger.warn(`[CircuitBreaker] Chuyển trạng thái sang HALF_OPEN. Đang thử chạy 1 request kiểm nghiệm...`);
      } else {
        throw new Error('CircuitBreaker is OPEN');
      }
    }

    try {
      const result = await this.requestFunction(...args);
      this.onSuccess();
      return result;
    } catch (error) {
      this.onFailure(error);
      throw error;
    }
  }

  onSuccess() {
    if (this.state === 'HALF_OPEN') {
      logger.info(`[CircuitBreaker] Request kiểm nghiệm thành công! Đóng mạch (CLOSED).`);
    }
    this.state = 'CLOSED';
    this.failureCount = 0;
  }

  onFailure(error) {
    // Chỉ tính lỗi khi không phải do CircuitBreaker đang mở hoặc lỗi do client
    if (error.message === 'CircuitBreaker is OPEN') {
      return;
    }

    this.failureCount++;
    logger.warn(`[CircuitBreaker] Lỗi xảy ra. Số lần lỗi liên tiếp: ${this.failureCount}/${this.failureThreshold}. Chi tiết: ${error.message}`);
    
    if (this.state === 'HALF_OPEN' || this.failureCount >= this.failureThreshold) {
      this.state = 'OPEN';
      this.nextAttempt = Date.now() + this.cooldownPeriod;
      logger.error(`[CircuitBreaker] Ngắt mạch (OPEN)! Tất cả các request tiếp theo sẽ bị chặn trong ${this.cooldownPeriod / 1000} giây (cho tới ${new Date(this.nextAttempt).toLocaleTimeString()}).`);
    }
  }
}

module.exports = CircuitBreaker;
