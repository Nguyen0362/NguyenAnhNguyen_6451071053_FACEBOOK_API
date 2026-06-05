const { GoogleGenerativeAI } = require('@google/generative-ai');

const GEMINI_API_KEY = process.env.GEMINI_API_KEY;

// Kiểm tra xem API Key đã được thay đổi từ giá trị mặc định chưa
const isApiKeyConfigured = GEMINI_API_KEY && GEMINI_API_KEY !== 'YOUR_GEMINI_API_KEY_HERE' && GEMINI_API_KEY !== '';

let genAI;
let model;

if (isApiKeyConfigured) {
  genAI = new GoogleGenerativeAI(GEMINI_API_KEY);
  model = genAI.getGenerativeModel({
    model: 'gemini-2.5-flash',
    generationConfig: {
      // Ép kiểu output trả về định dạng JSON thuần túy (MIME type supported by Gemini 1.5)
      responseMimeType: 'application/json',
    },
    systemInstruction: `Bạn là một trợ lý AI phân tích tin nhắn và bình luận của khách hàng trên Facebook Fanpage.
Nhiệm vụ của bạn là đọc nội dung đầu vào và phân tích ý định (intent) và sắc thái cảm xúc (sentiment).
Bạn phải trả về một JSON Object duy nhất, không đi kèm lời giải thích hay khối code markdown. 
Định dạng JSON bắt buộc:
{
  "intent": "hỏi_giá" | "khiếu_nại" | "khen_ngợi" | "khác",
  "sentiment": "tích_cực" | "trung_tính" | "tiêu_cực"
}

Quy tắc phân loại Intent:
1. "hỏi_giá": Khi khách hàng hỏi về giá cả, giá bán, chi phí ship, báo giá, khuyến mãi, inbox giá... (Ví dụ: "cái này bao nhiêu", "báo giá mình nhé", "ship thế nào shop").
2. "khiếu_nại": Khi khách hàng thể hiện sự bức xúc, không hài lòng về sản phẩm/dịch vụ, lỗi hỏng hóc, giao hàng chậm trễ, sai hàng... (Ví dụ: "áo rách rồi shop ơi", "giao chậm quá", "nhân viên thái độ tệ").
3. "khen_ngợi": Khi khách hàng khen ngợi sản phẩm, dịch vụ tốt, cảm ơn shop... (Ví dụ: "hàng đẹp lắm", "giao hàng nhanh, vote 5 sao", "cám ơn shop nha").
4. "khác": Các trường hợp chào hỏi xã giao, hỏi địa chỉ, hỏi tư vấn size hoặc nội dung khác... (Ví dụ: "hello shop", "shop ở đâu vậy", "cao 1m7 mặc size gì").

Quy tắc phân loại Sentiment:
1. "tích_cực": Khách hàng vui vẻ, thích thú, thể hiện sự hài lòng.
2. "trung_tính": Khách hàng hỏi thông tin một cách khách quan, không biểu lộ cảm xúc tiêu cực hay tích cực.
3. "tiêu_cực": Khách hàng bực bội, khó chịu, phàn nàn hoặc sử dụng từ ngữ căng thẳng.`
  });
}

// Giá trị mặc định dùng làm phương án Fallback khi xảy ra lỗi kết nối hoặc phân tích cú pháp
const FALLBACK_RESPONSE = {
  intent: 'khác',
  sentiment: 'trung_tính'
};

/**
 * Hàm bọc Promise với timeout để đảm bảo không treo Consumer khi API bị nghẽn.
 */
function withTimeout(promise, ms) {
  let timeoutId;
  const timeoutPromise = new Promise((_, reject) => {
    timeoutId = setTimeout(() => {
      reject(new Error(`Yêu cầu AI bị hết thời gian chờ (Timeout) sau ${ms}ms`));
    }, ms);
  });
  return Promise.race([promise, timeoutPromise]).finally(() => clearTimeout(timeoutId));
}

const TIMEOUT_MS = 4000; // 4 giây

/**
 * Phân tích nội dung văn bản sử dụng Gemini AI.
 * Nếu API bị lỗi hoặc chưa được cấu hình, tự động trả về cấu trúc mặc định.
 * 
 * @param {string} content - Nội dung bình luận hoặc tin nhắn cần phân tích
 * @returns {Promise<Object>} Object chứa intent và sentiment
 */
async function analyzeContent(content) {
  // --- BẤT ĐẦU PHÂN TÍCH GIẢ LẬP (MOCK_AI) ---
  const mockAi = (process.env.MOCK_AI || '').trim();
  if (mockAi === 'true') {
    if (!content || typeof content !== 'string' || content.trim() === '') {
      return FALLBACK_RESPONSE;
    }
    const lower = content.toLowerCase();
    let intent = 'khác';
    let sentiment = 'trung_tính';

    if (lower.includes('bao nhiêu') || lower.includes('giá') || lower.includes('ship') || lower.includes('báo giá') || lower.includes('inbox')) {
      intent = 'hỏi_giá';
    } else if (lower.includes('tệ') || lower.includes('chờ') || lower.includes('lâu') || lower.includes('chậm') || lower.includes('rách') || lower.includes('hỏng') || lower.includes('lừa đảo')) {
      intent = 'khiếu_nại';
      sentiment = 'tiêu_cực';
    } else if (lower.includes('nhanh') || lower.includes('tuyệt vời') || lower.includes('tốt') || lower.includes('đẹp') || lower.includes('thích') || lower.includes('cảm ơn') || lower.includes('cám ơn')) {
      intent = 'khen_ngợi';
      sentiment = 'tích_cực';
    }

    console.log(`[AI-Service] [MOCK_AI] Kết quả phân tích thành công -> Intent: ${intent}, Sentiment: ${sentiment}`);
    return { intent, sentiment };
  }

  if (!isApiKeyConfigured) {
    console.warn('[AI-Service] Cảnh báo: GEMINI_API_KEY chưa được cấu hình hợp lệ trong .env. Sử dụng giá trị Fallback.');
    return FALLBACK_RESPONSE;
  }

  if (!content || typeof content !== 'string' || content.trim() === '') {
    return FALLBACK_RESPONSE;
  }

  try {
    console.log(`[AI-Service] Đang phân tích nội dung qua Gemini AI: "${content.substring(0, 50)}..."`);
    
    // Gọi Gemini API sinh nội dung phân tích kèm theo cơ chế Timeout 4 giây
    const result = await withTimeout(model.generateContent(content), TIMEOUT_MS);
    const response = await result.response;
    const text = response.text();
    
    // Parse chuỗi JSON trả về từ AI
    const analysis = JSON.parse(text.trim());
    
    // Kiểm tra cấu trúc xem có đúng chuẩn thiết kế không
    if (analysis && typeof analysis === 'object') {
      const intent = analysis.intent || 'khác';
      const sentiment = analysis.sentiment || 'trung_tính';
      
      console.log(`[AI-Service] Kết quả phân tích thành công -> Intent: ${intent}, Sentiment: ${sentiment}`);
      return { intent, sentiment };
    }
    
    return FALLBACK_RESPONSE;
  } catch (error) {
    console.error('[AI-Service] Lỗi nghiêm trọng khi gọi Gemini API:', error.message);
    // Thực hiện cơ chế fallback nhằm giúp luồng nghiệp vụ chính không bị ngắt quãng
    return FALLBACK_RESPONSE;
  }
}

module.exports = {
  analyzeContent
};
