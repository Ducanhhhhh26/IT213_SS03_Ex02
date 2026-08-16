# Bài 2: Đọc hiểu & Dò lỗi — Endpoint Stream “giả SSE”

## 1. Phân tích lỗi logic/cấu hình khiến Endpoint bị chặn (Blocking)
Đoạn mã nguồn Controller ban đầu của học viên gặp phải 2 lỗi cốt lõi khiến dữ liệu bị chặn (blocking) và client phải chờ 20 giây để nhận kết quả toàn bộ thay vì hiển thị dần dần:

### Lỗi 1: Thiếu cấu hình `produces = MediaType.TEXT_EVENT_STREAM_VALUE`
* **Nguyên nhân**: Khi không khai báo rõ ràng thuộc tính `produces` trong `@GetMapping`, Spring WebFlux mặc định hiểu kiểu dữ liệu trả về của `Flux<String>` là `application/json`.
* **Cơ chế chặn**: Để sinh ra định dạng JSON hợp lệ cho một danh sách các phần tử phát ra từ `Flux`, bộ chuyển đổi Jackson của Spring Boot buộc phải gom (collect/buffer) toàn bộ các phần tử trong luồng cho tới khi nhận tín hiệu kết thúc (`onComplete()`). Sau đó, nó bọc toàn bộ dữ liệu này vào trong cặp ngoặc vuông `[...]` đại diện cho một mảng JSON (JSON Array) và gửi về cho client trong một phản hồi duy nhất. Điều này hoàn toàn triệt tiêu hành vi stream.

### Lỗi 2: Thiếu kiểm tra Null-Safety của các Response Chunk từ LLM
* **Nguyên nhân**: Trong mã nguồn sử dụng chain: `response.getResult().getOutput().getText()`.
* **Cơ chế lỗi**: Trong quá trình stream từ các LLM (đặc biệt là mô hình local qua Ollama hoặc API Cloud), chunk đầu tiên hoặc chunk cuối cùng thường chỉ chứa dữ liệu Metadata hoặc Token Statistics (như số lượng prompt tokens, model name) mà không chứa văn bản nội dung (`content` là null, hoặc `result`/`output` là null). Việc gọi chuỗi getter liên tục không qua kiểm tra an toàn sẽ gây ra lỗi `NullPointerException` làm sập luồng dữ liệu giữa chừng, ngắt kết nối stream đột ngột trước khi hoàn thành.
* *Lưu ý*: Trong API của Spring AI bản mới, phương thức tiêu chuẩn để lấy text từ tin nhắn phản hồi là `.getContent()` thay vì `.getText()`.

---

## 2. Giải trình kỹ thuật về cơ chế stream SSE của WebFlux
Server-Sent Events (SSE) là một cơ chế truyền tải hiệu quả hoạt động dựa trên giao thức HTTP tiêu chuẩn, cho phép máy chủ đẩy dữ liệu đơn hướng (one-way push) liên tục về phía client mà không cần bắt tay WebSocket phức tạp.

```mermaid
sequenceDiagram
    participant Client
    participant WebFlux (Server)
    participant LLM (Ollama/API)

    Client->>WebFlux (Server): GET /api/v1/ai/stream?message=...
    Note over WebFlux (Server): Nhận diện Header: Accept: text/event-stream
    WebFlux (Server)-->>Client: HTTP/1.1 200 OK (Content-Type: text/event-stream, Connection: keep-alive)
    
    loop Đọc Chunk liên tục
        LLM (Ollama/API)->>WebFlux (Server): Phát chunk từ LLM stream
        WebFlux (Server)->>Client: data: "Xin"<br/>(Gửi dòng text + '\n\n')
        LLM (Ollama/API)->>WebFlux (Server): Phát chunk tiếp theo
        WebFlux (Server)->>Client: data: " chào"<br/>(Gửi dòng text + '\n\n')
    end
    
    Note over WebFlux (Server): Nhận tín hiệu onComplete() từ LLM
    WebFlux (Server)-->>Client: Đóng kết nối
```

### Cách WebFlux xử lý khi có `TEXT_EVENT_STREAM_VALUE`
1. **Thiết lập Connection duy trì**: WebFlux thiết lập Header phản hồi là `Content-Type: text/event-stream` và `Connection: keep-alive`. Trình duyệt phía Client nhận diện đây là một luồng dữ liệu mở.
2. **Cơ chế Flush ngay lập tức (Reactive Streams)**: Thay vì tích lũy dữ liệu vào bộ đệm, WebFlux đăng ký (subscribe) vào `Flux<String>`. Mỗi khi upstream (từ ChatModel) phát ra (`emit`) một phần tử, WebFlux sẽ bọc nó theo định dạng chuẩn của SSE: `data: <nội_dung_phần_tử>\n\n` và đẩy (`flush`) trực tiếp qua socket mạng xuống cho Client ngay lập tức.
3. **Phía Client (Trình duyệt)**: Trình duyệt sử dụng API `EventSource` hoặc `fetch` (hỗ trợ đọc ReadableStream) để hứng sự kiện `onmessage` và hiển thị từng từ lên màn hình mà không cần đợi kết thúc kết nối.

---

## 3. Mã nguồn Java Controller tối ưu hoàn chỉnh
Dưới đây là mã nguồn Java được thiết kế lại, khắc phục triệt để lỗi blocking và bổ sung kiểm tra null an toàn:

```java
package springboot.it213;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
public class TariffQueryController {

    private final ChatModel chatModel;

    // Inject ChatModel thông qua constructor injection
    public TariffQueryController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint tra cứu quy trình thông quan dưới dạng Server-Sent Events (SSE).
     * Đảm bảo truyền tải dữ liệu thời gian thực (non-blocking).
     */
    @GetMapping(value = "/api/v1/ai/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> getStreamResponse(@RequestParam String message) {
        return chatModel.stream(new Prompt(message))
                .map(response -> {
                    // Kiểm tra an toàn từng cấp để tránh lỗi NullPointerException
                    if (response != null 
                            && response.getResult() != null 
                            && response.getResult().getOutput() != null) {
                        
                        // Lấy nội dung text từ AssistantMessage
                        String content = response.getResult().getOutput().getContent();
                        return content != null ? content : "";
                    }
                    return "";
                })
                // Lọc bỏ những chunk rỗng để tiết kiệm băng thông mạng
                .filter(text -> !text.isEmpty());
    }
}
```
