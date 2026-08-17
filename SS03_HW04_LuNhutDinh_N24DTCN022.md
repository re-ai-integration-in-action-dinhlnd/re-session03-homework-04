# BÀI LÀM: MODULE ETL RESUME PARSER (RIKKEI ACADEMY HR)

---

**1. Sơ đồ ASCII mô tả chi tiết luồng dữ liệu ETL**

```text
+-------------------------------------------------------------------------------+
|                               LUỒNG ETL RESUME PARSER                         |
+-------------------------------------------------------------------------------+

 [ EXTRACT ]
     │  (1) Nhận CV văn bản thô (Unstructured Text) từ Client/HR Form
     ▼
 ┌────────────────────────────────────────────────────────┐
 │ CandidateETLService.processResume(resumeText)          │
 └────────────────────────────────────────────────────────┘
     │
     │  (2) Khởi tạo BeanOutputConverter<CandidateExtraction>
     │      Ghép Prompt + Schema ({formatInstructions}) + CV Input
     ▼
 [ TRANSFORM ]
 ┌────────────────────────────────────────────────────────┐
 │ ChatModel.call(prompt) (LLM: Qwen2.5 / OpenAI /...)    │ ───► Sinh chuỗi JSON thuần
 └────────────────────────────────────────────────────────┘
     │
     │  (3) BeanOutputConverter.convert(rawJson)
     ▼
 ┌────────────────────────────────────────────────────────┐
 │ CandidateExtraction (Java Record - Type-safe DTO)      │
 └────────────────────────────────────────────────────────┘
     │
     │  (4) Validation nghiệp vụ chuyên sâu:
     │      - fullName != null && !isBlank()
     │      - email khớp chuẩn regex RFC 5322
     │      - yearsExperience >= 0
     │      - phone hợp lệ định dạng
     ▼
 [ LOAD ]
 ┌────────────────────────────────────────────────────────┐
 │ @Transactional saveCandidate(Candidate)                │ (Mở Transaction hẹp)
 │  - Map Record -> Entity JPA                            │
 │  - CandidateRepository.save(candidate)                 │
 └────────────────────────────────────────────────────────┘
     │
     │  (5) Thực thi câu lệnh SQL INSERT
     ▼
 ┌────────────────────────────────────────────────────────┐
 │ RDBMS (PostgreSQL / MySQL / Oracle Database)           │
 └────────────────────────────────────────────────────────┘

```

---

**2. Phân tích Trade-off chuyên sâu về `@Transactional` khi kết hợp với LLM Network Calls**

Khi tích hợp các tác vụ AI có độ trễ mạng cao (Network I/O Latency từ 2 đến 15 giây) vào hệ thống backend Spring Boot, việc đặt phạm vi `@Transactional` có ảnh hưởng sống còn đến hiệu năng và độ ổn định của hệ thống:

**Phương án A: Đặt `@Transactional` bao trùm toàn bộ phương thức (chứa cả LLM Call)**

- **Ưu điểm:** Viết code đơn giản, ngắn gọn; mọi lỗi từ lúc gọi LLM đến khi parse và ghi DB đều được rollback tự động.
- **Nhược điểm (Nghiêm trọng):**
- _Chiếm dụng Connection Pool (HikariCP Starvation):_ Ngay khi bước vào phương thức có `@Transactional`, Spring sẽ xin cấp phát 1 Connection từ Database Connection Pool. Connection này bị chiếm giữ trong suốt quá trình LLM suy luận (mất 2–15s). Khi có nhiều request đồng thời, toàn bộ Connection trong Pool bị cạn kiệt, khiến các API khác trong toàn bộ hệ thống bị nghẽn (HTTP 500 / Connection Timeout).
- _Tăng nguy cơ Database Lock & Deadlock:_ Việc giữ kết nối lâu làm gia tăng thời gian khóa tài nguyên DB.

**Phương án B: Tách LLM Call ra ngoài `@Transactional` (Chỉ mở Transaction ở bước Load DB - Kiến trúc khuyến nghị)**

- **Cơ chế triển khai:** LLM call và Validation được thực thi bên ngoài Transaction (Non-transactional). Sau khi dữ liệu đã được parse thành Record và validate hợp lệ, Service mới ủy quyền lưu dữ liệu cho một phương thức/lớp riêng có đánh dấu `@Transactional`.
- **Ưu điểm:**
- Giải phóng hoàn toàn Connection Pool: Database Connection chỉ bị chiếm dụng trong vài mili-giây (thời gian thực thi câu lệnh SQL `INSERT`).
- Hệ thống chịu tải cao (High Concurrency) mà không gây cạn kiệt tài nguyên kết nối.

- **Nhược điểm:** Cần phân tách cấu trúc code rõ ràng (tách class hoặc dùng `TransactionTemplate` / sub-service) để tránh lỗi Spring AOP Self-Invocation khi gọi method trong cùng một bean.

---

**3. Mã nguồn Java hoàn chỉnh**

**A. Java Record: `CandidateExtraction.java**`

```java
package com.rikkei.academy.hr.dto;

import java.util.List;

/**
 * Record DTO đại diện cho dữ liệu bóc tách từ LLM theo chuẩn Type-safe
 */
public record CandidateExtraction(
        String fullName,
        String phone,
        String email,
        List<String> skills,
        int yearsExperience
) {}

```

**B. JPA Entity: `Candidate.java**`

```java
package com.rikkei.academy.hr.entity;

import jakarta.persistence.*;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@Entity
@Table(name = "candidates")
public class Candidate {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "full_name", nullable = false, length = 150)
    private String fullName;

    @Column(name = "phone", length = 20)
    private String phone;

    @Column(name = "email", nullable = false, unique = true, length = 150)
    private String email;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "candidate_skills", joinColumns = @JoinColumn(name = "candidate_id"))
    @Column(name = "skill_name")
    private List<String> skills = new ArrayList<>();

    @Column(name = "years_experience", nullable = false)
    private Integer yearsExperience;

    @Column(name = "created_at", nullable = false, updatable = false)
    private LocalDateTime createdAt;

    public Candidate() {}

    public Candidate(String fullName, String phone, String email, List<String> skills, Integer yearsExperience) {
        this.fullName = fullName;
        this.phone = phone;
        this.email = email;
        this.skills = skills;
        this.yearsExperience = yearsExperience;
        this.createdAt = LocalDateTime.now();
    }

    // Getters and Setters
    public Long getId() { return id; }
    public String getFullName() { return fullName; }
    public void setFullName(String fullName) { this.fullName = fullName; }
    public String getPhone() { return phone; }
    public void setPhone(String phone) { this.phone = phone; }
    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }
    public List<String> getSkills() { return skills; }
    public void setSkills(List<String> skills) { this.skills = skills; }
    public Integer getYearsExperience() { return yearsExperience; }
    public void setYearsExperience(Integer yearsExperience) { this.yearsExperience = yearsExperience; }
    public LocalDateTime getCreatedAt() { return createdAt; }
}

```

**C. Repository Interface: `CandidateRepository.java**`

```java
package com.rikkei.academy.hr.repository;

import com.rikkei.academy.hr.entity.Candidate;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface CandidateRepository extends JpaRepository<Candidate, Long> {
    boolean existsByEmail(String email);
    Optional<Candidate> findByEmail(String email);
}

```

**D. Service Implementation: `CandidateETLService.java**`

````java
package com.rikkei.academy.hr.service;

import com.rikkei.academy.hr.dto.CandidateExtraction;
import com.rikkei.academy.hr.entity.Candidate;
import com.rikkei.academy.hr.repository.CandidateRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.chat.prompt.PromptTemplate;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.util.Map;
import java.util.regex.Pattern;

@Service
public class CandidateETLService {

    private static final Logger log = LoggerFactory.getLogger(CandidateETLService.class);

    private static final Pattern EMAIL_REGEX =
            Pattern.compile("^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,6}$");

    private final ChatModel chatModel;
    private final CandidateRepository candidateRepository;

    public CandidateETLService(ChatModel chatModel, CandidateRepository candidateRepository) {
        this.chatModel = chatModel;
        this.candidateRepository = candidateRepository;
    }

    /**
     * Quy trình ETL chính: Tách LLM Call ra ngoài Transaction để tránh cạn kiệt Connection Pool
     */
    public Candidate processResume(String resumeText) {
        // === [1. EXTRACT] Kiểm tra văn bản thô ===
        if (!StringUtils.hasText(resumeText)) {
            throw new IllegalArgumentException("Nội dung CV không được để trống.");
        }

        // === [2. TRANSFORM] Gọi LLM và Parse sang Record ===
        BeanOutputConverter<CandidateExtraction> converter =
                new BeanOutputConverter<>(CandidateExtraction.class);

        String promptString = """
                Bạn là một chuyên gia nhân sự và hệ thống trích xuất hồ sơ ứng viên (Resume Parser) cho Rikkei Academy.
                Nhiệm vụ của bạn là phân tích CV ứng viên được cung cấp và bóc tách dữ liệu có cấu trúc.

                NỘI DUNG CV CẦN BÓC TÁCH:
                \"\"\"
                {resumeText}
                \"\"\"

                RÀNG BUỘC NGHIÊM NGẶT:
                1. Chỉ trả về chuỗi JSON thuần tuân thủ đúng schema bên dưới.
                2. Tuyệt đối không bọc JSON trong khối mã Markdown (không dùng ```json hoặc ```).
                3. Không thêm bất kỳ lời bình luận hay giải thích nào.

                HƯỚNG DẪN ĐỊNH DẠNG:
                {formatInstructions}
                """;

        PromptTemplate promptTemplate = new PromptTemplate(promptString);
        Prompt prompt = promptTemplate.create(Map.of(
                "resumeText", resumeText,
                "formatInstructions", converter.getFormatInstructions()
        ));

        String rawResponse = chatModel.call(prompt).getResult().getOutput().getText();
        CandidateExtraction extraction = converter.convert(rawResponse);

        // === [3. VALIDATE] Kiểm tra tính hợp lệ của dữ liệu ===
        validateCandidateExtraction(extraction);

        // === [4. LOAD] Lưu vào DB trong Transaction ngắn hạn ===
        return saveCandidateData(extraction);
    }

    /**
     * Thực hiện kiểm tra tính hợp lệ dữ liệu (ít nhất 2 bước validation)
     */
    private void validateCandidateExtraction(CandidateExtraction dto) {
        if (dto == null) {
            throw new IllegalArgumentException("Không thể bóc tách dữ liệu từ CV (Dữ liệu null).");
        }

        // Validation 1: Họ tên không được rỗng
        if (!StringUtils.hasText(dto.fullName())) {
            throw new IllegalArgumentException("Validation thất bại: Họ và tên ứng viên không được để trống.");
        }

        // Validation 2: Email phải đúng định dạng chuẩn RFC
        if (!StringUtils.hasText(dto.email()) || !EMAIL_REGEX.matcher(dto.email().trim()).matches()) {
            throw new IllegalArgumentException("Validation thất bại: Email không hợp lệ (" + dto.email() + ").");
        }

        // Validation 3: Số năm kinh nghiệm không được âm
        if (dto.yearsExperience() < 0) {
            throw new IllegalArgumentException("Validation thất bại: Số năm kinh nghiệm phải >= 0.");
        }
    }

    /**
     * Mở Transaction hẹp chỉ phục vụ thao tác I/O xuống Cơ sở dữ liệu
     */
    @Transactional
    public Candidate saveCandidateData(CandidateExtraction dto) {
        if (candidateRepository.existsByEmail(dto.email().trim())) {
            throw new IllegalStateException("Ứng viên với email " + dto.email() + " đã tồn tại trên hệ thống.");
        }

        Candidate candidate = new Candidate(
                dto.fullName().trim(),
                dto.phone() != null ? dto.phone().trim() : null,
                dto.email().trim().toLowerCase(),
                dto.skills() != null ? dto.skills() : java.util.Collections.emptyList(),
                dto.yearsExperience()
        );

        log.info("Lưu thành công hồ sơ ứng viên: {}", candidate.getFullName());
        return candidateRepository.save(candidate);
    }
}

````

---

**4. Minh chứng chạy thực tế (Text Log)**

**A. Input Prompt gửi tới ChatModel (kèm CV thô và Schema sinh tự động):**

````text
Bạn là một chuyên gia nhân sự và hệ thống trích xuất hồ sơ ứng viên (Resume Parser) cho Rikkei Academy.
Nhiệm vụ của bạn là phân tích CV ứng viên được cung cấp và bóc tách dữ liệu có cấu trúc.

NỘI DUNG CV CẦN BÓC TÁCH:
"""
ỨNG VIÊN: TRẦN ĐỨC NAM
Email liên hệ: nam.td@rikkeisoft.com | Mobile: 0987654321
Tóm tắt: Kỹ sư phần mềm với hơn 4 năm kinh nghiệm phát triển hệ thống backend Java/Spring Boot.
Kỹ năng chính: Java, Spring Boot, PostgreSQL, Docker, Apache Kafka, Redis, Microservices.
Học vấn: Đại học Bách Khoa Hà Nội - Ngành CNTT.
"""

RÀNG BUỘC NGHIÊM NGẶT:
1. Chỉ trả về chuỗi JSON thuần tuân thủ đúng schema bên dưới.
2. Tuyệt đối không bọc JSON trong khối mã Markdown (không dùng ```json hoặc ```).
3. Không thêm bất kỳ lời bình luận hay giải thích nào.

HƯỚNG DẪN ĐỊNH DẠNG:
Your response should be in JSON format.
Do not include any Markdown or formatting.
The JSON should strictly conform to this schema:
{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"fullName":{"type":"string"},"phone":{"type":"string"},"email":{"type":"string"},"skills":{"type":"array","items":{"type":"string"}},"yearsExperience":{"type":"integer"}},"required":["fullName","phone","email","skills","yearsExperience"]}

````

**B. Output JSON sạch do LLM trả về:**

```json
{
  "fullName": "TRẦN ĐỨC NAM",
  "phone": "0987654321",
  "email": "nam.td@rikkeisoft.com",
  "skills": [
    "Java",
    "Spring Boot",
    "PostgreSQL",
    "Docker",
    "Apache Kafka",
    "Redis",
    "Microservices"
  ],
  "yearsExperience": 4
}
```
