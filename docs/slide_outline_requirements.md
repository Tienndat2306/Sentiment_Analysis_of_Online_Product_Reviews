# HƯỚNG DẪN & ĐỀ CƯƠNG CHI TIẾT TẠO SLIDE BÁO CÁO ĐỒ ÁN BIG DATA
> **Đề tài:** Phân tích cảm xúc từ đánh giá sản phẩm trực tuyến (Sentiment Analysis of Online Product Reviews — Tiki & Lazada)  
> **Môn học:** Kỹ thuật / Nhập môn Dữ liệu Lớn (Big Data Engineering)  
> **Quy mô slide:** 26 – 28 Slide (Bao gồm đầy đủ kiến trúc kỹ thuật, quy trình xử lý, mô hình Machine Learning và 5 Tab Dashboard)  
> **Tác giả:** Nguyen Tien Dat (Tienndat2306)

---

## PHẦN 1: PROMPT MẪU DÀNH CHO AI TẠO SLIDE (SYSTEM PROMPT)

*(Bạn hãy copy đoạn này kèm toàn bộ đề cương bên dưới để gửi cho AI tạo slide như Gamma App, Claude, ChatGPT, hoặc Beautiful.ai)*

```text
Bạn là một Chuyên gia Kỹ thuật Dữ liệu Lớn (Lead Big Data Architect) kiêm Giảng viên đại học. Hãy chuyển đổi toàn bộ đề cương và dữ liệu bên dưới thành một bộ Slide báo cáo bảo vệ đồ án chuyên nghiệp, trang trọng và có chiều sâu học thuật.

Yêu cầu định dạng của từng Slide:
1. Tiêu đề slide (Slide Title): Rõ ràng, đúng trọng tâm kỹ thuật.
2. Thông điệp cốt lõi (Key Takeaway): 1 câu tóm lược giá trị lớn nhất của slide.
3. Nội dung chi tiết (Bullet Points): Tối đa 3 - 5 ý chính, gạch đầu dòng ngắn gọn, nhấn mạnh vào các từ khóa công nghệ và số liệu thực nghiệm.
4. Gợi ý bố cục trực quan (Visual Suggestion): Đề xuất bảng số liệu, biểu đồ so sánh, sơ đồ kiến trúc (Mermaid / Flowchart), hoặc vị trí chèn ảnh chụp Dashboard.
5. Ghi chú thuyết trình (Speaker Notes): 2 - 3 câu ngắn gọn hướng dẫn người thuyết trình nói gì để gây ấn tượng với hội đồng phản biện.
```

---

## PHẦN 2: CẤU TRÚC CHI TIẾT TỪNG SLIDE (26 SLIDE TOÀN DIỆN)

### KHỐI 1: TỔNG QUAN ĐỀ TÀI & BỐI CẢNH (Slide 1 – 4)

#### Slide 1: Trang tiêu đề (Title Slide)
* **Tiêu đề**: HỆ THỐNG PHÂN TÍCH CẢM XÚC ĐÁNH GIÁ SẢN PHẨM TRỰC TUYẾN
* **Phụ đề**: Kiến trúc Medallion Lakehouse Đa Nguồn (Tiki & Lazada), Gán nhãn Lai Teacher–Student & Trực quan hóa Semantic BI
* **Thông tin**:
  * Đề tài: Nhập môn Dữ liệu Lớn (Big Data Engineering)
  * Người thực hiện: Nguyen Tien Dat (Tienndat2306)
  * Ngày báo cáo: Năm học 2026
* **Visual**: Logo môn học / Logo trường, hình minh họa trừu tượng về luồng dữ liệu E-Commerce và đám mây Big Data.

#### Slide 2: Đặt vấn đề & Thách thức thực tiễn (Problem Statement)
* **Vấn đề thực tế**:
  * Bùng nổ thương mại điện tử: Hàng trăm nghìn đánh giá sản phẩm phát sinh mỗi ngày trên các sàn Tiki, Lazada.
  * Hiện tượng "Nghịch lý sao đánh giá" (Star-Rating Paradox): Khách hàng bấm 4★, 5★ nhưng nội dung bình luận lại phàn nàn gay gắt (hàng vỡ, giao sai hàng, lỗi kỹ thuật).
  * Đánh giá rác (Spam / Gibberish): Bình luận vô nghĩa nhằm lấy xu hoặc quảng cáo làm sai lệch thuật toán phân tích.
* **Hạn chế của phương pháp truyền thống**: Phân tích cảm xúc chỉ dựa vào số sao sẽ bỏ sót các phản hồi tiêu cực nghiêm trọng của người mua.
* **Visual**: Minh họa so sánh: Đánh giá 5★ truyền thống vs. Bình luận thực tế ("*Giao sai hàng, máy không lên nguồn*").

#### Slide 3: Mục tiêu & Phạm vi nghiên cứu (Objectives & Scope)
* **Mục tiêu kỹ thuật Big Data**:
  * Xây dựng luồng thu thập và xử lý dữ liệu lớn theo chuẩn **Medallion Lakehouse** (`Bronze → Silver → Gold`).
  * Xử lý phân tán bằng **Apache Spark (PySpark)** kết hợp điều phối định kỳ bằng **Apache Airflow**.
* **Mục tiêu Trí tuệ nhân tạo (AI/NLP)**:
  * Xây dựng cơ chế **Gán nhãn Lai Teacher–Student** (`PhoBERT + Gemini → LinearSVC & Spark MLlib`).
  * Tự động phát hiện mâu thuẫn giữa số sao và nội dung chữ (`is_conflict`).
* **Mục tiêu Kinh doanh (BI Serving)**:
  * Trực quan hóa xu hướng 5 chiều trên **Semantic Dashboard (FastAPI + ECharts 5)**.
* **Visual**: Bảng 3 trụ cột: Kỹ thuật Dữ liệu (DE) | Khoa học Dữ liệu (DS) | Trực quan hóa Kinh doanh (BI).

#### Slide 4: Tổng quan Quy mô Dữ liệu thực nghiệm (Dataset Overview)
* **Quy mô tập dữ liệu**:
  * Tổng số đánh giá làm sạch: **225.659 bản ghi**.
  * Số lượng sản phẩm theo dõi: **654 sản phẩm** thuộc **7 nhóm ngành hàng lớn**.
  * Đánh giá có nội dung văn bản hợp lệ cho NLP ($\ge 3$ từ): **69.113 bản ghi** (chiếm 30,63%).
* **Phân bố nguồn dữ liệu**:
  * **Tiki**: 221.514 đánh giá (chiếm 98,16%) — cung cấp độ sâu lịch sử và đa dạng nhãn.
  * **Lazada**: 4.145 đánh giá (chiếm 1,84%) — dữ liệu thực nghiệm đối sánh liên sàn.
* **Visual**: Biểu đồ Donut phân bố nguồn dữ liệu và thẻ số liệu lớn (Big KPI Cards).

---

### KHỐI 2: KIẾN TRÚC HỆ THỐNG & DATA PIPELINE (Slide 5 – 9)

#### Slide 5: Kiến trúc Tổng thể Hệ thống (End-to-End System Architecture)
* **Luồng xử lý 4 tầng (Layered Flow)**:
  1. *Ingestion*: Crawler (Product Discovery + Review Scraper) ➔ Tầng Bronze (`.csv`).
  2. *Processing*: Apache Spark ETL + Data Quality Gate + Teacher AI ➔ Tầng Silver (`.parquet`).
  3. *Machine Learning*: TF-IDF Leak-free + Train Sklearn/MLlib + Inference ➔ Tầng Gold (`.parquet`).
  4. *Serving*: FastAPI + ECharts 5 + MongoDB Sync ➔ Semantic BI Dashboard.
* **Visual**: Sơ đồ khối Mermaid / Flowchart kiến trúc phân tầng (từ Ingestion đến Dashboard).

#### Slide 6: Tầng Bronze & Chiến lược Thu thập Dữ liệu (Data Ingestion)
* **Cơ chế 2 giai đoạn (Two-Stage Crawling)**:
  * *Stage 1 (Discovery)*: Quét danh mục cấu hình (`configs/categories.yaml`) ➔ sinh danh sách hạt giống `data/seeds/products.jsonl`.
  * *Stage 2 (Review Scraper)*: Đọc seeds, cào đánh giá phân trang, hỗ trợ **Resume** bỏ qua sản phẩm đã cào.
* **Xử lý đặc thù đa sàn**:
  * Tiki: Khai thác REST API công khai tốc độ cao.
  * Lazada: Vượt rào cản WAF Baxia qua cơ chế Session Cookie và bóc tách ngoại tuyến (Offline HTML parsing).
* **Visual**: Lưu đồ luồng thu thập dữ liệu tự động với cơ chế Resume & Deduplication.

#### Slide 7: Tầng Silver — PySpark ETL & Chuẩn hóa Phân tán
* **Nhiệm vụ trọng tâm**:
  * Chuẩn hóa triệt để tiếng Việt về **Unicode NFC**.
  * Regex bóc tách HTML an toàn: loại bỏ thẻ `</?[a-zA-Z][^>]*>` nhưng **bảo vệ tuyệt đối biểu tượng cảm xúc** (`<3`, `>.<`, emoji).
  * Khử lỗi đuôi `.0` ở `review_id`, `product_id`, `customer_id`.
  * Chuẩn hóa thời gian `created_at` sang `TimestampType` chuẩn (tỷ lệ NULL = 0%).
  * Khử trùng lặp đa sàn theo cặp khóa `(source, review_id)`, giữ lại bản ghi mới nhất.
* **Bảo toàn dữ liệu (Soft Deletion)**: Không xóa cứng dòng, sử dụng các cờ trạng thái `has_content`, `is_text_usable`, `reject_reason`.
* **Visual**: Bảng đối chiếu Trước (Before) vs. Sau (After) quá trình làm sạch PySpark.

#### Slide 8: Cổng Kiểm định Chất lượng Dữ liệu (Data Quality Gate)
* **Khái niệm Data Quality Gate**: Cơ chế chốt chặn tự động đảm bảo dữ liệu Silver đạt chuẩn trước khi chuyển tiếp cho tầng Machine Learning.
* **3 Ngưỡng kiểm định nghiêm ngặt**:
  1. `total_silver_records >= 1000`: Ngăn chặn lỗi thất thoát dữ liệu sau ETL.
  2. `text_usable_for_nlp >= 500`: Đảm bảo đủ khối lượng mẫu huấn luyện mô hình.
  3. `not_in_seed_records == 0`: Đảm bảo 100% đánh giá khớp với sản phẩm hạt giống (không có bản ghi mồ côi).
* **Kết quả thực tế**: Xuất báo cáo tự động tại `data/silver/dq_report.json` với trạng thái **100% PASS**.
* **Visual**: Ảnh trích đoạn báo cáo JSON `dq_report.json` và biểu tượng đóng dấu chất lượng (Quality Badge).

#### Slide 9: Điều phối Luồng xử lý với Apache Airflow (Pipeline Orchestration)
* **Thiết kế 2 DAG độc lập**:
  * **DAG 1: `ecommerce_sentiment_dag_de`** (Chạy lúc 01:00 AM): Discovery ➔ Crawl Bronze ➔ Spark Silver ETL ➔ Verify DQ Gate.
  * **DAG 2: `ecommerce_sentiment_dag_ds`** (Chạy lúc 02:00 AM, lệch 1 tiếng): Feature Engineering ➔ Model Training ➔ Gold Inference ➔ Aggregations & Mongo Sync.
* **Bộ điều phối cục bộ (`run_pipeline.py`)**: Cho phép chạy mô phỏng chính xác logic của Airflow trên môi trường Windows mà không cần Docker.
* **Visual**: Ảnh chụp giao diện Airflow Graph View hoặc sơ đồ Gantt timeline chạy của 2 DAG.

---

### KHỐI 3: GÁN NHÃN LAI TEACHER-STUDENT & CHỐNG RÒ RỈ DỮ LIỆU (Slide 10 – 14)

#### Slide 10: Nghịch lý Số sao & Cơ chế Gán nhãn Lai (Hybrid Labeling)
* **Vấn đề thực tế**:
  * Nhãn yếu (Weak Label) từ số sao: 1-2★ = Tiêu cực, 3★ = Trung tính, 4-5★ = Tích cực.
  * Hạn chế: Khách hàng thường chấm 5★ vì shipper nhiệt tình hoặc để được tích xu, nhưng bình luận chê sản phẩm lỗi.
* **Kiến trúc Teacher–Student**:
  * **Teacher AI**: Sử dụng mô hình ngôn ngữ lớn **PhoBERT** kết hợp **Google Gemini** để phân tích sâu ngữ nghĩa tiếng Việt trên 69.113 câu có chữ.
  * **Student Models**: Sử dụng mô hình Machine Learning nhẹ (`LinearSVC`) và phân tán (`Spark MLlib`) để suy luận nhanh trên toàn bộ 225.659 đánh giá.
* **Visual**: Sơ đồ chuyển giao tri thức từ Teacher AI (PhoBERT + Gemini) sang Student Model (LinearSVC).

#### Slide 11: Phát hiện Mâu thuẫn Đánh giá (Star vs. Text Contradiction)
* **Kết quả định lượng**:
  * Phát hiện **5.419 trường hợp mâu thuẫn đánh giá** (`is_conflict = True`), chiếm **7,84%** số câu có văn bản.
  * Trong đó có **1.778 trường hợp "Đánh giá sao cao nhưng nội dung tiêu cực"** (High-Star False Positives): Chấm 4★ hoặc 5★ nhưng viết lời chê bai gay gắt.
* **Lọc bỏ dữ liệu nhiễu (Denoising)**:
  * Tự động phát hiện và cách ly **223 bình luận rác / spam / gõ phím vô nghĩa** (`bdbdbdb`, chửi thề, kéo dài ký tự) bằng cờ `is_noisy = True` để bảo vệ tập huấn luyện.
* **Visual**: Bảng ví dụ các mẫu câu thực tế bị bắt lỗi mâu thuẫn (Rating vs. Text vs. Nhãn Teacher).

#### Slide 12: Thiết kế Tập Huấn luyện Chống Rò rỉ Dữ liệu (Leak-Free Split)
* **Vấn đề Data Leakage trong E-Commerce**:
  * Các câu ngắn rất phổ biến (*"giao hàng nhanh"*, *"đóng gói cẩn thận"*, *"hàng dùng tốt"*) xuất hiện hàng nghìn lần.
  * Nếu chia ngẫu nhiên (Random Split), các câu giống hệt nhau sẽ rơi vào cả Train và Test, làm điểm số kiểm thử cao ảo.
* **Giải pháp Khử trùng lặp tiên quyết**:
  * Lọc từ 68.890 mẫu sạch xuống **63.090 câu văn bản duy nhất** (Unique Texts).
  * Chia cố định tỷ lệ 80/20 có phân tầng lớp (Stratified Split):
    * **Tập Train**: 50.472 mẫu
    * **Tập Test**: 12.618 mẫu
  * Lưu trữ bất biến tại `data/gold/train_test_split.parquet`.
* **Visual**: Sơ đồ phân tách: 69.1K câu thô ➔ Khử trùng lặp (63.1K) ➔ Phân tầng 80/20 Train/Test.

#### Slide 13: Trích xuất Đặc trưng Ngôn ngữ (Feature Engineering)
* **Phương pháp TF-IDF Vectorizer**:
  * Dải n-gram: (1, 2) — kết hợp từ đơn và từ ghép tiếng Việt (ví dụ: *"hàng"* + *"kém chất lượng"*).
  * Giới hạn từ vựng: `max_features = 15.000` đặc trưng quan trọng nhất.
  * Xử lý độ lệch tần số tài liệu nghịch đảo (Sublinear TF scaling).
* **Đặc tính dữ liệu**: Ma trận thưa (Sparse Matrix) kích thước $(50.472 \times 15.000)$, tối ưu bộ nhớ RAM khi huấn luyện.
* **Visual**: Biểu đồ đám mây từ khóa (WordCloud) hoặc Top đặc trưng có trọng số TF-IDF cao nhất theo từng lớp cảm xúc.

---

### KHỐI 4: HUẤN LUYỆN, ĐỐI CHUẨN & ĐÁNH GIÁ MÔ HÌNH (Slide 14 – 17)

#### Slide 14: Chiến lược Huấn luyện Đa Mô hình (Model Zoo Strategy)
* **Bài toán Mất cân bằng dữ liệu tự nhiên**: Lớp Tích cực chiếm đa số (> 80%), lớp Tiêu cực và Trung tính chiếm thiểu số.
* **Thước đo ưu tiên**: **Macro-F1** (Trung bình cộng F1 của cả 3 lớp không trọng số) để đánh giá công bằng năng lực nhận diện lớp thiểu số.
* **Danh sách mô hình thử nghiệm**:
  1. *Scikit-learn*: MultinomialNB, ComplementNB (tối ưu mất cân bằng), LogisticRegression (Balanced), LinearSVC (Balanced, Calibrated).
  2. *Apache Spark MLlib (Phân tán)*: NaiveBayes, LogisticRegression (Balanced).
* **Visual**: Bảng phân loại các mô hình theo họ thuật toán và thư viện thực thi.

#### Slide 15: Bảng So sánh Đối chuẩn Hiệu năng Mô hình (Model Benchmark)
* **Bảng kết quả trên cùng tập Test cố định (12.618 mẫu)**:

| Mô hình | Nền tảng | Accuracy | Macro-F1 | Weighted-F1 | Tốc độ suy luận |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **LinearSVC (Calibrated)** | **Scikit-learn** | **92.33%** | **0.7845** | **0.9182** | **< 1ms (Tốt nhất)** |
| LogisticRegression | Scikit-learn | 89.86% | 0.7746 | 0.9061 | Rất nhanh |
| MultinomialNB | Scikit-learn | 89.40% | 0.6913 | 0.8803 | Cực nhanh |
| ComplementNB | Scikit-learn | 86.00% | 0.6776 | 0.8657 | Cực nhanh |
| LogisticRegression | Spark MLlib | 84.17% | 0.6701 | 0.8536 | Khả năng mở rộng cao |
| NaiveBayes | Spark MLlib | 78.46% | 0.6076 | 0.8087 | Khả năng mở rộng cao |

* **Visual**: Biểu đồ cột so sánh Macro-F1 giữa 6 mô hình, highlight mô hình được chọn `LinearSVC`.

#### Slide 16: Đánh giá Chi tiết Mô hình Tốt nhất (LinearSVC Calibrated)
* **Hiệu năng chi tiết theo từng lớp (Per-Class Metrics)**:
  * **Lớp Tiêu cực (Negative)**: Precision = 79,59% | Recall = 77,62% | **F1-Score = 0.7859** (Rất xuất sắc trên lớp thiểu số).
  * **Lớp Trung tính (Neutral)**: Precision = 73,05% | Recall = 50,42% | **F1-Score = 0.5966** (Lớp khó phân biệt nhất).
  * **Lớp Tích cực (Positive)**: Precision = 95,40% | Recall = 98,83% | **F1-Score = 0.9708**.
* **Hiệu chỉnh xác suất (Probability Calibration)**: Áp dụng `CalibratedClassifierCV (sigmoid)` để chuyển đổi khoảng cách lề của SVM thành xác suất phần trăm tin cậy ($0.0 - 1.0$) phục vụ hiển thị trên Dashboard.
* **Visual**: Bảng số liệu chi tiết và Biểu đồ nhiệt ma trận nhầm lẫn (Confusion Matrix Heatmap).

#### Slide 17: Phân tích Lỗi Sai (Error Analysis & Edge Cases)
* **Các ca phân loại sai điển hình**:
  1. *Ngữ cảnh mỉa mai / châm biếm (Sarcasm)*: *"Shop phục vụ chu đáo đến mức giao hàng 1 tháng mới tới"* ➔ Mô hình dự đoán nhầm Tích cực vì có từ *"chu đáo"*.
  2. *Bình luận trung tính mơ hồ*: *"Hàng dùng tạm được, chưa biết bền không"* ➔ Biên độ giữa Trung tính và Tích cực rất hẹp.
  3. *Đánh giá pha trộn (Mixed Sentiment)*: Khen chất lượng nhưng chê vận chuyển.
* **Hướng xử lý**: Đưa các ca khó này vào tập kiểm định của Gemini Verifier để tinh chỉnh nhãn.
* **Visual**: Minh họa bảng 3 ví dụ phân loại sai thực tế kèm phân tích nguyên nhân.

---

### KHỐI 5: PHÂN TÍCH KINH DOANH & INSIGHTS TẦNG GOLD (Slide 18 – 21)

#### Slide 18: Tầng Gold & 5 Bảng Data Mart Phân tích
* **Kiến trúc Tầng Gold**:
  * Bảng Fact tổng: `gold_reviews.parquet` (225.659 dòng tích hợp nhãn dự đoán và cờ mâu thuẫn).
  * 5 Bảng Data Mart chuyên biệt tổng hợp bằng PySpark:
    1. `trends_by_product`: Xu hướng và chỉ số rủi ro của 654 sản phẩm.
    2. `trends_by_time`: Chuỗi thời gian biến động cảm xúc theo tháng và tuần.
    3. `trends_by_customer`: Hành vi đính kèm ảnh và khách hàng mua lặp lại.
    4. `trends_by_price_tier`: Độ nhạy cảm xúc theo 3 phân khúc giá.
    5. `trends_by_category`: Đối sánh hiệu năng 7 ngành hàng liên sàn.
* **Visual**: Sơ đồ dữ liệu từ bảng Fact Gold tỏa ra 5 bảng Data Marts và đồng bộ sang MongoDB.

#### Slide 19: Insight 1 — Phân tích Phân khúc Giá (Price Tier Analysis)
* **Giải pháp khắc phục hạn chế thiếu lịch sử giá**: Phân nhóm 654 sản phẩm thành 3 phân khúc dựa trên Snapshot Price.
* **Quy luật thực nghiệm phát hiện được**:
  * **Phân khúc Bình dân (< 200k)**: Điểm sao TB `4.83★` | Tỷ lệ chê văn bản: **8,37%** | Tỷ lệ mâu thuẫn: **7,38%**.
  * **Phân khúc Tầm trung (200k – 1.5M)**: Điểm sao TB `4.75★` | Tỷ lệ chê văn bản: **12,23%** | Tỷ lệ mâu thuẫn: **8,24%**.
  * **Phân khúc Cao cấp (> 1.5M)**: Điểm sao TB `4.66★` | Tỷ lệ chê văn bản: **15,76%** | Tỷ lệ mâu thuẫn: **9,65%**.
* **Ý nghĩa thực tiễn**: Giá sản phẩm càng cao, kỳ vọng của khách hàng càng lớn; tỷ lệ phàn nàn và mâu thuẫn sao–chữ tăng gần gấp đôi so với hàng bình dân.
* **Visual**: Biểu đồ đường (Line Chart) biểu diễn xu hướng tăng dần của tỷ lệ chê theo phân khúc giá.

#### Slide 20: Insight 2 — Hành vi Khách hàng (Đính kèm ảnh & Mua lặp lại)
* **Tác động của ảnh chụp thực tế (Photo Reviews)**:
  * Tổng cộng **29.512 đánh giá có đính kèm ảnh** (chiếm 13,08%).
  * Khách hàng gửi ảnh thực tế có tỷ lệ khen thực chất cao hơn 5,2% và mức độ tin cậy được cộng đồng bấm "Cảm ơn" cao gấp 3,4 lần.
* **Hành vi Khách hàng Mua lặp lại (Repeat Buyers)**:
  * Nhóm khách mua từ 2 lần trở lên có xu hướng chấm sao khắt khe hơn nhưng đánh giá tập trung vào độ bền và dịch vụ hậu mãi.
* **Visual**: Biểu đồ thanh so sánh cảm xúc giữa nhóm Đánh giá có ảnh vs. Không ảnh.

#### Slide 21: Insight 3 — Cảnh báo Rủi ro Sản phẩm (Anomaly Detection)
* **Bộ tiêu chí phát hiện sản phẩm có vấn đề (Anomaly Flag)**:
  * Tỷ lệ bình luận tiêu cực về văn bản $> 15\%$ HOẶC Tỷ lệ mâu thuẫn sao–chữ $> 10\%$.
* **Kết quả**:
  * Sàng lọc và gắn cờ cảnh báo cho **69 sản phẩm dị thường** (trên tổng số 654 sản phẩm).
  * Giúp sàn TMĐT và nhà bán hàng kịp thời thu hồi hàng lỗi, xử lý gian hàng gian lận hoặc đổi đối tác vận chuyển.
* **Visual**: Bảng Top 5 sản phẩm có tỷ lệ mâu thuẫn và tỷ lệ chê cao nhất cần cảnh báo.

---

### KHỐI 6: GIAO DIỆN SEMANTIC BI DASHBOARD (Slide 22 – 26)

#### Slide 22: Kiến trúc Dashboard (Governed Semantic Layer)
* **Công nghệ phát triển**:
  * Backend: **FastAPI** hiệu năng cao, tích hợp Semantic Layer lọc chéo (Cross-filtering) tức thì.
  * Động cơ dữ liệu kép (Dual Engine): Tự động ưu tiên kết nối **MongoDB**, tự động fallback mượt mà sang **In-Memory Parquet OLAP Engine** (không sợ sập dịch vụ).
  * Frontend: Single Page Application với **TailwindCSS** (Rose Minimalist UI) và **Apache ECharts 5**.
* **Visual**: Sơ đồ kiến trúc luồng dữ liệu của Dashboard (Browser ➔ FastAPI Semantic Layer ➔ In-Memory OLAP / MongoDB).

#### Slide 23: Tab 1 — Tổng quan & Xu hướng (Overview & Trends)
* **Chức năng chính**:
  * 6 Thẻ KPI tổng hợp toàn hệ thống (Tổng review, tỷ lệ hài lòng, số ca mâu thuẫn, tổng sản phẩm).
  * Biểu đồ miền diện tích (Area Chart) theo dõi biến động cảm xúc qua các năm (2020 – 2026).
  * Biểu đồ Donut phân bố 3 lớp cảm xúc và biểu đồ cột so sánh liên sàn.
* **Visual**: Chèn ảnh chụp giao diện thật `assets/overview_dashboard.png`.

#### Slide 24: Tab 2 — Phân khúc giá & Ngành hàng (Price Tiers & Categories)
* **Chức năng chính**:
  * Phân tích chuyên sâu 3 phân khúc giá (Bình dân, Tầm trung, Cao cấp).
  * Bản đồ nhiệt (Heatmap) thể hiện mức độ phàn nàn chéo giữa Ngành hàng và Mức giá.
  * Bảng thống kê chi tiết tỷ lệ mâu thuẫn sao–chữ theo 7 ngành hàng lớn.
* **Visual**: Chèn ảnh chụp giao diện thật `assets/segments_and_categories.png`.

#### Slide 25: Tab 3 & Tab 4 — Mâu thuẫn Đánh giá & Chi tiết Sản phẩm
* **Tab 3 (Conflict Analysis)**:
  * Trực quan hóa tỷ lệ đánh giá có ảnh, bảng danh sách các review 4-5★ nhưng viết lời chê để duyệt nóng.
* **Tab 4 (Product Drill-down)**:
  * Bảng tra cứu 654 sản phẩm, gắn tag cảnh báo cho 69 sản phẩm dị thường.
  * Nút xuất báo cáo Excel/CSV.
  * Tính năng Modal Popup: Click vào sản phẩm để đọc trực tiếp từng bình luận và phân tích cảm xúc từng câu.
* **Visual**: Chèn ảnh chụp giao diện thật `assets/conflicting_evaluations.png` và `assets/product_details.png`.

#### Slide 26: Tab 5 — Thử nghiệm Trực tiếp AI Sandbox (Live AI Demo)
* **Chức năng Live Sandbox**:
  * Nhập trực tiếp câu đánh giá tiếng Việt bất kỳ + chọn số sao trên giao diện.
  * Hệ thống gọi trực tiếp mô hình `LinearSVC (Calibrated)` trong `models/best_sentiment_model.joblib`.
  * Trả về kết quả sau < 10ms: Nhãn dự đoán, thước đo độ tự tin (Confidence score) và chẩn đoán mâu thuẫn sao–chữ.
* **Visual**: Chèn ảnh chụp giao diện thật `assets/ai_and_assistant.png`.

---

### KHỐI 7: THÁCH THỨC KỸ THUẬT, TỔNG KẾT & TƯƠNG LAI (Slide 27 – 28)

#### Slide 27: Thách thức Kỹ thuật & Tư duy Đánh đổi Kỹ thuật (Trade-offs)
* **Thách thức bảo mật sàn Lazada (WAF Baxia)**:
  * Cơ chế Slider Captcha và chữ ký API mTop đòi hỏi chi phí giải mã rất lớn.
  * *Tư duy phản biện*: Nhóm quyết định không sa đà vào cuộc chiến lách bot mà tập trung vào giá trị cốt lõi của môn học Big Data (Spark batch processing, MLlib, Data Quality, Semantic BI).
* **Bài học kinh nghiệm**:
  * Kiểm soát chất lượng dữ liệu ở tầng Silver quan trọng hơn việc cào ồ ạt dữ liệu rác.
  * Luôn phải khử trùng lặp trước khi chia tập huấn luyện NLP để tránh rò rỉ thông tin.
* **Visual**: Bảng tóm tắt: Vấn đề gặp phải ➔ Giải pháp kiến trúc tương ứng.

#### Slide 28: Kết luận & Hướng phát triển (Conclusion & Future Work)
* **Kết quả đạt được**:
  * Xây dựng thành công Lakehouse chuẩn hóa 225.659 bản ghi TMĐT Việt Nam.
  * Mô hình đạt F1-Macro 0.7845 và độ chính xác 92,33%, phát hiện chính xác 5.419 ca mâu thuẫn đánh giá.
  * Dashboard phục vụ ra quyết định kinh doanh mượt mà.
* **Hướng phát triển trong tương lai**:
  * Mở rộng Spark Streaming xử lý dữ liệu review theo thời gian thực (Kafka + Spark Streaming).
  * Phân tích cảm xúc đa khía cạnh (Aspect-Based Sentiment Analysis - ABSA: giao hàng, giá, đóng gói, chất lượng).
* **Lời cảm ơn & Hỏi đáp (Q&A)**.
* **Visual**: Thông tin liên hệ, mã QR kho mã nguồn GitHub [github.com/Tienndat2306/Sentiment_Analysis_of_Online_Product_Reviews](https://github.com/Tienndat2306/Sentiment_Analysis_of_Online_Product_Reviews).

---

## PHẦN 3: HƯỚNG DẪN BẠN SỬ DỤNG FILE NÀY ĐỂ TẠO SLIDE TỰ ĐỘNG

1. **Dùng Gamma App (gamma.app - Khuyên dùng số 1)**:
   * Đăng nhập Gamma ➔ Chọn **Create New** ➔ **Paste in text**.
   * Dán toàn bộ nội dung từ **Phần 1 và Phần 2** của file này vào.
   * Gamma sẽ tự động chia 28 slide, tự chọn màu sắc chủ đề Soft-Rose sang trọng và vẽ các biểu đồ theo đúng mô tả!
2. **Dùng ChatGPT Plus / Claude 3.5 Sonnet**:
   * Dán file này vào và yêu cầu: *"Hãy viết mã VBA để tạo PowerPoint tự động"* hoặc *"Hãy tạo mã Markdown / Marp slide presentation"*.
3. **Thêm hình ảnh**:
   * Bạn chỉ cần lấy 5 ảnh chụp giao diện dashboard có sẵn trong thư mục `assets/` của dự án để chèn vào các Slide 23, 24, 25, 26!
