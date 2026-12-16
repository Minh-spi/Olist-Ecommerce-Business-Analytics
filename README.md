# 🛒 Phân tích hiệu quả kinh doanh, hành vi khách hàng và khai phá luật kết hợp giỏ hàng trên sàn TMĐT Olist

![PySpark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white) ![Databricks](https://img.shields.io/badge/Databricks-Workflows%20%26%20Serverless-FF3621?logo=databricks&logoColor=white) ![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion-00ADD8) ![Spark MLlib](https://img.shields.io/badge/Spark%20MLlib-FP--Growth-orange) 

## 📖 Mục lục

1. [📖 Tổng quan dự án](#project-overview)
2. [⁉️ Vấn đề doanh nghiệp](#business-problem)
3. [🏭 Kiến trúc dữ liệu và ERD](#data-architecture)
4. [⌨️ Khám phá và xử lý dữ liệu bằng PySpark & Spark MLlib](#pyspark-eda)
5. [❔ Câu hỏi phân tích](#analysis-questions)
6. [🕵️ Kết quả phân tích nổi bật](#key-findings)
7. [📊 Hệ thống dashboard phân tích](#dashboard-system)
8. [📈 Đề xuất kinh doanh](#business-recommendations)
9. [🤗 Bài học và kỹ năng đạt được](#lessons-learned)


## [▶ View Olist E-commerce Analytics Dashboard](https://public.tableau.com/views/Olist_Dashboard_17974279850310/OVERVIEW?:language=en-US&publish=yes&:sid=&:redirect=auth&:display_count=n&:origin=viz_share_link)

<a id="project-overview"></a>
## 📖 1. Tổng quan dự án

**Olist** là nền tảng thương mại điện tử kết nối các nhà bán lẻ vừa và nhỏ tại Brazil với các sàn giao dịch lớn. Dữ liệu giao dịch ghi nhận hoạt động của nền tảng trong giai đoạn **2016–2018** trên 9 bảng quan hệ, bao phủ nhiều nhóm ngành hàng từ chăm sóc sức khỏe – làm đẹp, đồng hồ – quà tặng, đồ dùng phòng ngủ – phòng tắm đến nội thất và đồ dùng trẻ em.

Quy mô bộ dữ liệu sau chuẩn hóa:

| Chỉ số | Giá trị |
|---|---:|
| Tổng bản ghi thô (9 bảng) | ~5.000.000 |
| Đơn hàng | >100.000 |
| Khách hàng thực (`customer_unique_id`) | 96.096 |
| Danh mục sản phẩm | 71 |
| Tổng giá trị giao dịch ghi nhận | R$ 35,23 triệu |
| Điểm đánh giá trung bình | 4,09 / 5,00 sao |
| Tỷ lệ thanh toán qua thẻ tín dụng | 75,40% |
| Tỷ lệ khách hàng quay lại mua lần 2 | 3,12% |

Mục tiêu của dự án là xây dựng một luồng dữ liệu sạch theo kiến trúc **Medallion (Bronze – Silver – Gold)** trên **Databricks**, chuẩn hóa các định nghĩa KPI để tránh sai lệch khi nối bảng đa chiều, thiết kế hệ thống **4 dashboard trên Tableau** nhằm chẩn đoán điểm nghẽn tăng trưởng, đồng thời ứng dụng thuật toán **FP-Growth (Spark MLlib)** để khai phá quy luật mua kèm phục vụ chiến lược bán chéo.

<a id="business-problem"></a>
## ⁉️ 2. Vấn đề doanh nghiệp

### 2.1 Tăng trưởng theo chiều rộng nhưng tỷ lệ giữ chân khách hàng cực thấp

Dù quy mô đơn hàng và doanh thu mở rộng nhanh qua các quý, nền tảng đối mặt với bài toán nghiêm trọng về khả năng giữ chân người dùng:

| Chỉ số hành vi khách hàng | Giá trị ghi nhận | Nhận định |
|---|---:|---|
| Tổng số khách hàng thực | 96.096 | Tệp khách hàng mở rộng lớn |
| Khách hàng chỉ mua 1 lần | ~93.098 (~96,88%) | Rời bỏ ngay sau đơn đầu tiên |
| Tỷ lệ khách quay lại (Repeat Rate) | 3,12% | Giảm từ đỉnh 8% (01/2017) xuống 3% (08/2018) |

Tăng trưởng doanh thu của Olist chủ yếu đến từ việc liên tục thu hút khách hàng mới thay vì khai thác giá trị vòng đời (CLV) từ tệp khách hiện hữu, khiến chi phí duy trì tăng trưởng ngày càng kém bền vững.

### 2.2 Cơ cấu phân khúc mất cân đối và phụ thuộc khuyến mãi ngắn hạn

Phân tích phân khúc **RFM** cho thấy cấu trúc doanh thu tập trung rủi ro vào hai nhóm khách hàng thiếu gắn kết:

| Phân khúc RFM | Tỷ trọng khách hàng | Tỷ trọng doanh thu | Đặc điểm hành vi |
|---|---:|---:|---|
| **Potential** | 49,33% | 49,00% | Mới mua gần đây nhưng tần suất thấp (1 đơn) |
| **Lost** | 49,23% | 48,00% | Đã lâu không quay lại sau lần mua đầu tiên |
| **Champions** | 25 khách (<0,1%) | Tỷ trọng nhỏ | Tần suất trung bình 6 đơn, chi tiêu trung bình R$ 794 |

Bên cạnh đó, doanh thu theo tháng phụ thuộc mạnh vào các đợt kích cầu ngắn hạn: bùng nổ vào tháng 11 (hiệu ứng Black Friday) nhưng **sụt giảm 29% ngay trong tháng 12**.

### 2.3 Độ lệch dự báo thời gian giao hàng và rủi ro đánh giá tiêu cực ở hàng cồng kềnh

Thời gian giao hàng thực tế **sớm hơn dự kiến trung bình từ 13 đến 16 ngày** trên toàn bộ các nhóm hàng (cao nhất ở *Security & Services* và *La Cuisine* với 16 ngày). Việc hệ thống hiển thị thời gian chờ dự kiến quá dài ở bước thanh toán tạo ra rào cản tâm lý làm giảm tỷ lệ chuyển đổi đơn hàng.

Ở cấp độ danh mục, dù điểm hài lòng chung đạt 4,09/5 sao, hai ngành hàng cồng kềnh là **Bed, Bath & Table** và **Furniture & Decor** lại ghi nhận tỷ lệ đánh giá tiêu cực (1–2 sao) vượt **16%**, phản ánh hạn chế ở khâu đóng gói và vận chuyển hàng kích thước lớn.

### 2.4 Dữ liệu phân mảnh đa bảng và dư địa bán chéo chưa được khai thác

Dữ liệu gốc phân tán trên 9 bảng quan hệ với độ lệch cấp độ dữ liệu (grain mismatch) lớn — riêng bảng `geolocation` chứa hơn 3,22 triệu dòng trùng lặp mã bưu chính, trong khi `payments` và `order_items` có quan hệ một-nhiều với `orders`. Đồng thời, phần lớn giỏ hàng hiện chỉ chứa 1 sản phẩm và chưa có cơ chế gợi ý mua kèm dựa trên hành vi thực tế của người mua.

<a id="data-architecture"></a>
## 🏭 3. Kiến trúc dữ liệu và ERD

Toàn bộ quy trình 3 tầng được đóng gói thành **Multi-Task Job (`ETL pipeline`)** trên **Databricks Workflows**, thiết lập chạy phụ thuộc tuần tự (`bronze_ingestion` $\rightarrow$ `silver_transformation` $\rightarrow$ `gold_analytics`) trên môi trường **Serverless Compute** (bật chế độ *Performance optimized*) để đảm bảo dữ liệu từ tầng thô sang tầng phân tích luôn được cập nhật đồng bộ và nhất quán.

<img width="1310" alt="Databricks ETL Pipeline Workflow" src="assets/databricks_workflow_pipeline.jpeg" />

* **Bronze Layer (`02_bronze_layer_ingestion.ipynb`):** Nạp nguyên bản 9 bảng dữ liệu thô sang định dạng Delta Lake kèm siêu dữ liệu `ingest_time` để truy vết nguồn gốc.
* **Silver Layer (`03_silver_layer_cleaning_rfm.ipynb`):** Khử trùng lặp, tổng hợp trước các chỉ số theo cấp độ đơn hàng (`order_id`), hợp nhất (denormalize) thành bảng phân tích trung tâm hơn 75 thuộc tính và tính toán các chỉ số **RFM**, **CLV**, chênh lệch thời gian giao hàng.
* **Gold Layer (`04_gold_layer_aggregation.ipynb`):** Xuất 5 bảng tổng hợp chuyên biệt (*Overview, Time, Customer, Product, Geographic*) phục vụ trực quan hóa trên Tableau và đầu vào cho mô hình FP-Growth.


Mô hình quan hệ thực thể (ERD) sau khi chuẩn hóa cấp độ dữ liệu:
```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : "đặt"
    ORDERS ||--|{ ORDER_ITEMS : "bao gồm"
    ORDERS ||--|{ PAYMENTS : "thanh toán qua"
    ORDERS ||--o| REVIEWS : "được đánh giá"
    PRODUCTS ||--o{ ORDER_ITEMS : "xuất hiện trong"
    SELLERS ||--o{ ORDER_ITEMS : "cung cấp"
    GEOLOCATION ||--o{ CUSTOMERS : "định vị"

    CUSTOMERS {
        string customer_id PK
        string customer_unique_id
        string customer_zip_code_prefix FK
        string customer_city
        string customer_state
    }
    ORDERS {
        string order_id PK
        string customer_id FK
        string order_status
        datetime order_purchase_timestamp
        datetime order_delivered_customer_date
        datetime order_estimated_delivery_date
    }
    ORDER_ITEMS {
        string order_id PK,FK
        int order_item_id PK
        string product_id FK
        string seller_id FK
        decimal price
        decimal freight_value
    }
    PAYMENTS {
        string order_id PK,FK
        int payment_sequential PK
        string payment_type
        int payment_installments
        decimal payment_value
    }
    REVIEWS {
        string review_id PK
        string order_id FK
        int review_score
    }
    PRODUCTS {
        string product_id PK
        string product_category_name_english
        int product_weight_g
    }
    SELLERS {
        string seller_id PK
        string seller_state
    }
    GEOLOCATION {
        string geolocation_zip_code_prefix PK
        float geolocation_lat
        float geolocation_lng
    }

```

## ⌨️ 4. Khám phá và xử lý dữ liệu bằng PySpark & Spark MLlib

Sau bước khám phá dữ liệu ban đầu (`01_exploratory_data_analysis.ipynb`), toàn bộ quy trình làm sạch, tính toán chỉ số và khai phá luật kết hợp được triển khai bằng **PySpark** trên **Databricks**.

### 4.1 Mục tiêu EDA và chuẩn hóa dữ liệu

* Kiểm tra phân phối, giá trị khuyết thiếu, bản ghi trùng lặp và tính hợp lệ của các mốc thời gian xử lý đơn hàng.
* Tách biệt định danh khách hàng thực (`customer_unique_id`) khỏi mã giao dịch (`customer_id`) để đo lường chính xác tỷ lệ quay lại.
* Chuẩn hóa tên 71 danh mục sản phẩm từ tiếng Bồ Đào Nha sang tiếng Anh.
* Tính toán độ lệch giữa ngày giao hàng thực tế và ngày giao hàng dự kiến theo từng danh mục và khu vực.
* Xây dựng hệ thống chấm điểm RFM và khai phá luật kết hợp giỏ hàng với thuật toán FP-Growth.

### 4.2 Các nhóm phân tích và xử lý

| Nhóm xử lý | Kỹ thuật / Thuật toán | Mục đích kinh doanh |
| --- | --- | --- |
| Làm sạch & Chuẩn hóa | `dropDuplicates`, `groupBy("order_id")`, Delta `overwrite` | Loại bỏ trùng lặp tọa độ và ngăn chặn nhân bản doanh thu |
| Khách hàng & RFM | Window Functions (`ntile(5)`), `datediff`, `countDistinct` | Đo lường tỷ lệ giữ chân (3,12%), CLV và phân nhóm RFM |
| Danh mục & Logistics | Join đa bảng, tính độ lệch ngày giao hàng & tỷ lệ 1–2 sao | Phát hiện độ lệch dự báo 13–16 ngày và rủi ro hàng cồng kềnh |
| Mùa vụ & Khung giờ | `hour()`, `dayofweek()`, tổng hợp theo ngày–giờ | Xác định khung giờ vàng (11h–15h, 18h–22h) và ngày cao điểm |
| Market Basket Analysis | `pyspark.ml.fpm.FPGrowth` (`Support`, `Confidence`, `Lift`) | Tìm cặp danh mục mua kèm để thiết kế gói combo bán chéo |

### 4.3 Nguyên tắc tính toán và kiểm soát Grain

Hai cấp độ dữ liệu được tách bạch trước khi hợp nhất nhằm loại bỏ hoàn toàn sai số cộng dồn (double-counting):

* **Cấp độ đơn hàng (`order_id`):** Các bảng `order_items` (nhiều sản phẩm/đơn) và `payments` (nhiều lần/phương thức thanh toán/đơn) được tổng hợp về đúng 1 dòng trên mỗi `order_id` ở tầng Silver trước khi nối với bảng `orders`.
* **Cấp độ tọa độ (`zip_code_prefix`):** Bảng `geolocation` (3,22 triệu dòng) được lấy trung bình tọa độ theo mã bưu chính trước khi ghép với khách hàng và nhà bán, tránh làm phình số lượng bản ghi đơn hàng.
* **Định danh khách hàng:** Mọi chỉ số về tần suất mua (`Frequency`), tỷ lệ giữ chân (`Repeat Rate`) và `CLV` đều nhóm theo `customer_unique_id` thay vì `customer_id`.

### 4.4 Chuẩn hóa cấp độ đơn hàng & Tính chỉ số vận hành giao hàng

```python
from pyspark.sql import functions as F

# Tổng hợp chi tiết sản phẩm theo order_id trước khi join để tránh double-count
items_agg = (
    order_items_df
    .groupBy("order_id")
    .agg(
        F.count("order_item_id").alias("total_items"),
        F.countDistinct("product_id").alias("distinct_products"),
        F.sum("price").alias("order_revenue"),
        F.sum("freight_value").alias("order_freight")
    )
)

# Tính chênh lệch thời gian giao hàng thực tế so với dự kiến (ngày)
orders_enriched = (
    orders_df
    .join(items_agg, on="order_id", how="inner")
    .withColumn(
        "delivery_diff_days",
        F.datediff(F.col("order_estimated_delivery_date"), F.col("order_delivered_customer_date"))
    )
)

```

Kết quả đối soát chỉ số vận hành và địa lý:

| Khu vực / Nhóm chỉ số | Giá trị đo được | Ghi chú phân tích |
| --- | --- | --- |
| São Paulo (SP) | R$ 4.531K | Dẫn đầu toàn quốc, gấp ~3 lần Rio de Janeiro (R$ 1.614K) |
| Độ lệch giao hàng trung bình | Sớm 13–16 ngày | Giao thực tế nhanh hơn nhiều so với cam kết trên hệ thống |
| Tỷ lệ đánh giá 1–2 sao (Hàng cồng kềnh) | >16,0% | Tập trung ở *Bed, Bath & Table* và *Furniture & Decor* |

### 4.5 Phân khúc khách hàng theo mô hình RFM

Chỉ số **Recency** (số ngày từ lần mua cuối), **Frequency** (tổng số đơn theo `customer_unique_id`) và **Monetary** (tổng chi tiêu) được chia thành 5 mức điểm bằng hàm cửa sổ `ntile(5)`:

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

rfm_base = (
    silver_orders_df
    .groupBy("customer_unique_id")
    .agg(
        F.datediff(F.lit(max_purchase_date), F.max("order_purchase_timestamp")).alias("recency"),
        F.countDistinct("order_id").alias("frequency"),
        F.sum("order_revenue").alias("monetary")
    )
)

rfm_scored = (
    rfm_base
    .withColumn("r_score", 6 - F.ntile(5).over(Window.orderBy("recency")))
    .withColumn("f_score", F.ntile(5).over(Window.orderBy("frequency")))
    .withColumn("m_score", F.ntile(5).over(Window.orderBy("monetary")))
)

```

Kết quả phân bổ tệp khách hàng:

| Phân khúc | Tỷ trọng khách hàng | Đóng góp doanh thu | Đặc điểm chính |
| --- | --- | --- | --- |
| **Potential** | 49,33% | 49,00% | Mới phát sinh giao dịch gần đây, cần kích hoạt đơn thứ 2 |
| **Lost** | 49,23% | 48,00% | Rời bỏ sau 1 lần mua duy nhất |
| **Champions** | 25 khách | — | Trung bình 6 đơn/khách, chi tiêu trung bình R$ 794 |

### 4.6 Khai phá luật kết hợp giỏ hàng với thuật toán FP-Growth

Mô hình **FP-Growth** (`pyspark.ml.fpm.FPGrowth`) được huấn luyện trên **95.127 giao dịch** thuộc 71 danh mục sản phẩm (ma trận có độ thưa **98,58%**) nhằm trích xuất các quy luật mua kèm có ý nghĩa thống kê (`Lift > 2.0`):

```python
from pyspark.ml.fpm import FPGrowth
from pyspark.sql import functions as F

# Gom danh sách danh mục duy nhất trong từng đơn hàng
baskets_df = (
    silver_items_df
    .groupBy("order_id")
    .agg(F.collect_set("product_category_name_english").alias("items"))
)

fp_growth = FPGrowth(itemsCol="items", minSupport=0.02, minConfidence=0.10)
model = fp_growth.fit(baskets_df)

# Lọc các luật kết hợp mạnh có Lift > 2.0
strong_rules = model.associationRules.filter(F.col("lift") > 2.0).orderBy(F.desc("lift"))

```

Kết quả khai phá được **31 tập mục phổ biến**, **8 luật kết hợp** và **6 luật mạnh** (`Lift > 2.0`):

| Luật kết hợp (Tiền đề $\rightarrow$ Hệ quả) | Confidence | Lift | Ý nghĩa hành vi |
| --- | --- | --- | --- |
| `home_confort` $\rightarrow$ `bed_bath_table` | 86,0% | 3,15 | Khách mua đồ tiện nghi nhà ở có xác suất mua kèm đồ phòng ngủ/phòng tắm cao gấp 3,15 lần trung bình |
| `toys` $\rightarrow$ `baby` | 38,0% | 2,95 | Nhóm phụ huynh có xu hướng gom chung đồ chơi và vật dụng trẻ em trong cùng đơn hàng |
| `cool_stuff` $\rightarrow$ `baby` | 30,8% | 2,39 | Khách mua sản phẩm sáng tạo/quà tặng có tỷ lệ mua kèm đồ dùng cho bé cao |
| `furniture_decor` $\leftrightarrow$ `bed_bath_table` | 34,7% – 35,5% | 1,27 | Tương quan mức trung bình, phù hợp hiển thị gợi ý thụ động thay vì ép gói combo |

### 4.7 Phân tích mùa vụ và khung giờ mua sắm

```python
hourly_metrics = (
    silver_orders_df
    .withColumn("order_hour", F.hour("order_purchase_timestamp"))
    .withColumn("order_dow", F.dayofweek("order_purchase_timestamp"))
    .groupBy("order_dow", "order_hour")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.round(F.sum("order_revenue") / F.countDistinct("order_id"), 2).alias("aov")
    )
    .orderBy("order_dow", "order_hour")
)

```

Kết quả xác định đơn hàng tập trung cao điểm vào khung **10h–17h** (đỉnh điểm **11h–15h**) từ thứ Hai đến thứ Tư và giảm rõ rệt vào cuối tuần; giá trị đơn trung bình (AOV) đạt đỉnh tại khung **14h (168,97)** và duy trì ở mức cao đến **22h**.

## ❔ 5. Câu hỏi phân tích

1. Quy mô doanh thu, số lượng đơn hàng, tệp khách hàng và điểm hài lòng trên Olist biến động như thế nào trong giai đoạn 2016–2018?
2. Tăng trưởng doanh thu của Olist đang dựa vào khách hàng mới hay khách hàng quay lại? Tỷ lệ giữ chân (Repeat Rate) thay đổi ra sao theo thời gian?
3. Cấu trúc khách hàng theo mô hình RFM phân bổ như thế nào và nhóm nào đang đóng góp phần lớn doanh thu?
4. Khu vực địa lý và bang nào đóng vai trò đầu tàu doanh thu, mức độ chênh lệch giữa các vùng miền ra sao?
5. Những danh mục sản phẩm nào dẫn đầu về doanh thu, và danh mục nào đang gặp vấn đề nghiêm trọng về tỷ lệ đánh giá tiêu cực (1–2 sao)?
6. Thời gian giao hàng thực tế chênh lệch bao nhiêu ngày so với thời gian dự kiến hiển thị cho khách hàng ở từng nhóm ngành?
7. Khung giờ nào trong ngày và ngày nào trong tuần có mật độ đặt hàng và giá trị đơn trung bình (AOV) cao nhất?
8. Hiệu ứng mùa vụ (như Black Friday tháng 11) tác động ra sao đến doanh thu và mức độ sụt giảm ở tháng kế tiếp?
9. Những danh mục sản phẩm nào thường được mua cùng nhau trong một giỏ hàng (Market Basket Analysis) để có thể đóng gói thành combo?
10. Olist cần ưu tiên chiến lược CRM, tối ưu vận hành và gợi ý sản phẩm nào để cải thiện tỷ lệ quay lại và tăng giá trị đơn hàng?

## 🕵️ 6. Kết quả phân tích nổi bật

* **Tỷ lệ giữ chân là điểm nghẽn lớn nhất:** Trong 96.096 khách hàng, chỉ **3,12%** quay lại mua lần thứ hai (97% khách hàng chỉ mua 1 lần). Tỷ lệ mua lặp lại giảm dần từ đỉnh **8%** (01/2017) xuống đáy **3%** (08/2018).
* **Doanh thu phụ thuộc 97% vào tệp khách thiếu gắn kết:** Hai nhóm **Potential (49,33%)** và **Lost (49,23%)** chiếm gần như toàn bộ tệp khách hàng và tạo ra **97% tổng doanh thu**, trong khi nhóm trung thành *Champions* chỉ có 25 khách hàng.
* **Tăng trưởng phụ thuộc mùa khuyến mãi:** Doanh thu bùng nổ vào tháng 11 (Black Friday) nhưng **giảm 29% ngay trong tháng 12**, cho thấy phần lớn người mua bị thu hút bởi ưu đãi ngắn hạn thay vì thói quen mua sắm định kỳ.
* **Chênh lệch địa lý rõ rệt:** Doanh thu tập trung mạnh ở vùng Đông Nam, dẫn đầu là **São Paulo (R$ 4.531K)** — gấp gần 3 lần **Rio de Janeiro (R$ 1.614K)** và **Minas Gerais (R$ 1.429K)**.
* **Khung giờ vàng nằm ở đầu tuần và buổi trưa – tối:** Đơn hàng đạt đỉnh từ **11h–15h** các ngày thứ Hai đến thứ Tư; AOV cao nhất ở khung **14h (168,97)** và duy trì ổn định đến **22h**. Thẻ tín dụng chiếm **75,4%** tổng giao dịch.
* **Dự báo giao hàng bị đặt dư thừa quá lớn:** Thời gian giao hàng thực tế **sớm hơn dự kiến 13–16 ngày** ở tất cả danh mục, vô tình tạo rào cản tâm lý về thời gian chờ đợi ở bước thanh toán.
* **Hàng cồng kềnh kéo giảm điểm hài lòng:** Dù điểm đánh giá trung bình đạt **4,09/5 sao**, hai danh mục *Bed, Bath & Table* và *Furniture & Decor* có tỷ lệ đánh giá 1–2 sao vượt **16%**.
* **Giỏ hàng phân tách thành 2 cụm tiêu dùng độc lập:** Thuật toán FP-Growth phát hiện **6 luật kết hợp mạnh** (`Lift > 2.0`) chia thành **Cụm Không gian sống** (`home_confort` $\rightarrow$ `bed_bath_table` đạt `Confidence = 86%`, `Lift = 3,15`) và **Cụm Gia đình/Trẻ em** (`toys` $\rightarrow$ `baby` đạt `Lift = 2,95`; `cool_stuff` $\rightarrow$ `baby` đạt `Lift = 2,39`).

<a id="dashboard-system"></a>
## 📊 7. Hệ thống dashboard phân tích

Xem trực tiếp bộ dashboard tương tác đầy đủ trên **[Tableau Public — Olist E-Commerce Dashboard](https://public.tableau.com/views/Olist_Dashboard_17974279850310/OVERVIEW?:language=en-US&publish=yes&:sid=&:redirect=auth&:display_count=n&:origin=viz_share_link)** hoặc mở tệp đóng gói `dashboard/olist_ecommerce_analytics.twbx`.

### Dashboard 1 — Olist Overview Dashboard

<img width="1310" height="766" alt="Olist Overview Dashboard" src="assets/dashboard_1_overview.jpg" />

**Tác dụng:** Cung cấp bức tranh sức khỏe toàn diện của nền tảng thông qua 4 KPI cốt lõi (*Total Revenue R$15,8M, Total Customers 96.096, Repeat Rate 3,12%, Avg Review Score 4,09/5,0*), xu hướng doanh thu theo tháng, bản đồ phân bổ doanh thu theo bang tại Brazil, biến động tỷ lệ giữ chân, xu hướng CLV và ma trận điểm đánh giá theo tháng[cite: 4].

**Insight chính:** Doanh thu tăng trưởng mạnh từ cuối năm 2016 đến đỉnh **R$ 934,6K** (11/2017) và **R$ 909,0K** (03/2018), tập trung chủ yếu ở bang **São Paulo (R$ 4.531K)**, **Rio de Janeiro (R$ 1.614K)** và **Minas Gerais (R$ 1.429K)**[cite: 4]. Tuy nhiên, tỷ lệ khách quay lại (*Repeat Rate*) đạt đỉnh **8%** vào tháng 01/2017 rồi suy giảm liên tục về **3%** vào tháng 08/2018, cho thấy tăng trưởng CLV đang dựa vào lượng khách mới thay vì giữ chân khách cũ[cite: 4].

---

### Dashboard 2 — Customer Segmentation (RFM)

<img width="1310" height="766" alt="Customer Segmentation RFM Dashboard" src="assets/dashboard_2_customer_rfm.jpg" />

**Tác dụng:** Phân tách 96.096 khách hàng thành 5 phân khúc dựa trên hành vi Recency – Frequency – Monetary (*Potential, Lost, At-Risk, Loyalists, Champions*), đối chiếu tương quan R–F–M, đo lường đóng góp doanh thu từng nhóm và tích hợp trực tiếp kịch bản hành động Marketing cho từng tệp khách[cite: 5].

**Insight chính:** Hai nhóm **Potential (49,33% — 47.408 khách)** và **Lost (49,23% — 47.308 khách)** chiếm gần như toàn bộ người dùng và đóng góp tới **97% tổng doanh thu** (lần lượt R$ 7,84M và R$ 7,55M) với tần suất trung bình chỉ 1 đơn[cite: 5]. Trong khi đó, nhóm trung thành giá trị cao **Champions** chỉ có **25 khách hàng** nhưng đạt tần suất trung bình **6 đơn/khách** và chi tiêu trung bình **R$ 794**, là hình mẫu cần nhân rộng thông qua chiến dịch kích hoạt đơn hàng thứ hai cho nhóm *Potential*[cite: 5].

---

### Dashboard 3 — Seasonality (Short-Term) Analysis

<img width="1310" height="766" alt="Seasonality Short-Term Analysis Dashboard" src="assets/dashboard_3_seasonality_short_term.jpg" />

**Tác dụng:** Phân tích hành vi đặt hàng ngắn hạn theo khung giờ trong ngày và ngày trong tuần (*Heatmap Orders by Hour and Day*), biến động giá trị đơn hàng trung bình (**AOV = R$ 161**) theo giờ, cơ cấu đơn theo phân khúc khách hàng trong tuần và mức độ sử dụng phương thức thanh toán (**Credit Card Rate = 75,4%**)[cite: 6].

**Insight chính:** Mật độ đơn hàng đạt cao điểm vào khung **10h–17h** (đỉnh điểm **11h–15h**) từ thứ Hai đến thứ Tư và giảm rõ rệt vào cuối tuần[cite: 6]. Giá trị đơn trung bình (AOV) tạo đáy vào rạng sáng (02h: **R$ 129,82**), đạt đỉnh vào khung **14h (R$ 168,97)** và duy trì ở mức cao (~R$ 158–167) xuyên suốt đến **22h**, trùng khớp với khung giờ bùng nổ giao dịch qua thẻ tín dụng[cite: 6].

---

### Dashboard 4 — Seasonality (Long-Term) Analysis

<img width="1310" height="766" alt="Seasonality Long-Term Analysis Dashboard" src="assets/dashboard_4_seasonality_long_term.jpg" />

**Tác dụng:** Đánh giá chu kỳ tăng trưởng dài hạn theo tháng, mùa trong năm (*Xuân, Hạ, Thu, Đông*), hiệu suất theo quý của Top 5 nhóm ngành nổi bật và tương quan giữa tốc độ thu hút khách mới (*Customer Acquisition Rate = 97,09%*) với khả năng giữ chân khách hàng hàng tháng[cite: 7].

**Insight chính:** Doanh thu theo tháng tăng dốc xuyên suốt năm 2017 từ **R$ 111,95K** (tháng 1) lên đỉnh **R$ 988,14K** vào tháng 11 (hiệu ứng Black Friday) trước khi giảm **26,4%** xuống **R$ 727,06K** vào tháng 12[cite: 7]. Biểu đồ *Acquisition Engine* chỉ ra sự mất cân đối nghiêm trọng: lượng khách mới tăng lên tới ~7.000 khách/tháng nhưng lượng khách quay lại chỉ đi ngang quanh ngưỡng **200–350 khách/tháng**[cite: 7].

---

### Dashboard 5 — Product Analysis

<img width="1310" height="766" alt="Product Analysis Dashboard" src="assets/dashboard_5_product_analysis.jpg
" />

**Tác dụng:** Đánh giá hiệu suất 71 danh mục sản phẩm qua biểu đồ *Price vs Revenue*, *Treemap* cơ cấu doanh thu danh mục (**R$ 13,59M**, giá bán trung bình **R$ 124,9**), ma trận phân bổ theo bang, chênh lệch thời gian giao hàng thực tế so với dự kiến (**Avg Delivery Delay = -11,18 ngày**) và tỷ lệ phản hồi tích cực/tiêu cực (**Positive Sentiment Rate = 77,24%**)[cite: 8].

**Insight chính:** Top 3 ngành hàng dẫn đầu doanh thu gồm **Health & Beauty (R$ 1,26M)**, **Watches & Gifts (R$ 1,21M)** và **Bed, Bath & Table (R$ 1,04M)**[cite: 8]. Toàn bộ các danh mục đều được giao **sớm hơn dự kiến từ 13 đến 16 ngày** (sớm nhất ở *Security & Services* và *La Cuisine* với 16 ngày), nhưng hai nhóm hàng cồng kềnh là **Bed, Bath & Table (16,39%)** và **Furniture & Decor (16,09%)** lại ghi nhận tỷ lệ đánh giá tiêu cực cao nhất, cho thấy điểm nghẽn nằm ở chất lượng đóng gói và vận chuyển hàng kích thước lớn[cite: 8].

## 📈 8. Đề xuất kinh doanh

### 8.1 Phục hồi tỷ lệ giữ chân bằng chiến lược CRM theo phân khúc RFM

* Với nhóm **Potential (49,33% tệp khách)**, thiết lập chuỗi email/thông báo tự động gửi mã ưu đãi đơn hàng thứ 2 sau **14–30 ngày** kể từ lần mua đầu tiên nhằm kéo tỷ lệ quay lại từ mức 3,12%.
* Với nhóm **Lost (49,23%)**, triển khai chiến dịch tái kích hoạt (win-back) theo danh mục đã mua trước đó thay vì giảm giá đại trà.
* Với nhóm **Champions**, xây dựng chương trình khách hàng thân thiết ưu tiên giao nhanh và quyền truy cập sớm các đợt ưu đãi để duy trì tần suất 6 đơn/khách.

### 8.2 Triển khai gói combo và gợi ý bán chéo dựa trên FP-Growth

* Tích hợp tính năng gợi ý sản phẩm tự động ngay tại trang giỏ hàng theo nguyên tắc **đóng kín trong từng cụm tiêu dùng**:
* **Cụm Không gian sống:** Gợi ý tự động danh mục `bed_bath_table` khi khách thêm `home_confort` vào giỏ (`Confidence = 86%`, `Lift = 3,15`).
* **Cụm Gia đình & Trẻ em:** Thiết kế gói combo tiết kiệm hoặc mã giảm giá chéo cho nhóm phụ huynh mua `toys` hoặc `cool_stuff` kèm sản phẩm thuộc danh mục `baby` (`Lift = 2,95` và `2,39`).


* Với cặp `furniture_decor` $\leftrightarrow$ `bed_bath_table` (`Lift = 1,27`), ưu tiên hiển thị gợi ý thụ động ở mục *"Sản phẩm tương tự"* thay vì dồn ngân sách khuyến mãi ép combo.

### 8.3 Hiệu chỉnh dự báo giao hàng và siết chặt chất lượng đóng gói

* Cập nhật lại thuật toán ước tính thời gian giao hàng dự kiến hiển thị ở bước thanh toán, **rút ngắn khoảng đệm dư thừa 13–16 ngày** dựa trên dữ liệu lịch sử từng bang để giảm tỷ lệ khách bỏ giỏ hàng vì ngại chờ lâu.
* Áp dụng tiêu chuẩn đóng gói chống va đập và kiểm soát đối tác vận chuyển riêng cho hai ngành hàng *Bed, Bath & Table* và *Furniture & Decor* nhằm kéo giảm tỷ lệ đánh giá 1–2 sao từ mức >16%.

### 8.4 Tối ưu ngân sách quảng cáo và vận hành theo khung giờ vàng

* Dồn ngân sách quảng cáo chuyển đổi và ưu đãi trả góp thẻ tín dụng vào khung **11h–15h** (cao điểm lượng đơn) và **14h–22h** (cao điểm AOV) từ thứ Hai đến thứ Tư.
* Đảm bảo năng lực xử lý đơn và sẵn sàng tồn kho vào đầu tuần thay vì dồn nhân sự vào cuối tuần (thời điểm nhu cầu giảm rõ rệt).

### 8.5 Thiết lập hệ thống đo lường và quản trị KPI

* Duy trì pipeline tự động trên **Databricks Workflows** để cập nhật định kỳ các chỉ số cốt lõi: *Revenue, Orders, Active Customers, Repeat Rate, CLV, Delivery Lead-time Variance* và *Negative Review Rate*.
* Tuân thủ nguyên tắc tách biệt grain khi tính KPI: đo doanh thu đơn hàng và tỷ lệ giữ chân trên bảng đã chuẩn hóa theo `order_id` và `customer_unique_id`, không cộng gộp trực tiếp trên bảng chi tiết line-item.

## 🤗 9. Bài học và kỹ năng đạt được

Thông qua dự án, mình đã phát triển quy trình phân tích dữ liệu xuyên suốt từ dữ liệu thô đa bảng đến mô hình học máy và đề xuất kinh doanh:

* **Data modeling & Medallion architecture:** Thiết kế luồng xử lý 3 tầng Bronze – Silver – Gold trên Databricks với Delta Lake, chuyển đổi 9 bảng giao dịch phân mảnh thành cấu trúc chuẩn phục vụ phân tích đa chiều.
* **Data quality & Grain governance:** Xác định đúng cấp độ dữ liệu (grain) của từng bảng, xử lý trùng lặp tọa độ và tách biệt `customer_unique_id` với `customer_id` để ngăn chặn sai số nhân bản doanh thu khi nối bảng.
* **KPI governance:** Định nghĩa và đối soát nhất quán các chỉ số *Repeat Rate, CLV, AOV, Delivery Variance* và *RFM Score* xuyên suốt từ tầng dữ liệu đến lớp trực quan hóa.
* **PySpark & Databricks:** Thành thạo xử lý dữ liệu quy mô lớn (~5 triệu bản ghi) bằng PySpark DataFrame API, Window Functions (`ntile`, `datediff`) và tự động hóa quy trình bằng Databricks Workflows.
* **Machine Learning (Spark MLlib — FP-Growth):** Ứng dụng thuật toán khai phá luật kết hợp trên ma trận giỏ hàng có độ thưa cao (98,58%), đánh giá chất lượng luật qua *Support, Confidence, Lift* và chuyển hóa kết quả thành chiến lược bán chéo cụ thể.
* **Tableau & Data visualization:** Xây dựng hệ thống 4 dashboard theo mạch tư duy *Overview → Customer (RFM) → Product Category → Seasonality & Timing*, kết hợp bộ lọc tương tác để phục vụ ra quyết định quản trị.
* **Business thinking & Data storytelling:** Chuyển hóa các phát hiện kỹ thuật (tỷ lệ quay lại 3,12%, độ lệch giao hàng 13–16 ngày, tỷ lệ đánh giá xấu >16% ở hàng cồng kềnh, luật mua kèm `Lift = 3,15`) thành câu chuyện dữ liệu mạch lạc gắn liền với hành động kinh doanh cụ thể.
