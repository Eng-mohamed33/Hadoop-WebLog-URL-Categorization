# 📘 Web Log URL Categorization using Hadoop MapReduce (Distributed Cache)

## 📌 Project Overview

This project implements **Task 3: Web Log URL Categorization** using **Apache Hadoop MapReduce** with the **Distributed Cache pattern**.

The system processes large-scale web server logs and categorizes each request based on a predefined URL-to-category mapping. It then computes key performance metrics per category.

The solution is designed to be:

* Scalable (tested on large datasets > 1GB)
* Robust (handles malformed and invalid data)
* Efficient (uses in-memory lookup via Distributed Cache)

---

## 🧠 Problem Statement

Given:

### 1) Web Logs (Large Dataset)

```text
requestId, urlPath, responseTimeMs, statusCode
```

### 2) URL Categories (Small Lookup File)

```text
urlPattern, category
```

---

## 🎯 Objective

For each category, compute:

* **requestCount** → number of valid requests
* **avgResponseTimeMs** → average response time (integer division)
* **errorCount** → number of requests where `statusCode >= 400`

---

## ⚙️ Architecture & Design

### 🔹 Distributed Cache Pattern

The lookup file (`url_categories.txt`) is:

* Loaded into memory during the `setup()` phase of each Mapper
* Stored in a `HashMap` for O(1) lookup
* Avoids expensive join operations

---

### 🔁 Data Flow

```text
Input Logs
   ↓
Mapper (Enrichment & Validation)
   ↓
Shuffle & Sort (Group by Category)
   ↓
Reducer (Aggregation)
   ↓
Final Output
```

---

## 🧩 Implementation Details

### 🟦 Mapper (CacheMapper)

Responsibilities:

* Parse input log records
* Validate data
* Lookup category using HashMap
* Emit:

```text
(category, responseTimeMs|statusCode)
```

Handling:

* Unknown URLs → `OTHER`
* Invalid or malformed records → skipped

---

### 🟥 Reducer (CacheReducer)

Responsibilities:

* Aggregate values per category
* Compute:

```text
requestCount
avgResponseTimeMs
errorCount (statusCode >= 400)
```

Output format:

```text
category    requestCount    avgResponseTimeMs    errorCount
```

---

### 🟨 Driver (CacheDriver)

Responsibilities:

* Configure MapReduce job
* Set Mapper and Reducer classes
* Register cache file
* Define input/output paths
* Ensure output path cleanup

---

## 📂 Project Structure

```text
Task3WebLog/
│
├── src/
│   └── com/bigdata/task3/
│       ├── CacheMapper.java
│       ├── CacheReducer.java
│       └── CacheDriver.java
│
├── generate_task3_data.py
├── url_categories.txt
├── web_logs.txt (generated)
├── Task3WebLog.jar
└── README.md
```

---

## 🧪 Data Generation

A Python script (`generate_task3_data.py`) was used to generate realistic datasets.

### Features:

* Large-scale data generation (1GB+)
* Realistic URL distributions
* Error simulation:

  * malformed lines
  * missing fields
  * invalid numeric values
  * unknown URLs
* Configurable parameters:

  * number of records
  * output size
  * randomness seed

---

## 🚀 Execution Steps

### 1) Upload data to HDFS

```bash
hdfs dfs -mkdir -p /task3/input
hdfs dfs -mkdir -p /task3/cache

hdfs dfs -put web_logs.txt /task3/input/
hdfs dfs -put url_categories.txt /task3/cache/
```

---

### 2) Run MapReduce Job

```bash
hadoop jar Task3WebLog.jar \
com.bigdata.task3.CacheDriver \
/task3/input \
/task3/output \
/task3/cache/url_categories.txt
```

---

### 3) View Output

```bash
hdfs dfs -cat /task3/output/part-r-00000
```

---

## 📊 Experimental Results

### Dataset

* Input size: **~1.2 GB**
* Total records: **35,000,000**

---

### Processing Statistics

```text
Processed valid records: 33,948,739
Skipped invalid numeric: 350,401
Skipped malformed lines: 700,860
Output categories: 12
```

---

### Sample Output

```text
API       6002272   800   2472369
AUTH      3601373   695   1481960
STATIC    3602200   442   1483220
OTHER     2715687   705   1116416
...
```

---

## ⚠️ Observations

* Hadoop successfully handled large-scale data processing
* Automatic task retries handled transient failures
* System remained stable despite CPU pressure warnings
* Distributed Cache significantly improved performance by eliminating join overhead

---

## ❌ Combiner Usage

A Combiner was **not used** because:

* Average calculation is **not associative**
* Using a combiner would produce incorrect results

---

## 🛡️ Data Validation Strategy

The system ensures robustness by:

* Skipping malformed records
* Ignoring invalid numeric values
* Handling missing fields
* Assigning unknown URLs to `OTHER`

---

## 🧾 Assumptions

* URL matching is exact (no pattern matching or regex)
* Valid status codes range between 100–599
* Response time must be a valid non-negative integer
* Average is computed using integer division

---

## 🎓 Conclusion

This project demonstrates:

* Efficient large-scale data processing using Hadoop MapReduce
* Practical use of Distributed Cache for fast lookup operations
* Robust handling of real-world noisy data
* Scalability to datasets exceeding 1GB

The system successfully categorized millions of web log records and generated accurate aggregated metrics per category.

---

## 👨‍💻 Author

- Ibrahim Hamdy 
- Zeinab Ahmed
- Afnan Mohammed
- Mohammed Soliman
- Abdelrahman Khaled



---

---

## Tools
- Big Data / Hadoop Project
- Cloudera QuickStart VM + Eclipse + Java + HDFS


---

## ✅ Submission Checklist

* [x] Java source files (Mapper, Reducer, Driver)
* [x] Data generator script
* [x] Sample input/output
* [x] Full dataset execution
* [x] Screenshots (job execution & output)
* [x] README file
* [x] Assumptions documented

---