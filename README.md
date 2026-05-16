# 🚀 Polyglot Data Export Engine

## 📌 Streaming 10 Million Rows to CSV, JSON, XML & Parquet Formats

A high-performance, memory-efficient backend system that streams **10 million database records** into multiple export formats including:

- 📄 CSV
- 🌐 JSON
- 🧾 XML
- 🪶 Apache Parquet

This project demonstrates large-scale streaming, data serialization, benchmarking, containerization, and constant-memory backend processing.

---

# ✨ Features

✅ Export 10M+ rows efficiently  
✅ Real-time streaming downloads  
✅ CSV, JSON, XML, and Parquet support  
✅ Optional GZIP compression  
✅ PostgreSQL automatic seeding  
✅ Dockerized one-command setup  
✅ Benchmark performance endpoint  
✅ Nested JSONB support  
✅ Constant low memory usage (<256MB)  
✅ Production-ready architecture  

---

# 🏗️ System Architecture

```text
                ┌─────────────────────┐
                │     Client/API      │
                └─────────┬───────────┘
                          │
                          ▼
                ┌─────────────────────┐
                │   Export Service    │
                │  (Streaming Engine) │
                └─────────┬───────────┘
                          │
          ┌───────────────┼────────────────┐
          │               │                │
          ▼               ▼                ▼
     CSV Writer      JSON Writer      XML Writer
                                              │
                                              ▼
                                      Parquet Writer

                          │
                          ▼
                ┌─────────────────────┐
                │    PostgreSQL DB    │
                │   10 Million Rows   │
                └─────────────────────┘
```

---

# 🛠️ Tech Stack

| Technology | Purpose |
|------------|----------|
| 🟢 Node.js / Go / Java / Python | Backend Runtime |
| 🐘 PostgreSQL | Database |
| 🐳 Docker | Containerization |
| 📦 Docker Compose | Service Orchestration |
| 🪶 Apache Parquet | Columnar Storage |
| 🌐 REST API | Export Management |
| 📊 Streams | Constant Memory Processing |

---

# 📂 Project Structure

```text
Polyglot-Data-Export-Engine/
│
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── README.md
│
├── source_code/
│   ├── controllers/
│   ├── services/
│   ├── writers/
│   ├── routes/
│   ├── database/
│   ├── utils/
│   └── app.js
│
├── seeds/
│   └── init-db.sh
│
├── tests/
│
└── exports/
```

---

# ⚙️ Environment Variables

Create a `.env` file using `.env.example`.

```env
DATABASE_URL=postgresql://user:password@db:5432/exports_db
PORT=8080
POSTGRES_USER=user
POSTGRES_PASSWORD=password
POSTGRES_DB=exports_db
```

---

# 🐳 Docker Setup

## ▶️ Start Application

```bash
docker-compose up --build
```

---

# 🗄️ Database Seeding

The PostgreSQL container automatically:

✅ Creates the `records` table  
✅ Generates exactly 10,000,000 rows  
✅ Inserts nested JSONB metadata  
✅ Uses bulk insertion for performance  

---

# 🧱 Database Schema

```sql
CREATE TABLE records (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    name VARCHAR(255) NOT NULL,
    value DECIMAL(18,4) NOT NULL,
    metadata JSONB NOT NULL
);
```

---

# 📡 API Endpoints

# 1️⃣ Create Export Job

## Endpoint

```http
POST /exports
```

## Request Body

```json
{
  "format": "csv",
  "columns": [
    {
      "source": "id",
      "target": "record_id"
    },
    {
      "source": "metadata",
      "target": "details"
    }
  ],
  "compression": "gzip"
}
```

## Response

```json
{
  "exportId": "550e8400-e29b-41d4-a716-446655440000",
  "status": "pending"
}
```

---

# 2️⃣ Download Export

## Endpoint

```http
GET /exports/{exportId}/download
```

---

# 📄 CSV Export

## Headers

```http
Content-Type: text/csv
Content-Disposition: attachment; filename="export.csv"
```

## Features

✅ Header row support  
✅ Metadata serialized as JSON string  
✅ Streamed row-by-row  

---

# 🌐 JSON Export

## Headers

```http
Content-Type: application/json
```

## Features

✅ Single valid JSON array  
✅ Native nested metadata objects  
✅ Incremental streaming  

---

# 🧾 XML Export

## Headers

```http
Content-Type: application/xml
```

## Features

✅ Valid XML document  
✅ Nested XML metadata support  
✅ SAX/Event-based streaming  

---

# 🪶 Parquet Export

## Headers

```http
Content-Type: application/vnd.apache.parquet
```

## Features

✅ Columnar storage  
✅ Compressed binary format  
✅ Nested structures support  
✅ Optimized for analytics  

---

# 🗜️ GZIP Compression

Supported for:

- 📄 CSV
- 🌐 JSON
- 🧾 XML

## Example

```json
{
  "compression": "gzip"
}
```

## Response Header

```http
Content-Encoding: gzip
```

---

# 📊 Benchmark Endpoint

## Endpoint

```http
GET /exports/benchmark
```

## Sample Response

```json
{
  "datasetRowCount": 10000000,
  "results": [
    {
      "format": "csv",
      "durationSeconds": 42,
      "fileSizeBytes": 250000000,
      "peakMemoryMB": 110
    },
    {
      "format": "json",
      "durationSeconds": 55,
      "fileSizeBytes": 420000000,
      "peakMemoryMB": 125
    },
    {
      "format": "xml",
      "durationSeconds": 71,
      "fileSizeBytes": 610000000,
      "peakMemoryMB": 130
    },
    {
      "format": "parquet",
      "durationSeconds": 28,
      "fileSizeBytes": 90000000,
      "peakMemoryMB": 140
    }
  ]
}
```

---

# 🔄 Streaming Strategy

The application avoids loading all rows into memory.

Instead:

✅ Reads rows in batches/cursors  
✅ Writes directly to output stream  
✅ Uses backpressure handling  
✅ Maintains constant memory usage  

---

# 🧠 Export Strategies

| Format | Strategy |
|--------|----------|
| CSV | Row-based streaming |
| JSON | Incremental JSON array writer |
| XML | SAX/Event-based XML writer |
| Parquet | Columnar buffered row groups |

---

# 🔐 Security Features

✅ UUID-based export IDs  
✅ SQL Injection prevention  
✅ Input validation  
✅ Safe column mapping  
✅ Controlled compression handling  

---

# 📈 Performance Expectations

| Format | Speed | File Size | Best Use Case |
|--------|------|-----------|---------------|
| CSV | Fast | Large | Spreadsheet tools |
| JSON | Medium | Medium-Large | APIs |
| XML | Slow | Largest | Legacy systems |
| Parquet | Fast Analytics | Smallest | Data Warehousing |

---

# 🧪 Testing

## Run Tests

```bash
npm test
```

or

```bash
pytest
```

---

# 🐳 Verify Running Containers

```bash
docker ps
```

---

# 📊 Monitor Memory Usage

```bash
docker stats
```

---

# 🔍 Verify Row Count

```sql
SELECT COUNT(*) FROM records;
```

Expected Output:

```text
10000000
```

---

# 🚀 Example Export Flow

```text
1. Client sends POST /exports
2. Export job created with UUID
3. Client calls download endpoint
4. Database cursor streams rows
5. Format writer serializes rows
6. Response streamed directly to client
```

---

# 🌟 Key Learning Outcomes

✔ Large-scale streaming architectures  
✔ Data serialization techniques  
✔ Apache Parquet fundamentals  
✔ PostgreSQL bulk seeding  
✔ Docker container orchestration  
✔ Performance benchmarking  
✔ Memory-efficient backend engineering  

---

# 📌 Future Improvements

- 🔄 Async background export queues
- ☁️ S3/GCS export uploads
- 📦 Avro & ORC support
- 🔐 Authentication & RBAC
- 📈 Real-time progress tracking
- ⚡ Parallel export workers

---

# 👨‍💻 Author

Kovvuri Harshitha
- Email: harshitahanisha@gmail.com
- GithubUrl: https://github.com/HarshithaKovvuri17/Polyglot-Data-Export-Engine.git

---
