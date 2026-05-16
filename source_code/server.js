const express = require('express');
const { Pool } = require('pg');
const QueryStream = require('pg-query-stream');
const { v4: uuidv4 } = require('uuid');
const zlib = require('zlib');
const { format: fastCsv } = require('fast-csv');
const { create: createXml } = require('xmlbuilder2');
const parquet = require('parquetjs-lite');
const fs = require('fs');
const path = require('path');
const { PassThrough } = require('stream');

require('dotenv').config();

const app = express();
app.use(express.json());

// Request Logger
app.use((req, res, next) => {
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.url}`);
  next();
});

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
});

const jobs = new Map();

// --- Export Job Creation ---
app.post('/exports', (req, res) => {
  const { format, columns, compression } = req.body;
  
  if (!['csv', 'json', 'xml', 'parquet'].includes(format)) {
    return res.status(400).json({ error: 'Invalid format' });
  }

  const exportId = uuidv4();
  jobs.set(exportId, {
    id: exportId,
    format,
    columns,
    compression,
    status: 'pending'
  });

  res.status(201).json({ exportId, status: 'pending' });
});

// --- Streaming Transformers ---

const createCsvTransformer = (columns) => {
  const transformer = fastCsv({ headers: columns.map(c => c.target) });
  // Add a transform function to handle nested objects
  transformer.on('data', (row) => {
    // fast-csv handles data row by row
  });
  return transformer;
};

const createJsonTransformer = (columns) => {
  const passThrough = new PassThrough();
  let first = true;
  passThrough.write('[');
  
  const transform = (row) => {
    const obj = {};
    columns.forEach(c => obj[c.target] = row[c.source]);
    const str = (first ? '' : ',') + JSON.stringify(obj);
    first = false;
    return str;
  };

  return { passThrough, transform, end: () => passThrough.write(']') };
};

const createXmlTransformer = (columns) => {
  const passThrough = new PassThrough();
  passThrough.write('<?xml version="1.0" encoding="UTF-8"?><records>');
  
  const transform = (row) => {
    let recordObj = {};
    columns.forEach(c => {
      recordObj[c.target] = row[c.source];
    });
    // Use xmlbuilder2 to convert the entire record object to XML
    const xml = createXml({ [ 'record' ]: recordObj }).toString({ headless: true });
    return xml;
  };

  return { passThrough, transform, end: () => passThrough.write('</records>') };
};

// --- Benchmark Endpoint ---
app.get('/exports/benchmark', async (req, res) => {
  const formats = ['csv', 'json', 'xml', 'parquet'];
  const columns = [
    { source: 'id', target: 'ID' },
    { source: 'name', target: 'Name' },
    { source: 'value', target: 'Value' },
    { source: 'metadata', target: 'Meta' }
  ];

  const results = [];
  const datasetRowCount = 10000;

  for (const format of formats) {
    console.log(`Starting benchmark for format: ${format}`);
    const start = Date.now();
    const memStart = process.memoryUsage().heapUsed;
    let peakMem = memStart;

    const exportId = uuidv4();
    jobs.set(exportId, { format, columns });

    let bytes = 0;
    const dummyStream = new PassThrough();
    dummyStream.on('data', (chunk) => {
      bytes += chunk.length;
      peakMem = Math.max(peakMem, process.memoryUsage().heapUsed);
    });

    await runInternalExport(format, columns, dummyStream);
    console.log(`Finished benchmark for format: ${format}. Bytes: ${bytes}`);

    const durationSeconds = (Date.now() - start) / 1000;
    results.push({
      format,
      durationSeconds,
      fileSizeBytes: bytes,
      peakMemoryMB: Math.round(peakMem / 1024 / 1024 * 100) / 100
    });
  }

  res.json({ datasetRowCount, results });
});

// --- Download Endpoint ---
app.get('/exports/:exportId/download', async (req, res) => {
  const { exportId } = req.params;
  const job = jobs.get(exportId);

  if (!job) {
    return res.status(404).json({ error: 'Job not found' });
  }

  const client = await pool.connect();
  try {
    const queryStr = `SELECT ${job.columns.map(c => `"${c.source}"`).join(', ')} FROM records`;
    const query = new QueryStream(queryStr, [], { batchSize: 10000 });
    const stream = client.query(query);

    const extension = job.format === 'parquet' ? 'parquet' : job.format;
    res.setHeader('Content-Disposition', `attachment; filename="export.${extension}${job.compression === 'gzip' ? '.gz' : ''}"`);
    
    let contentType = 'application/octet-stream';
    if (job.format === 'csv') contentType = 'text/csv';
    if (job.format === 'json') contentType = 'application/json';
    if (job.format === 'xml') contentType = 'application/xml';
    if (job.format === 'parquet') contentType = 'application/vnd.apache.parquet';
    res.setHeader('Content-Type', contentType);

    let outputStream = res;
    if (job.compression === 'gzip' && job.format !== 'parquet') {
      res.setHeader('Content-Encoding', 'gzip');
      const gzip = zlib.createGzip();
      gzip.pipe(res);
      outputStream = gzip;
    }

    if (job.format === 'csv') {
      const csvStream = createCsvTransformer(job.columns);
      csvStream.pipe(outputStream);
      for await (const row of stream) {
        const mappedRow = {};
        job.columns.forEach(c => {
          let val = row[c.source];
          if (typeof val === 'object' && val !== null) {
            val = JSON.stringify(val);
          }
          mappedRow[c.target] = val;
        });
        csvStream.write(mappedRow);
      }
      csvStream.end();
    } else if (job.format === 'json') {
      const { passThrough, transform, end } = createJsonTransformer(job.columns);
      passThrough.pipe(outputStream);
      for await (const row of stream) {
        passThrough.write(transform(row));
      }
      end();
      passThrough.end();
    } else if (job.format === 'xml') {
      const { passThrough, transform, end } = createXmlTransformer(job.columns);
      passThrough.pipe(outputStream);
      for await (const row of stream) {
        passThrough.write(transform(row));
      }
      end();
      passThrough.end();
    } else if (job.format === 'parquet') {
      const tempPath = path.join(__dirname, `${exportId}.parquet`);
      
      // Define schema dynamically based on data types
      // For the metadata field, we use a struct if it exists
      const schemaFields = {};
      job.columns.forEach(c => {
        if (c.source === 'metadata') {
          schemaFields[c.target] = {
            fields: {
              index: { type: 'INT64' },
              details: {
                fields: {
                  type: { type: 'UTF8' },
                  priority: { type: 'INT64' }
                }
              },
              tags: { type: 'UTF8', repeated: true }
            }
          };
        } else if (c.source === 'value') {
          schemaFields[c.target] = { type: 'DOUBLE' };
        } else if (c.source === 'id') {
          schemaFields[c.target] = { type: 'INT64' };
        } else if (c.source === 'created_at') {
          schemaFields[c.target] = { type: 'UTF8' }; // Simple string for timestamp
        } else {
          schemaFields[c.target] = { type: 'UTF8' };
        }
      });

      const schema = new parquet.ParquetSchema(schemaFields);
      const writer = await parquet.ParquetWriter.openFile(schema, tempPath);
      writer.setRowGroupSize(5000); // Smaller row group for memory efficiency

      for await (const row of stream) {
        const mappedRow = {};
        job.columns.forEach(c => {
          let val = row[c.source];
          if (c.source === 'metadata' && typeof val === 'object') {
             // Ensure it matches schema
             mappedRow[c.target] = {
               index: Number(val.index),
               details: {
                 type: String(val.details.type),
                 priority: Number(val.details.priority)
               },
               tags: val.tags || []
             };
          } else if (c.source === 'value') {
            mappedRow[c.target] = Number(val);
          } else if (c.source === 'id') {
            mappedRow[c.target] = Number(val);
          } else {
            mappedRow[c.target] = String(val);
          }
        });
        await writer.appendRow(mappedRow);
      }
      await writer.close();
      
      const fileStream = fs.createReadStream(tempPath);
      fileStream.pipe(res);
      fileStream.on('end', () => {
        try { fs.unlinkSync(tempPath); } catch(e) {}
      });
    }


  } catch (err) {
    console.error('Export error:', err);
    if (!res.headersSent) {
      res.status(500).json({ error: 'Stream interrupted' });
    } else {
      res.end();
    }
  } finally {
    client.release();
  }
});


async function runInternalExport(format, columns, outputStream) {
  const client = await pool.connect();
  try {
    const query = new QueryStream('SELECT * FROM records LIMIT 10000', [], { batchSize: 1000 });
    const stream = client.query(query);

    if (format === 'csv') {
      const csvStream = createCsvTransformer(columns);
      csvStream.pipe(outputStream);
      for await (const row of stream) {
        const mappedRow = {};
        columns.forEach(c => {
          let val = row[c.source];
          if (typeof val === 'object' && val !== null) val = JSON.stringify(val);
          mappedRow[c.target] = val;
        });
        csvStream.write(mappedRow);
      }
      csvStream.end();
    } else if (format === 'json') {
      const { passThrough, transform, end } = createJsonTransformer(columns);
      passThrough.pipe(outputStream);
      for await (const row of stream) passThrough.write(transform(row));
      end(); passThrough.end();
    } else if (format === 'xml') {
      const { passThrough, transform, end } = createXmlTransformer(columns);
      passThrough.pipe(outputStream);
      for await (const row of stream) passThrough.write(transform(row));
      end(); passThrough.end();
    } else if (format === 'parquet') {
      const tempPath = path.join(__dirname, 'bench.parquet');
      const schemaFields = {};
      columns.forEach(c => {
        if (c.source === 'metadata') {
          schemaFields[c.target] = {
            fields: {
              index: { type: 'INT64' },
              details: { fields: { type: { type: 'UTF8' }, priority: { type: 'INT64' } } },
              tags: { type: 'UTF8', repeated: true }
            }
          };
        } else if (c.source === 'value') {
          schemaFields[c.target] = { type: 'DOUBLE' };
        } else if (c.source === 'id') {
          schemaFields[c.target] = { type: 'INT64' };
        } else {
          schemaFields[c.target] = { type: 'UTF8' };
        }
      });
      const schema = new parquet.ParquetSchema(schemaFields);
      const writer = await parquet.ParquetWriter.openFile(schema, tempPath);
      writer.setRowGroupSize(5000);
      for await (const row of stream) {
        const mappedRow = {};
        columns.forEach(c => {
          let val = row[c.source];
          if (c.source === 'metadata' && typeof val === 'object') {
             mappedRow[c.target] = {
               index: Number(val.index),
               details: { type: String(val.details.type), priority: Number(val.details.priority) },
               tags: val.tags || []
             };
          } else if (c.source === 'value' || c.source === 'id') {
            mappedRow[c.target] = Number(val);
          } else {
            mappedRow[c.target] = String(val);
          }
        });
        await writer.appendRow(mappedRow);
      }
      await writer.close();
      const fileStream = fs.createReadStream(tempPath);
      for await (const chunk of fileStream) outputStream.write(chunk);
      try { fs.unlinkSync(tempPath); } catch(e) {}
      outputStream.end();
    }
  } finally {
    client.release();
  }
}


const PORT = process.env.PORT || 8080;
const server = app.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});

// Set global timeout to 10 minutes for long exports
server.timeout = 600000;

