package io.github.sparkrestapi.incremental

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, Path}

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets

/** Tracks a simple high-water-mark (e.g. the max value of an `updated_at`/`id` column seen so
  * far) in a small file on any Hadoop-compatible filesystem (local, HDFS, S3, DBFS, ...). This
  * enables incremental ingestion for batch jobs: each run reads the last committed value, uses it
  * to build the `since=...` request parameter, and commits the new high-water-mark once the batch
  * has been durably processed.
  *
  * This is intentionally simple (single text file, last-writer-wins) rather than a full
  * checkpoint/WAL implementation, since REST APIs are external systems without native offsets.
  */
object IncrementalStateStore {

  def read(location: String, hadoopConf: Configuration): Option[String] = {
    val path = new Path(location)
    val fs = path.getFileSystem(hadoopConf)
    if (!fs.exists(path)) None
    else {
      var in: FSDataInputStream = null
      try {
        in = fs.open(path)
        val reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))
        Option(reader.readLine()).map(_.trim).filter(_.nonEmpty)
      } finally {
        if (in != null) in.close()
      }
    }
  }

  def write(location: String, value: String, hadoopConf: Configuration): Unit = {
    val path = new Path(location)
    val fs = path.getFileSystem(hadoopConf)
    val out = fs.create(path, true)
    try {
      out.write(value.getBytes(StandardCharsets.UTF_8))
    } finally {
      out.close()
    }
  }
}
