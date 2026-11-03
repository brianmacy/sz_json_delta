package com.senzing.jsondelta

import com.fasterxml.jackson.core.{JsonGenerator, StreamReadFeature}
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode}
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import java.io.StringWriter
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.sql.functions._

/** Delta between two Senzing JSONL datasets (any data source), keyed by (DATA_SOURCE, RECORD_ID).
  *
  * Writes to `--out`:
  *   - `upserts/`: the full NEW line of every record that is new, or whose line changed (sz_spark
  *     AddUpdateJob input);
  *   - `deletes/`: `{"DATA_SOURCE":..,"RECORD_ID":..}` for every record only in OLD (sz_spark
  *     DeleteJob input);
  *   - `_summary.json`: input/output counts.
  * Per input dir a `<dir>/_keys` parquet cache (ds, rid, h, len + the JSONL fingerprint in its
  * `_SUCCESS`) is created on the first run and reused while the part-file listing is unchanged;
  * `--no-key-cache` neither reads nor writes it. Inputs may be plain or `.zst` (ZstdCodec, any
  * mix); `upserts/` + `deletes/` are written `.zst` unless `--no-compress`. Apply deletes first,
  * then upserts. A record is "changed" iff its CANONICAL JSON differs (xxhash64 + length of
  * [[canonical]]): object key order and whitespace never count as a change; array order and every
  * value do. A duplicate key on either side FAILS the job: a delta over an ambiguous dataset is
  * undefined.
  */
object SzJsonDelta {

  final case class Args(
      old: String = "",
      next: String = "",
      out: String = "",
      master: Option[String] = None,
      keyCache: Boolean = true,
      // upserts/ and deletes/ are zstd (`part-*.txt.zst`, ZstdCodec) by default; --no-compress = plain
      compress: Boolean = true
  )

  private[jsondelta] def parseArgs(a: Array[String]): Args = {
    def loop(rest: List[String], acc: Args): Args = rest match {
      case "--old" :: v :: t => loop(t, acc.copy(old = v))
      case "--new" :: v :: t => loop(t, acc.copy(next = v))
      case "--out" :: v :: t => loop(t, acc.copy(out = v))
      case "--compress" :: t => loop(t, acc.copy(compress = true))
      case "--no-compress" :: t => loop(t, acc.copy(compress = false))
      case "--no-key-cache" :: t => loop(t, acc.copy(keyCache = false))
      case "--master" :: v :: t => loop(t, acc.copy(master = Some(v)))
      case Nil => acc
      case unknown :: _ => sys.error(s"unknown/incomplete arg: $unknown")
    }
    val r = loop(a.toList, Args())
    require(
      r.old.nonEmpty && r.next.nonEmpty && r.out.nonEmpty,
      "usage: --old <dir> --new <dir> --out <dir>"
    )
    r
  }

  /** Tag of the hash definition, stored in the key cache's `_SUCCESS`: a cache written under any
    * other definition never matches, so changing [[canonical]] MUST change this.
    */
  val HashScheme = "canonical-json-v1"

  /** Numbers are read as BigDecimal / BigInteger, so canonicalisation never rounds a value. A
    * repeated field name inside one object is malformed JSON and fails the job.
    */
  private val Mapper = JsonMapper
    .builder()
    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
    .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
    .build()

  /** One parsed line: its key and its canonical JSON text. */
  final case class Parsed(ds: String, rid: String, canon: String)

  private def scalarText(n: JsonNode): String =
    if (n == null || n.isNull || n.isContainerNode) null else n.asText()

  /** Parses one record line ONCE into its top-level DATA_SOURCE / RECORD_ID (scalars; a nested
    * RECORD_ID is never the key) and its canonical text (see [[canonical]]).
    */
  private[jsondelta] def parse(line: String): Parsed = {
    val n = Mapper.readTree(line)
    require(n != null && n.isObject, s"not a JSON object: ${line.take(120)}")
    val ds = scalarText(n.get("DATA_SOURCE"))
    val rid = scalarText(n.get("RECORD_ID"))
    require(ds != null && rid != null, s"record without DATA_SOURCE/RECORD_ID: ${line.take(120)}")
    Parsed(ds, rid, canonical(n))
  }

  /** Canonical JSON: object fields sorted by name at every depth, no whitespace, array order KEPT
    * (an array may be ordered), scalars as Jackson writes them (numbers by value: `1.50` == `1.5`,
    * but an integer and a decimal stay distinct: `1` != `1.0`).
    */
  private[jsondelta] def canonical(n: JsonNode): String = {
    val w = new StringWriter()
    val g = Mapper.getFactory.createGenerator(w)
    try writeCanonical(n, g)
    finally g.close()
    w.toString
  }

  private def writeCanonical(n: JsonNode, g: JsonGenerator): Unit = n match {
    case o: ObjectNode =>
      g.writeStartObject()
      val names = new java.util.ArrayList[String]()
      o.fieldNames().forEachRemaining(k => names.add(k))
      java.util.Collections.sort(names)
      names.forEach { k =>
        g.writeFieldName(k)
        writeCanonical(o.get(k), g)
      }
      g.writeEndObject()
    case a: ArrayNode =>
      g.writeStartArray()
      a.elements().forEachRemaining(e => writeCanonical(e, g))
      g.writeEndArray()
    case v => Mapper.writeTree(g, v)
  }

  /** Key cache written by this job into each input dir: parquet (ds, rid, h, len) per line. */
  val KeysDir = "_keys"

  /** (ds, rid, line, h, len) for every line: h = xxhash64(canonical), len = length(canonical). */
  private[jsondelta] def keyedLines(lines: Dataset[String]): DataFrame = {
    val spark = lines.sparkSession
    import spark.implicits._
    lines
      .map(l => { val p = parse(l); (p.ds, p.rid, l, p.canon) })
      .toDF("ds", "rid", "line", "canon")
      .withColumn("h", xxhash64(col("canon")))
      .withColumn("len", length(col("canon")))
      .drop("canon")
  }

  /** Reads the JSONL part files of `dir`; Spark's hidden-path rule (leading `_` / `.`) under
    * `recursiveFileLookup` keeps the [[KeysDir]] cache from being read as JSONL.
    */
  private[jsondelta] def jsonlLines(spark: SparkSession, dir: String): Dataset[String] = {
    import spark.implicits._
    spark.read.option("recursiveFileLookup", "true").text(dir).as[String]
  }

  private def fsOf(spark: SparkSession, dir: String) =
    new Path(dir).getFileSystem(spark.sparkContext.hadoopConfiguration)

  /** Fingerprint of the JSONL data files of `dir`: `<HashScheme> <count> <sha256>` over the sorted
    * `relative path, size, mtime` of every file, excluding any file with a `_` / `.`-prefixed path
    * component (so `_keys`, `_SUCCESS`, `.crc` do not count). Adding, removing, resizing or
    * touching a part file changes it; writing `_keys` does not.
    */
  private[jsondelta] def fingerprint(spark: SparkSession, dir: String): String = {
    val fs = fsOf(spark, dir)
    val root = fs.makeQualified(new Path(dir)).toUri.getPath.stripSuffix("/")
    val it = fs.listFiles(new Path(dir), true)
    val entries = Iterator
      .continually(it)
      .takeWhile(_.hasNext)
      .map(_.next())
      .map(f => (f.getPath.toUri.getPath.stripPrefix(root).stripPrefix("/"), f))
      .filterNot { case (rel, _) =>
        rel.split('/').exists(c => c.startsWith("_") || c.startsWith("."))
      }
      .map { case (rel, f) => s"$rel\t${f.getLen}\t${f.getModificationTime}" }
      .toSeq
      .sorted
    val md = java.security.MessageDigest.getInstance("SHA-256")
    entries.foreach(e => md.update((e + "\n").getBytes("UTF-8")))
    s"$HashScheme ${entries.size} ${md.digest().map("%02x".format(_)).mkString}"
  }

  /** `_keys/_SUCCESS` holds the fingerprint it was written for and is written LAST, so a cache is
    * valid only if complete AND the JSONL is unchanged. (Spark's own empty `_SUCCESS` never
    * matches.)
    */
  private def cacheValid(spark: SparkSession, dir: String, fp: String): Boolean = {
    val fs = fsOf(spark, dir)
    val ok = new Path(s"$dir/$KeysDir/_SUCCESS")
    fs.exists(ok) && {
      val in = fs.open(ok)
      try new String(in.readAllBytes(), "UTF-8").trim == fp
      finally in.close()
    }
  }

  private def readKeys(spark: SparkSession, dir: String): DataFrame =
    spark.read.parquet(s"$dir/$KeysDir").select("ds", "rid", "h", "len")

  /** Writes the cache (parquet, then `_SUCCESS` = fingerprint) and returns the keys read back from
    * it. A failure (e.g. read-only input dir) warns and falls back to the in-memory keys: the cache
    * is an optimisation, but data errors still surface when the fallback is evaluated.
    */
  private def writeKeyCache(
      spark: SparkSession,
      dir: String,
      keys: DataFrame,
      fp: String
  ): DataFrame =
    try {
      val fs = fsOf(spark, dir)
      fs.delete(new Path(s"$dir/$KeysDir"), true)
      keys.write.mode("overwrite").parquet(s"$dir/$KeysDir")
      val os = fs.create(new Path(s"$dir/$KeysDir/_SUCCESS"), true)
      try os.write(fp.getBytes("UTF-8"))
      finally os.close()
      readKeys(spark, dir)
    } catch {
      case scala.util.control.NonFatal(e) =>
        System.err.println(s"WARN: could not write key cache $dir/$KeysDir: $e")
        keys
    }

  /** One input side: `keys` (ds, rid, h, len) and, when the JSONL was scanned and `keepLines`, the
    * DISK_ONLY-persisted parsed lines (ds, rid, line, h, len) so a later extraction does not
    * re-read the input.
    */
  private final case class Side(keys: DataFrame, parsed: Option[DataFrame])

  private def loadSide(
      spark: SparkSession,
      dir: String,
      cache: Boolean,
      keepLines: Boolean
  ): Side = {
    val fp = if (cache) Some(fingerprint(spark, dir)) else None
    if (fp.exists(cacheValid(spark, dir, _))) Side(readKeys(spark, dir), None)
    else {
      val scanned = keyedLines(jsonlLines(spark, dir))
      val parsed = if (keepLines) Some(scanned.persist(StorageLevel.DISK_ONLY)) else None
      val keys = parsed.getOrElse(scanned).select("ds", "rid", "h", "len")
      Side(fp.fold(keys)(writeKeyCache(spark, dir, keys, _)), parsed)
    }
  }

  /** Fails on a duplicate key; returns one cached (ds, rid, c, h, len) row per key. The caller
    * unpersists it: a leftover cache entry is matched by plan, so a later run over the same path in
    * one session would silently reuse stale keys.
    */
  private def uniqueKeys(df: DataFrame, side: String): DataFrame = {
    val g = df
      .groupBy("ds", "rid")
      .agg(count(lit(1)).as("c"), min("h").as("h"), min("len").as("len"))
      .cache()
    val dups = g.filter(col("c") > 1)
    val nd = dups.count()
    require(
      nd == 0,
      s"$side has $nd duplicate (DATA_SOURCE, RECORD_ID) keys, e.g. ${dups.limit(5).collect().mkString(", ")}"
    )
    g
  }

  def run(spark: SparkSession, a: Args): Map[String, Long] = {
    ZstdCodec.register(spark) // read + write `.zst` without native libhadoop
    // prune the full NEW lines to the changed keys before the shuffle
    spark.conf.set("spark.sql.optimizer.runtime.bloomFilter.enabled", "true")
    // Per side the keys come from `<dir>/_keys` when its fingerprint matches the JSONL listing,
    // else from ONE scan that also (re)writes the cache. NEW's scan is persisted DISK_ONLY so the
    // upsert extraction does not re-read NFS; with a valid NEW cache the lines are read once, for
    // the extraction only.
    val oldSide = loadSide(spark, a.old, a.keyCache, keepLines = false)
    val newSide = loadSide(spark, a.next, a.keyCache, keepLines = true)
    val uniq = scala.collection.mutable.ListBuffer.empty[DataFrame]
    try {
      val oldK = uniqueKeys(oldSide.keys, "old")
      uniq += oldK
      val newK = uniqueKeys(newSide.keys, "new")
      uniq += newK
      val newLines = newSide.parsed.getOrElse(keyedLines(jsonlLines(spark, a.next)))
      runDelta(spark, a, oldK, newK, newLines.select("ds", "rid", "line"))
    } finally {
      uniq.foreach(_.unpersist())
      newSide.parsed.foreach(_.unpersist())
    }
  }

  private def runDelta(
      spark: SparkSession,
      a: Args,
      oldK: DataFrame,
      newK: DataFrame,
      newLines: DataFrame
  ): Map[String, Long] = {
    val j = oldK
      .select(col("ds"), col("rid"), col("h").as("oh"), col("len").as("ol"))
      .join(
        newK.select(col("ds"), col("rid"), col("h").as("nh"), col("len").as("nl")),
        Seq("ds", "rid"),
        "full_outer"
      )
      .withColumn(
        "kind",
        when(col("oh").isNull, "add")
          .when(col("nh").isNull, "delete")
          .when(col("oh") === col("nh") && col("ol") === col("nl"), "unchanged")
          .otherwise("update")
      )
      .select("ds", "rid", "kind")
      .cache()

    val counts = j
      .groupBy("kind")
      .count()
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))
      .toMap
      .withDefaultValue(0L)

    j.filter(col("kind") === "delete")
      .select(to_json(struct(col("ds").as("DATA_SOURCE"), col("rid").as("RECORD_ID"))).as("value"))
      .write
      .mode("overwrite")
      .option("compression", ZstdCodec.writeOption(a.compress))
      .text(a.out + "/deletes")

    val changed = j.filter(col("kind").isin("add", "update")).select("ds", "rid")
    newLines
      .join(changed, Seq("ds", "rid"), "left_semi")
      .select("line")
      .write
      .mode("overwrite")
      .option("compression", ZstdCodec.writeOption(a.compress))
      .text(a.out + "/upserts")

    val summary = Map(
      "old_records" -> (counts("unchanged") + counts("update") + counts("delete")),
      "new_records" -> (counts("unchanged") + counts("update") + counts("add")),
      "adds" -> counts("add"),
      "updates" -> counts("update"),
      "unchanged" -> counts("unchanged"),
      "deletes" -> counts("delete")
    )
    val fs = new Path(a.out).getFileSystem(spark.sparkContext.hadoopConfiguration)
    val os = fs.create(new Path(a.out + "/_summary.json"), true)
    try
      os.write(
        summary.map { case (k, v) => s"\"$k\":$v" }.mkString("{", ",", "}\n").getBytes("UTF-8")
      )
    finally os.close()
    j.unpersist()
    summary
  }

  def main(argv: Array[String]): Unit = {
    val a = parseArgs(argv)
    val b = SparkSession.builder().appName("sz-json-delta")
    a.master.foreach(b.master)
    val spark = b.getOrCreate()
    try println(s"DELTA ${run(spark, a)}")
    finally spark.stop()
  }
}
