package com.senzing.jsondelta

import java.nio.file.{Files, Path}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import scala.jdk.CollectionConverters._

/** Real spark-local delta over JSONL dirs: add / update / unchanged / delete, and duplicate keys
  * fail. No mocks.
  */
class SzJsonDeltaIT extends AnyFunSuite with BeforeAndAfterAll {

  private var spark: SparkSession = _

  override def beforeAll(): Unit =
    spark = SparkSession
      .builder()
      .master("local[2]")
      .appName("senzing-delta-it")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

  override def afterAll(): Unit = if (spark != null) spark.stop()

  private def rec(id: String, name: String, ds: String = "TEST") =
    s"""{"RECORD_ID":"$id","RECORD_LIST":[{"id":"x"}],"DATA_SOURCE":"$ds","FEATURES":[{"NAME_FULL":"$name"}]}"""

  private def dir(lines: Seq[String]): String = {
    val d = Files.createTempDirectory("delta-in")
    Files.write(d.resolve("part-00000.txt"), lines.asJava)
    d.toString
  }

  /** Lines of one part file; `.zst` is decoded by ZstdCodec itself (not by Spark). */
  private def partLines(p: Path): Seq[String] =
    if (p.getFileName.toString.endsWith(".zst")) {
      val in = new ZstdCodec().createInputStream(Files.newInputStream(p))
      try new String(in.readAllBytes(), "UTF-8").linesIterator.toSeq
      finally in.close()
    } else Files.readAllLines(p).asScala.toSeq

  private def readDir(d: String): Set[String] =
    Files
      .list(Path.of(d))
      .iterator()
      .asScala
      .filter(_.getFileName.toString.startsWith("part-"))
      .flatMap(partLines)
      .toSet

  private def key(line: String): (String, String) = {
    val p = SzJsonDelta.parse(line)
    (p.ds, p.rid)
  }

  test("parse reads top-level keys only, never a nested RECORD_ID") {
    assert(key(rec("a", "N")) == ("TEST", "a"))
    assert(
      key("""{"FEATURES":[{"RECORD_ID":"inner"}],"DATA_SOURCE":"X","RECORD_ID":"outer"}""") ==
        ("X", "outer")
    )
    assert(key("""{"DATA_SOURCE":"X","RECORD_ID":42}""") == ("X", "42"))
  }

  test("parse rejects a missing / non-scalar key, a non-object, and a repeated field") {
    Seq(
      """{"DATA_SOURCE":"X"}""",
      """{"DATA_SOURCE":"X","RECORD_ID":null}""",
      """{"DATA_SOURCE":"X","RECORD_ID":["a"]}""",
      """["DATA_SOURCE","RECORD_ID"]""",
      """{"DATA_SOURCE":"X","RECORD_ID":"a","NAME_FULL":"A","NAME_FULL":"B"}"""
    ).foreach(l => assert(scala.util.Try(SzJsonDelta.parse(l)).isFailure, l))
  }

  private def canon(line: String) = SzJsonDelta.parse(line).canon

  test("canonical form: key order and whitespace ignored, array order and values kept") {
    val a = """{"RECORD_ID":"1","DATA_SOURCE":"X","F":[{"B":"2","A":"1"},{"C":"3"}],"N":10}"""
    val b =
      """ { "DATA_SOURCE" : "X", "N":10 ,"F":[ {"A":"1","B":"2"}, {"C":"3"} ], "RECORD_ID":"1" } """
    assert(canon(a) == canon(b))
    assert(
      canon(a) == """{"DATA_SOURCE":"X","F":[{"A":"1","B":"2"},{"C":"3"}],"N":10,"RECORD_ID":"1"}"""
    )
    // reordered array, changed value, added field: all differ
    assert(
      canon(a) != canon(
        a.replace("""[{"B":"2","A":"1"},{"C":"3"}]""", """[{"C":"3"},{"B":"2","A":"1"}]""")
      )
    )
    assert(canon(a) != canon(a.replace(""""C":"3"""", """"C":"4"""")))
    assert(canon(a) != canon(a.replace(""""N":10""", """"N":10,"M":null""")))
    // numbers by value without rounding
    assert(
      canon("""{"DATA_SOURCE":"X","RECORD_ID":"1","V":1.50}""") ==
        canon("""{"DATA_SOURCE":"X","RECORD_ID":"1","V":1.5}""")
    )
    val big = """{"DATA_SOURCE":"X","RECORD_ID":"1","V":123456789012345678901234567890.123456789}"""
    assert(canon(big).contains("123456789012345678901234567890.123456789"))
    assert(canon(big) != canon(big.replace(".123456789}", ".123456788}")))
  }

  test(
    "a reformatted record (key order + whitespace) is unchanged; an array reorder is an update"
  ) {
    val old = dir(
      Seq(
        """{"DATA_SOURCE":"X","RECORD_ID":"fmt","F":[{"A":"1"},{"B":"2"}]}""",
        """{"DATA_SOURCE":"X","RECORD_ID":"ord","F":[{"A":"1"},{"B":"2"}]}"""
      )
    )
    val nw = dir(
      Seq(
        """{ "F" : [ {"A":"1"}, {"B":"2"} ], "RECORD_ID":"fmt", "DATA_SOURCE":"X" }""",
        """{"DATA_SOURCE":"X","RECORD_ID":"ord","F":[{"B":"2"},{"A":"1"}]}"""
      )
    )
    val out = Files.createTempDirectory("delta-out").resolve("o").toString
    val s = SzJsonDelta.run(spark, SzJsonDelta.Args(old, nw, out))
    assert(s("unchanged") == 1 && s("updates") == 1 && s("adds") == 0 && s("deletes") == 0)
    assert(
      readDir(out + "/upserts") ==
        Set("""{"DATA_SOURCE":"X","RECORD_ID":"ord","F":[{"B":"2"},{"A":"1"}]}""")
    )
  }

  test("a key cache written under another hash scheme is not reused") {
    val old = dir(Seq(rec("a", "A")))
    val nw = dir(Seq(rec("a", "A2")))
    runDelta(old, nw)
    val ok = success(old)
    val fp = Files.readString(ok)
    assert(fp.startsWith(SzJsonDelta.HashScheme + " "))
    Files.writeString(ok, fp.replace(SzJsonDelta.HashScheme, "raw-line-v0"))
    // the local FS checksum sidecar would now reject the edited file; drop it like a foreign writer
    Files.deleteIfExists(ok.resolveSibling("._SUCCESS.crc"))
    runDelta(old, nw)
    assert(Files.readString(ok) == fp, "foreign-scheme cache was reused instead of rebuilt")
  }

  test("add, update, unchanged and delete are classified and written") {
    val old =
      dir(Seq(rec("same", "A"), rec("chg", "B"), rec("gone", "C"), rec("same", "A", ds = "OTHER")))
    val nw =
      dir(Seq(rec("same", "A"), rec("chg", "B2"), rec("new", "D"), rec("same", "A", ds = "OTHER")))
    val out = Files.createTempDirectory("delta-out").resolve("o").toString
    val s = SzJsonDelta.run(spark, SzJsonDelta.Args(old, nw, out))
    assert(
      s == Map(
        "old_records" -> 4L,
        "new_records" -> 4L,
        "adds" -> 1L,
        "updates" -> 1L,
        "unchanged" -> 2L,
        "deletes" -> 1L
      )
    )
    assert(readDir(out + "/upserts") == Set(rec("chg", "B2"), rec("new", "D")))
    assert(readDir(out + "/deletes") == Set("""{"DATA_SOURCE":"TEST","RECORD_ID":"gone"}"""))
    assert(Files.readString(Path.of(out, "_summary.json")).contains("\"deletes\":1"))
  }

  test("identical inputs produce an empty delta") {
    val lines = Seq(rec("a", "A"), rec("b", "B"))
    val out = Files.createTempDirectory("delta-out").resolve("o").toString
    val s = SzJsonDelta.run(spark, SzJsonDelta.Args(dir(lines), dir(lines), out))
    assert(s("adds") == 0 && s("updates") == 0 && s("deletes") == 0 && s("unchanged") == 2)
    assert(readDir(out + "/upserts").isEmpty && readDir(out + "/deletes").isEmpty)
  }

  test("a duplicate key fails the job") {
    val out = Files.createTempDirectory("delta-out").resolve("o").toString
    val e = intercept[IllegalArgumentException](
      SzJsonDelta.run(
        spark,
        SzJsonDelta.Args(dir(Seq(rec("a", "A"), rec("a", "A2"))), dir(Seq(rec("a", "A"))), out)
      )
    )
    assert(e.getMessage.contains("old has 1 duplicate"))
  }

  // ---- `_keys` cache (created and reused by SzJsonDelta itself) ----

  private def sortedLines(d: String): Seq[String] =
    Files
      .walk(Path.of(d))
      .iterator()
      .asScala
      .filter(p => p.getFileName.toString.startsWith("part-") && Files.isRegularFile(p))
      .flatMap(partLines)
      .toSeq
      .sorted

  private def runDelta(
      old: String,
      nw: String,
      keyCache: Boolean = true
  ): (Seq[String], Seq[String], String) = {
    val out = Files.createTempDirectory("delta-out").resolve("o").toString
    SzJsonDelta.run(spark, SzJsonDelta.Args(old, nw, out, keyCache = keyCache))
    (
      sortedLines(out + "/deletes"),
      sortedLines(out + "/upserts"),
      Files.readString(Path.of(out, "_summary.json"))
    )
  }

  // 300 records: every 5th changes, every 7th is deleted, plus 40 adds; two data sources
  private val bigOld =
    (0 until 300).map(i => rec(s"r$i", s"name$i", if (i % 2 == 0) "TEST" else "OTHER"))
  private val bigNew =
    (0 until 300).filterNot(_ % 7 == 3).map { i =>
      rec(
        s"r$i",
        if (i % 5 == 0) s"changed$i" else s"name$i",
        if (i % 2 == 0) "TEST" else "OTHER"
      )
    } ++ (0 until 40).map(i => rec(s"add$i", s"added$i"))

  private def success(d: String): Path = Path.of(d, "_keys", "_SUCCESS")

  private def cacheFingerprint(d: String): String = Files.readString(success(d)).trim

  /** Replaces the hash of record `rid` in `d`'s cached keys with a bogus value, leaving the
    * `_SUCCESS` (fingerprint) untouched, so the cache now disagrees with the JSONL.
    */
  private def doctorCachedHash(d: String, rid: String): Unit = {
    import org.apache.spark.sql.functions.{col, lit, when}
    val doctored = spark.read
      .parquet(s"$d/_keys")
      .withColumn("h", when(col("rid") === rid, lit(1L)).otherwise(col("h")))
    val tmp = Files.createTempDirectory("doctored").resolve("k").toString
    doctored.write.parquet(tmp)
    val keys = Path.of(d, "_keys")
    Files
      .list(keys)
      .iterator()
      .asScala
      .filter(p => Files.isRegularFile(p) && !p.getFileName.toString.startsWith("_"))
      .foreach(Files.delete)
    Files.list(Path.of(tmp)).iterator().asScala.filter(Files.isRegularFile(_)).foreach { p =>
      if (!p.getFileName.toString.startsWith("_") && !p.getFileName.toString.startsWith("."))
        Files.copy(p, keys.resolve(p.getFileName.toString))
    }
  }

  /** Rewrites a part file and moves its mtime forward so the change is visible regardless of
    * filesystem timestamp granularity.
    */
  private def rewritePart(d: String, name: String, lines: Seq[String]): Unit = {
    val f = Path.of(d, name)
    val before = Files.getLastModifiedTime(f)
    Files.write(f, lines.asJava)
    Files.setLastModifiedTime(
      f,
      java.nio.file.attribute.FileTime.fromMillis(before.toMillis + 10000L)
    )
  }

  test("first run creates _keys on both sides; _keys is not read as JSONL") {
    val old = dir(bigOld)
    val nw = dir(bigNew)
    assert(!Files.exists(Path.of(old, "_keys")) && !Files.exists(Path.of(nw, "_keys")))
    val fpOld = SzJsonDelta.fingerprint(spark, old)
    runDelta(old, nw)
    for ((d, n) <- Seq(old -> bigOld.size, nw -> bigNew.size)) {
      assert(Files.exists(success(d)), s"$d/_keys/_SUCCESS missing")
      assert(spark.read.parquet(s"$d/_keys").count() == n.toLong)
      assert(cacheFingerprint(d) == SzJsonDelta.fingerprint(spark, d))
      assert(SzJsonDelta.jsonlLines(spark, d).count() == n.toLong, "_keys read as JSONL")
    }
    assert(SzJsonDelta.fingerprint(spark, old) == fpOld, "writing _keys altered the fingerprint")
  }

  test("a second run reuses _keys (a doctored cached hash flips a record)") {
    val old = dir(Seq(rec("a", "A"), rec("b", "B")))
    val nw = dir(Seq(rec("a", "A"), rec("b", "B")))
    val first = runDelta(old, nw)
    assert(first._2.isEmpty && first._1.isEmpty)
    doctorCachedHash(old, "b")
    val (_, upserts, summary) = runDelta(old, nw)
    assert(summary.contains("\"updates\":1"), s"cache not reused: $summary")
    assert(upserts == Seq(rec("b", "B")))
  }

  test("adding or modifying a JSONL part file invalidates the cache; result equals a fresh scan") {
    val old = dir(bigOld)
    val nw = dir(bigNew)
    runDelta(old, nw)
    val fp0 = cacheFingerprint(nw)
    // poison the cache so a wrongly-trusted cache would be visible
    doctorCachedHash(nw, "r1")
    // 1) add a part file to NEW
    val extra = Seq(rec("extra1", "E1"), rec("extra2", "E2"))
    Files.write(Path.of(nw, "part-00001.txt"), extra.asJava)
    val afterAdd = runDelta(old, nw)
    assert(cacheFingerprint(nw) != fp0, "cache fingerprint not refreshed after adding a part")
    assert(afterAdd == runDelta(dir(bigOld), dir(bigNew ++ extra), keyCache = false))
    assert(afterAdd._2.contains(rec("extra1", "E1")))
    // 2) modify an existing part file of OLD (poisoned cache first)
    doctorCachedHash(old, "r4")
    val fpOld = cacheFingerprint(old)
    val oldChanged = bigOld.map(l => if (l.contains("\"r4\"")) rec("r4", "name4-edited") else l)
    rewritePart(old, "part-00000.txt", oldChanged)
    val afterModify = runDelta(old, nw)
    assert(cacheFingerprint(old) != fpOld, "cache fingerprint not refreshed after modifying a part")
    assert(afterModify == runDelta(dir(oldChanged), dir(bigNew ++ extra), keyCache = false))
  }

  test("results are identical with a cold cache, a warm cache, and --no-key-cache") {
    val old = dir(bigOld)
    val nw = dir(bigNew)
    val noCache = runDelta(old, nw, keyCache = false)
    assert(!Files.exists(Path.of(old, "_keys")) && !Files.exists(Path.of(nw, "_keys")))
    assert(noCache._1.nonEmpty && noCache._2.nonEmpty, "fixture must exercise deletes and upserts")
    val cold = runDelta(old, nw)
    assert(Files.exists(success(old)) && Files.exists(success(nw)))
    val warm = runDelta(old, nw)
    assert(cold == noCache && warm == noCache, "cached results differ from the no-cache result")
    // one warm side, one cold side
    Files
      .walk(Path.of(old, "_keys"))
      .sorted(java.util.Comparator.reverseOrder())
      .forEach(Files.delete(_))
    assert(runDelta(old, nw) == noCache)
  }

  test("a duplicate key still fails with a valid cache present") {
    val old = dir(Seq(rec("a", "A"), rec("a", "A2")))
    val nw = dir(Seq(rec("a", "A")))
    intercept[IllegalArgumentException](runDelta(old, nw))
    val e = intercept[IllegalArgumentException](runDelta(old, nw))
    assert(e.getMessage.contains("old has 1 duplicate"))
  }

  test("a _keys without a matching _SUCCESS is ignored and rebuilt") {
    val old = dir(bigOld)
    val nw = dir(bigNew)
    val base = runDelta(old, nw, keyCache = false)
    runDelta(old, nw)
    doctorCachedHash(old, "r0")
    Files.delete(success(old))
    assert(runDelta(old, nw) == base)
    assert(cacheFingerprint(old) == SzJsonDelta.fingerprint(spark, old))
  }

  test("fingerprint ignores _ and . paths and tracks data files") {
    val d = dir(bigOld)
    val fp = SzJsonDelta.fingerprint(spark, d)
    Files.write(Path.of(d, "_SUCCESS"), Seq("").asJava)
    Files.write(Path.of(d, ".hidden"), Seq("x").asJava)
    Files.createDirectories(Path.of(d, "_keys"))
    Files.write(Path.of(d, "_keys", "part-x.parquet"), Seq("x").asJava)
    assert(SzJsonDelta.fingerprint(spark, d) == fp)
    Files.createDirectories(Path.of(d, "sub"))
    Files.write(Path.of(d, "sub", "part-00001.txt"), Seq(rec("n", "N")).asJava)
    assert(SzJsonDelta.fingerprint(spark, d) != fp)
  }

  private def partNames(d: String): Seq[String] =
    Files
      .list(Path.of(d))
      .iterator()
      .asScala
      .map(_.getFileName.toString)
      .filter(_.startsWith("part-"))
      .toSeq

  /** A copy of `lines` as a `.zst` part file (written by ZstdCodec) in a fresh dir. */
  private def zstDir(lines: Seq[String]): String = {
    val d = Files.createTempDirectory("delta-in-zst")
    val os =
      new ZstdCodec().createOutputStream(Files.newOutputStream(d.resolve("part-00000.txt.zst")))
    try os.write(lines.mkString("", "\n", "\n").getBytes("UTF-8"))
    finally os.close()
    d.toString
  }

  test("compressed vs uncompressed inputs give identical deltas; outputs are .zst by default") {
    val plain = runDelta(dir(bigOld), dir(bigNew))
    val zst = runDelta(zstDir(bigOld), zstDir(bigNew))
    val mixed = runDelta(zstDir(bigOld), dir(bigNew))
    assert(plain._1.nonEmpty && plain._2.nonEmpty)
    assert(zst == plain, "zst inputs must give the same deletes/upserts/summary")
    assert(mixed == plain, "mixed zst/plain inputs must give the same deletes/upserts/summary")

    val out = Files.createTempDirectory("delta-out").resolve("o").toString
    SzJsonDelta.run(spark, SzJsonDelta.Args(zstDir(bigOld), zstDir(bigNew), out))
    assert(partNames(out + "/upserts").forall(_.endsWith(".txt.zst")), partNames(out + "/upserts"))
    assert(partNames(out + "/deletes").forall(_.endsWith(".txt.zst")), partNames(out + "/deletes"))
    assert(sortedLines(out + "/upserts") == plain._2)
  }

  test("--no-compress writes plain part files with identical content; flag is parsed") {
    assert(
      !SzJsonDelta
        .parseArgs(Array("--old", "a", "--new", "b", "--out", "c", "--no-compress"))
        .compress
    )
    assert(SzJsonDelta.parseArgs(Array("--old", "a", "--new", "b", "--out", "c")).compress)
    val out = Files.createTempDirectory("delta-out").resolve("o").toString
    SzJsonDelta.run(spark, SzJsonDelta.Args(dir(bigOld), dir(bigNew), out, compress = false))
    assert(partNames(out + "/upserts").forall(_.endsWith(".txt")), partNames(out + "/upserts"))
    assert(partNames(out + "/deletes").forall(_.endsWith(".txt")), partNames(out + "/deletes"))
    val (dels, ups, _) = runDelta(dir(bigOld), dir(bigNew))
    assert(sortedLines(out + "/deletes") == dels && sortedLines(out + "/upserts") == ups)
  }

  test("_keys cache works over .zst inputs: built, reused, invalidated by a changed .zst part") {
    val old = zstDir(bigOld)
    val nw = zstDir(bigNew)
    val cold = runDelta(old, nw)
    assert(
      Files.exists(Path.of(old, "_keys", "_SUCCESS")) && Files.exists(
        Path.of(nw, "_keys", "_SUCCESS")
      )
    )
    val warm = runDelta(old, nw)
    assert(warm == cold, "warm cache over .zst must equal the cold scan")
    // replace NEW's part with different content: fingerprint changes, result must follow the new data
    val changed = bigNew.drop(1)
    val os =
      new ZstdCodec().createOutputStream(Files.newOutputStream(Path.of(nw, "part-00000.txt.zst")))
    try os.write(changed.mkString("", "\n", "\n").getBytes("UTF-8"))
    finally os.close()
    val after = runDelta(old, nw)
    assert(after == runDelta(old, nw, keyCache = false), "rebuilt cache must equal a fresh scan")
    assert(after != cold, "dropping a NEW record must change the delta")
  }

  test(
    "OLD and NEW dirs mixing plain/.gz/.bz2/.zst parts give the all-plain delta; _keys covers all"
  ) {
    val plain = runDelta(dir(bigOld), dir(bigNew))
    assert(plain._1.nonEmpty && plain._2.nonEmpty)
    val old = MixedParts.write(MixedParts.tempDir("delta-mixed-old"), bigOld).toString
    val nw = MixedParts.write(MixedParts.tempDir("delta-mixed-new"), bigNew).toString
    assert(
      partNames(nw).toSet == Set(
        "part-00000.txt",
        "part-00001.txt.gz",
        "part-00002.txt.bz2",
        "part-00003.txt.zst"
      ),
      partNames(nw)
    )
    // cold: scans all four formats and builds `_keys` on both sides
    val cold = runDelta(old, nw)
    assert(cold == plain, "mixed-format inputs must give the same deletes/upserts/summary")
    assert(
      SzJsonDelta.fingerprint(spark, nw).startsWith(SzJsonDelta.HashScheme + " 4 "),
      "fingerprint covers all 4 parts"
    )
    assert(
      Files.exists(Path.of(old, "_keys", "_SUCCESS")) && Files.exists(
        Path.of(nw, "_keys", "_SUCCESS")
      )
    )
    // warm: answered from `_keys`
    assert(runDelta(old, nw) == plain, "warm cache over mixed formats must equal the plain delta")
    // cache off: a fresh scan of the mixed dirs
    assert(runDelta(old, nw, keyCache = false) == plain)
  }

  test("--no-key-cache is parsed") {
    val a = SzJsonDelta.parseArgs(
      Array("--old", "o", "--new", "n", "--out", "x", "--no-key-cache")
    )
    assert(!a.keyCache)
    assert(SzJsonDelta.parseArgs(Array("--old", "o", "--new", "n", "--out", "x")).keyCache)
  }
}
