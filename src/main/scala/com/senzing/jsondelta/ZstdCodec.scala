package com.senzing.jsondelta

import com.github.luben.zstd.{ZstdInputStream, ZstdOutputStream}
import java.io.{InputStream, OutputStream}
import org.apache.hadoop.conf.{Configurable, Configuration}
import org.apache.hadoop.io.compress.{
  CompressionCodec,
  CompressionCodecFactory,
  CompressionInputStream,
  CompressionOutputStream,
  Compressor,
  Decompressor
}
import org.apache.spark.sql.SparkSession

/** Pure-JVM zstd Hadoop codec on zstd-jni (already bundled with Spark), because Hadoop's own
  * `ZStandardCodec` needs native libhadoop, which the Spark image lacks (`CODEC_NOT_AVAILABLE` on
  * write, failure on read). Frames are standard zstd: `zstd -d` reads what this writes and this
  * reads what `zstd` writes (concatenated frames included).
  *
  * Registered for Hadoop's ServiceLoader discovery by `META-INF/services/
  * org.apache.hadoop.io.compress.CompressionCodec` (src/main/resources, kept in the assembly), so a
  * bare `spark-shell --jars <assembly>` reads `.zst` with no `--conf`; see [[ZstdCodec.register]]
  * for when that is not enough.
  *
  * Not splittable (one task per file). Compression level comes from the Hadoop conf key
  * [[ZstdCodec.LevelKey]] (default [[ZstdCodec.DefaultLevel]]).
  */
class ZstdCodec extends CompressionCodec with Configurable {
  private var conf: Configuration = new Configuration(false)

  override def setConf(c: Configuration): Unit = conf = c
  override def getConf: Configuration = conf

  private def level: Int = conf.getInt(ZstdCodec.LevelKey, ZstdCodec.DefaultLevel)

  override def getDefaultExtension: String = ZstdCodec.Extension

  override def createOutputStream(out: OutputStream): CompressionOutputStream =
    new ZstdCodec.Out(out, level)
  override def createOutputStream(out: OutputStream, c: Compressor): CompressionOutputStream =
    createOutputStream(out)
  override def createInputStream(in: InputStream): CompressionInputStream =
    new ZstdCodec.In(in)
  override def createInputStream(in: InputStream, d: Decompressor): CompressionInputStream =
    createInputStream(in)

  // No pooled native (de)compressor objects: streams own their zstd-jni state.
  override def getCompressorType: Class[_ <: Compressor] = null
  override def createCompressor(): Compressor = null
  override def getDecompressorType: Class[_ <: Decompressor] = null
  override def createDecompressor(): Decompressor = null
}

object ZstdCodec {

  /** Hadoop conf key: zstd compression level (1..22). */
  val LevelKey = "senzing.zstd.level"
  val DefaultLevel = 9
  val Extension = ".zst"

  /** Class name for the text writer's `compression` option and `io.compression.codecs`. */
  val ClassName: String = classOf[ZstdCodec].getName

  private val Builtin = "org.apache.hadoop.io.compress.ZStandardCodec"

  /** `io.compression.codecs` value for `spark.hadoop.io.compression.codecs`: our codec, then
    * Hadoop's stock text codecs. Only needed when the ServiceLoader entry cannot win (see
    * [[register]]). It deliberately omits the built-in `ZStandardCodec`, which would also claim
    * `.zst`.
    */
  val CodecsConfValue: String = Seq(
    ClassName,
    "org.apache.hadoop.io.compress.DefaultCodec",
    "org.apache.hadoop.io.compress.GzipCodec",
    "org.apache.hadoop.io.compress.BZip2Codec"
  ).mkString(",")

  /** Makes this codec the one Hadoop picks for `.zst` on read: keeps every codec already configured
    * (Hadoop's ServiceLoader set when none is: Gzip, BZip2, Default, Deflate, ...), drops the
    * native-only built-in `ZStandardCodec`, adds ours. Idempotent; plain, `.gz` and `.bz2` stay
    * readable. Hadoop's factory maps each extension in list order with the LAST codec winning, and
    * ServiceLoader entries come before `io.compression.codecs` entries, so a codec named here beats
    * any service entry (this is what makes it robust where the bare service entry is not, e.g.
    * `--driver-class-path` putting the jar ahead of Hadoop's).
    */
  def register(conf: Configuration): Unit = {
    val others = CompressionCodecFactory
      .getCodecClasses(conf)
      .toArray
      .map(_.asInstanceOf[Class[_]].getName)
      .filterNot(n => n == Builtin || n == ClassName)
    conf.set("io.compression.codecs", (ClassName +: others).mkString(","))
  }

  def register(spark: SparkSession): Unit = register(spark.sparkContext.hadoopConfiguration)

  /** The text writer's `compression` option value: this codec, or "none". */
  def writeOption(compress: Boolean): String = if (compress) ClassName else "none"

  /** The ZstdOutputStream writes into a close-shielded view of `out`, so `finish()` can end the
    * frame without closing the stream the Hadoop committer still owns.
    */
  private final class Shield(out: OutputStream) extends OutputStream {
    override def write(b: Int): Unit = out.write(b)
    override def write(b: Array[Byte], off: Int, len: Int): Unit = out.write(b, off, len)
    override def flush(): Unit = out.flush()
    override def close(): Unit = out.flush()
  }

  private final class Out(raw: OutputStream, level: Int) extends CompressionOutputStream(raw) {
    private var z = open()
    private var finished = false

    private def open() = new ZstdOutputStream(new Shield(raw)).setLevel(level)

    override def write(b: Int): Unit = z.write(b)
    override def write(b: Array[Byte], off: Int, len: Int): Unit = z.write(b, off, len)
    override def flush(): Unit = z.flush()
    override def finish(): Unit =
      if (!finished) {
        z.close() // ends the zstd frame; the Shield leaves `raw` open
        finished = true
      }
    override def resetState(): Unit = { // start a new frame (frames concatenate)
      finish()
      z = open()
      finished = false
    }
    override def close(): Unit =
      try finish()
      finally raw.close()
  }

  private final class In(raw: InputStream) extends CompressionInputStream(raw) {
    private val z = new ZstdInputStream(raw)
    override def read(): Int = z.read()
    override def read(b: Array[Byte], off: Int, len: Int): Int = z.read(b, off, len)
    override def resetState(): Unit = () // no cross-frame state
    override def close(): Unit = z.close()
  }
}
