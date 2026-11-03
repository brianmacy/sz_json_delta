package com.senzing.jsondelta

import com.github.luben.zstd.ZstdOutputStream
import java.io.OutputStream
import java.nio.file.{Files, Path}
import java.util.zip.GZIPOutputStream
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream

/** Test-only writer of one JSONL dataset split across part files in every format a reader must
  * accept with no flags: plain, `.gz`, `.bz2`, `.zst` (each written by an independent encoder, not
  * by [[ZstdCodec]]).
  */
object MixedParts {

  /** (file-name suffix, encoder) per format; `""` = plain. */
  val Formats: Seq[(String, OutputStream => OutputStream)] = Seq(
    ("", identity),
    (".gz", new GZIPOutputStream(_)),
    (".bz2", new BZip2CompressorOutputStream(_)),
    (".zst", new ZstdOutputStream(_))
  )

  /** Splits `lines` round-robin-contiguously over one part file per format in `d`; the base name is
    * `part-0000N.txt` + the format's suffix. Returns `d`.
    */
  def write(d: Path, lines: Seq[String]): Path = {
    val per = math.max(1, math.ceil(lines.size.toDouble / Formats.size).toInt)
    Formats.zip(lines.grouped(per).toSeq).zipWithIndex.foreach { case (((suffix, enc), chunk), i) =>
      val out = enc(Files.newOutputStream(d.resolve(f"part-$i%05d.txt$suffix")))
      try out.write(chunk.mkString("", "\n", "\n").getBytes("UTF-8"))
      finally out.close()
    }
    d
  }

  def tempDir(prefix: String): Path = Files.createTempDirectory(prefix)
}
