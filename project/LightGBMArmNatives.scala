// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

import sbt._
import sbt.Keys._

import java.io.{BufferedInputStream, File, FileInputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.security.MessageDigest
import java.util.Locale
import scala.collection.JavaConverters._

/**
  * Optionally packages Linux ARM64 LightGBM native libraries into the `synapseml-lightgbm` jar
  * under `com/microsoft/ml/lightgbm/linux/aarch64/`, where `NativeLoader` discovers them on
  * ARM64 hosts.
  *
  * Controlled by two environment variables:
  * - `SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR`: directory containing `lib_lightgbm.so`,
  *   `lib_lightgbm_swig.so`, and `SHA256SUMS`. When set, both binaries are verified against
  *   `SHA256SUMS` and added as `Compile` managed resources.
  * - `SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES`: when `"true"`, fails the build if the
  *   natives directory is unset or invalid (used by release publishing).
  */
object LightGBMArmNatives {
  val NativesDirEnv = "SYNAPSEML_LIGHTGBM_ARM64_NATIVES_DIR"
  val RequireNativesEnv = "SYNAPSEML_REQUIRE_LIGHTGBM_ARM64_NATIVES"

  private val ResourceSubdir = "com/microsoft/ml/lightgbm/linux/aarch64"
  private val RequiredLibraries = Seq("lib_lightgbm.so", "lib_lightgbm_swig.so")
  private val ChecksumsFileName = "SHA256SUMS"
  private val ChecksumLinePattern = """^([0-9a-fA-F]{64})[ \t]+\*?(.+)$""".r
  private val HashBufferSize = 64 * 1024

  val settings: Seq[Setting[_]] = Seq(
    Compile / resourceGenerators += Def.task {
      stageNatives(
        managedRoot = (Compile / resourceManaged).value,
        env = sys.env,
        log = streams.value.log
      )
    }.taskValue
  )

  private[this] def isRequired(env: Map[String, String]): Boolean = {
    env.get(RequireNativesEnv).map(_.trim).filter(_.nonEmpty) match {
      case None => false
      case Some(v) if v.equalsIgnoreCase("true") => true
      case Some(v) if v.equalsIgnoreCase("false") => false
      case Some(other) =>
        throw new MessageOnlyException(
          s"Invalid value '$other' for $RequireNativesEnv (expected 'true' or 'false').")
    }
  }

  def stageNatives(managedRoot: File,
                   env: Map[String, String],
                   log: Logger): Seq[File] = {
    val required = isRequired(env)
    val destDir = ResourceSubdir.split("/").foldLeft(managedRoot)(new File(_, _))
    val configuredDir = env.get(NativesDirEnv).map(_.trim).filter(_.nonEmpty)

    configuredDir match {
      case None if required =>
        throw new MessageOnlyException(
          s"$RequireNativesEnv=true requires $NativesDirEnv to point to a directory containing " +
            s"${RequiredLibraries.mkString(", ")} and $ChecksumsFileName.")
      case None =>
        // Clean any previously staged files so switching from bundled to unbundled builds stays clean.
        RequiredLibraries.map(new File(destDir, _)).filter(_.exists()).foreach(IO.delete)
        Seq.empty
      case Some(dirPath) =>
        val nativesDir = new File(dirPath).getAbsoluteFile
        if (!nativesDir.isDirectory) {
          throw new MessageOnlyException(
            s"$NativesDirEnv does not point to an existing directory: ${nativesDir.getPath}")
        }
        val checksumsFile = new File(nativesDir, ChecksumsFileName)
        if (!checksumsFile.isFile) {
          throw new MessageOnlyException(
            s"Missing $ChecksumsFileName in $NativesDirEnv directory: ${nativesDir.getPath}")
        }
        val expectedChecksums = parseChecksums(checksumsFile)
        IO.createDirectory(destDir)
        val stagedFiles = RequiredLibraries.map { libName =>
          val expectedHash = expectedChecksums.getOrElse(
            libName,
            throw new MessageOnlyException(
              s"$ChecksumsFileName in ${nativesDir.getPath} is missing an entry for $libName"))
          val srcFile = new File(nativesDir, libName)
          if (!srcFile.isFile || srcFile.length() == 0L) {
            throw new MessageOnlyException(
              s"Missing or empty LightGBM ARM64 native library: ${srcFile.getPath}")
          }
          val actualHash = sha256Hex(srcFile)
          if (actualHash != expectedHash) {
            throw new MessageOnlyException(
              s"SHA-256 mismatch for ${srcFile.getPath}: expected $expectedHash, got $actualHash")
          }
          val destFile = new File(destDir, libName)
          if (!destFile.isFile || sha256Hex(destFile) != expectedHash) {
            IO.copyFile(srcFile, destFile)
          }
          destFile
        }
        log.info(s"Bundling verified LightGBM Linux ARM64 natives from ${nativesDir.getPath} " +
          s"at $ResourceSubdir/")
        stagedFiles
    }
  }

  private[this] def parseChecksums(checksumsFile: File): Map[String, String] = {
    val lines = Files.readAllLines(checksumsFile.toPath, StandardCharsets.UTF_8).asScala
    lines.zipWithIndex.foldLeft(Map.empty[String, String]) { case (acc, (rawLine, idx)) =>
      val cleaned = (if (idx == 0) rawLine.stripPrefix("\uFEFF") else rawLine).trim
      if (cleaned.isEmpty) {
        acc
      } else {
        cleaned match {
          case ChecksumLinePattern(hash, rawName) =>
            val fileName = rawName.trim.stripPrefix("./")
            val normalizedHash = hash.toLowerCase(Locale.ROOT)
            if (acc.contains(fileName)) {
              throw new MessageOnlyException(
                s"Duplicate entry for '$fileName' in ${checksumsFile.getPath} at line ${idx + 1}")
            }
            acc + (fileName -> normalizedHash)
          case _ =>
            throw new MessageOnlyException(
              s"Malformed SHA-256 entry in ${checksumsFile.getPath} at line ${idx + 1}: '$cleaned'")
        }
      }
    }
  }

  private[this] def sha256Hex(file: File): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val buffer = new Array[Byte](HashBufferSize)
    val in = new BufferedInputStream(new FileInputStream(file), HashBufferSize)
    try {
      var read = in.read(buffer)
      while (read != -1) {
        if (read > 0) {
          digest.update(buffer, 0, read)
        }
        read = in.read(buffer)
      }
    } finally {
      in.close()
    }
    digest.digest().map(b => f"${b & 0xff}%02x").mkString
  }
}
