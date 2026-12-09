
import java.io.File
import java.lang.ProcessBuilder.Redirect

object BuildUtils {
  def join(root: File, folders: String*): File = {
    folders.foldLeft(root) { case (f, s) => new File(f, s) }
  }

  def join(folders: String*): File = {
    join(new File(folders.head), folders.tail *)
  }

  def isWindows: Boolean = {
    sys.props("os.name").toLowerCase.contains("windows")
  }

  def osPrefix: Seq[String] = {
    if (isWindows) {
      Seq("cmd", "/C")
    } else {
      Seq()
    }
  }

  def pythonizedVersion(version: String): String = {
    // PEP 440 normalizes versions to lowercase, so wheel filenames use lowercase.
    // We must match that normalization here to correctly reference generated wheels.
    version match {
      case s if s.contains("-") =>
        val Array(base, suffix @ _*) = s.split("-", 2)
        // Use a PEP 440 local version to preserve the spark suffix (e.g., 1.1.0+spark4.0)
        (base + "+" + suffix.mkString.replace("-", ".")).toLowerCase
      case s => s.toLowerCase
    }
  }


  def runCmd(cmd: Seq[String],
             wd: File = new File("."),
             envVars: Map[String, String] = Map(),
             retries: Int = 0): Unit = {

    def executeAttempt(remainingRetries: Int): Unit = {
      val pb = new ProcessBuilder()
        .directory(wd)
        .command(cmd *)
        .redirectError(Redirect.INHERIT)
        .redirectOutput(Redirect.INHERIT)
      val env = pb.environment()
      envVars.foreach(p => env.put(p._1, p._2))

      try {
        val result = pb.start().waitFor()
        if (result != 0) {
          throw new Exception(s"Execution resulted in non-zero exit code: $result")
        }
      } catch {
        case e: Exception if remainingRetries > 0 =>
          println(s"Warning: Retrying due to error - ${e.getMessage}")
          executeAttempt(remainingRetries - 1)
      }
    }

    executeAttempt(retries)
  }

  def runCmdStr(cmd: String): Unit = runCmd(cmd.split(" "), new File("."), Map())

  def condaEnvName: String = "synapseml"

  def activateCondaEnv: Seq[String] = {
    if (sys.props("os.name").toLowerCase.contains("windows")) {
      osPrefix ++ Seq("activate", condaEnvName, "&&")
    } else if (sys.env.get("CONDA_DEFAULT_ENV").contains(condaEnvName)) {
      // Avoid nesting `conda run` inside an already activated environment.
      Seq()
    } else {
      Seq("conda", "run", "-n", condaEnvName, "--no-capture-output")
      //TODO figure out why this doesn't work
      //Seq("/bin/bash", "-l", "-c", "source activate " + condaEnvName, "&&")
    }
  }

  def packagePythonWheelCmd(packageDir: String,
                            workDir: File = new File(".")): Unit = {
    runCmd(
      activateCondaEnv ++
        Seq(s"python", "setup.py", "bdist_wheel", "--universal", "-d", packageDir),
      workDir)
  }


  def uploadToBlob(source: String,
                   dest: String,
                   container: String,
                   accountName: String = "mmlspark"): Unit = {
    val overwrite = ReleaseVersion.mayOverwrite(container, dest)
    if (!overwrite) {
      refuseExistingReleaseBlob(dest + "/", container, accountName, batch = true)
    }
    val command = Seq("az", "storage", "blob", "upload-batch",
      "--source", source,
      "--destination", container,
      "--destination-path", dest,
      "--account-name", accountName,
      "--overwrite", overwrite.toString,
      "--auth-mode", "login"
    )

    runCmd(osPrefix ++ command, retries = if (overwrite) 2 else 0)

  }

  def downloadFromBlob(source: String,
                       dest: String,
                       container: String,
                       accountName: String = "mmlspark"): Unit = {
    val command = Seq("az", "storage", "blob", "download-batch",
      "--destination", dest,
      "--pattern", source,
      "--source", container,
      "--account-name", accountName,
      "--auth-mode", "login"
    )
    runCmd(osPrefix ++ command, retries=2)
  }

  def singleUploadToBlob(source: String,
                         dest: String,
                         container: String,
                         accountName: String = "mmlspark",
                         extraArgs: Seq[String] = Seq()): Unit = {
    val overwrite = ReleaseVersion.mayOverwrite(container, dest)
    if (!overwrite) {
      refuseExistingReleaseBlob(dest, container, accountName, batch = false)
    }
    val command = Seq("az", "storage", "blob", "upload",
      "--file", source,
      "--container-name", container,
      "--name", dest,
      "--account-name", accountName,
      "--overwrite", overwrite.toString,
      "--auth-mode", "login"
    ) ++ extraArgs
    runCmd(osPrefix ++ command, retries = if (overwrite) 2 else 0)
  }

  private def refuseExistingReleaseBlob(destination: String,
                                       container: String,
                                       accountName: String,
                                       batch: Boolean): Unit = {
    import scala.sys.process.{Process, ProcessLogger}
    val operation = if (batch) {
      Seq("list", "--prefix", destination, "--num-results", "1", "--query", "length(@)")
    } else {
      Seq("exists", "--name", destination, "--query", "exists")
    }
    val command = osPrefix ++ Seq("az", "storage", "blob") ++ operation ++ Seq(
      "--container-name", container, "--account-name", accountName,
      "--auth-mode", "login", "--output", "tsv")
    val output = new StringBuilder
    val failure = s"Release destination $container/$destination could not be verified empty"
    val exitCode = try {
      Process(command).!(ProcessLogger(
        line => output.append(line).append("\n"),
        line => Console.err.println(line)))
    } catch {
      case error: java.io.IOException => throw new IllegalStateException(failure, error)
    }
    require(exitCode == 0, s"$failure: Azure CLI failed with exit code $exitCode")
    val result = output.toString.trim
    val absent = if (batch) result == "0" else result.equalsIgnoreCase("false")
    require(absent, s"Release destination $container/$destination already exists or could not be verified empty")
  }


  def allFiles(dir: File, pred: File => Boolean = null): Array[File] = {
    def loop(dir: File): Array[File] = {
      val (dirs, files) = dir.listFiles.sorted.partition(_.isDirectory)
      (if (pred == null) files else files.filter(pred)) ++ dirs.flatMap(loop)
    }

    loop(dir)
  }

  // Perhaps this should move into a more specific place, not a generic file utils thing
  def zipFolder(dir: File, out: File): Unit = {
    import java.io.{BufferedInputStream, FileInputStream, FileOutputStream}
    import java.util.zip.{ZipEntry, ZipOutputStream}
    val bufferSize = 2 * 1024
    val data = new Array[Byte](bufferSize)
    val zip = new ZipOutputStream(new FileOutputStream(out))
    val prefixLen = dir.getParentFile.toString.length + 1
    allFiles(dir).foreach { file =>
      zip.putNextEntry(new ZipEntry(file.toString.substring(prefixLen).replace(java.io.File.separator, "/")))
      val in = new BufferedInputStream(new FileInputStream(file), bufferSize)
      var b = 0
      while (b >= 0) {
        zip.write(data, 0, b);
        b = in.read(data, 0, bufferSize)
      }
      in.close()
      zip.closeEntry()
    }
    zip.close()
  }

}
