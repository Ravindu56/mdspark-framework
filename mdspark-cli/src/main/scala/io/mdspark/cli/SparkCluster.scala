package io.mdspark.cli

import java.io.File
import java.lang.management.ManagementFactory
import java.net.{DatagramSocket, InetAddress, InetSocketAddress, ServerSocket, Socket}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.jdk.CollectionConverters._
import scala.jdk.StreamConverters._
import scala.util.Try

import org.apache.spark.scheduler.{SparkListener, SparkListenerExecutorRemoved}
import org.apache.spark.{SparkConf, SparkContext}

import io.mdspark.api.Transport

/** Ordinary Spark on the ranks of a job, as a baseline: one Spark driver in the coordinator's
  * process, and one executor on each of the other ranks (ADR 0007).
  *
  * It is Spark's standalone cluster manager, with a master on rank 0 and a worker on each other
  * rank. Every worker starts one executor.
  */
object SparkCluster {
  private val StartSeconds = 120L

  /** Rank 0: starts the master, and passes `body` a function that connects to the cluster once all
    * executors are there. Collective with `host`.
    *
    * @param peer
    *   an address of another rank, to find the network that the ranks share
    */
  def drive[A](transport: Transport, peer: Option[String])(body: (() => SparkContext) => A): A = {
    val address = peer.fold(InetAddress.getLoopbackAddress)(localAddressTowards)
    val ip = address.getHostAddress
    val executors = transport.size - 1
    val work = Files.createTempDirectory("mdspark-spark-master")
    val control = new ServerSocket(0, executors, address)
    val masterPort = freePort(address)
    val lost = new AtomicReference[Option[String]](None)
    val context = new AtomicReference[SparkContext] // `body` may connect on another thread
    val master = daemon(
      work,
      "org.apache.spark.deploy.master.Master",
      Seq("--host", ip, "--port", masterPort.toString, "--webui-port", "0")
    )
    try {
      // A worker that finds no master waits for several seconds before it tries again.
      waitFor("the Spark master", master, work)(accepts(address, masterPort))
      transport.broadcastBytes(s"$ip $masterPort ${control.getLocalPort}".getBytes(UTF_8), root = 0)
      val size = transport.receive(2, 1).map(_.toInt)
      val (cores, heapMib) = (size(0), size(1))
      val result = body { () =>
        val spark = new SparkContext(
          new SparkConf()
            .setMaster(s"spark://$ip:$masterPort")
            .setAppName("mdspark-baseline")
            .set("spark.driver.host", ip)
            .set("spark.driver.bindAddress", ip)
            .set("spark.executor.cores", cores.toString)
            .set("spark.executor.memory", s"${heapMib}m")
            .set("spark.ui.enabled", "false")
        )
        context.set(spark)
        spark.setLogLevel("ERROR")
        spark.addSparkListener(new SparkListener {
          override def onExecutorRemoved(event: SparkListenerExecutorRemoved): Unit =
            lost.compareAndSet(None, Some(s"executor ${event.executorId}: ${event.reason}"))
        })
        // One entry is the Spark driver itself.
        waitFor(s"$executors Spark executors", master, work)(
          spark.statusTracker.getExecutorInfos.length == executors + 1 &&
            spark.defaultParallelism == executors * cores
        )
        spark
      }
      // Spark replaces a lost executor and goes on, but such a run is not a fair measurement.
      lost.get.foreach(reason => throw new IllegalStateException(s"lost $reason"))
      result
    } finally {
      Option(context.get).foreach(_.stop())
      control.close() // ends `host` on the other ranks
      stop(master)
      delete(work)
    }
  }

  /** The other ranks: runs one executor until rank 0 has finished. */
  def host(transport: Transport, cores: Int): Unit = {
    val message =
      new String(transport.broadcastBytes(Array.emptyByteArray, root = 0), UTF_8).split(" ")
    val (ip, masterPort, controlPort) = (message(0), message(1), message(2))
    // A rank that waits in MPI uses a whole core, which the executor needs. A socket uses none.
    val control = new Socket(ip, controlPort.toInt)
    val heap = maximumHeapMib
    if (transport.rank == 1) transport.send(Array(cores.toDouble, heap.toDouble), 0)
    val work = Files.createTempDirectory("mdspark-spark-worker")
    val worker = daemon(
      work,
      "org.apache.spark.deploy.worker.Worker",
      Seq(
        "--host",
        control.getLocalAddress.getHostAddress,
        "--webui-port",
        "0",
        "--cores",
        cores.toString,
        "--memory",
        s"${heap}m",
        "--work-dir",
        work.resolve("work").toString,
        s"spark://$ip:$masterPort"
      )
    )
    val finished = new AtomicBoolean(false)
    try {
      worker.onExit().thenRun { () =>
        if (!finished.get)
          Console.err.println(s"[rank ${transport.rank}] the Spark worker ended:\n${tail(work)}")
      }
      Try(control.getInputStream.read()) // returns when rank 0 closes its end
      finished.set(true)
    } finally {
      control.close()
      stop(worker)
      delete(work)
    }
  }

  /** The heap that `bin/mdspark-rank` gave this rank, and that a driver of MDSpark would have. */
  private def maximumHeapMib: Long =
    ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .collectFirst { case heapOption(size, unit) =>
        if (unit.toLowerCase == "g") size.toLong * 1024 else size.toLong
      }
      .getOrElse(Runtime.getRuntime.maxMemory() >> 20)
  private val heapOption = "-Xmx([0-9]+)([mMgG])".r

  /** A JVM for one of Spark's own processes, which writes to `daemon.log` in `work`. */
  private def daemon(work: Path, main: String, arguments: Seq[String]): Process = {
    // Spark starts executors with the JARs in $SPARK_HOME/jars.
    val classPath = System.getProperty("java.class.path").split(File.pathSeparator)
    val lib = Path.of(classPath.head).toAbsolutePath.getParent
    val home = Files.createDirectory(work.resolve("home"))
    Files.createSymbolicLink(home.resolve("jars"), lib)
    val java = Path.of(System.getProperty("java.home"), "bin", "java").toString
    val openModules =
      ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
        .filter(_.startsWith("--add-opens"))
    // It only passes on messages, and its memory counts against the limit of the container.
    val small = Seq("-Xmx128m", "-XX:+UseSerialGC", "-XX:TieredStopAtLevel=1")
    val command =
      Seq(java) ++ openModules ++ small ++ Seq("-cp", s"$lib/*", main) ++ arguments
    val builder = new ProcessBuilder(command.asJava)
      .redirectErrorStream(true)
      .redirectOutput(log(work).toFile)
    val environment = builder.environment()
    environment.put("SPARK_HOME", home.toString)
    environment.put("SPARK_SCALA_VERSION", "2.13")
    environment.put("JAVA_HOME", System.getProperty("java.home"))
    val process = builder.start()
    Runtime.getRuntime.addShutdownHook(new Thread(() => stop(process)))
    process
  }

  /** Ends a process and its children, which are the executors of a worker. */
  private def stop(process: Process): Unit = {
    val children = process.descendants().toScala(Seq)
    process.destroy()
    if (!process.waitFor(5, TimeUnit.SECONDS)) process.destroyForcibly()
    children.foreach(_.destroyForcibly())
  }

  /** Does not follow links, so the JARs behind `home/jars` stay. */
  private def delete(directory: Path): Unit = {
    val paths = Files.walk(directory)
    try paths.toScala(Seq).reverse.foreach(path => Try(Files.deleteIfExists(path)))
    finally paths.close()
  }

  private def waitFor(what: String, process: Process, work: Path)(ready: => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(StartSeconds)
    while (!ready) {
      if (!process.isAlive || System.nanoTime() > deadline)
        throw new IllegalStateException(s"$what did not start:\n${tail(work)}")
      Thread.sleep(50)
    }
  }

  private def log(work: Path): Path = work.resolve("daemon.log")
  private def tail(work: Path): String =
    Files.readAllLines(log(work)).asScala.takeRight(20).mkString("\n")

  private def accepts(address: InetAddress, port: Int): Boolean = {
    val socket = new Socket()
    try { socket.connect(new InetSocketAddress(address, port), 500); true }
    catch { case _: java.io.IOException => false }
    finally socket.close()
  }

  private def freePort(address: InetAddress): Int = {
    val socket = new ServerSocket(0, 1, address)
    try socket.getLocalPort
    finally socket.close()
  }

  /** The address that this host uses to reach another one. Sends nothing. */
  private def localAddressTowards(host: String): InetAddress = {
    val socket = new DatagramSocket()
    try { socket.connect(InetAddress.getByName(host), 9); socket.getLocalAddress }
    finally socket.close()
  }
}
