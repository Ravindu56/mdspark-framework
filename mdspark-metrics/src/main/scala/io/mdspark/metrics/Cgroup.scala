package io.mdspark.metrics

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._

/** Limits per container. None means that no limit applies. */
final case class Limits(cpu: Option[Double], memoryMib: Option[Long])

/** The control group of this container: its limits and what it has used so far. */
trait Cgroup {
  def limits: Limits

  /** CPU time used by all processes in the container. */
  def cpuSeconds: Double

  /** Memory in use, without file pages that the kernel can drop at any time. */
  def memoryMib: Double

  /** Time in which the CPU limit held the container back. */
  def throttledMs: Double
  def oomKills: Long
}

object Cgroup {
  private val Mib = 1024.0 * 1024.0

  /** The group of the current container for either cgroup version, or None if there is none.
    *
    * Call it only inside a container: on a host, the same files describe the whole machine.
    */
  def ofContainer(root: Path = Paths.get("/sys/fs/cgroup")): Option[Cgroup] =
    if (Files.exists(root.resolve("memory.current"))) Some(new V2(root))
    else if (Files.exists(root.resolve("memory/memory.usage_in_bytes"))) Some(new V1(root))
    else None

  private def text(file: Path): String = Files.readString(file).trim

  /** The value after `key` in a file with one `key value` pair per line. */
  private def field(file: Path, key: String): Option[Long] =
    if (!Files.exists(file)) None
    else
      Files.readAllLines(file).asScala.collectFirst {
        case line if line.startsWith(s"$key ") => line.drop(key.length + 1).trim.toLong
      }

  private final class V2(root: Path) extends Cgroup {
    override def limits: Limits = {
      val cpu = text(root.resolve("cpu.max")).split(' ') match {
        case Array("max", _)      => None
        case Array(quota, period) => Some(quota.toDouble / period.toDouble)
        case other => throw new IllegalStateException(s"cpu.max: ${other.mkString(" ")}")
      }
      val memory = text(root.resolve("memory.max"))
      Limits(cpu, if (memory == "max") None else Some((memory.toLong / Mib).toLong))
    }
    override def cpuSeconds: Double =
      field(root.resolve("cpu.stat"), "usage_usec").getOrElse(0L) / 1e6
    override def memoryMib: Double =
      (text(root.resolve("memory.current")).toLong -
        field(root.resolve("memory.stat"), "inactive_file").getOrElse(0L)) / Mib
    override def throttledMs: Double =
      field(root.resolve("cpu.stat"), "throttled_usec").getOrElse(0L) / 1e3
    override def oomKills: Long = field(root.resolve("memory.events"), "oom_kill").getOrElse(0L)
  }

  private final class V1(root: Path) extends Cgroup {
    // The kernel shows "no limit" as the largest multiple of the page size.
    private val NoLimit = 1L << 60

    override def limits: Limits = {
      val quota = text(root.resolve("cpu/cpu.cfs_quota_us")).toDouble
      val period = text(root.resolve("cpu/cpu.cfs_period_us")).toDouble
      val memory = text(root.resolve("memory/memory.limit_in_bytes")).toLong
      Limits(
        if (quota > 0) Some(quota / period) else None,
        if (memory < NoLimit) Some((memory / Mib).toLong) else None
      )
    }
    override def cpuSeconds: Double = text(root.resolve("cpuacct/cpuacct.usage")).toLong / 1e9
    override def memoryMib: Double =
      (text(root.resolve("memory/memory.usage_in_bytes")).toLong -
        field(root.resolve("memory/memory.stat"), "total_inactive_file").getOrElse(0L)) / Mib
    override def throttledMs: Double =
      field(root.resolve("cpu/cpu.stat"), "throttled_time").getOrElse(0L) / 1e6
    override def oomKills: Long =
      field(root.resolve("memory/memory.oom_control"), "oom_kill").getOrElse(0L)
  }
}
