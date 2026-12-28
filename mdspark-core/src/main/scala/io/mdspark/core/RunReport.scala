package io.mdspark.core

import java.nio.file.{Files, Path}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean

import io.mdspark.api.Transport
import io.mdspark.metrics._

/** How one rank ran, as its container was set up. */
final case class RankSetup(
    host: String,
    cores: Int,
    heapMib: Long,
    requested: Limits,
    cgroup: Option[Cgroup]
)

/** Collects the run record (contract C3) of one job. Create it on every rank before the job starts.
  *
  * The coordinator writes the record. If the job ends in any way without `succeed`, it writes a
  * record of a failed run.
  *
  * @param startedAtMs
  *   when the coordinator's process started, in epoch milliseconds
  * @param pending
  *   a file for the record of a failure, kept until this class writes a record. If the coordinator
  *   is killed, its launcher passes the file to `RunRecord.recordPending`.
  */
final class RunReport(
    transport: Transport,
    output: Path,
    plan: RunPlan,
    startedAtMs: Long,
    pending: Option[Path] = None
) extends AutoCloseable {
  import RunReport._

  private val coordinator = transport.rank == 0
  private val written = new AtomicBoolean(false)
  private var sampler: Option[UsageSampler] = None

  if (coordinator) pending.foreach(RunRecord.savePending(_, output, plan, startedAtMs))

  // mpirun usually stops the coordinator with a signal when another rank fails.
  private val onExit = new Thread(() => fail("the job was stopped before it finished"))
  if (coordinator) Runtime.getRuntime.addShutdownHook(onExit)

  /** Starts to sample this driver's container. */
  def startSampling(cgroup: Option[Cgroup]): Unit = sampler = cgroup.map(new UsageSampler(_))

  /** Collective. */
  def succeed(run: FinishedRun, setup: => RankSetup): Unit =
    if (coordinator) {
      val drivers = (1 until transport.size).map(transport.receiveBytes)
      val dataset = run.dataset.getOrElse(throw new IllegalStateException("no dataset"))
      val result = RunResult(
        Dataset(dataset.sizeBytes, dataset.md5, dataset.rows),
        run.rowsUsed,
        run.features,
        startupMs = run.readyAtMs - startedAtMs.toDouble,
        processingMs = run.processingTime * 1000,
        totalMs = run.finishedAtMs - startedAtMs.toDouble,
        run.converged,
        run.iterationsRun,
        run.finalObjective
      )
      write(RunRecord.succeeded(plan, result, drivers))
    } else {
      val usage = sampler.map(_.stop())
      val own = setup
      val report = DriverReport(
        transport.rank,
        own.host,
        run.localRows,
        own.cores,
        own.heapMib,
        own.requested,
        own.cgroup.fold(Limits(None, None))(_.limits),
        usage,
        run.loadTimeMs,
        run.stateBytes,
        run.cacheOnDiskMib,
        run.records.map(times)
      )
      transport.sendBytes(RunRecord.encode(report), 0)
    }

  /** Records a failed run, unless the run is already recorded. Does nothing on drivers. */
  def fail(error: String): Unit =
    if (coordinator)
      write(RunRecord.failed(plan, error, System.currentTimeMillis() - startedAtMs.toDouble))

  private def write(record: AnyRef): Unit = if (written.compareAndSet(false, true)) {
    RunRecord.append(output, record)
    pending.foreach(Files.deleteIfExists)
  }

  /** Forgets the exit hook. For tests, where the JVM goes on after the job. */
  override def close(): Unit = if (coordinator) {
    Runtime.getRuntime.removeShutdownHook(onExit)
    ()
  }
}

object RunReport {
  def newRunId(): String = {
    val time = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss").withZone(ZoneOffset.UTC)
    s"${time.format(Instant.now())}-${UUID.randomUUID().toString.take(8)}"
  }

  private def times(r: IterationRecord): IterationTimes = IterationTimes(
    r.iteration,
    computeMs = r.computeTime * 1000,
    syncMs = (r.syncTime - r.barrierWait) * 1000,
    barrierWaitMs = r.barrierWait * 1000,
    totalMs = r.totalTime * 1000,
    change = Some(r.change).filterNot(_.isInfinite),
    objective = r.objective
  )
}

/** The parts of a job's result that a run record needs, as one rank sees them. */
trait FinishedRun {

  /** On the coordinator only. */
  def dataset: Option[Partitions]
  def rowsUsed: Option[Long]
  def features: Option[Int]

  /** On drivers only. */
  def localRows: Option[Long]

  /** None if the workload reads and computes in one pass. */
  def loadTimeMs: Option[Double]
  def stateBytes: Option[Long]

  /** Cached rows on disk at the end of the training. None if the workload caches nothing. */
  def cacheOnDiskMib: Option[Double]

  /** When every driver had a Spark session, in epoch milliseconds. */
  def readyAtMs: Long

  /** When the timed part ended, in epoch milliseconds. */
  def finishedAtMs: Long

  /** Seconds in the iterations, or in the single pass and gathering of a batch job. */
  def processingTime: Double
  def converged: Option[Boolean]
  def iterationsRun: Int
  def finalObjective: Option[Double]
  def records: Seq[IterationRecord]
}
