package io.mdspark.sync

import java.lang.foreign.{
  Arena,
  FunctionDescriptor,
  Linker,
  MemoryLayout,
  MemorySegment,
  SymbolLookup,
  ValueLayout
}
import java.lang.foreign.ValueLayout.{ADDRESS, JAVA_INT}
import java.lang.invoke.MethodHandle

/** The functions and constants MDSpark uses from the Open MPI C library (D6), called through the
  * Foreign Function and Memory API.
  *
  * Handles such as `MPI_COMM_WORLD` are macros in `mpi.h`. In Open MPI they are the addresses of
  * exported symbols, which is what is looked up here. MPICH uses integer handles instead, so it is
  * rejected with a clear error.
  */
private[sync] object MpiLibrary {
  private val LibraryName = sys.env.getOrElse("MDSPARK_MPI_LIBRARY", "libmpi.so.40")
  private val linker = Linker.nativeLinker()

  private val library: SymbolLookup =
    try SymbolLookup.libraryLookup(LibraryName, Arena.global())
    catch {
      case e: IllegalArgumentException =>
        throw new IllegalStateException(
          s"Cannot load the MPI library '$LibraryName'. Install Open MPI, or set MDSPARK_MPI_LIBRARY.",
          e
        )
    }

  private def symbol(name: String): MemorySegment =
    library
      .find(name)
      .orElseThrow(() =>
        new IllegalStateException(s"'$LibraryName' has no symbol '$name'. Is it Open MPI?")
      )

  private def function(name: String, arguments: MemoryLayout*): MethodHandle =
    linker.downcallHandle(symbol(name), FunctionDescriptor.of(JAVA_INT, arguments: _*))

  val World: MemorySegment = symbol("ompi_mpi_comm_world")
  val DoubleType: MemorySegment = symbol("ompi_mpi_double")
  val ByteType: MemorySegment = symbol("ompi_mpi_byte")
  val Sum: MemorySegment = symbol("ompi_mpi_op_sum")

  /** MPI_THREAD_FUNNELED: only the thread that initialised MPI calls it. */
  val ThreadFunneled = 1

  private val initThread = function("MPI_Init_thread", ADDRESS, ADDRESS, JAVA_INT, ADDRESS)
  private val libraryVersion = function("MPI_Get_library_version", ADDRESS, ADDRESS)
  private val commRank = function("MPI_Comm_rank", ADDRESS, ADDRESS)
  private val commSize = function("MPI_Comm_size", ADDRESS, ADDRESS)
  private val allreduceFn =
    function("MPI_Allreduce", ADDRESS, ADDRESS, JAVA_INT, ADDRESS, ADDRESS, ADDRESS)
  private val bcastFn = function("MPI_Bcast", ADDRESS, JAVA_INT, ADDRESS, JAVA_INT, ADDRESS)
  private val sendFn = function("MPI_Send", ADDRESS, JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS)
  private val recvFn =
    function("MPI_Recv", ADDRESS, JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS, ADDRESS)
  private val sendrecvFn = function(
    "MPI_Sendrecv",
    Seq(ADDRESS, JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT) ++
      Seq(ADDRESS, JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS, ADDRESS): _*
  )
  private val barrierFn = function("MPI_Barrier", ADDRESS)
  private val abortFn = function("MPI_Abort", ADDRESS, JAVA_INT)
  private val finalizeFn = function("MPI_Finalize")

  private def check(call: String, code: Any): Unit =
    if (code.asInstanceOf[Int] != 0) throw new IllegalStateException(s"$call returned error $code")

  private def readInt(call: MemorySegment => Unit): Int = {
    val arena = Arena.ofConfined()
    try {
      val out = arena.allocate(JAVA_INT)
      call(out)
      out.get(JAVA_INT, 0L)
    } finally arena.close()
  }

  def init(): Unit = {
    val provided = readInt { out =>
      check(
        "MPI_Init_thread",
        initThread.invoke(MemorySegment.NULL, MemorySegment.NULL, ThreadFunneled, out)
      )
    }
    if (provided < ThreadFunneled)
      throw new IllegalStateException(s"MPI thread support $provided is too low for a JVM")
  }

  /** For example `Open MPI v5.0.7`. The library adds build details after a comma. */
  def version(): String = {
    val arena = Arena.ofConfined()
    try {
      val text = arena.allocate(256L) // MPI_MAX_LIBRARY_VERSION_STRING in Open MPI
      val length = arena.allocate(JAVA_INT)
      check("MPI_Get_library_version", libraryVersion.invoke(text, length))
      text.getString(0L).takeWhile(_ != ',')
    } finally arena.close()
  }

  def rank(): Int = readInt(out => check("MPI_Comm_rank", commRank.invoke(World, out)))
  def size(): Int = readInt(out => check("MPI_Comm_size", commSize.invoke(World, out)))

  def allreduceSum(send: MemorySegment, recv: MemorySegment, count: Int): Unit =
    check("MPI_Allreduce", allreduceFn.invoke(send, recv, count, DoubleType, Sum, World))

  def broadcast(buffer: MemorySegment, count: Int, dataType: MemorySegment, root: Int): Unit =
    check("MPI_Bcast", bcastFn.invoke(buffer, count, dataType, root, World))

  def send(buffer: MemorySegment, count: Int, dataType: MemorySegment, dest: Int, tag: Int): Unit =
    check("MPI_Send", sendFn.invoke(buffer, count, dataType, dest, tag, World))

  /** MPI_STATUS_IGNORE is a null pointer in Open MPI. */
  def receive(
      buffer: MemorySegment,
      count: Int,
      dataType: MemorySegment,
      source: Int,
      tag: Int
  ): Unit =
    check(
      "MPI_Recv",
      recvFn.invoke(buffer, count, dataType, source, tag, World, MemorySegment.NULL)
    )

  private val AnySource = -1

  /** Returns the rank that sent the message. `MPI_Status` takes 24 bytes in Open MPI and starts
    * with the source.
    */
  def receiveAny(buffer: MemorySegment, count: Int, dataType: MemorySegment, tag: Int): Int = {
    val arena = Arena.ofConfined()
    try {
      val status = arena.allocate(24L, 8L)
      check(
        "MPI_Recv",
        recvFn.invoke(buffer, count, dataType, AnySource, tag, World, status)
      )
      status.get(JAVA_INT, 0L)
    } finally arena.close()
  }

  /** Both messages hold doubles. */
  def sendReceive(
      out: MemorySegment,
      outCount: Int,
      dest: Int,
      in: MemorySegment,
      inCount: Int,
      source: Int,
      tag: Int
  ): Unit = {
    val none = MemorySegment.NULL
    check(
      "MPI_Sendrecv",
      sendrecvFn.invoke(
        out,
        outCount,
        DoubleType,
        dest,
        tag,
        in,
        inCount,
        DoubleType,
        source,
        tag,
        World,
        none
      )
    )
  }

  def barrier(): Unit = check("MPI_Barrier", barrierFn.invoke(World))
  def abort(code: Int): Unit = check("MPI_Abort", abortFn.invoke(World, code))
  def finish(): Unit = check("MPI_Finalize", finalizeFn.invoke())

  val DoubleLayout: ValueLayout.OfDouble = ValueLayout.JAVA_DOUBLE
}
