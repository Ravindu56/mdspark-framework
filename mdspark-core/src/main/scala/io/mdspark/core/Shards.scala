package io.mdspark.core

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import io.mdspark.api.Transport

/** The start of every job: the coordinator splits the input and tells each driver its file. */
private[core] object Shards {

  /** Collective. The coordinator gets the partitions, a driver gets the path of its own. */
  def distribute(
      transport: Transport,
      input: Path,
      sharedStorage: Path
  ): Either[Partitions, Path] = {
    require(transport.size >= 2, "a job needs a coordinator and at least one driver (2 ranks)")
    if (transport.rank == 0) {
      val partitions = Partitioner.split(input, transport.size - 1, sharedStorage)
      transport.broadcastBytes(partitions.files.mkString("\n").getBytes(UTF_8), root = 0)
      Left(partitions)
    } else {
      val paths = new String(transport.broadcastBytes(Array.emptyByteArray, root = 0), UTF_8)
      val path = Paths.get(paths.split('\n')(transport.rank - 1))
      require(
        Files.exists(path),
        s"$path is not visible on rank ${transport.rank}: is the storage shared?"
      )
      Right(path)
    }
  }
}
