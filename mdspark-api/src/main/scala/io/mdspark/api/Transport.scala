package io.mdspark.api

/** Communication between the ranks of one job. Rank 0 is the coordinator (D7).
  *
  * Collective calls (`allreduceSum`, `broadcast`, `barrier`) must be made by every rank in the same
  * order. An instance belongs to the thread that created it.
  */
trait Transport {
  def rank: Int
  def size: Int

  /** Name and version of the library that carries the messages. */
  def library: String

  /** Element-wise sum over all ranks. Every rank passes an array of the same length. */
  def allreduceSum(values: Array[Double]): Array[Double]

  /** Returns the root's array on every rank. Other ranks' argument is ignored. */
  def broadcast(values: Array[Double], root: Int): Array[Double]

  def broadcastBytes(bytes: Array[Byte], root: Int): Array[Byte]

  def send(values: Array[Double], dest: Int): Unit

  /** Receives exactly `length` values from `source`. */
  def receive(length: Int, source: Int): Array[Double]

  /** Receives exactly `length` values from whichever rank sent first, and returns that rank. */
  def receiveAny(length: Int): (Int, Array[Double])

  /** Sends to `dest` and receives `length` values from `source` at the same time. Use it where
    * ranks send in a circle: with separate calls, all of them could wait in `send`.
    */
  def sendReceive(values: Array[Double], dest: Int, length: Int, source: Int): Array[Double]

  /** Pairs with `receiveBytes`, which learns the length from the message. */
  def sendBytes(bytes: Array[Byte], dest: Int): Unit
  def receiveBytes(source: Int): Array[Byte]

  def barrier(): Unit

  /** Ends every rank of the job. Call this, never `close`, after an error: the other ranks may be
    * blocked in a collective and `close` would wait for them.
    */
  def abort(code: Int): Unit

  /** Leaves the job after a successful run. Collective. */
  def close(): Unit
}
