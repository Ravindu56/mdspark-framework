package io.mdspark.examples

import org.apache.spark.{SparkConf, SparkContext}

/** A JVM allows one SparkContext, so the in-memory drivers of a suite share it. */
abstract class SparkSuite extends munit.FunSuite {
  protected var spark: SparkContext = _
  override def beforeAll(): Unit = spark = new SparkContext(
    new SparkConf().setMaster("local[2]").setAppName("test").set("spark.ui.enabled", "false")
  )
  override def afterAll(): Unit = spark.stop()
}
