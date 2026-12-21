package aeroflow.performance

import org.apache.spark.SparkContext
import org.apache.spark.scheduler._
import scala.collection.mutable

case class Sample(stage: Int, partition: Int, executor: String, ms: Long, input: Long,
                  records: Long, read: Long, written: Long, fetched: Long, disk: Long, memory: Long)

// Match stages to action IDs rather than relying on wall-clock listener delivery.
final class TaskLog extends SparkListener {
  private val stages = mutable.Map.empty[Int,String]
  private val finished = mutable.Set.empty[Int]
  private val tasks = mutable.Map.empty[String,Vector[Sample]]

  override def onJobStart(job: SparkListenerJobStart): Unit = synchronized {
    Option(job.properties).flatMap(p => Option(p.getProperty("spark.jobGroup.id"))).foreach { group =>
      job.stageIds.foreach(id => stages(id) = group)
    }
  }
  override def onTaskEnd(e: SparkListenerTaskEnd): Unit = synchronized {
    stages.get(e.stageId).foreach { group =>
      val t = e.taskInfo
      val m = e.taskMetrics
      if (t.successful && m != null) {
        val sample = Sample(e.stageId,t.index,t.executorId,t.duration,m.inputMetrics.bytesRead,
          m.inputMetrics.recordsRead,m.shuffleReadMetrics.totalBytesRead,m.shuffleWriteMetrics.bytesWritten,
          m.shuffleReadMetrics.recordsRead,m.diskBytesSpilled,m.memoryBytesSpilled)
        tasks(group) = tasks.getOrElse(group,Vector.empty) :+ sample
      }
    }
  }
  override def onJobEnd(e: SparkListenerJobEnd): Unit = synchronized {
    finished += e.jobId
    notifyAll()
  }
  def take(sc: SparkContext, group: String): Vector[Sample] = synchronized {
    var ids = sc.statusTracker.getJobIdsForGroup(group)
    val until = System.nanoTime()+30000000000L
    while ((ids.isEmpty || !ids.forall(finished)) && System.nanoTime()<until) {
      wait(100L)
      ids = sc.statusTracker.getJobIdsForGroup(group)
    }
    require(ids.nonEmpty && ids.forall(finished),s"Missing Spark job metrics for $group")
    tasks.remove(group).filter(_.nonEmpty).getOrElse(sys.error(s"No tasks for $group"))
  }
}
