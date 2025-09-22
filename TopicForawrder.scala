// Scala 2.12 + kafka-clients 3.1.1.7.1.8.61-1
import org.apache.kafka.clients.consumer._
import org.apache.kafka.clients.producer._
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.header.internals.RecordHeaders

import java.time.Duration
import java.util.{Collections, Properties}
import java.util.concurrent.Future
import scala.collection.JavaConverters._

object TopicForwarderScala12 {

  // ==== EDIT THESE (or wire to args/env) ====
  val SrcBootstrap      = "localhost:9092"
  val DestBootstrap     = "localhost:9092" // can be same or different cluster
  val SourceTopic       = "old-topic"
  val DestTopic         = "new-topic"
  val GroupId           = "forwarder-old-to-new"
  val PreservePartition = true             // mirror source partition index when possible

  def main(args: Array[String]): Unit = {

    // ---- Consumer props ----
    val cProps = new Properties()
    cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SrcBootstrap)
    cProps.put(ConsumerConfig.GROUP_ID_CONFIG, GroupId)
    cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    cProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false") // commit after successful produce
    cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    cProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500")

    // ---- Producer props ----
    val pProps = new Properties()
    pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, DestBootstrap)
    pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArraySerializer")
    pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.ByteArraySerializer")
    pProps.put(ProducerConfig.ACKS_CONFIG, "all")
    pProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")            // minimises duplicates on retry
    pProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1")   // preserve order with retries
    pProps.put(ProducerConfig.LINGER_MS_CONFIG, "5")
    pProps.put(ProducerConfig.BATCH_SIZE_CONFIG, (64 * 1024).toString)

    val consumer = new KafkaConsumer[Array[Byte], Array[Byte]](cProps)
    val producer = new KafkaProducer[Array[Byte], Array[Byte]](pProps)

    @volatile var running = true
    Runtime.getRuntime.addShutdownHook(new Thread(new Runnable {
      override def run(): Unit = {
        running = false
        consumer.wakeup()
      }
    }))

    try {
      consumer.subscribe(Collections.singletonList(SourceTopic))

      var destPartitionCount = {
        val parts = producer.partitionsFor(DestTopic)
        if (parts == null) 0 else parts.size()
      }

      while (running) {
        val records = consumer.poll(Duration.ofSeconds(1))
        if (!records.isEmpty) {

          // Highest (offset+1) to commit per source (topic,partition)
          val toCommit = new java.util.HashMap[TopicPartition, OffsetAndMetadata]()
          // Keep futures to ensure all sends succeeded before committing
          val inFlight = new java.util.ArrayList[Future[RecordMetadata]](records.count())

          val it = records.iterator()
          while (it.hasNext) {
            val r = it.next()

            // Copy headers exactly
            val newHeaders = new RecordHeaders()
            val hdrIt = r.headers().iterator()
            while (hdrIt.hasNext) {
              val h: Header = hdrIt.next()
              newHeaders.add(h.key(), h.value())
            }

            // Choose target partition
            val targetPartition: java.lang.Integer =
              if (PreservePartition && destPartitionCount > 0) {
                val p = r.partition()
                val mapped = if (p < destPartitionCount) p else (p % destPartitionCount)
                Integer.valueOf(mapped)
              } else null // let the producer's partitioner decide (key-based / sticky)

            // Build outgoing record with preserved timestamp
            val out = new ProducerRecord[Array[Byte], Array[Byte]](
              DestTopic,
              targetPartition,                         // may be null
              java.lang.Long.valueOf(r.timestamp()),   // preserve timestamp
              r.key(),
              r.value(),
              newHeaders
            )

            inFlight.add(producer.send(out))

            // Track max offset to commit (offset + 1)
            val tp   = new TopicPartition(r.topic(), r.partition())
            val next = new OffsetAndMetadata(r.offset() + 1L, "") // 2-arg ctor = safest across vendors
            val prev = toCommit.get(tp)
            if (prev == null || next.offset() > prev.offset()) {
              toCommit.put(tp, next)
            }
          }

          // Wait for all sends; throws if any failed
          val fIt = inFlight.iterator()
          while (fIt.hasNext) fIt.next().get()

          // Commit after successful produces
          consumer.commitSync(toCommit)

          // Refresh destination partition count occasionally
          val parts = producer.partitionsFor(DestTopic)
          destPartitionCount = if (parts == null) 0 else parts.size()
        } else {
          // light refresh in idle loops
          val parts = producer.partitionsFor(DestTopic)
          destPartitionCount = if (parts == null) 0 else parts.size()
        }
      }
    } catch {
      case _: org.apache.kafka.common.errors.WakeupException =>
        // shutting down
      case t: Throwable =>
        t.printStackTrace()
        sys.exit(1)
    } finally {
      try producer.flush() catch { case _: Throwable => () }
      try producer.close() catch { case _: Throwable => () }
      try consumer.close() catch { case _: Throwable => () }
    }
  }
}

