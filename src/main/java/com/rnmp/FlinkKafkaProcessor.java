package com.rnmp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rnmp.model.SensorData;
import com.rnmp.model.WindowAggregateResult;
import com.rnmp.model.WindowCountResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;

public class FlinkKafkaProcessor {

    private static final String KAFKA_BROKER = "localhost:9092";
    private static final String INPUT_TOPIC = "sensors";
    private static final String OUTPUT_TOPIC_1 = "results1";
    private static final String OUTPUT_TOPIC_2 = "results2";
    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setTopics(INPUT_TOPIC)
                .setGroupId("flink-consumer-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy
                        .<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((event, timestamp) -> {
                            try {
                                SensorData data = objectMapper.readValue(event, SensorData.class);
                                return data.getTimestamp();
                            } catch (Exception e) {
                                return System.currentTimeMillis();
                            }
                        }),
                "Kafka Source"
        );

        DataStream<SensorData> sensorStream = kafkaStream
                .map(json -> objectMapper.readValue(json, SensorData.class))
                .name("Parse JSON");

        // Count
        DataStream<WindowCountResult> countResults = sensorStream
                .keyBy(SensorData::getKey)
                .window(SlidingEventTimeWindows.of(Time.milliseconds(2000), Time.milliseconds(500)))
                .process(new CountWindowFunction())
                .name("Count Messages");

        // Aggregate
        DataStream<WindowAggregateResult> aggregateResults = sensorStream
                .keyBy(SensorData::getKey)
                .window(SlidingEventTimeWindows.of(Time.milliseconds(2000), Time.milliseconds(500)))
                .aggregate(new StatisticsAggregateFunction(), new StatisticsWindowFunction())
                .name("Aggregate Statistics");

        // Печатење
        countResults.print("RESULTS1");
        aggregateResults.print("RESULTS2");

        // Kafka Sinks
        KafkaSink<String> sink1 = KafkaSink.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(OUTPUT_TOPIC_1)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        KafkaSink<String> sink2 = KafkaSink.<String>builder()
                .setBootstrapServers(KAFKA_BROKER)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(OUTPUT_TOPIC_2)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        countResults
                .map(result -> objectMapper.writeValueAsString(result))
                .sinkTo(sink1)
                .name("Send to results1");

        aggregateResults
                .map(result -> objectMapper.writeValueAsString(result))
                .sinkTo(sink2)
                .name("Send to results2");

        env.execute("Kafka Flink Processor");
    }

    // ProcessWindowFunction за броење
    public static class CountWindowFunction
            extends ProcessWindowFunction<SensorData, WindowCountResult, String, TimeWindow> {

        @Override
        public void process(String key, Context context, Iterable<SensorData> elements,
                          Collector<WindowCountResult> out) {
            long count = 0;
            for (SensorData ignored : elements) {
                count++;
            }

            WindowCountResult result = new WindowCountResult(
                    key,
                    context.window().getStart(),
                    context.window().getEnd(),
                    count
            );
            out.collect(result);
        }
    }

    // Accumulator за статистики
    public static class StatsAccumulator {
        public String key;
        public int min = Integer.MAX_VALUE;
        public int max = Integer.MIN_VALUE;
        public long sum = 0;
        public long count = 0;

        public StatsAccumulator() {}
    }

    // AggregateFunction за статистики
    public static class StatisticsAggregateFunction
            implements AggregateFunction<SensorData, StatsAccumulator, StatsAccumulator> {

        @Override
        public StatsAccumulator createAccumulator() {
            return new StatsAccumulator();
        }

        @Override
        public StatsAccumulator add(SensorData value, StatsAccumulator acc) {
            acc.key = value.getKey();
            acc.min = Math.min(acc.min, value.getValue());
            acc.max = Math.max(acc.max, value.getValue());
            acc.sum += value.getValue();
            acc.count++;
            return acc;
        }

        @Override
        public StatsAccumulator getResult(StatsAccumulator acc) {
            return acc;
        }

        @Override
        public StatsAccumulator merge(StatsAccumulator a, StatsAccumulator b) {
            a.min = Math.min(a.min, b.min);
            a.max = Math.max(a.max, b.max);
            a.sum += b.sum;
            a.count += b.count;
            return a;
        }
    }

    // ProcessWindowFunction за додавање на window metadata
    public static class StatisticsWindowFunction
            extends ProcessWindowFunction<StatsAccumulator, WindowAggregateResult, String, TimeWindow> {

        @Override
        public void process(String key, Context context, Iterable<StatsAccumulator> elements,
                          Collector<WindowAggregateResult> out) {
            StatsAccumulator acc = elements.iterator().next();

            double average = acc.count > 0 ? (double) acc.sum / acc.count : 0.0;

            WindowAggregateResult result = new WindowAggregateResult(
                    acc.key,
                    context.window().getStart(),
                    context.window().getEnd(),
                    acc.min,
                    acc.max,
                    acc.count,
                    Math.round(average * 100.0) / 100.0  // zaokruzi na 2 decimali
            );
            out.collect(result);
        }
    }
}