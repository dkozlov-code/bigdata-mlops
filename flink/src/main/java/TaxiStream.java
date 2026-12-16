import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class TaxiStream {
    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000);
        var schema = new SimpleStringSchema();
        var source = KafkaSource.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setTopics("taxi-hours")
                .setGroupId("taxi-flink")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(schema)
                .build();
        var sink = KafkaSink.<String>builder()
                .setBootstrapServers("kafka:9092")
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("taxi-validated")
                        .setValueSerializationSchema(schema).build())
                .setDeliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Taxi hours")
                .filter(value -> value.matches("\\{\"timestamp\": \"[0-9 :\\-]+\", \"trips\": [1-9][0-9]*\\}"))
                .name("Hourly schema filter")
                .sinkTo(sink);
        env.execute("Taxi hourly feed");
    }
}
