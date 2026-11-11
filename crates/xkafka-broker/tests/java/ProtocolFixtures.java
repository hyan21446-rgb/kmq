import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.record.MemoryRecords;

/** Independent wire fixtures from kafka-clients 3.9.1, without request/response headers. */
public final class ProtocolFixtures {
    private static void save(Path dir, String name, Message message, short version) throws Exception {
        ByteBuffer buffer = MessageUtil.toByteBuffer(message, version);
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        Files.write(dir.resolve(name), bytes);
    }

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[0]);
        Files.createDirectories(dir);
        for (int length : new int[] {-1, 0, 130}) {
            String suffix = length < 0 ? "null" : Integer.toString(length);
            byte[] bytes = new byte[Math.max(0, length)];
            for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) i;
            // Opaque records exercise field framing, not record batch validation.
            MemoryRecords records = length < 0 ? null : MemoryRecords.readableRecords(ByteBuffer.wrap(bytes));
            ProduceRequestData.PartitionProduceData partition = new ProduceRequestData.PartitionProduceData()
                .setIndex(2).setRecords(records);
            ProduceRequestData.TopicProduceData topic = new ProduceRequestData.TopicProduceData()
                .setName("golden").setPartitionData(Collections.singletonList(partition));
            ProduceRequestData produce = new ProduceRequestData().setTransactionalId(null)
                .setAcks((short) 1).setTimeoutMs(30000)
                .setTopicData(new ProduceRequestData.TopicProduceDataCollection(Collections.singletonList(topic).iterator()));
            save(dir, "produce-v9-" + suffix + ".bin", produce, (short) 9);

            FetchResponseData.PartitionData fetched = new FetchResponseData.PartitionData()
                .setPartitionIndex(2).setErrorCode((short) 0).setHighWatermark(42)
                .setLastStableOffset(40).setLogStartOffset(3)
                .setAbortedTransactions(Collections.emptyList()).setPreferredReadReplica(-1).setRecords(records);
            FetchResponseData.FetchableTopicResponse response = new FetchResponseData.FetchableTopicResponse()
                .setTopic("golden").setPartitions(Collections.singletonList(fetched));
            FetchResponseData fetch = new FetchResponseData().setThrottleTimeMs(0).setErrorCode((short) 0)
                .setSessionId(0).setResponses(Collections.singletonList(response));
            save(dir, "fetch-v12-" + suffix + ".bin", fetch, (short) 12);
        }
    }
}
