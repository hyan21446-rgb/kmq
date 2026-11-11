import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** kafka-clients 3.9.1 smoke: create, produce, classic commit, restart, read. */
public final class InteropSmoke {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: InteropSmoke write|read host:port");
            System.exit(2);
        }
        if (args[0].equals("write")) {
            write(args[1]);
        } else if (args[0].equals("admin")) {
            admin(args[1]);
        } else if (args[0].equals("idempotent")) {
            idempotent(args[1], false);
        } else if (args[0].equals("read-idempotent")) {
            idempotent(args[1], true);
        } else if (args[0].equals("read")) {
            read(args[1]);
        } else {
            System.err.println("unknown mode " + args[0]);
            System.exit(2);
        }
    }

    private static void idempotent(String bootstrap, boolean readOnly) throws Exception {
        if (!readOnly) {
            Properties admin = new Properties(); admin.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            try (Admin client = Admin.create(admin)) {
                client.createTopics(Collections.singleton(new NewTopic("idempotent", 1, (short)1))).all().get(10, TimeUnit.SECONDS);
            }
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            try (KafkaProducer<String,String> producer = new KafkaProducer<>(props)) {
                for (int i=0;i<20;i++) {
                    long offset=producer.send(new ProducerRecord<>("idempotent", "value-"+i)).get(10,TimeUnit.SECONDS).offset();
                    if(offset!=i) throw new IllegalStateException("unexpected idempotent offset "+offset);
                }
            }
        }
        Properties props = new Properties(); props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,"false");
        try (KafkaConsumer<String,String> consumer = new KafkaConsumer<>(props)) {
            TopicPartition part=new TopicPartition("idempotent",0);consumer.assign(Collections.singleton(part));consumer.seek(part,0);
            int count=0;long deadline=System.currentTimeMillis()+10000;
            while(count<20 && System.currentTimeMillis()<deadline) {
                for(ConsumerRecord<String,String> record:consumer.poll(Duration.ofMillis(100))) {
                    if(record.offset()!=count || !record.value().equals("value-"+count)) throw new IllegalStateException("record order/content");
                    count++;
                }
            }
            if(count!=20) throw new IllegalStateException("idempotent records missing");
        }
    }

    /** AdminClient surface: ListGroups/DescribeGroups over a live consumer group,
     *  DescribeConfigs, and a full create→delete topic lifecycle. Groups are
     *  in-memory in xkafka, so this rebuilds one instead of relying on the
     *  pre-restart "interop" group. */
    private static void admin(String bootstrap) throws Exception {
        KafkaConsumer<String, String> live = new KafkaConsumer<>(groupConsumer(bootstrap));
        live.subscribe(Collections.singleton("interop"));
        long deadline = System.currentTimeMillis() + 15_000;
        while (live.assignment().isEmpty() && System.currentTimeMillis() < deadline) {
            live.poll(Duration.ofMillis(200));
        }
        if (live.assignment().isEmpty()) {
            live.close();
            throw new IllegalStateException("live consumer never got an assignment");
        }
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        adminProps.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        try (Admin admin = Admin.create(adminProps)) {
            admin.createTopics(Collections.singleton(new NewTopic("todelete", 1, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);

            java.util.Set<String> groups = admin.listConsumerGroups().all().get(10, TimeUnit.SECONDS)
                    .stream().map(org.apache.kafka.clients.admin.ConsumerGroupListing::groupId)
                    .collect(java.util.stream.Collectors.toSet());
            if (!groups.contains("interop")) {
                live.close();
                throw new IllegalStateException("listConsumerGroups missing interop group: " + groups);
            }

            Map<String, org.apache.kafka.clients.admin.ConsumerGroupDescription> described =
                    admin.describeConsumerGroups(Collections.singleton("interop")).all().get(10, TimeUnit.SECONDS);
            org.apache.kafka.clients.admin.ConsumerGroupDescription group = described.get("interop");
            if (group == null || group.members().size() != 1) {
                live.close();
                throw new IllegalStateException("describeConsumerGroups " + group);
            }

            Map<org.apache.kafka.common.config.ConfigResource, org.apache.kafka.clients.admin.Config> configs =
                    admin.describeConfigs(Collections.singleton(
                            new org.apache.kafka.common.config.ConfigResource(
                                    org.apache.kafka.common.config.ConfigResource.Type.TOPIC, "interop")))
                            .all().get(10, TimeUnit.SECONDS);
            org.apache.kafka.clients.admin.Config config = configs.values().iterator().next();
            if (config.entries().isEmpty()) {
                live.close();
                throw new IllegalStateException("describeConfigs returned no entries");
            }

            admin.deleteTopics(Collections.singleton("todelete")).all().get(10, TimeUnit.SECONDS);
            try {
                admin.describeTopics(Collections.singleton("todelete")).allTopicNames()
                        .get(10, TimeUnit.SECONDS);
                live.close();
                throw new IllegalStateException("deleted topic still describable");
            } catch (java.util.concurrent.ExecutionException expected) {
                // UnknownTopicOrPartition after deletion is the success case.
            }
        }
        live.close();
        System.out.println("admin ok");
    }

    private static void write(String bootstrap) throws Exception {
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        adminProps.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        adminProps.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        try (Admin admin = Admin.create(adminProps)) {
            NewTopic topic = new NewTopic("interop", 1, (short) 1);
            admin.createTopics(Collections.singleton(topic)).all().get(10, TimeUnit.SECONDS);
        }

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "1");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        producerProps.put(ProducerConfig.RETRIES_CONFIG, "0");
        producerProps.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            producer.send(new ProducerRecord<>("interop", "interop")).get(10, TimeUnit.SECONDS);
        }

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(groupConsumer(bootstrap))) {
            consumer.subscribe(Collections.singleton("interop"));
            ConsumerRecord<String, String> found = null;
            long deadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < deadline && found == null) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if ("interop".equals(record.value())) {
                        found = record;
                        break;
                    }
                }
            }
            if (found == null) {
                throw new IllegalStateException("write poll missed record");
            }
            consumer.commitSync();
        }
        System.out.println("write ok");
    }

    private static void read(String bootstrap) throws Exception {
        Properties assigned = new Properties();
        assigned.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        assigned.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        assigned.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        assigned.put(ConsumerConfig.GROUP_ID_CONFIG, "interop-assign");
        assigned.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        assigned.put("group.protocol", "classic");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(assigned)) {
            TopicPartition topicPartition = new TopicPartition("interop", 0);
            consumer.assign(Collections.singleton(topicPartition));
            consumer.seek(topicPartition, 0);
            String value = null;
            long deadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < deadline && value == null) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    value = record.value();
                    break;
                }
            }
            if (!"interop".equals(value)) {
                throw new IllegalStateException("read value " + value);
            }
        }

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(groupConsumer(bootstrap))) {
            TopicPartition topicPartition = new TopicPartition("interop", 0);
            consumer.assign(Collections.singleton(topicPartition));
            Map<TopicPartition, OffsetAndMetadata> committed =
                    consumer.committed(Collections.singleton(topicPartition), Duration.ofSeconds(10));
            OffsetAndMetadata meta = committed.get(topicPartition);
            if (meta == null || meta.offset() != 1) {
                throw new IllegalStateException("committed " + meta);
            }
        }
        System.out.println("read ok");
    }

    private static Properties groupConsumer(String bootstrap) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "interop");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000");
        props.put("group.protocol", "classic");
        props.put(
                ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                "org.apache.kafka.clients.consumer.RangeAssignor");
        return props;
    }
}
