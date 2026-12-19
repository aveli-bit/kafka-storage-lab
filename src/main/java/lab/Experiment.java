package lab;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public final class Experiment {
    private static final String BOOTSTRAP = System.getenv().getOrDefault("BOOTSTRAP_SERVERS", "kafka:9092");
    private static final Path LOGS = Path.of(System.getenv().getOrDefault("KAFKA_LOG_DIR", "/logs"));
    private static final int CAPACITY_COUNT = 24_000;
    private static final int VALUE_BYTES = 1024;
    private static final int KEY_BYTES = 8; // u: plus six ASCII digits
    private static final int PLAN_RATE = 200;
    private static final int PLAN_RF = 3;

    record Entry(long offset, String key, String value) {
        @Override public String toString() {
            return offset + ":" + key + "=" + (value == null ? "<null>" : value);
        }
    }

    record Snapshot(long start, long end, List<Entry> records) {
        List<Entry> profile() {
            return records.stream().filter(entry -> entry.key().equals("u42")).toList();
        }
    }

    @FunctionalInterface interface Probe {
        boolean ready() throws Exception;
    }

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.ROOT);
        try (var admin = Admin.create(Map.of("bootstrap.servers", BOOTSTRAP));
             var producer = new EventProducer(BOOTSTRAP);
             var consumer = new KafkaConsumer<String, String>(Map.of(
                     "bootstrap.servers", BOOTSTRAP, "enable.auto.commit", false,
                     "key.deserializer", StringDeserializer.class.getName(),
                     "value.deserializer", StringDeserializer.class.getName()))) {
            Topics.create(admin);
            timeRetention(producer, consumer);
            sizeRetention(producer, consumer);
            compaction(producer, consumer);
            capacity(admin, producer);
        }
        ReadBenchmark.run(LOGS.resolve(Topics.CAPACITY + "-0"));
        System.out.println("all_checks=passed");
    }

    private static void timeRetention(EventProducer producer, KafkaConsumer<String, String> consumer) throws Exception {
        String topic = Topics.HISTORY;
        long first = producer.send(topic, "u42", "v1").timestamp();
        producer.send(topic, "u42", "v2");
        Thread.sleep(4000);
        long lastInSegment = producer.send(topic, "u42", "v3").timestamp();
        sleepUntilAge(first, 6500);
        // Keep the control segment eligible for reading while observing the first deletion.
        // CreateTime is used by retention, so the control is independent of CI scheduling.
        long controlTimestamp = System.currentTimeMillis() + 45_000;
        producer.sendAt(topic, "u42", "v4", controlTimestamp);
        producer.sendAt(topic, "u42", "v5", controlTimestamp);
        printHistory("time_before", consumer, first, lastInSegment);
        sleepUntilAge(first, 12500);
        Snapshot retained = printHistory("time_old_record_over_12s", consumer, first, lastInSegment);
        require(retained.start() == 0 && retained.records().size() == 5,
                "The oldest record must survive because its segment contains a younger record");
        var partition = new TopicPartition(topic, 0);
        await("whole time-retention segment removed",
                () -> consumer.beginningOffsets(List.of(partition)).get(partition) >= 3);
        Snapshot removed = printHistory("time_after", consumer, first, lastInSegment);
        require(removed.start() == 3 && removed.records().size() == 2, "Offsets 0–2 must disappear together");
        Path firstFile = LOGS.resolve(topic + "-0/00000000000000000000.log");
        await("first log file unlinked", () -> Files.notExists(firstFile)
                && Files.notExists(firstFile.resolveSibling(firstFile.getFileName() + ".deleted")));
        System.out.println("time_first_file_unlinked=true");
    }

    private static Snapshot printHistory(String stage, KafkaConsumer<String, String> consumer,
                                         long first, long last) throws Exception {
        Snapshot snapshot = read(consumer, Topics.HISTORY, true);
        long now = System.currentTimeMillis();
        System.out.printf("%s first_age_ms=%d youngest_in_first_segment_age_ms=%d start=%d end=%d files=%s records=%s%n",
                stage, now - first, now - last, snapshot.start(), snapshot.end(),
                activeFiles(Topics.HISTORY), snapshot.records());
        return snapshot;
    }

    private static void sizeRetention(EventProducer producer, KafkaConsumer<String, String> consumer) throws Exception {
        String topic = Topics.RECENT;
        long before = System.currentTimeMillis();
        for (int i = 0; i < 4; i++) {
            producer.send(topic, "u" + i, "x".repeat(4096));
        }
        Snapshot initial = read(consumer, topic, false);
        require(initial.start() == 0 && initial.records().size() == 4, "Expected four initial events below byte limit");
        System.out.printf("bytes_before start=%d end=%d log_bytes=%d files=%s%n",
                initial.start(), initial.end(), logBytes(topic), activeFiles(topic));
        for (int i = 4; i < 24; i++) {
            producer.send(topic, "u" + i, "x".repeat(4096));
        }
        await("byte retention moved start", () -> read(consumer, topic, false).start() > 0);
        Snapshot after = read(consumer, topic, false);
        long age = System.currentTimeMillis() - before;
        System.out.printf("bytes_after age_ms=%d start=%d end=%d log_bytes=%d files=%s%n",
                age, after.start(), after.end(), logBytes(topic), activeFiles(topic));
        require(after.start() > 0 && after.end() == 24 && age < 120000, "Expected deletion by bytes before time limit");
    }

    private static void compaction(EventProducer producer, KafkaConsumer<String, String> consumer) throws Exception {
        String topic = Topics.PROFILES;
        for (int i = 1; i <= 5; i++) {
            producer.send(topic, "u42", "v" + i);
        }
        Snapshot before = read(consumer, topic, true);
        require(before.profile().size() == 5, "Expected five versions before the segment rolls");
        printProfile("compact_before", before);
        Thread.sleep(1150);
        producer.send(topic, "anchor", "roll-1");
        awaitProfile("compact_after", consumer,
                entries -> entries.size() == 1 && "v5".equals(entries.getFirst().value()));

        long tombstone = producer.send(topic, "u42", null).timestamp();
        Snapshot immediately = read(consumer, topic, true);
        require(immediately.profile().stream().anyMatch(entry -> entry.value() == null), "Expected actual null");
        printProfile("tombstone_sent", immediately);
        Thread.sleep(1150);
        producer.send(topic, "anchor", "roll-2");
        awaitProfile("tombstone_only", consumer,
                entries -> entries.size() == 1 && entries.getFirst().value() == null);

        // A later dirty segment gives the cleaner another opportunity to revisit the tombstone.
        for (int i = 0; i < 30; i++) {
            Thread.sleep(1150);
            producer.send(topic, "anchor", "tick-" + i);
            Snapshot now = read(consumer, topic, true);
            if (now.profile().isEmpty()) {
                printProfile("tombstone_gone age_ms=" + (System.currentTimeMillis() - tombstone), now);
                return;
            }
        }
        throw new IllegalStateException("Tombstone still visible after repeated segment rolls");
    }

    private static void awaitProfile(String stage, KafkaConsumer<String, String> consumer,
                                     Predicate<List<Entry>> expected) throws Exception {
        await(stage, () -> {
            Snapshot snapshot = read(consumer, Topics.PROFILES, true);
            if (!expected.test(snapshot.profile())) {
                return false;
            }
            printProfile(stage, snapshot);
            return true;
        });
    }

    private static void printProfile(String stage, Snapshot snapshot) {
        System.out.printf("%s start=%d end=%d versions=%s%n", stage, snapshot.start(), snapshot.end(), snapshot.profile());
    }

    private static void capacity(Admin admin, EventProducer producer) throws Exception {
        producer.burst(Topics.CAPACITY, "u:", 0, CAPACITY_COUNT, VALUE_BYTES);
        var partition = new TopicPartition(Topics.CAPACITY, 0);
        int broker = admin.describeCluster().nodes().get(15, TimeUnit.SECONDS).iterator().next().id();
        var dirs = admin.describeLogDirs(List.of(broker)).allDescriptions().get(15, TimeUnit.SECONDS).get(broker);
        long kafkaBytes = dirs.values().stream().flatMap(info -> info.replicaInfos().entrySet().stream())
                .filter(row -> row.getKey().equals(partition)).mapToLong(row -> row.getValue().size()).sum();
        long files = logBytes(Topics.CAPACITY);
        require(kafkaBytes == files && files > 0, "Kafka log size and .log files must agree");

        long raw = (long) CAPACITY_COUNT * (KEY_BYTES + VALUE_BYTES);
        long dataAndIndexes;
        try (var paths = Files.list(LOGS.resolve(Topics.CAPACITY + "-0"))) {
            dataAndIndexes = 0;
            for (Path path : paths.toList()) {
                if (path.toString().matches(".*\\.(log|index|timeindex)$")) {
                    dataAndIndexes += Files.size(path);
                }
            }
        }
        double bytesPerRecord = dataAndIndexes / (double) CAPACITY_COUNT;
        long seconds = Topics.DAYS_30_MS / 1000;
        long planRaw = (long) PLAN_RATE * seconds * (KEY_BYTES + VALUE_BYTES) * PLAN_RF;
        double planMeasured = PLAN_RATE * seconds * bytesPerRecord * PLAN_RF;
        System.out.printf("capacity sample_records=%d key_bytes=%d value_bytes=%d sample_raw=%d broker_log_bytes=%d log_file_bytes=%d log_and_indexes=%d overhead_pct=%.2f measured_bytes_per_record=%.3f%n",
                CAPACITY_COUNT, KEY_BYTES, VALUE_BYTES, raw, kafkaBytes, files, dataAndIndexes,
                (dataAndIndexes - raw) * 100.0 / raw, bytesPerRecord);
        System.out.printf("capacity_30d expected_rate=%d seconds=%d replication=%d raw_bytes=%d measured_bytes=%.0f measured_GiB=%.2f%n",
                PLAN_RATE, seconds, PLAN_RF, planRaw, planMeasured, planMeasured / (1L << 30));
    }

    private static Snapshot read(KafkaConsumer<String, String> consumer, String topic, boolean keepValues) {
        var partition = new TopicPartition(topic, 0);
        var partitions = List.of(partition);
        consumer.assign(partitions);
        long start = consumer.beginningOffsets(partitions).get(partition);
        long end = consumer.endOffsets(partitions).get(partition);
        consumer.seek(partition, start);
        var records = new ArrayList<Entry>();
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (consumer.position(partition) < end && System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(200))) {
                if (record.offset() < end) {
                    records.add(new Entry(record.offset(), record.key(), keepValues ? record.value() : null));
                }
            }
        }
        require(consumer.position(partition) >= end, "Timed out reading " + topic);
        return new Snapshot(start, end, records);
    }

    private static List<String> activeFiles(String topic) throws Exception {
        try (var paths = Files.list(LOGS.resolve(topic + "-0"))) {
            return paths.map(path -> path.getFileName().toString()).filter(name -> name.endsWith(".log")).sorted().toList();
        }
    }

    private static long logBytes(String topic) throws Exception {
        long size = 0;
        for (String file : activeFiles(topic)) {
            size += Files.size(LOGS.resolve(topic + "-0").resolve(file));
        }
        return size;
    }

    private static void sleepUntilAge(long timestamp, long age) throws InterruptedException {
        Thread.sleep(Math.max(0, timestamp + age - System.currentTimeMillis()));
    }

    private static void await(String stage, Probe probe) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (probe.ready()) {
                return;
            }
            Thread.sleep(300);
        }
        throw new IllegalStateException("Timed out: " + stage);
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalStateException(message);
        }
    }
}

