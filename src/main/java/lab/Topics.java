package lab;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;

final class Topics {
    static final String HISTORY = "history";
    static final String PROFILES = "profiles";
    static final String RECENT = "recent";
    static final String CAPACITY = "capacity-sample";
    static final long DAYS_30_MS = 2_592_000_000L;

    private static NewTopic topic(String name, String policy, long time, long bytes,
                                  int segmentMs, int segmentBytes) {
        return new NewTopic(name, 1, (short) 1).configs(Map.ofEntries(
                Map.entry("cleanup.policy", policy),
                Map.entry("retention.ms", Long.toString(time)),
                Map.entry("retention.bytes", Long.toString(bytes)),
                Map.entry("segment.ms", Integer.toString(segmentMs)),
                Map.entry("segment.bytes", Integer.toString(segmentBytes)),
                Map.entry("segment.index.bytes", "4096"),
                Map.entry("file.delete.delay.ms", "1000"),
                Map.entry("delete.retention.ms", "6000"),
                Map.entry("min.cleanable.dirty.ratio", "0.01"),
                Map.entry("compression.type", "uncompressed"),
                Map.entry("message.timestamp.type", "CreateTime"),
                Map.entry("message.timestamp.after.max.ms", "60000")));
    }

    static void create(Admin admin) throws Exception {
        List<NewTopic> topics = List.of(
                topic(HISTORY, "delete", 12000, -1, 6000, 16384),
                topic(PROFILES, "compact", -1, -1, 1000, 16384),
                topic(RECENT, "compact,delete", 120000, 22000, 30000, 10000),
                topic(CAPACITY, "delete", DAYS_30_MS, -1, 86400000, 33554432));
        Set<String> names = topics.stream().map(NewTopic::name).collect(Collectors.toSet());
        var existing = admin.listTopics().names().get(15, TimeUnit.SECONDS);
        if (existing.stream().anyMatch(names::contains)) {
            throw new IllegalStateException("Start with fresh Kafka volumes for a new experiment");
        }
        admin.createTopics(topics).all().get(20, TimeUnit.SECONDS);
        describe(admin, topics);
    }

    private static void describe(Admin admin, List<NewTopic> topics) throws Exception {
        var resources = topics.stream()
                .map(topic -> new ConfigResource(ConfigResource.Type.TOPIC, topic.name())).toList();
        var configs = admin.describeConfigs(resources).all().get(15, TimeUnit.SECONDS);
        for (var resource : resources) {
            var selected = new TreeMap<String, String>();
            for (String key : List.of("cleanup.policy", "retention.ms", "retention.bytes",
                    "segment.ms", "segment.bytes", "delete.retention.ms")) {
                selected.put(key, configs.get(resource).get(key).value());
            }
            System.out.printf("topic=%s partitions=1 RF=1 %s%n", resource.name(), selected);
        }
    }
}

