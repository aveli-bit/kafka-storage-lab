package lab;

import com.sun.nio.file.ExtendedOpenOption;
import java.io.EOFException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

final class ReadBenchmark {
    private static final int BLOCK = 4096;
    private static volatile int checksum;

    public static void main(String[] args) throws Exception {
        run(Path.of(args[0]));
    }

    static void run(Path directory) throws Exception {
        Path file = null;
        long length = 0;
        try (var paths = Files.list(directory)) {
            for (Path segment : paths.filter(path -> path.toString().endsWith(".log")).sorted().toList()) {
                long size = Files.size(segment);
                if (size > length) {
                    file = segment;
                    length = size;
                }
            }
        }
        int blocks = Math.toIntExact(length / BLOCK);
        if (blocks == 0) {
            throw new IllegalStateException("Segment has no full blocks");
        }
        System.out.printf("read_file name=%s file_bytes=%d full_blocks=%d%n", file.getFileName(), length, blocks);
        var sequential = new ArrayList<Long>(blocks);
        for (int i = 0; i < blocks; i++) {
            sequential.add((long) i * BLOCK);
        }
        var random = new ArrayList<>(sequential);
        Collections.shuffle(random, new Random(42));
        if (System.getProperty("os.name").equalsIgnoreCase("Linux")) {
            try (var channel = FileChannel.open(file, StandardOpenOption.READ, ExtendedOpenOption.DIRECT)) {
                report("direct", "sequential", channel, sequential);
                report("direct", "random", channel, random);
            } catch (UnsupportedOperationException | java.io.IOException e) {
                System.out.printf("read_direct_unavailable reason=%s%n", e.getMessage());
            }
        }
        try (var channel = FileChannel.open(file, StandardOpenOption.READ)) {
            scan(channel, sequential); // The next two measurements use the OS page cache.
            report("buffered_warm", "sequential", channel, sequential);
            report("buffered_warm", "random", channel, random);
        }
    }

    private static void report(String mode, String order, FileChannel channel, List<Long> offsets) throws Exception {
        long[] times = new long[3];
        for (int i = 0; i < times.length; i++) {
            times[i] = scan(channel, offsets);
        }
        java.util.Arrays.sort(times);
        long bytes = (long) offsets.size() * BLOCK;
        double seconds = times[1] / 1e9;
        System.out.printf(java.util.Locale.ROOT,
                "read mode=%s order=%s block_bytes=%d bytes=%d median_ms=%.2f MiB/s=%.2f%n",
                mode, order, BLOCK, bytes, seconds * 1000, bytes / (1L << 20) / seconds);
    }

    private static long scan(FileChannel channel, List<Long> offsets) throws Exception {
        ByteBuffer block = ByteBuffer.allocateDirect(BLOCK * 2).alignedSlice(BLOCK);
        int sum = 0;
        long start = System.nanoTime();
        for (long offset : offsets) {
            block.clear().limit(BLOCK);
            while (block.hasRemaining()) {
                if (channel.read(block, offset + block.position()) <= 0) {
                    throw new EOFException("Incomplete block at offset " + offset);
                }
            }
            sum += block.get(0);
        }
        checksum = sum;
        return System.nanoTime() - start;
    }
}

