package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.wal.WriteAheadLog;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class WALTest {

    public static void run() throws IOException {
        appendAndReplay();
        payloadSizeLimit();
        tornTailIsIgnored();
        rotateStartsFresh();
    }

    private static void appendAndReplay() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            for (int i = 0; i < 100; i++) {
                wal.append("key-" + i, ("value-" + i).getBytes(StandardCharsets.UTF_8));
            }
            wal.append("key-5", null); // tombstone
        }

        Map<String, byte[]> replayed = new HashMap<>();
        List<String> order = new ArrayList<>();
        int count = WriteAheadLog.replay(path, (key, value) -> {
            replayed.put(key, value);
            order.add(key);
        });

        assertEquals(101, count, "replay count");
        assertEquals("key-0", order.get(0), "replay preserves append order");
        assertArrayEquals("value-7".getBytes(StandardCharsets.UTF_8), replayed.get("key-7"), "replayed value");
        assertTrue(replayed.containsKey("key-5") && replayed.get("key-5") == null,
                "tombstone replayed as null value");
        Files.delete(path);
    }

    private static void payloadSizeLimit() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        int limit = 64 * 1024 * 1024;
        // The keys take two and three UTF-8 bytes, respectively.
        byte[] value = new byte[limit - 2 * Integer.BYTES - 2];
        try {
            try (WriteAheadLog wal = new WriteAheadLog(path)) {
                wal.append("é", value);
                long before = Files.size(path);
                try {
                    wal.append("€", value);
                    throw new AssertionError("accepted a payload one byte over the limit");
                } catch (IllegalArgumentException e) {
                    assertTrue(e.getMessage().contains(String.valueOf(limit)), "error names the limit");
                }
                assertEquals(before, Files.size(path), "rejected append writes nothing");
                wal.append("later", new byte[]{1});
            }

            List<String> keys = new ArrayList<>();
            WriteAheadLog.replay(path, (key, bytes) -> keys.add(key));
            assertEquals(List.of("é", "later"), keys, "replay at the limit and after rejection");
        } finally {
            Files.deleteIfExists(path);
        }
    }

    private static void tornTailIsIgnored() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            for (int i = 0; i < 10; i++) {
                wal.append("key-" + i, ("value-" + i).getBytes(StandardCharsets.UTF_8));
            }
        }

        // Simulate a crash mid-append: a length header promising 50 bytes
        // followed by only a few garbage bytes.
        try (FileOutputStream out = new FileOutputStream(path.toFile(), true)) {
            out.write(new byte[]{0, 0, 0, 50, 1, 2, 3, 4, 5});
        }

        int count = WriteAheadLog.replay(path, (key, value) -> {
        });
        assertEquals(10, count, "torn tail record must be skipped, intact records kept");
        Files.delete(path);
    }

    private static void rotateStartsFresh() throws IOException {
        Path path = Files.createTempFile("flashkv-wal", ".log");
        Files.delete(path);
        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            wal.append("old", "x".getBytes(StandardCharsets.UTF_8));
            wal.rotate();
            wal.append("new", "y".getBytes(StandardCharsets.UTF_8));
        }
        List<String> keys = new ArrayList<>();
        WriteAheadLog.replay(path, (key, value) -> keys.add(key));
        assertEquals(List.of("new"), keys, "rotate discards old records");
        Files.delete(path);
    }

    private WALTest() {
    }
}
