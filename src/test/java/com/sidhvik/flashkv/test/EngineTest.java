package com.sidhvik.flashkv.test;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.engine.LSMEngine;
import com.sidhvik.flashkv.sstable.SSTableWriter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

import static com.sidhvik.flashkv.test.Asserts.*;

public final class EngineTest {

    public static void run() throws IOException {
        basicPutGetDelete();
        callerMutatingPutValueDoesNotChangeStore();
        callerMutatingGetValueDoesNotChangeStore();
        callerMutatingScanValueDoesNotChangeStore();
        reopenedTableGetReturnsDefensiveCopy();
        reopenedMemtableGetReturnsDefensiveCopy();
        walRecoveryAfterReopen();
        flushedDataSurvivesReopen();
        deleteShadowsOlderSSTable();
        compactionShrinksTablesAndKeepsData();
        compactingSingleTableDropsTombstones();
        compactionKeepsNoEmptyTable();
        compactingCleanSingleTableLeavesItAlone();
        scanMergesAllLayers();
        directoryLockRejectsSecondEngine();
        openRejectsInvalidConfigBeforeCreatingDirectory();
        openAcceptsMinimumConfig();
        getRejectsNullKey();
        deleteRejectsNullKey();
        scanRejectsNullBounds();
        crashDuringCompactionCleanupKeepsDeletedKeysDeleted();
        crashWhileRemovingAnEmptyCompactionKeepsEverythingDeleted();
        strayFileWithATableLikeNameIsIgnored();
        failedOpenReleasesTheLockAndEveryTable();
        failedOpenAfterTheTablesLoadReleasesEverything();
        tablesNamedInTheComputersDigitsStillLoad();
        putRejectsInvalidUnicodeKey();
        getRejectsInvalidUnicodeKey();
        deleteRejectsInvalidUnicodeKey();
        scanRejectsInvalidUnicodeBounds();
        validSurrogatePairsWorkAcrossFlush();
        tableLeftHalfWrittenByACrashIsRemovedOnOpen();
        flushAndCompactionLeaveNoTemporaryFile();
        failedTableWriteLeavesNoFile();
        damagedTableWithItsFinalNameStillFails();
        flushWorksWhileTheThreadIsInterrupted();
    }

    private static void directoryLockRejectsSecondEngine() throws IOException {
        Path dir = tempDir();
        try (LSMEngine first = LSMEngine.open(dir)) {
            boolean rejected = false;
            try {
                LSMEngine.open(dir).close();
            } catch (IOException expected) {
                rejected = true;
            }
            assertTrue(rejected, "second engine on the same directory must be rejected");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void basicPutGetDelete() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < 100; i++) {
                engine.put(key(i), value(i));
            }
            for (int i = 0; i < 100; i++) {
                assertArrayEquals(value(i), engine.get(key(i)), "read back " + key(i));
            }

            engine.put(key(5), "overwritten".getBytes(StandardCharsets.UTF_8));
            assertArrayEquals("overwritten".getBytes(StandardCharsets.UTF_8),
                    engine.get(key(5)), "overwrite wins");

            engine.delete(key(6));
            assertNull(engine.get(key(6)), "deleted key gone");
            assertNull(engine.get("never-written"), "absent key null");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void callerMutatingPutValueDoesNotChangeStore() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            byte[] value = "one".getBytes(StandardCharsets.UTF_8);
            engine.put("a", value);
            value[0] = 'X';

            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    engine.get("a"),
                    "mutating put input must not change cached value");

            List<Entry> scanned = engine.scan("a", "z");
            assertEquals(1, scanned.size(), "scan returns one entry after put");
            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    scanned.get(0).value(),
                    "mutating put input must not change memtable value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void callerMutatingGetValueDoesNotChangeStore() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("a", "one".getBytes(StandardCharsets.UTF_8));

            byte[] first = engine.get("a");
            first[0] = 'Y';

            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    engine.get("a"), "mutating get result must not change cached value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void callerMutatingScanValueDoesNotChangeStore() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("a", "one".getBytes(StandardCharsets.UTF_8));

            List<Entry> firstScan = engine.scan("a", "z");
            assertEquals(1, firstScan.size(), "scan returns one entry");
            firstScan.get(0).value()[0] = 'Y';

            List<Entry> secondScan = engine.scan("a", "z");
            assertEquals(1, secondScan.size(), "second scan returns one entry");
            assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                    secondScan.get(0).value(),
                    "mutating scan result must not change stored value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void reopenedTableGetReturnsDefensiveCopy() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("a", "one".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                byte[] tableValue = reopened.get("a");
                tableValue[0] = 'Y';

                assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                        reopened.get("a"), "mutating SSTable get result must not change cache or store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void reopenedMemtableGetReturnsDefensiveCopy() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("a", "one".getBytes(StandardCharsets.UTF_8));
            engine.closeAbruptly();

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                byte[] memtableValue = reopened.get("a");
                memtableValue[0] = 'Y';

                assertArrayEquals("one".getBytes(StandardCharsets.UTF_8),
                        reopened.get("a"),
                        "mutating WAL-recovered memtable get result must not change store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void walRecoveryAfterReopen() throws IOException {
        Path dir = tempDir();
        try {
            // Large flush threshold: nothing hits disk except the WAL.
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 64L << 20;

            LSMEngine engine = LSMEngine.open(dir, config);
            engine.put("crash-key", "crash-value".getBytes(StandardCharsets.UTF_8));
            engine.delete("crash-deleted");
            // Simulate a crash: no flush, no WAL rotation — the only copy of
            // the data is the WAL.
            engine.closeAbruptly();
            try (LSMEngine reopened = LSMEngine.open(dir, config)) {
                assertArrayEquals("crash-value".getBytes(StandardCharsets.UTF_8),
                        reopened.get("crash-key"), "WAL replay restores put");
                assertNull(reopened.get("crash-deleted"), "WAL replay restores tombstone");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void flushedDataSurvivesReopen() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int i = 0; i < 500; i++) {
                    engine.put(key(i), value(i));
                }
                engine.flush();
            }
            try (LSMEngine engine = LSMEngine.open(dir)) {
                for (int i = 0; i < 500; i++) {
                    assertArrayEquals(value(i), engine.get(key(i)), "sstable read after reopen " + i);
                }
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteShadowsOlderSSTable() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("shadowed", "alive".getBytes(StandardCharsets.UTF_8));
            engine.flush();               // value now lives in an SSTable
            engine.delete("shadowed");
            engine.flush();               // tombstone lives in a NEWER SSTable
            assertNull(engine.get("shadowed"), "tombstone in newer table shadows older value");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactionShrinksTablesAndKeepsData() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = 8 * 1024; // tiny: force many flushes
            config.compactionThreshold = 3;

            try (LSMEngine engine = LSMEngine.open(dir, config)) {
                for (int i = 0; i < 2000; i++) {
                    engine.put(key(i), value(i));
                }
                engine.delete(key(0));
                engine.flush();
                engine.compact();

                try (Stream<Path> files = Files.list(dir)) {
                    long tableCount = files
                            .filter(p -> p.getFileName().toString().startsWith("sstable-"))
                            .count();
                    assertEquals(1L, tableCount, "compaction leaves exactly one table");
                }
                assertNull(engine.get(key(0)), "tombstone dropped but key stays deleted");
                for (int i = 1; i < 2000; i++) {
                    assertArrayEquals(value(i), engine.get(key(i)), "data intact after compaction " + i);
                }
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactingSingleTableDropsTombstones() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            engine.put("kept", "v".getBytes(StandardCharsets.UTF_8));
            engine.delete("k");
            engine.flush();
            engine.compact();
            assertEquals(List.of("kept"), tableKeys(dir), "single-table compaction drops the tombstone");
            assertNull(engine.get("k"), "deleted key stays deleted");
            assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), engine.get("kept"), "live key kept");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactionKeepsNoEmptyTable() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("a", "1".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.delete("a");
                engine.flush();
                engine.compact();
                assertEquals(0L, tableCount(dir), "no table left when every key is deleted");
                assertNull(engine.get("a"), "deleted key stays deleted");
                assertTrue(engine.stats().contains("sstables: 0 (0 entries)"), "stats show no tables");

                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.delete("k");
                engine.flush();
                engine.compact();
                assertEquals(0L, tableCount(dir), "single table of tombstones leaves nothing");
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get("a"), "still deleted after reopen");
                reopened.put("b", "2".getBytes(StandardCharsets.UTF_8));
                reopened.flush();
                assertArrayEquals("2".getBytes(StandardCharsets.UTF_8), reopened.get("b"), "store usable after empty compaction");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void compactingCleanSingleTableLeavesItAlone() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("a", "1".getBytes(StandardCharsets.UTF_8));
            engine.flush();
            List<Path> before = tableFiles(dir);
            engine.compact();
            assertEquals(before, tableFiles(dir), "a table with nothing to clean is not rewritten");
            assertArrayEquals("1".getBytes(StandardCharsets.UTF_8), engine.get("a"), "data intact");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static List<Path> tableFiles(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().startsWith("sstable-")).sorted().toList();
        }
    }

    private static long tableCount(Path dir) throws IOException {
        return tableFiles(dir).size();
    }

    private static List<String> tableKeys(Path dir) throws IOException {
        List<Path> files = tableFiles(dir);
        assertEquals(1, files.size(), "exactly one table");
        List<String> keys = new java.util.ArrayList<>();
        try (com.sidhvik.flashkv.sstable.SSTableReader reader =
                     com.sidhvik.flashkv.sstable.SSTableReader.open(files.get(0), 0);
             com.sidhvik.flashkv.sstable.SSTableReader.DataIterator entries = reader.iterator()) {
            while (entries.hasNext()) {
                keys.add(entries.next().key());
            }
        }
        return keys;
    }

    /**
     * The example from #15: table 1 holds k, table 2 its tombstone. The cleanup deletes two
     * files; a crash before the first, between the two, or after both must not bring k back.
     */
    private static void crashDuringCompactionCleanupKeepsDeletedKeysDeleted() throws IOException {
        for (int deletes = 0; deletes <= 2; deletes++) {
            Path dir = tempDir();
            try {
                LSMEngine engine = LSMEngine.open(dir);
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.delete("k");
                engine.put("other", "x".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.compactAndCrash(deletes);
                assertEquals(3L - deletes, tableCount(dir), "tables left after " + deletes + " deletes");

                try (LSMEngine reopened = LSMEngine.open(dir)) {
                    assertNull(reopened.get("k"), "k stays deleted after " + deletes + " deletes");
                    List<Entry> all = reopened.scan("a", "z");
                    assertEquals(1, all.size(), "scan sees one key after " + deletes + " deletes");
                    assertEquals("other", all.get(0).key(), "scan keeps the live key after " + deletes + " deletes");
                }
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    /**
     * Every key is deleted, so the merged table is empty and is removed last in the same
     * loop (#29). Four crash points: before any delete, after one, after both old tables,
     * and after the empty table too.
     */
    private static void crashWhileRemovingAnEmptyCompactionKeepsEverythingDeleted() throws IOException {
        for (int deletes = 0; deletes <= 3; deletes++) {
            Path dir = tempDir();
            try {
                LSMEngine engine = LSMEngine.open(dir);
                engine.put("a", "1".getBytes(StandardCharsets.UTF_8));
                engine.put("b", "2".getBytes(StandardCharsets.UTF_8));
                engine.flush();
                engine.delete("a");
                engine.delete("b");
                engine.flush();
                engine.compactAndCrash(deletes);
                assertEquals(3L - deletes, tableCount(dir), "tables left after " + deletes + " deletes");

                try (LSMEngine reopened = LSMEngine.open(dir)) {
                    assertNull(reopened.get("a"), "a stays deleted after " + deletes + " deletes");
                    assertNull(reopened.get("b"), "b stays deleted after " + deletes + " deletes");
                    assertEquals(0, reopened.scan("a", "z").size(), "scan is empty after " + deletes + " deletes");
                }
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    private static void strayFileWithATableLikeNameIsIgnored() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            Path stray = dir.resolve("sstable-copy.db");
            Files.write(stray, new byte[1]);

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"), "data still readable");
                assertTrue(reopened.stats().contains("sstables: 1 "), "the stray file is not a table");
            }
            assertTrue(Files.exists(stray), "the stray file is left alone");
        } finally {
            deleteRecursively(dir);
        }
    }

    /**
     * One good table, then two damaged ones: one fails with an IOException (bad magic),
     * the other with a RuntimeException (a negative index size). Whichever the directory
     * lists first, open must fail, release the lock and close every table it opened.
     */
    private static void failedOpenReleasesTheLockAndEveryTable() throws IOException {
        for (String damage : List.of("bad magic", "negative index size")) {
            Path dir = tempDir();
            try {
                try (LSMEngine engine = LSMEngine.open(dir)) {
                    engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                    engine.flush();
                }
                List<Path> good = tableFiles(dir);
                Path damaged = dir.resolve("sstable-0000000000000099.db");
                Files.write(damaged, damagedTable(damage.equals("bad magic")));

                boolean failed = false;
                try (LSMEngine ignored = LSMEngine.open(dir)) {
                    // must not get here
                } catch (IOException | RuntimeException expected) {
                    failed = true;
                }
                assertTrue(failed, "open fails on a table with " + damage);

                // Every reader was closed: on Windows an open file cannot be deleted.
                Path moved = dir.resolve("moved.bin");
                Files.move(good.get(0), moved);
                Files.move(moved, good.get(0));
                Files.delete(damaged);
                // The lock was released, so the same process can open the store again.
                try (LSMEngine reopened = LSMEngine.open(dir)) {
                    assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                            "store opens after a failed open with " + damage);
                }
            } finally {
                deleteRecursively(dir);
            }
        }
    }

    private static void failedOpenAfterTheTablesLoadReleasesEverything() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            List<Path> good = tableFiles(dir);
            Path wal = dir.resolve("wal.log");
            Files.deleteIfExists(wal);
            Files.createDirectory(wal);

            boolean failed = false;
            try (LSMEngine ignored = LSMEngine.open(dir)) {
                // must not get here
            } catch (IOException | RuntimeException expected) {
                failed = true;
            }
            assertTrue(failed, "open fails when wal.log is a folder");

            Path moved = dir.resolve("moved.bin");
            Files.move(good.get(0), moved);
            Files.move(moved, good.get(0));
            Files.delete(wal);
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "store opens after the WAL failed to open");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void tablesNamedInTheComputersDigitsStillLoad() throws IOException {
        Locale before = Locale.getDefault();
        Path dir = tempDir();
        try {
            Locale.setDefault(Locale.forLanguageTag("mr-IN"));
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
                engine.flush();
            }
            String name = tableFiles(dir).get(0).getFileName().toString();
            assertTrue(!name.matches("sstable-[0-9]+\\.db"),
                    "the table name uses Marathi digits: " + name);
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "a table named in Marathi digits is read back");
            }
        } finally {
            Locale.setDefault(before);
            deleteRecursively(dir);
        }
    }

    private static void tableLeftHalfWrittenByACrashIsRemovedOnOpen() throws IOException {
        Path dir = tempDir();
        try {
            LSMEngine engine = LSMEngine.open(dir);
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            engine.closeAbruptly();
            // A crash in the middle of a flush: the table was never renamed.
            Path leftover = dir.resolve("sstable-0000000000000001.db.tmp");
            Files.write(leftover, new byte[100]);

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), reopened.get("k"),
                        "the WAL still holds the record");
                // Checked while the store is open: close() writes a table with the same number.
                assertTrue(!Files.exists(leftover), "the half-written table is removed on open");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void flushAndCompactionLeaveNoTemporaryFile() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (int i = 0; i < 3; i++) {
                engine.put(key(i), value(i));
                engine.flush();
            }
            assertEquals(0L, temporaryFileCount(dir), "flush leaves no temporary file");
            engine.compact();
            assertEquals(0L, temporaryFileCount(dir), "compaction leaves no temporary file");
            assertArrayEquals(value(2), engine.get(key(2)), "data intact after compaction");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void failedTableWriteLeavesNoFile() throws IOException {
        Path dir = tempDir();
        try {
            Path table = dir.resolve("sstable-0000000000000001.db");
            Iterator<Entry> failing = new Iterator<>() {
                private int given = 0;

                @Override
                public boolean hasNext() {
                    return true;
                }

                @Override
                public Entry next() {
                    if (given == 3) {
                        throw new IllegalStateException("source failed");
                    }
                    given++;
                    return new Entry(key(given), value(given));
                }
            };
            boolean failed = false;
            try {
                SSTableWriter.write(table, failing, 10);
            } catch (IllegalStateException expected) {
                failed = true;
            }
            assertTrue(failed, "the write fails");
            assertTrue(!Files.exists(table), "no half-written table under the final name");
            assertEquals(0L, temporaryFileCount(dir), "the temporary file is deleted");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void damagedTableWithItsFinalNameStillFails() throws IOException {
        Path dir = tempDir();
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            }
            Files.write(dir.resolve("sstable-0000000000000099.db"), new byte[100]);
            String message = null;
            try (LSMEngine ignored = LSMEngine.open(dir)) {
                // must not get here
            } catch (IOException expected) {
                message = expected.getMessage();
            }
            assertTrue(message != null && message.contains("magic"),
                    "a damaged table still gives an error: " + message);
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void flushWorksWhileTheThreadIsInterrupted() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            Thread.currentThread().interrupt();
            try {
                engine.flush();
                assertTrue(Thread.currentThread().isInterrupted(), "the interrupt flag is set again after the flush");
            } finally {
                Thread.interrupted();
            }
            assertArrayEquals("v".getBytes(StandardCharsets.UTF_8), engine.get("k"), "the flushed record reads back");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static long temporaryFileCount(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(SSTableWriter.TEMP_SUFFIX)).count();
        }
    }

    /** A table footer pointing at an index that fails to read. */
    private static byte[] damagedTable(boolean badMagic) throws IOException {
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        java.io.DataOutputStream out = new java.io.DataOutputStream(bytes);
        out.writeInt(-1);           // index size
        out.writeLong(0);           // index offset
        out.writeLong(4);           // bloom offset
        out.writeInt(0);            // entry count
        out.writeInt(badMagic ? 0 : com.sidhvik.flashkv.sstable.SSTableWriter.MAGIC);
        out.flush();
        return bytes.toByteArray();
    }

    private static void scanMergesAllLayers() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            // Layer 1 (oldest sstable): keys 0-9.
            for (int i = 0; i < 10; i++) {
                engine.put(key(i), value(i));
            }
            engine.flush();
            // Layer 2 (newer sstable): overwrite key 3, delete key 4.
            engine.put(key(3), "new-3".getBytes(StandardCharsets.UTF_8));
            engine.delete(key(4));
            engine.flush();
            // Layer 3 (memtable): key 10 plus delete of key 7.
            engine.put(key(10), value(10));
            engine.delete(key(7));

            List<Entry> results = engine.scan(key(0), key(10));
            assertEquals(9, results.size(), "scan size: 11 keys - 2 deleted");
            for (Entry entry : results) {
                assertTrue(!entry.key().equals(key(4)) && !entry.key().equals(key(7)),
                        "deleted keys absent from scan");
            }
            assertArrayEquals("new-3".getBytes(StandardCharsets.UTF_8),
                    results.get(3).value(), "scan sees newest version of overwritten key");
            String previous = null;
            for (Entry entry : results) {
                if (previous != null) {
                    assertTrue(previous.compareTo(entry.key()) < 0, "scan sorted");
                }
                previous = entry.key();
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void openRejectsInvalidConfigBeforeCreatingDirectory() throws IOException {
        for (int value : new int[]{0, -1}) {
            LSMEngine.Config config = new LSMEngine.Config();
            config.memtableFlushBytes = value;
            assertInvalidConfig(config, "memtableFlushBytes must be at least 1: " + value);

            config = new LSMEngine.Config();
            config.compactionThreshold = value;
            assertInvalidConfig(config, "compactionThreshold must be at least 1: " + value);

            config = new LSMEngine.Config();
            config.cacheCapacity = value;
            assertInvalidConfig(config, "cacheCapacity must be at least 1: " + value);
        }
        assertInvalidConfig(null, "config is null");
    }

    private static void assertInvalidConfig(LSMEngine.Config config, String expectedMessage) throws IOException {
        Path parent = tempDir();
        Path dir = parent.resolve("store");
        try {
            LSMEngine.open(dir, config).close();
            throw new AssertionError("open should have rejected the config: " + expectedMessage);
        } catch (IllegalArgumentException e) {
            assertEquals(expectedMessage, e.getMessage(), "invalid config message");
            assertTrue(Files.notExists(dir), "invalid config must not create the store directory");
        } finally {
            deleteRecursively(parent);
        }
    }

    private static void openAcceptsMinimumConfig() throws IOException {
        LSMEngine.Config config = new LSMEngine.Config();
        config.memtableFlushBytes = 1;
        config.compactionThreshold = 1;
        config.cacheCapacity = 1;
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir, config)) {
            engine.put("a", value(1));
            engine.put("b", value(2));
            assertEquals(1L, tableCount(dir), "threshold 1 keeps a single table");
            assertArrayEquals(value(1), engine.get("a"), "first value survives eviction and compaction");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void getRejectsNullKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsIllegalArg(() -> engine.get(null), "key", "get(null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsIllegalArg(() -> engine.get(null), "key", "get(null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteRejectsNullKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsIllegalArg(() -> engine.delete(null), "key", "delete(null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsIllegalArg(() -> engine.delete(null), "key", "delete(null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void scanRejectsNullBounds() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            assertRejectsIllegalArg(() -> engine.scan(null, "z"), "from", "scan(null, z) on empty store");
            assertRejectsIllegalArg(() -> engine.scan("a", null), "to", "scan(a, null) on empty store");
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            assertRejectsIllegalArg(() -> engine.scan(null, "z"), "from", "scan(null, z) on non-empty store");
            assertRejectsIllegalArg(() -> engine.scan("a", null), "to", "scan(a, null) on non-empty store");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static final String[] INVALID_UNICODE_KEYS = {
            "\uD800",                 // lone high surrogate
            "\uDC00",                 // lone low surrogate
            "\uD800x",                // high surrogate followed by ASCII
            "\uDE00\uD83D",           // reversed surrogate pair
            "\uD83D\uDE00\uD800",     // valid emoji followed by lone high surrogate
            "\uD800\uD83D\uDE00"      // lone high surrogate followed by valid emoji
    };

    private static void putRejectsInvalidUnicodeKey() throws IOException {
        Path dir = tempDir();
        Path walPath = dir.resolve("wal.log");
        try {
            LSMEngine engine = LSMEngine.open(dir);
            long walBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.put(bad, "v".getBytes(StandardCharsets.UTF_8)),
                        "key", "put(invalid) on empty store");
            }
            long walAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
            assertEquals(walBefore, walAfter, "rejected put must not append to WAL");
            engine.closeAbruptly();

            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get("?"), "rejected surrogate must not appear as '?' after reopen");
                assertEquals(0, reopened.scan("", "\uFFFF").size(),
                        "store must stay empty after rejected puts");

                reopened.put("k", "v".getBytes(StandardCharsets.UTF_8));
                long walNonEmptyBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
                for (String bad : INVALID_UNICODE_KEYS) {
                    assertRejectsIllegalArg(() -> reopened.put(bad, "v".getBytes(StandardCharsets.UTF_8)),
                            "key", "put(invalid) on non-empty store");
                }
                long walNonEmptyAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
                assertEquals(walNonEmptyBefore, walNonEmptyAfter,
                        "rejected put on non-empty store must not append to WAL");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void getRejectsInvalidUnicodeKey() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.get(bad), "key", "get(invalid) on empty store");
            }
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.get(bad), "key", "get(invalid) on non-empty store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void deleteRejectsInvalidUnicodeKey() throws IOException {
        Path dir = tempDir();
        Path walPath = dir.resolve("wal.log");
        try (LSMEngine engine = LSMEngine.open(dir)) {
            long walBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.delete(bad), "key", "delete(invalid) on empty store");
            }
            long walAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
            assertEquals(walBefore, walAfter, "rejected delete must not append to WAL");

            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            long walNonEmptyBefore = Files.exists(walPath) ? Files.size(walPath) : 0L;
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.delete(bad), "key", "delete(invalid) on non-empty store");
            }
            long walNonEmptyAfter = Files.exists(walPath) ? Files.size(walPath) : 0L;
            assertEquals(walNonEmptyBefore, walNonEmptyAfter,
                    "rejected delete on non-empty store must not append to WAL");
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void scanRejectsInvalidUnicodeBounds() throws IOException {
        Path dir = tempDir();
        try (LSMEngine engine = LSMEngine.open(dir)) {
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.scan(bad, "z"), "from", "scan(invalid, z) on empty store");
                assertRejectsIllegalArg(() -> engine.scan("a", bad), "to", "scan(a, invalid) on empty store");
            }
            engine.put("k", "v".getBytes(StandardCharsets.UTF_8));
            for (String bad : INVALID_UNICODE_KEYS) {
                assertRejectsIllegalArg(() -> engine.scan(bad, "z"), "from", "scan(invalid, z) on non-empty store");
                assertRejectsIllegalArg(() -> engine.scan("a", bad), "to", "scan(a, invalid) on non-empty store");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    private static void validSurrogatePairsWorkAcrossFlush() throws IOException {
        Path dir = tempDir();
        String emoji = "\uD83D\uDE00";              // U+1F600 grinning face
        String prefixed = "user:\uD83D\uDE80:end";  // U+1F680 rocket inside ASCII
        byte[] emojiVal = "grin".getBytes(StandardCharsets.UTF_8);
        byte[] prefixedVal = "rocket".getBytes(StandardCharsets.UTF_8);
        try {
            try (LSMEngine engine = LSMEngine.open(dir)) {
                engine.put(emoji, emojiVal);
                engine.put(prefixed, prefixedVal);
                assertArrayEquals(emojiVal, engine.get(emoji), "emoji get before flush");
                assertArrayEquals(prefixedVal, engine.get(prefixed), "prefixed emoji get before flush");
                engine.flush();
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertArrayEquals(emojiVal, reopened.get(emoji), "emoji survives flush and reopen");
                assertArrayEquals(prefixedVal, reopened.get(prefixed), "prefixed emoji survives flush and reopen");

                List<Entry> scanned = reopened.scan(emoji, emoji);
                assertEquals(1, scanned.size(), "scan with valid surrogate-pair bounds finds emoji key");
                assertTrue(emoji.equals(scanned.get(0).key()), "scanned key matches emoji");

                reopened.delete(emoji);
                reopened.flush();
            }
            try (LSMEngine reopened = LSMEngine.open(dir)) {
                assertNull(reopened.get(emoji), "deleted emoji stays deleted after reopen");
                assertArrayEquals(prefixedVal, reopened.get(prefixed), "other emoji key remains intact");
            }
        } finally {
            deleteRecursively(dir);
        }
    }

    @FunctionalInterface
    private interface IOAction {
        void run() throws IOException;
    }

    private static void assertRejectsIllegalArg(IOAction action, String argName, String context) throws IOException {
        try {
            action.run();
        } catch (IllegalArgumentException e) {
            assertNotNull(e.getMessage(), context + " exception message");
            assertTrue(e.getMessage().contains(argName),
                    context + " message must name '" + argName + "', got: " + e.getMessage());
            return;
        }
        throw new AssertionError(context + " must throw IllegalArgumentException");
    }
    private static Path tempDir() throws IOException {
        return Files.createTempDirectory("flashkv-engine-test");
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(dir)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                    // Best effort cleanup.
                }
            });
        }
    }

    private static String key(int n) {
        return String.format("key-%05d", n);
    }

    private static byte[] value(int n) {
        return ("value-" + n).getBytes(StandardCharsets.UTF_8);
    }

    private EngineTest() {
    }
}
