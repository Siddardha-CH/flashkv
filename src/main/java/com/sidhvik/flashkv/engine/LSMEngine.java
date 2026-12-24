package com.sidhvik.flashkv.engine;

import com.sidhvik.flashkv.cache.LRUCache;
import com.sidhvik.flashkv.compaction.Compactor;
import com.sidhvik.flashkv.compaction.MergedIterator;
import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.KVStore;
import com.sidhvik.flashkv.core.SearchResult;
import com.sidhvik.flashkv.memtable.SkipListMemtable;
import com.sidhvik.flashkv.sstable.SSTableReader;
import com.sidhvik.flashkv.sstable.SSTableWriter;
import com.sidhvik.flashkv.wal.WriteAheadLog;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * The LSM-tree storage engine that wires every layer together.
 *
 * Write path:  WAL append (durability) -> skip-list memtable (sorted buffer)
 *              -> when full, flush as an immutable SSTable -> when enough
 *              tables pile up, k-way merge compaction collapses them to one.
 *
 * Read path:   LRU cache -> memtable -> SSTables newest-to-oldest, where
 *              each table is guarded by a bloom filter and located via
 *              sparse-index binary search.
 *
 * Crash recovery: on open, replay the WAL into a fresh memtable; SSTables
 * are immutable and self-describing, so they are simply re-opened.
 *
 * Concurrency model: coarse-grained — every public operation synchronizes
 * on the engine. Simple and correct; see README roadmap for the
 * finer-grained design used by production engines.
 */
public final class LSMEngine implements KVStore {

    /** Engine settings for {@link LSMEngine#open(Path, Config)}. Each setting must be at least 1. */
    public static final class Config {
        /** Memtable size in bytes that triggers a flush (minimum 1). */
        public long memtableFlushBytes = 1L << 20; // 1 MiB
        /** Number of SSTables that triggers a full merge (minimum 1, which compacts on every flush). */
        public int compactionThreshold = 4;
        /** Maximum number of entries in the read cache (minimum 1). */
        public int cacheCapacity = 10_000;
    }

    private static final String SSTABLE_PREFIX = "sstable-";
    private static final String SSTABLE_SUFFIX = ".db";
    private static final String WAL_FILE = "wal.log";
    private static final String LOCK_FILE = "LOCK";

    private final Path dir;
    private final Config config;
    private final LRUCache<String, byte[]> cache;
    /** Newest table first — read order and shadowing order. */
    private final List<SSTableReader> sstables = new ArrayList<>();
    private SkipListMemtable memtable = new SkipListMemtable();
    private WriteAheadLog wal;
    private FileChannel lockChannel;
    private FileLock dirLock;
    private long nextSequence = 1;
    private boolean closed = false;

    private LSMEngine(Path dir, Config config) {
        this.dir = dir;
        this.config = config;
        this.cache = new LRUCache<>(config.cacheCapacity);
    }

    public static LSMEngine open(Path dir) throws IOException {
        return open(dir, new Config());
    }

    /**
     * Opens the store, checking the configuration before creating the directory.
     *
     * @throws IllegalArgumentException if config is null or any setting is less than 1
     */
    public static LSMEngine open(Path dir, Config config) throws IOException {
        if (config == null) {
            throw new IllegalArgumentException("config is null");
        }
        requirePositive("memtableFlushBytes", config.memtableFlushBytes);
        requirePositive("compactionThreshold", config.compactionThreshold);
        requirePositive("cacheCapacity", config.cacheCapacity);

        Files.createDirectories(dir);
        LSMEngine engine = new LSMEngine(dir, config);
        engine.acquireDirectoryLock();
        try {
            engine.loadSSTables();
            engine.recoverFromWal();
        } catch (Throwable e) {
            engine.closeAfterFailedOpen(e);
            throw e;
        }
        return engine;
    }

    private static void requirePositive(String setting, long value) {
        if (value < 1) {
            throw new IllegalArgumentException(setting + " must be at least 1: " + value);
        }
    }

    @Override
    public synchronized void put(String key, byte[] value) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        if (value == null) {
            throw new IllegalArgumentException("value must be non-null");
        }
        byte[] storedValue = copyValue(value);
        wal.append(key, storedValue);
        memtable.put(key, storedValue);
        cache.put(key, storedValue);
        maybeFlush();
    }

    @Override
    public synchronized void delete(String key) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        wal.append(key, null);
        memtable.put(key, null);
        cache.remove(key);
        maybeFlush();
    }

    @Override
    public synchronized byte[] get(String key) throws IOException {
        requireOpen();
        requireValidKey(key, "key");
        byte[] cached = cache.get(key);
        if (cached != null) {
            return copyValue(cached);
        }

        Entry inMemory = memtable.get(key);
        if (inMemory != null) {
            return copyValue(inMemory.value()); // null here means tombstone -> deleted
        }

        for (SSTableReader table : sstables) {
            SearchResult result = table.get(key);
            switch (result.kind()) {
                case FOUND -> {
                    cache.put(key, result.value());
                    return copyValue(result.value());
                }
                case TOMBSTONE -> {
                    return null; // Deleted in a newer table; stop searching.
                }
                case NOT_FOUND -> {
                    // Keep looking in older tables.
                }
            }
        }
        return null;
    }

    @Override
    public synchronized List<Entry> scan(String from, String to) throws IOException {
        requireOpen();
        requireValidKey(from, "from");
        requireValidKey(to, "to");
        List<MergedIterator.Source> sources = new ArrayList<>();
        sources.add(new MergedIterator.Source(
                memtable.rangeIterator(from, to), Long.MAX_VALUE));
        for (SSTableReader table : sstables) {
            sources.add(new MergedIterator.Source(
                    table.rangeIterator(from, to), table.sequence()));
        }
        List<Entry> results = new ArrayList<>();
        try (MergedIterator merged = new MergedIterator(sources, true)) {
            while (merged.hasNext()) {
                Entry entry = merged.next();
                results.add(copyEntry(entry));
            }
        }
        return results;
    }

    /** Force the memtable to disk regardless of size. */
    public synchronized void flush() throws IOException {
        requireOpen();
        flushMemtable();
    }

    /** Force a full compaction regardless of table count. */
    public synchronized void compact() throws IOException {
        requireOpen();
        if (needsCompaction()) {
            compactAll(Integer.MAX_VALUE);
        }
    }

    public synchronized String stats() {
        long sstableEntries = 0;
        for (SSTableReader table : sstables) {
            sstableEntries += table.entryCount();
        }
        return "memtable: " + memtable.count() + " entries / " + memtable.sizeBytes() + " bytes"
                + " | sstables: " + sstables.size() + " (" + sstableEntries + " entries)"
                + " | cache: " + cache.size() + " entries";
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        flushMemtable();
        wal.close();
        for (SSTableReader table : sstables) {
            table.close();
        }
        releaseDirectoryLock();
        closed = true;
    }

    /**
     * Test hook that simulates a process crash during compaction cleanup: runs the same
     * compaction as {@link #compact()}, deletes only the first {@code deletesBeforeCrash}
     * old table files, then releases all handles like {@link #closeAbruptly()}. A store
     * opened from the directory afterwards sees exactly what a real crash at that point
     * would leave behind. Only for tests.
     */
    public synchronized void compactAndCrash(int deletesBeforeCrash) throws IOException {
        requireOpen();
        if (needsCompaction()) {
            compactAll(deletesBeforeCrash);
        }
        closeAbruptly();
    }

    /**
     * Test hook that simulates a process crash: releases all file handles
     * WITHOUT flushing the memtable or rotating the WAL. After this, the only
     * copy of unflushed data is the WAL — exactly the state a real crash
     * leaves behind (a dead process also releases its handles and locks).
     */
    public synchronized void closeAbruptly() throws IOException {
        if (closed) {
            return;
        }
        wal.close();
        for (SSTableReader table : sstables) {
            table.close();
        }
        releaseDirectoryLock();
        closed = true;
    }

    // ---------------------------------------------------------------- internals

    /**
     * LevelDB-style LOCK file: an OS-level exclusive lock stops a second
     * process (or a second engine in this process) from opening the same
     * directory and corrupting it with interleaved writes.
     */
    private void acquireDirectoryLock() throws IOException {
        lockChannel = FileChannel.open(dir.resolve(LOCK_FILE),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            dirLock = lockChannel.tryLock();
        } catch (java.nio.channels.OverlappingFileLockException sameJvm) {
            dirLock = null;
        }
        if (dirLock == null) {
            lockChannel.close();
            throw new IOException("Data directory is locked by another engine: " + dir);
        }
    }

    private void releaseDirectoryLock() throws IOException {
        if (dirLock != null) {
            dirLock.release();
        }
        if (lockChannel != null) {
            lockChannel.close();
        }
    }

    private void loadSSTables() throws IOException {
        // A table still being written when the process died. Nothing is lost: for a flush the
        // WAL still holds its data, and for a compaction the older tables still do.
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(
                dir, SSTABLE_PREFIX + "*" + SSTABLE_SUFFIX + SSTableWriter.TEMP_SUFFIX)) {
            for (Path leftover : stream) {
                Files.deleteIfExists(leftover);
            }
        }
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(dir, SSTABLE_PREFIX + "*" + SSTABLE_SUFFIX)) {
            stream.forEach(files::add);
        }
        for (Path file : files) {
            String name = file.getFileName().toString();
            String digits = name.substring(SSTABLE_PREFIX.length(), name.length() - SSTABLE_SUFFIX.length());
            // The engine writes a number here, in the digits of the computer's language,
            // so a name such as sstable-copy.db cannot be one of its tables. Leave it
            // alone rather than refuse to open.
            long sequence;
            try {
                sequence = Long.parseLong(digits);
            } catch (NumberFormatException notATable) {
                continue;
            }
            // Added straight away, so a damaged table later on cannot leave this one open.
            sstables.add(SSTableReader.open(file, sequence));
            nextSequence = Math.max(nextSequence, sequence + 1);
        }
        sstables.sort(Comparator.comparingLong(SSTableReader::sequence).reversed());
    }

    /** Closes whatever a failed open managed to open, then releases the lock. */
    private void closeAfterFailedOpen(Throwable cause) {
        for (SSTableReader table : sstables) {
            try {
                table.close();
            } catch (Throwable e) {
                cause.addSuppressed(e);
            }
        }
        sstables.clear();
        try {
            releaseDirectoryLock();
        } catch (Throwable e) {
            cause.addSuppressed(e);
        }
    }

    private void recoverFromWal() throws IOException {
        Path walPath = dir.resolve(WAL_FILE);
        WriteAheadLog.replay(walPath, (key, value) -> memtable.put(key, value));
        wal = new WriteAheadLog(walPath);
    }

    private void maybeFlush() throws IOException {
        if (memtable.sizeBytes() >= config.memtableFlushBytes) {
            flushMemtable();
        }
    }

    private void flushMemtable() throws IOException {
        if (memtable.isEmpty()) {
            return;
        }
        long sequence = nextSequence++;
        Path file = sstablePath(sequence);
        SSTableWriter.write(file, memtable.iterator(), memtable.count());
        sstables.add(0, SSTableReader.open(file, sequence));
        memtable = new SkipListMemtable();
        // The flushed SSTable is fsynced, so the WAL covering it can go.
        wal.rotate();
        if (sstables.size() >= config.compactionThreshold) {
            compactAll(Integer.MAX_VALUE);
        }
    }

    private boolean needsCompaction() throws IOException {
        return sstables.size() > 1 || (sstables.size() == 1 && hasTombstone(sstables.get(0)));
    }

    /**
     * Merges every table into one. The old tables are deleted oldest first, so a crash
     * part-way through leaves only the newest of them: a table that still holds an old
     * value always comes with every newer table, including the one whose tombstone hides
     * that value. {@code maxDeletes} below the number of files stops the cleanup there,
     * for {@link #compactAndCrash(int)}.
     */
    private void compactAll(int maxDeletes) throws IOException {
        long sequence = nextSequence++;
        Path outputFile = sstablePath(sequence);
        Compactor.compact(sstables, outputFile);

        SSTableReader compacted = SSTableReader.open(outputFile, sequence);
        List<SSTableReader> old = new ArrayList<>(sstables);
        old.sort(Comparator.comparingLong(SSTableReader::sequence));
        sstables.clear();
        if (compacted.entryCount() > 0) {
            sstables.add(compacted);
        } else {
            // Every key was deleted: an empty table would only cost a file and a lookup.
            old.add(compacted);
        }
        // Close before delete — Windows refuses to delete open files.
        for (SSTableReader table : old) {
            table.close();
        }
        int deleted = 0;
        for (SSTableReader table : old) {
            if (deleted++ == maxDeletes) {
                return;
            }
            Files.deleteIfExists(table.path());
        }
    }

    /**
     * Reads the table once without writing anything, so compact() only
     * rewrites a single table when there is a tombstone to drop.
     */
    private static boolean hasTombstone(SSTableReader table) throws IOException {
        try (SSTableReader.DataIterator entries = table.iterator()) {
            while (entries.hasNext()) {
                if (entries.next().isTombstone()) {
                    return true;
                }
            }
        }
        return false;
    }

    private Path sstablePath(long sequence) {
        return dir.resolve(String.format("%s%016d%s", SSTABLE_PREFIX, sequence, SSTABLE_SUFFIX));
    }

    private static byte[] copyValue(byte[] value) {
        return value == null ? null : value.clone();
    }

    private static Entry copyEntry(Entry entry) {
        return new Entry(entry.key(), copyValue(entry.value()));
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("engine is closed");
        }
    }

    private static void requireValidKey(String key, String name) {
        if (key == null) {
            throw new IllegalArgumentException(name + " must be non-null");
        }
        int len = key.length();
        for (int i = 0; i < len; i++) {
            char c = key.charAt(i);
            if (Character.isSurrogate(c)) {
                if (!Character.isHighSurrogate(c)
                        || i + 1 >= len
                        || !Character.isLowSurrogate(key.charAt(i + 1))) {
                    throw new IllegalArgumentException(
                            name + " must be valid Unicode (unpaired surrogate at index " + i + ")");
                }
                i++;
            }
        }
    }
}
