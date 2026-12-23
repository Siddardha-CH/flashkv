package com.sidhvik.flashkv.sstable;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.core.SearchResult;
import com.sidhvik.flashkv.filter.BloomFilter;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * Reader over one immutable SSTable file.
 *
 * On open it loads only the sparse index and bloom filter into memory
 * (the data block stays on disk). A point lookup is:
 *
 *   1. Bloom filter check — O(k), rejects ~99% of absent keys with no I/O.
 *   2. Binary search of the sparse index — O(log(n / SPARSE_EVERY)).
 *   3. One block read + linear scan of at most SPARSE_EVERY entries.
 */
public final class SSTableReader implements Closeable {

    private static final int FOOTER_BYTES = 8 + 8 + 4 + 4;

    private final Path path;
    private final long sequence;
    private final RandomAccessFile file;
    private final long indexOffset;
    private final int entryCount;
    private final String[] indexKeys;
    private final long[] indexOffsets;
    private final BloomFilter bloom;

    private SSTableReader(Path path, long sequence, RandomAccessFile file, long indexOffset,
                          int entryCount, String[] indexKeys, long[] indexOffsets, BloomFilter bloom) {
        this.path = path;
        this.sequence = sequence;
        this.file = file;
        this.indexOffset = indexOffset;
        this.entryCount = entryCount;
        this.indexKeys = indexKeys;
        this.indexOffsets = indexOffsets;
        this.bloom = bloom;
    }

    public static SSTableReader open(Path path, long sequence) throws IOException {
        RandomAccessFile file = new RandomAccessFile(path.toFile(), "r");
        try {
            long length = file.length();
            if (length < FOOTER_BYTES) {
                throw new IOException("SSTable too small: " + path);
            }
            file.seek(length - FOOTER_BYTES);
            long indexOffset = file.readLong();
            long bloomOffset = file.readLong();
            int entryCount = file.readInt();
            int magic = file.readInt();
            if (magic != SSTableWriter.MAGIC) {
                throw new IOException("Bad SSTable magic in " + path);
            }

            file.seek(indexOffset);
            int indexSize = file.readInt();
            String[] indexKeys = new String[indexSize];
            long[] indexOffsets = new long[indexSize];
            for (int i = 0; i < indexSize; i++) {
                byte[] keyBytes = new byte[file.readInt()];
                file.readFully(keyBytes);
                indexKeys[i] = new String(keyBytes, StandardCharsets.UTF_8);
                indexOffsets[i] = file.readLong();
            }

            file.seek(bloomOffset);
            byte[] bloomBytes = new byte[(int) (length - FOOTER_BYTES - bloomOffset)];
            file.readFully(bloomBytes);
            BloomFilter bloom = BloomFilter.deserialize(
                    new DataInputStream(new ByteArrayInputStream(bloomBytes)));

            return new SSTableReader(path, sequence, file, indexOffset, entryCount,
                    indexKeys, indexOffsets, bloom);
        } catch (Throwable e) {
            // A damaged table can also fail with, say, a negative array size, or ask
            // for an array so big that it runs out of memory.
            try {
                file.close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw e;
        }
    }

    public SearchResult get(String key) throws IOException {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        if (!bloom.mightContain(keyBytes)) {
            return SearchResult.notFound();
        }
        int blockIndex = floorIndex(key);
        if (blockIndex < 0) {
            return SearchResult.notFound();
        }

        byte[] block = readBlock(blockIndex);
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(block));
        while (in.available() > 0) {
            byte[] entryKeyBytes = new byte[in.readInt()];
            in.readFully(entryKeyBytes);
            String entryKey = new String(entryKeyBytes, StandardCharsets.UTF_8);
            int valueLength = in.readInt();
            byte[] value = null;
            if (valueLength >= 0) {
                value = new byte[valueLength];
                in.readFully(value);
            }
            int cmp = entryKey.compareTo(key);
            if (cmp == 0) {
                return value == null ? SearchResult.tombstone() : SearchResult.found(value);
            }
            if (cmp > 0) {
                break;
            }
        }
        return SearchResult.notFound();
    }

    /** Sequential iterator over the whole data block, tombstones included. */
    public DataIterator iterator() throws IOException {
        return new DataIterator(path, indexOffset, null, null);
    }

    /**
     * Iterator over from <= key <= to. Uses the sparse index to seek near
     * `from` instead of scanning from the start of the file.
     */
    public DataIterator rangeIterator(String from, String to) throws IOException {
        int blockIndex = floorIndex(from);
        long startOffset = blockIndex < 0 ? 0 : indexOffsets[blockIndex];
        return new DataIterator(path, indexOffset, from, to, startOffset);
    }

    public long sequence() {
        return sequence;
    }

    public int entryCount() {
        return entryCount;
    }

    public Path path() {
        return path;
    }

    @Override
    public void close() throws IOException {
        file.close();
    }

    /** Rightmost sparse-index slot whose key is <= target, or -1 if none. */
    private int floorIndex(String key) {
        int low = 0;
        int high = indexKeys.length - 1;
        int result = -1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            if (indexKeys[mid].compareTo(key) <= 0) {
                result = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return result;
    }

    private byte[] readBlock(int blockIndex) throws IOException {
        long start = indexOffsets[blockIndex];
        long end = blockIndex + 1 < indexOffsets.length ? indexOffsets[blockIndex + 1] : indexOffset;
        byte[] block = new byte[(int) (end - start)];
        synchronized (file) {
            file.seek(start);
            file.readFully(block);
        }
        return block;
    }

    /**
     * Streaming iterator over the data block with its own file handle, so it
     * never disturbs the shared random-access handle used by point lookups.
     */
    public static final class DataIterator implements Iterator<Entry>, Closeable {
        private final DataInputStream in;
        private final long dataEnd;
        private final String toInclusive;
        private long position;
        private Entry nextEntry;
        private boolean closed;

        private DataIterator(Path path, long dataEnd, String fromInclusive, String toInclusive)
                throws IOException {
            this(path, dataEnd, fromInclusive, toInclusive, 0);
        }

        private DataIterator(Path path, long dataEnd, String fromInclusive, String toInclusive,
                             long startOffset) throws IOException {
            this.dataEnd = dataEnd;
            this.toInclusive = toInclusive;
            this.in = new DataInputStream(new BufferedInputStream(new FileInputStream(path.toFile())));
            in.skipNBytes(startOffset);
            this.position = startOffset;
            advance(fromInclusive);
        }

        private void advance(String fromInclusive) throws IOException {
            while (position < dataEnd) {
                int keyLength = in.readInt();
                byte[] keyBytes = new byte[keyLength];
                in.readFully(keyBytes);
                int valueLength = in.readInt();
                byte[] value = null;
                if (valueLength >= 0) {
                    value = new byte[valueLength];
                    in.readFully(value);
                }
                position += 4 + keyLength + 4 + Math.max(0, valueLength);
                String key = new String(keyBytes, StandardCharsets.UTF_8);
                if (fromInclusive != null && key.compareTo(fromInclusive) < 0) {
                    continue;
                }
                if (toInclusive != null && key.compareTo(toInclusive) > 0) {
                    break;
                }
                nextEntry = new Entry(key, value);
                return;
            }
            nextEntry = null;
            close();
        }

        @Override
        public boolean hasNext() {
            return nextEntry != null;
        }

        @Override
        public Entry next() {
            if (nextEntry == null) {
                throw new NoSuchElementException();
            }
            Entry current = nextEntry;
            try {
                advance(null);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return current;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            try {
                in.close();
            } catch (IOException ignored) {
                // Best effort: the stream is read-only.
            }
        }
    }
}
