package com.sidhvik.flashkv.sstable;

import com.sidhvik.flashkv.core.Entry;
import com.sidhvik.flashkv.filter.BloomFilter;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Writes a sorted run of entries into an immutable SSTable file.
 *
 * File layout:
 *   data block   — entries in key order: [keyLen][key][valLen][val]
 *                  (valLen == -1 encodes a tombstone)
 *   index block  — every SPARSE_EVERY-th key with its file offset
 *   bloom block  — serialized bloom filter over all keys
 *   footer       — [indexOffset:long][bloomOffset:long][entryCount:int][magic:int]
 *
 * The sparse index keeps memory usage tiny (one key per block) while still
 * letting a reader binary-search to within SPARSE_EVERY entries of any key.
 */
public final class SSTableWriter {

    public static final int MAGIC = 0xF1A5_4B01;
    public static final int SPARSE_EVERY = 16;
    public static final int BITS_PER_KEY = 10;
    /** Ending of a table that is still being written. Such a file is never read. */
    public static final String TEMP_SUFFIX = ".tmp";

    private SSTableWriter() {
    }

    /**
     * Streams entries (which must arrive in strictly ascending key order)
     * into the target file and fsyncs before returning. The table is written
     * under a temporary name and renamed only once it is complete, so a crash
     * can never leave a half-written file under the final name.
     */
    public static void write(Path file, Iterator<Entry> entries, int estimatedCount) throws IOException {
        Path temp = file.resolveSibling(file.getFileName() + TEMP_SUFFIX);
        try {
            writeTo(temp, entries, estimatedCount);
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE);
        } catch (Throwable e) {
            try {
                Files.deleteIfExists(temp);
            } catch (IOException deleteFailure) {
                e.addSuppressed(deleteFailure);
            }
            throw e;
        }
        try {
            syncDirectory(file.toAbsolutePath().getParent());
        } catch (Throwable e) {
            // The table has its final name, but the caller will not record it, so a later open
            // would load it next to data that has moved on. Remove it: the WAL or the older
            // tables still hold everything in it.
            try {
                Files.deleteIfExists(file);
            } catch (IOException deleteFailure) {
                e.addSuppressed(deleteFailure);
            }
            throw e;
        }
    }

    /** Makes the rename itself durable. Windows cannot open a folder for this, so it is skipped there. */
    private static void syncDirectory(Path dir) throws IOException {
        if (dir == null || System.getProperty("os.name", "").startsWith("Windows")) {
            return;
        }
        // A FileChannel throws ClosedByInterruptException while the thread's interrupt flag is
        // set (for example after shutdownNow()), and also when the interrupt arrives during force.
        // Clear the flag and try again until the sync is done, then set the flag again.
        boolean interrupted = false;
        try {
            while (true) {
                interrupted |= Thread.interrupted();
                try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
                    channel.force(true);
                    return;
                } catch (ClosedByInterruptException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void writeTo(Path file, Iterator<Entry> entries, int estimatedCount) throws IOException {
        BloomFilter bloom = new BloomFilter(estimatedCount, BITS_PER_KEY);
        List<String> indexKeys = new ArrayList<>();
        List<Long> indexOffsets = new ArrayList<>();

        try (FileOutputStream fileOut = new FileOutputStream(file.toFile())) {
            CountingOutputStream counting = new CountingOutputStream(new BufferedOutputStream(fileOut));
            DataOutputStream out = new DataOutputStream(counting);

            int count = 0;
            while (entries.hasNext()) {
                Entry entry = entries.next();
                if (count % SPARSE_EVERY == 0) {
                    indexKeys.add(entry.key());
                    indexOffsets.add(counting.bytesWritten());
                }
                byte[] keyBytes = entry.key().getBytes(StandardCharsets.UTF_8);
                out.writeInt(keyBytes.length);
                out.write(keyBytes);
                if (entry.isTombstone()) {
                    out.writeInt(-1);
                } else {
                    out.writeInt(entry.value().length);
                    out.write(entry.value());
                }
                bloom.add(keyBytes);
                count++;
            }

            long indexOffset = counting.bytesWritten();
            out.writeInt(indexKeys.size());
            for (int i = 0; i < indexKeys.size(); i++) {
                byte[] keyBytes = indexKeys.get(i).getBytes(StandardCharsets.UTF_8);
                out.writeInt(keyBytes.length);
                out.write(keyBytes);
                out.writeLong(indexOffsets.get(i));
            }

            long bloomOffset = counting.bytesWritten();
            bloom.serialize(out);

            out.writeLong(indexOffset);
            out.writeLong(bloomOffset);
            out.writeInt(count);
            out.writeInt(MAGIC);

            out.flush();
            // Durability point: data must reach disk before the WAL that
            // covers it is discarded.
            fileOut.getFD().sync();
        }
    }

    private static final class CountingOutputStream extends OutputStream {
        private final OutputStream delegate;
        private long bytesWritten = 0;

        CountingOutputStream(OutputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public void write(int b) throws IOException {
            delegate.write(b);
            bytesWritten++;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            delegate.write(b, off, len);
            bytesWritten += len;
        }

        @Override
        public void flush() throws IOException {
            delegate.flush();
        }

        long bytesWritten() {
            return bytesWritten;
        }
    }
}
