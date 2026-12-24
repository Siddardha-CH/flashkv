package com.sidhvik.flashkv.wal;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.BiConsumer;
import java.util.zip.CRC32;

/**
 * Write-ahead log: every mutation is appended here before it touches the
 * memtable, so a crash never loses acknowledged writes — on restart the log
 * is replayed to rebuild the memtable.
 *
 * Record layout: [payloadLen:int][crc32:int][payload]
 * Payload layout: [keyLen:int][keyBytes][valueLen:int][valueBytes]
 * where valueLen == -1 encodes a tombstone (delete).
 *
 * The CRC lets replay detect a torn write at the tail (crash mid-append) and
 * stop cleanly instead of reading garbage.
 */
public final class WriteAheadLog implements Closeable {

    private static final int MAX_SANE_RECORD_BYTES = 64 * 1024 * 1024;

    private final Path path;
    private DataOutputStream out;

    public WriteAheadLog(Path path) throws IOException {
        this.path = path;
        openForAppend();
    }

    /** Append one mutation. A null value records a tombstone. */
    public void append(String key, byte[] value) throws IOException {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        long payloadSize = 2L * Integer.BYTES + keyBytes.length + (value == null ? 0 : value.length);
        if (payloadSize > MAX_SANE_RECORD_BYTES) {
            throw new IllegalArgumentException("WAL payload exceeds the limit of "
                    + MAX_SANE_RECORD_BYTES + " bytes");
        }

        ByteArrayOutputStream payloadBuffer = new ByteArrayOutputStream((int) payloadSize);
        DataOutputStream payload = new DataOutputStream(payloadBuffer);
        payload.writeInt(keyBytes.length);
        payload.write(keyBytes);
        if (value == null) {
            payload.writeInt(-1);
        } else {
            payload.writeInt(value.length);
            payload.write(value);
        }
        byte[] bytes = payloadBuffer.toByteArray();

        CRC32 crc = new CRC32();
        crc.update(bytes);

        out.writeInt(bytes.length);
        out.writeInt((int) crc.getValue());
        out.write(bytes);
        out.flush();
    }

    /**
     * Replay all intact records into the consumer, stopping at the first
     * torn or corrupt record. Returns the number of records replayed.
     */
    public static int replay(Path path, BiConsumer<String, byte[]> consumer) throws IOException {
        if (!Files.exists(path)) {
            return 0;
        }
        int replayed = 0;
        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(new FileInputStream(path.toFile())))) {
            while (true) {
                int length;
                try {
                    length = in.readInt();
                } catch (EOFException endOfLog) {
                    break;
                }
                if (length <= 0 || length > MAX_SANE_RECORD_BYTES) {
                    break;
                }
                int storedCrc;
                byte[] payload = new byte[length];
                try {
                    storedCrc = in.readInt();
                    in.readFully(payload);
                } catch (EOFException tornWrite) {
                    break;
                }
                CRC32 crc = new CRC32();
                crc.update(payload);
                if ((int) crc.getValue() != storedCrc) {
                    break;
                }

                DataInputStream record = new DataInputStream(new java.io.ByteArrayInputStream(payload));
                byte[] keyBytes = new byte[record.readInt()];
                record.readFully(keyBytes);
                int valueLength = record.readInt();
                byte[] value = null;
                if (valueLength >= 0) {
                    value = new byte[valueLength];
                    record.readFully(value);
                }
                consumer.accept(new String(keyBytes, StandardCharsets.UTF_8), value);
                replayed++;
            }
        }
        return replayed;
    }

    /**
     * Discard the log and start a fresh one. Called after the memtable it
     * covers has been durably flushed to an SSTable.
     */
    public void rotate() throws IOException {
        out.close();
        Files.deleteIfExists(path);
        openForAppend();
    }

    @Override
    public void close() throws IOException {
        out.close();
    }

    private void openForAppend() throws IOException {
        out = new DataOutputStream(
                new BufferedOutputStream(new FileOutputStream(path.toFile(), true)));
    }
}
