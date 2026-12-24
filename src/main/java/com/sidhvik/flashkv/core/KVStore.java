package com.sidhvik.flashkv.core;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;

/**
 * Public API of the storage engine.
 *
 * <p>Keys, values, and scan bounds must be non-null, and keys and scan bounds
 * must be valid Unicode (no unpaired UTF-16 surrogates); implementations reject
 * invalid arguments with {@link IllegalArgumentException}, even on an empty store.
 */
public interface KVStore extends Closeable {

    /**
     * Insert or overwrite a key.
     *
     * @throws IllegalArgumentException if {@code key} or {@code value} is null,
     *                                  or if {@code key} contains an unpaired surrogate
     */
    void put(String key, byte[] value) throws IOException;

    /**
     * Point lookup. Returns null if the key is absent or deleted.
     *
     * @throws IllegalArgumentException if {@code key} is null
     *                                  or contains an unpaired surrogate
     */
    byte[] get(String key) throws IOException;

    /**
     * Delete a key (writes a tombstone).
     *
     * @throws IllegalArgumentException if {@code key} is null
     *                                  or contains an unpaired surrogate
     */
    void delete(String key) throws IOException;

    /**
     * Ordered range scan over [from, to], both bounds inclusive.
     *
     * @throws IllegalArgumentException if {@code from} or {@code to} is null
     *                                  or contains an unpaired surrogate
     */
    List<Entry> scan(String from, String to) throws IOException;
}
