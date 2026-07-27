package io.streamplatform.benchmark;

/** A growable bitset for tracking which sequence numbers were acked/consumed. */
final class GrowingBitset {

    private long[] words = new long[1024];
    private long maxSet = -1;

    /** Sets the bit; returns true if it was already set (a duplicate). */
    synchronized boolean set(long index) {
        int word = (int) (index >>> 6);
        if (word >= words.length) {
            int newSize = Math.max(words.length * 2, word + 1024);
            long[] grown = new long[newSize];
            System.arraycopy(words, 0, grown, 0, words.length);
            words = grown;
        }
        long mask = 1L << (index & 63);
        boolean wasSet = (words[word] & mask) != 0;
        words[word] |= mask;
        maxSet = Math.max(maxSet, index);
        return wasSet;
    }

    synchronized long cardinality() {
        long count = 0;
        for (long word : words) count += Long.bitCount(word);
        return count;
    }

    /** Number of bits set in this bitset but missing from {@code other}. */
    synchronized long countMissingFrom(GrowingBitset other) {
        synchronized (other) {
            long missing = 0;
            for (int i = 0; i < words.length; i++) {
                long otherWord = i < other.words.length ? other.words[i] : 0;
                missing += Long.bitCount(words[i] & ~otherWord);
            }
            return missing;
        }
    }

    synchronized long maxSetIndex() {
        return maxSet;
    }
}
