package com.spotify.sparkey;

import com.spotify.sparkey.extra.PooledSparkeyReader;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * Entry.getKey() after a lookup must return the looked-up key, not whatever an
 * earlier lookup left behind. Runs against the Java 8 reader (IndexHash), which the
 * public API only returns before Java 22 or in heap-backed mode.
 */
@RunWith(Parameterized.class)
public class EntryKeyTest {

  @Parameterized.Parameters(name = "heapBacked={0} {1}")
  public static Collection<Object[]> data() {
    return Arrays.asList(new Object[][] {
        {false, CompressionType.NONE}, {false, CompressionType.SNAPPY},
        {true, CompressionType.NONE}, {true, CompressionType.SNAPPY},
    });
  }

  @Rule
  public TemporaryFolder folder = new TemporaryFolder();

  private final boolean heapBacked;
  private final CompressionType compression;

  public EntryKeyTest(boolean heapBacked, CompressionType compression) {
    this.heapBacked = heapBacked;
    this.compression = compression;
  }

  @Test
  public void getKeyReturnsTheLookedUpKey() throws IOException {
    File indexFile = folder.newFile("test.spi");
    try (SparkeyWriter writer = Sparkey.createNew(indexFile, compression, 1024)) {
      writer.put("first", "1");
      writer.put("second", "2");
      writer.writeHash();
    }
    try (SparkeyReader reader = SingleThreadedSparkeyReader.open(
        indexFile, Sparkey.getLogFile(indexFile), heapBacked)) {
      for (String key : new String[] {"first", "second", "first"}) {
        SparkeyReader.Entry entry = reader.getAsEntry(key.getBytes(StandardCharsets.UTF_8));
        assertArrayEquals(key.getBytes(StandardCharsets.UTF_8), entry.getKey());
        assertEquals(key, entry.getKeyAsString());
      }
    }
  }

  /**
   * The pooled reader snapshots entries with getKey(), so it inherits whatever getKey()
   * returns. Keys as long as the reader's internal key buffer (the longest key, when at
   * least 1024 bytes) must not alias that buffer, or a later lookup rewrites the snapshot.
   */
  @Test
  public void pooledEntriesKeepTheirKey() throws IOException {
    File indexFile = folder.newFile("pooled.spi");
    String longA = repeat('a', 1500);
    String longB = repeat('b', 1500);
    try (SparkeyWriter writer = Sparkey.createNew(indexFile, compression, 1024)) {
      writer.put("short", "1");
      writer.put(longA, "2");
      writer.put(longB, "3");
      writer.writeHash();
    }
    SparkeyReader base = SingleThreadedSparkeyReader.open(indexFile, Sparkey.getLogFile(indexFile), heapBacked);
    try (SparkeyReader pooled = PooledSparkeyReader.fromReader(base, 1)) {
      SparkeyReader.Entry a = pooled.getAsEntry(longA.getBytes(StandardCharsets.UTF_8));
      assertEquals(longA, a.getKeyAsString());
      SparkeyReader.Entry b = pooled.getAsEntry(longB.getBytes(StandardCharsets.UTF_8));
      assertEquals(longB, b.getKeyAsString());
      assertEquals("an earlier entry must not change", longA, a.getKeyAsString());
      assertEquals("short", pooled.getAsEntry("short".getBytes(StandardCharsets.UTF_8)).getKeyAsString());
    }
  }

  /** Iterator entries are reused, but the keys they returned must not change. */
  @Test
  public void iteratorKeysStayValid() throws IOException {
    File indexFile = folder.newFile("iter.spi");
    String longA = repeat('a', 1500);
    String longB = repeat('b', 1500);
    try (SparkeyWriter writer = Sparkey.createNew(indexFile, compression, 1024)) {
      writer.put(longA, "1");
      writer.put(longB, "2");
      writer.writeHash();
    }
    try (SparkeyReader reader = SingleThreadedSparkeyReader.open(
        indexFile, Sparkey.getLogFile(indexFile), heapBacked)) {
      java.util.List<byte[]> keys = new java.util.ArrayList<>();
      for (SparkeyReader.Entry entry : reader) {
        keys.add(entry.getKey());
      }
      assertEquals(2, keys.size());
      assertEquals(longA, new String(keys.get(0), StandardCharsets.UTF_8));
      assertEquals(longB, new String(keys.get(1), StandardCharsets.UTF_8));
    }
  }

  private static String repeat(char c, int n) {
    char[] chars = new char[n];
    Arrays.fill(chars, c);
    return new String(chars);
  }
}
