package com.spotify.sparkey.system;

import com.spotify.sparkey.CompressionType;
import com.spotify.sparkey.LoadMode;
import com.spotify.sparkey.LoadResult;
import com.spotify.sparkey.Sparkey;
import com.spotify.sparkey.SparkeyReader;
import com.spotify.sparkey.SparkeyWriter;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.Executor;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Exercises the whole SparkeyReader API against every reader implementation and
 * compression type, so that no implementation is only covered through getAsString.
 */
@RunWith(Parameterized.class)
public class ReaderParametrizedApiTest {

  private static final Executor SAME_THREAD = Runnable::run;
  // Small blocks so compressed logs hold several entries per block and values span blocks.
  private static final int BLOCK_SIZE = 64;
  private static final int NUM_KEYS = 200;

  @Parameterized.Parameters(name = "{0} {1}")
  public static Collection<Object[]> data() {
    List<Object[]> params = new ArrayList<>();
    for (CompressionType compression : CompressionType.values()) {
      for (ReaderType readerType : ReaderType.getAvailableFor(compression)) {
        params.add(new Object[] {readerType, compression});
      }
    }
    return params;
  }

  private final ReaderType readerType;
  private final CompressionType compression;
  private File indexFile;
  private File logFile;
  private Map<String, byte[]> expected;

  public ReaderParametrizedApiTest(ReaderType readerType, CompressionType compression) {
    this.readerType = readerType;
    this.compression = compression;
  }

  @Before
  public void setUp() throws IOException {
    indexFile = File.createTempFile("sparkey-api", ".spi");
    logFile = Sparkey.getLogFile(indexFile);
    indexFile.deleteOnExit();
    logFile.deleteOnExit();

    expected = new HashMap<>();
    try (SparkeyWriter writer = Sparkey.createNew(indexFile, compression, BLOCK_SIZE)) {
      for (int i = 0; i < NUM_KEYS; i++) {
        String key = "key" + i;
        byte[] value = value(i);
        writer.put(key.getBytes(StandardCharsets.UTF_8), value);
        expected.put(key, value);
      }
      // overwrite and delete, so the log holds dead entries the readers must skip
      for (int i = 0; i < NUM_KEYS; i += 10) {
        String key = "key" + i;
        byte[] value = ("updated" + i).getBytes(StandardCharsets.UTF_8);
        writer.put(key.getBytes(StandardCharsets.UTF_8), value);
        expected.put(key, value);
      }
      for (int i = 5; i < NUM_KEYS; i += 10) {
        writer.delete("key" + i);
        expected.remove("key" + i);
      }
      writer.writeHash();
    }
  }

  @After
  public void tearDown() {
    indexFile.delete();
    logFile.delete();
  }

  /** Values of varying length: empty, short, and longer than a compression block. */
  private static byte[] value(int i) {
    int len = (i * 37) % 300;
    byte[] value = new byte[len];
    for (int j = 0; j < len; j++) {
      value[j] = (byte) (i + j);
    }
    return value;
  }

  @Test
  public void lookups() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      for (int i = 0; i < NUM_KEYS; i++) {
        String key = "key" + i;
        byte[] value = expected.get(key);
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        if (value == null) {
          assertNull(reader.getAsByteArray(keyBytes));
          assertNull(reader.getAsEntry(keyBytes));
          assertNull(reader.getAsString(key));
          continue;
        }
        assertArrayEquals(value, reader.getAsByteArray(keyBytes));
        assertEquals(new String(value, StandardCharsets.UTF_8), reader.getAsString(key));
        // An entry streams from the reader, so each value accessor gets its own lookup.
        checkEntry(reader.getAsEntry(keyBytes), key, value);
        assertEquals(new String(value, StandardCharsets.UTF_8), reader.getAsEntry(keyBytes).getValueAsString());
      }
      assertNull(reader.getAsByteArray("missing".getBytes(StandardCharsets.UTF_8)));
    }
  }

  @Test
  public void valueStream() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      // key8 has a value spanning several compression blocks
      byte[] value = expected.get("key8");
      assertTrue(value.length > 2 * BLOCK_SIZE);
      SparkeyReader.Entry entry = reader.getAsEntry("key8".getBytes(StandardCharsets.UTF_8));
      try (InputStream stream = entry.getValueAsStream()) {
        assertEquals(value.length, stream.available());
        assertEquals(value[0] & 0xFF, stream.read());
        assertEquals(10, stream.skip(10));
        byte[] buf = new byte[value.length - 11];
        assertEquals(buf.length, stream.read(buf, 0, buf.length));
        assertArrayEquals(Arrays.copyOfRange(value, 11, value.length), buf);
        assertEquals(0, stream.available());
      }
    }
  }

  /** readAllBytes() relies on the stream reporting the end with -1. */
  @Test
  public void valueStreamReadAllBytes() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      for (Map.Entry<String, byte[]> e : expected.entrySet()) {
        SparkeyReader.Entry entry = reader.getAsEntry(e.getKey().getBytes(StandardCharsets.UTF_8));
        try (InputStream stream = entry.getValueAsStream()) {
          assertArrayEquals(e.getKey(), e.getValue(), stream.readAllBytes());
          assertEquals(-1, stream.read());
        }
      }
    }
  }

  /** Values left partly read must not leak into the next iterator entry. */
  @Test
  public void iteratorSkipsUnreadValues() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      Map<String, Integer> firstBytes = new HashMap<>();
      for (SparkeyReader.Entry entry : reader) {
        int first = entry.getValueAsStream().read();
        firstBytes.put(entry.getKeyAsString(), first);
      }
      assertEquals(expected.keySet(), firstBytes.keySet());
      for (Map.Entry<String, byte[]> e : expected.entrySet()) {
        int want = e.getValue().length == 0 ? -1 : e.getValue()[0] & 0xFF;
        assertEquals(e.getKey(), want, (int) firstBytes.get(e.getKey()));
      }
    }
  }

  @Test
  public void iterator() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      Map<String, byte[]> seen = new HashMap<>();
      Iterator<SparkeyReader.Entry> it = reader.iterator();
      while (it.hasNext()) {
        assertTrue("hasNext must be idempotent", it.hasNext());
        SparkeyReader.Entry entry = it.next();
        assertEquals(SparkeyReader.Type.PUT, entry.getType());
        String key = entry.getKeyAsString();
        assertArrayEquals(key.getBytes(StandardCharsets.UTF_8), entry.getKey());
        assertEquals(key.length(), entry.getKeyLength());
        long valueLength = entry.getValueLength();
        // alternate between the byte[] and the stream accessor to exercise both
        byte[] value;
        if (seen.size() % 2 == 0) {
          value = entry.getValue();
        } else {
          try (InputStream stream = entry.getValueAsStream()) {
            value = stream.readAllBytes();
          }
        }
        assertEquals(valueLength, value.length);
        seen.put(key, value);
      }
      assertEquals(expected.keySet(), seen.keySet());
      for (Map.Entry<String, byte[]> e : expected.entrySet()) {
        assertArrayEquals(e.getKey(), e.getValue(), seen.get(e.getKey()));
      }
      try {
        it.next();
        fail("next() after the end must throw");
      } catch (NoSuchElementException expectedException) {
        // expected
      }
    }
  }

  @Test
  public void headersAndSizes() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      assertEquals(expected.size(), reader.getIndexHeader().getNumEntries());
      assertEquals(compression, reader.getLogHeader().getCompressionType());
      assertEquals(indexFile.length() + logFile.length(), reader.getTotalBytes());
      assertTrue(reader.getLoadedBytes() >= 0);
    }
  }

  @Test
  public void loadModes() throws IOException, InterruptedException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      for (LoadMode mode : LoadMode.values()) {
        LoadResult result = reader.load(mode, SAME_THREAD);
        result.await();
        assertTrue(mode.toString(), result.isDone());
        // mlock may be refused without privileges; it must not break lookups
        result.locked();
      }
      reader.load().await();
      assertArrayEquals(expected.get("key2"), reader.getAsByteArray("key2".getBytes(StandardCharsets.UTF_8)));
    }
  }

  @Test
  public void duplicate() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      // Only the original is closed: closing a duplicate closes the shared files in some
      // implementations, and the SparkeyReader contract does not say which is right.
      SparkeyReader copy = reader.duplicate();
      assertNotNull(copy);
      assertArrayEquals(expected.get("key3"), copy.getAsByteArray("key3".getBytes(StandardCharsets.UTF_8)));
      assertArrayEquals(expected.get("key4"), reader.getAsByteArray("key4".getBytes(StandardCharsets.UTF_8)));
    }
  }

  private static void checkEntry(SparkeyReader.Entry entry, String key, byte[] value) throws IOException {
    assertNotNull(entry);
    assertEquals(SparkeyReader.Type.PUT, entry.getType());
    assertEquals(key.length(), entry.getKeyLength());
    assertArrayEquals(key.getBytes(StandardCharsets.UTF_8), entry.getKey());
    assertEquals(key, entry.getKeyAsString());
    assertEquals(value.length, entry.getValueLength());
    assertArrayEquals(value, entry.getValue());
  }
}
