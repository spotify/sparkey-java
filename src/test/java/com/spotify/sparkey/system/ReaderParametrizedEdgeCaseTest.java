package com.spotify.sparkey.system;

import com.spotify.sparkey.CompressionType;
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
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Error paths and unsupported operations, for every reader type and compression.
 * Implementations differ in which exception they throw, so most checks only require
 * that the call fails rather than returning wrong data.
 */
@RunWith(Parameterized.class)
public class ReaderParametrizedEdgeCaseTest {

  private static final int BLOCK_SIZE = 64;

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
  private File dir;
  private File indexFile;
  private byte[] longValue;

  public ReaderParametrizedEdgeCaseTest(ReaderType readerType, CompressionType compression) {
    this.readerType = readerType;
    this.compression = compression;
  }

  @Before
  public void setUp() throws IOException {
    dir = Files.createTempDirectory("sparkey-edge").toFile();
    indexFile = new File(dir, "a.spi");
    longValue = new byte[5 * BLOCK_SIZE];
    for (int i = 0; i < longValue.length; i++) {
      longValue[i] = (byte) i;
    }
    write(indexFile, 1);
  }

  private void write(File index, int seed) throws IOException {
    try (SparkeyWriter writer = Sparkey.createNew(index, compression, BLOCK_SIZE)) {
      writer.setHashSeed(seed);
      writer.put("long".getBytes(StandardCharsets.UTF_8), longValue);
      for (int i = 0; i < 50; i++) {
        writer.put("key" + i, "value" + i);
      }
      writer.writeHash();
    }
  }

  @After
  public void tearDown() {
    File[] files = dir.listFiles();
    if (files != null) {
      for (File f : files) {
        f.delete();
      }
    }
    dir.delete();
  }

  @Test
  public void valueStreamBounds() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      InputStream stream = reader.getAsEntry("long".getBytes(StandardCharsets.UTF_8)).getValueAsStream();
      // negative arguments: throwing or skipping/reading nothing are both valid InputStream behaviour
      try {
        assertTrue(stream.skip(-1) <= 0);
      } catch (IllegalArgumentException expected) {
        // fine
      }
      try {
        assertTrue(stream.read(new byte[1], 0, -1) <= 0);
      } catch (IllegalArgumentException | IndexOutOfBoundsException expected) {
        // fine
      }
      // skip across several compression blocks, then read the rest
      assertEquals(3 * BLOCK_SIZE, stream.skip(3 * BLOCK_SIZE));
      byte[] rest = new byte[longValue.length - 3 * BLOCK_SIZE];
      assertEquals(rest.length, stream.read(rest));
      assertEquals(longValue[longValue.length - 1], rest[rest.length - 1]);
      // at the end: either the InputStream convention (-1 / 0) or an EOFException
      assertEndOfStream(stream);
      // mark/reset are optional on InputStream; exercise them without assuming support
      if (stream.markSupported()) {
        stream.mark(1);
        stream.reset();
      } else {
        try {
          stream.mark(1);
          stream.reset();
        } catch (UnsupportedOperationException | IOException expected) {
          // fine
        }
      }
      stream.close();
    }
  }

  private static void assertEndOfStream(InputStream stream) {
    try {
      assertEquals(-1, stream.read());
    } catch (IOException expected) {
      // EOFException is also accepted
    }
    try {
      assertEquals(-1, stream.read(new byte[4], 0, 4));
    } catch (IOException expected) {
      // fine
    }
    try {
      assertEquals(0, stream.skip(4));
    } catch (IOException expected) {
      // fine
    }
  }

  @Test
  public void iteratorRemoveIsUnsupported() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      Iterator<SparkeyReader.Entry> it = reader.iterator();
      assertTrue(it.hasNext());
      it.next();
      assertThrows(UnsupportedOperationException.class, it::remove);
    }
  }

  @Test
  public void useAfterClose() throws IOException {
    SparkeyReader reader = readerType.open(indexFile);
    reader.close();
    try {
      reader.getAsString("key1");
      fail("lookup on a closed reader must fail");
    } catch (IOException | RuntimeException expected) {
      // SparkeyReaderClosedException or IllegalStateException, depending on the reader
    }
  }

  @Test
  public void mismatchedLogIsRejected() throws IOException {
    // an index written for another log, with the same name pattern
    File other = new File(dir, "b.spi");
    write(other, 2);
    Files.copy(Sparkey.getLogFile(other).toPath(), Sparkey.getLogFile(indexFile).toPath(),
        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    assertOpenFails();
  }

  @Test
  public void truncatedIndexIsRejected() throws IOException {
    try (RandomAccessFile f = new RandomAccessFile(indexFile, "rw")) {
      f.setLength(f.length() - 1);
    }
    assertOpenFails();
  }

  @Test
  public void missingFilesAreRejected() {
    assertTrue(Sparkey.getLogFile(indexFile).delete());
    assertOpenFails();
  }

  private void assertOpenFails() {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      // some readers only validate lazily; a lookup must then fail instead
      reader.getAsString("key1");
      fail("opening or reading a broken sparkey pair must fail");
    } catch (IOException | RuntimeException expected) {
      // fine
    }
  }

  @Test
  public void readerToString() throws IOException {
    try (SparkeyReader reader = readerType.open(indexFile)) {
      assertTrue(reader.toString().length() > 0);
    }
  }
}
