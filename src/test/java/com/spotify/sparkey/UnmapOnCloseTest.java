package com.spotify.sparkey;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assume.assumeTrue;

/**
 * Regression test for https://github.com/spotify/sparkey-java/issues/82
 *
 * Windows refuses to rename or move a file while it is memory mapped, so every mapping
 * must be released when the writer or reader is closed, not later by the GC.
 * Linux allows renaming mapped files, so this test checks /proc/self/maps instead.
 */
@RunWith(Parameterized.class)
public class UnmapOnCloseTest {

  private static final Path PROC_MAPS = Paths.get("/proc/self/maps");

  @Parameterized.Parameters(name = "{0} {1}")
  public static Collection<Object[]> data() {
    List<Object[]> params = new ArrayList<>();
    for (SparkeyWriter.ConstructionMethod method : SparkeyWriter.ConstructionMethod.values()) {
      for (CompressionType compression : CompressionType.values()) {
        params.add(new Object[] {method, compression});
      }
    }
    return params;
  }

  @Rule
  public TemporaryFolder folder = new TemporaryFolder();

  private final SparkeyWriter.ConstructionMethod method;
  private final CompressionType compression;

  public UnmapOnCloseTest(SparkeyWriter.ConstructionMethod method, CompressionType compression) {
    this.method = method;
    this.compression = compression;
  }

  @Test
  public void writeHashReleasesMappings() throws IOException {
    assumeTrue("needs /proc/self/maps", Files.isReadable(PROC_MAPS));
    File dir = folder.newFolder();
    File indexFile = new File(dir, "records.spi");

    try (SparkeyWriter writer = Sparkey.createNew(indexFile, compression, 1024)) {
      writer.setConstructionMethod(method);
      for (int i = 0; i < 1000; i++) {
        writer.put("key" + i, "value" + i);
      }
      writer.writeHash();
    }
    assertEquals(Arrays.asList(), mappedFilesIn(dir));
  }

  @Test
  public void readerCloseReleasesMappings() throws IOException {
    assumeTrue("needs /proc/self/maps", Files.isReadable(PROC_MAPS));
    File dir = folder.newFolder();
    File indexFile = new File(dir, "records.spi");

    try (SparkeyWriter writer = Sparkey.createNew(indexFile, compression, 1024)) {
      writer.setConstructionMethod(method);
      writer.put("key", "value");
      writer.writeHash();
    }
    try (SparkeyReader reader = Sparkey.open(indexFile)) {
      assertEquals("value", reader.getAsString("key"));
    }
    assertEquals(Arrays.asList(), mappedFilesIn(dir));
  }

  private static List<String> mappedFilesIn(File dir) throws IOException {
    String prefix = dir.getCanonicalPath() + File.separator;
    List<String> mapped = new ArrayList<>();
    for (String line : Files.readAllLines(PROC_MAPS, StandardCharsets.UTF_8)) {
      int idx = line.indexOf(prefix);
      if (idx >= 0) {
        mapped.add(line.substring(idx));
      }
    }
    return mapped;
  }
}
