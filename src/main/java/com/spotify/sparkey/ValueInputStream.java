/*
 * Copyright (c) 2026 Spotify AB
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.spotify.sparkey;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;

/**
 * The value of an entry as an {@link InputStream}, reading from the reader's or iterator's
 * position in the log, which is shared and reused for the next entry.
 *
 * <p>Follows the {@link InputStream} contract: once the value is exhausted, reads return
 * -1 and skips return 0. Mark and reset are not supported. Closing it does nothing, since
 * the underlying data is owned by the reader.
 */
abstract class ValueInputStream extends InputStream {
  private long remaining;

  static ValueInputStream of(final BlockRandomInput input) {
    return new ValueInputStream() {
      @Override
      int readByte() throws IOException {
        return input.readUnsignedByte();
      }

      @Override
      void readFully(byte[] b, int off, int len) throws IOException {
        input.readFully(b, off, len);
      }

      @Override
      void skipFully(long n) throws IOException {
        input.skipBytes(n);
      }
    };
  }

  static ValueInputStream of(final InputStream input) {
    return new ValueInputStream() {
      @Override
      int readByte() throws IOException {
        int b = input.read();
        if (b < 0) {
          throw new EOFException();
        }
        return b;
      }

      @Override
      void readFully(byte[] b, int off, int len) throws IOException {
        while (len > 0) {
          int n = input.read(b, off, len);
          if (n < 0) {
            throw new EOFException();
          }
          off += n;
          len -= n;
        }
      }

      @Override
      void skipFully(long n) throws IOException {
        while (n > 0) {
          long skipped = input.skip(n);
          if (skipped > 0) {
            n -= skipped;
          } else {
            readByte();
            n--;
          }
        }
      }
    };
  }

  /** Reads one byte that the log is known to contain. */
  abstract int readByte() throws IOException;

  /** Reads exactly len bytes that the log is known to contain. */
  abstract void readFully(byte[] b, int off, int len) throws IOException;

  /** Skips exactly n bytes that the log is known to contain. */
  abstract void skipFully(long n) throws IOException;

  /** Starts a new value of the given length at the current position. */
  void setRemaining(long remaining) {
    this.remaining = remaining;
  }

  /** Moves past whatever is left of the value, to the start of the next entry. */
  void skipRemaining() throws IOException {
    skipFully(remaining);
    remaining = 0;
  }

  /** Reads the whole rest of the value, which must be exactly the size of the array. */
  byte[] readRemaining(int size) throws IOException {
    if (remaining != size) {
      // Part of the value was already read through the stream
      throw new EOFException(
          "The value stream has " + remaining + " bytes left, expected " + size);
    }
    byte[] res = new byte[size];
    readFully(res, 0, size);
    remaining = 0;
    return res;
  }

  @Override
  public int read() throws IOException {
    if (remaining <= 0) {
      return -1;
    }
    int b = readByte();
    remaining--;
    return b;
  }

  @Override
  public int read(byte[] b, int off, int len) throws IOException {
    if (off < 0 || len < 0 || len > b.length - off) {
      throw new IndexOutOfBoundsException(
          "off=" + off + ", len=" + len + ", length=" + b.length);
    }
    if (len == 0) {
      return 0;
    }
    if (remaining <= 0) {
      return -1;
    }
    int n = (int) Math.min(len, remaining);
    readFully(b, off, n);
    remaining -= n;
    return n;
  }

  @Override
  public long skip(long n) throws IOException {
    if (n <= 0) {
      return 0;
    }
    long k = Math.min(n, remaining);
    skipFully(k);
    remaining -= k;
    return k;
  }

  @Override
  public int available() {
    return (int) Math.min(remaining, Integer.MAX_VALUE);
  }
}
