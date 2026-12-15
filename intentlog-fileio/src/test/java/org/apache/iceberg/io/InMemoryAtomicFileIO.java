/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.io;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * In-memory {@link SupportsAtomicOperations} with the preconditions of real object storage.
 *
 * <p>Every write gives the object a fresh generation, like a GCS generation or an S3 ETag. An
 * {@link InputFile} binds to the generation it first observes ({@code exists}, {@code getLength},
 * or {@code newStream}) and keeps reading those bytes afterwards. A conditional write expects the
 * version its snapshot has seen ({@link SupportsAtomicOperations#newOutputFile(InputFile)}): one
 * a write returned, or one a lookup ({@code exists}, {@code getLength}) found. A read alone sees
 * none, as on GCS, whose reads record no version, unless {@link #setReadsRecordVersion} says the
 * store's reads record the one they find, as S3's and ADLS's do: then a file's first GET has seen
 * the version it bound. {@link AtomicOutputFile.Strategy#CAS}
 * replaces the object only if the live generation is the one seen, or, from a snapshot that has
 * seen none, creates it only if it does not exist. {@link AtomicOutputFile.Strategy#APPEND} adds
 * the bytes at the end under the same condition, as S3 Express does with {@code ifMatch} plus
 * {@code writeOffsetBytes}; from a snapshot that has seen no version it looks the object up first,
 * and extends the version it finds if that is still the live one. {@link
 * AtomicOutputFile.Strategy#CREATE} creates the object only if it does not exist, whatever its
 * snapshot has seen, and the version it writes takes no APPEND, as an Azure Block Blob takes no
 * {@code AppendBlock}: an APPEND to it throws {@link IllegalStateException} (not an append race
 * a caller would retry) until a CAS replaces it. With {@link
 * #failSupersededReads}, reading a bound generation that a later write replaced fails instead of
 * returning its bytes, as on real storage: GCS reads by generation, and S3 and ADLS with If-Match;
 * and looking it up ({@code exists}) finds nothing, as GCS's lookup of a generation does.
 *
 * <p>By default an input file bound to a version keeps its bytes, which lets the read modes below
 * serve a superseded version on purpose. With {@link #keepOnlyLiveBytes}, it keeps only the
 * version's tag (its generation, length and writes), as a real store's file keeps an ETag or a
 * generation and a length, so the store holds the bytes of live versions alone (and those a read
 * in flight was served); a read of a superseded version fails as stale. A benchmark keeps it on:
 * a client that holds a file of the version it last read (a log's replica does) holds no copy of
 * the object, as no deployment's does.
 *
 * <p>{@link #readMode} chooses how a stream reads (TAIL_READS.md "Testing", errata T6). By default
 * ({@link ReadMode#OPEN}) a stream binds its file's version as it opens, one request, so no write
 * lands between a lookup and the bytes it reads. In the other modes a stream opens as S3's does,
 * with no request; its first read is the GET, a request of its own, after which the store serves
 * the bound version or fails as stale ({@link ReadMode#PINNED}, as a GET with If-Match), the live
 * one ({@link
 * ReadMode#LIVE}, as an unpinned GET), or the bound one's bytes up to an offset and the live one's
 * after ({@link ReadMode#SPLICE}, as a stream that reopened mid-read without pinning). A stream
 * may seek past the end of the bytes it serves: a read there returns -1, as S3's and ADLS's streams
 * report a GET from past an object's end ({@link SupportsAtomicOperations}). Each stream tells how
 * long a version its GET served ({@link Served}), so a latency model can price the GET by it.
 *
 * <p>Plain {@link OutputFile} writes are unconditional, as for table metadata and data files.
 *
 * <p>A log's pages ({@code AtomicFileLog}'s, at {@code <log>.committed/<name>}: {@link #pages}) are
 * put by a {@link AtomicOutputFile.Strategy#CREATE}, which creates the page only if it is absent.
 * A CREATE there is a page put, not a write of the log: it meets the plain-request faults ({@link
 * PlainRequest#PUT}; and {@link Fault#THROTTLED}), not {@link #injectFaults}, and stays out of
 * {@link #history}, so a fuzzer's plan of the log's writes and an oracle that decodes them see the
 * log's alone. {@link #pagePuts} counts them. A CAS there is a write like any other.
 *
 * <p>{@link #injectFaults} makes conditional writes fail the way remote storage can: before the
 * write lands, or after it lands with the reply lost (an {@link IOException} or a runtime error, as
 * SDKs surface either) or reported as a precondition failure (a transport retry that ran into its
 * own write); throttled, before or after landing; or refused with a client error, before landing.
 * A lost reply leaves the caller unable to tell whether the write took effect.
 * {@link #injectReadFaults} makes reads fail: a request for an object's metadata or content throws,
 * or its content stream breaks part way through.
 */
public class InMemoryAtomicFileIO implements SupportsAtomicOperations, SupportsPrefixOperations {

  /** How a conditional write fails, if it does. */
  public enum Fault {
    NONE,
    /** Throws {@link IOException}; nothing lands. */
    FAIL_BEFORE,
    /** Lands, then throws {@link IOException}. */
    LOST_REPLY,
    /** Lands, then throws {@link UncheckedIOException}. */
    LOST_REPLY_RUNTIME,
    /** Lands, then throws the strategy's precondition failure, as a retry of it would. */
    LANDED_AS_CONFLICT,
    /** Throws {@link StorageThrottleException} (a 429) before the precondition check; nothing lands. */
    THROTTLED,
    /**
     * Lands, then throws {@link StorageThrottleException}: a 5xx after the service applied the
     * write, or a 429 that ended an SDK's retries of a write that landed.
     */
    LANDED_THROTTLED,
    /**
     * Throws {@link StorageRefusedException} before the precondition check (a 403, a 400: a client
     * error the same write gets again); nothing lands.
     */
    REFUSED
  }

  /**
   * Chooses the fault for each conditional write, in order. It is called as the write is issued,
   * before the write reads its precondition, and holds no lock: it may run other writers first.
   */
  @FunctionalInterface
  public interface Faults {
    Fault next(String location, AtomicOutputFile.Strategy strategy);
  }

  /** A request that is not conditional, as plain-request faults see it. */
  public enum PlainRequest {
    /**
     * The write of an object through {@link #newOutputFile(String)}, as its stream closes; or a
     * page put, a CREATE of a page (the class comment), as it is sent.
     */
    PUT,
    DELETE,
    LIST
  }

  /**
   * Chooses the fault of each plain request: {@link Fault#FAIL_BEFORE} fails it without effect,
   * and {@link Fault#LOST_REPLY} lets a put or delete land and then fails it (a listing fails);
   * {@link Fault#THROTTLED} throttles a page put (a conditional create of a page: the class
   * comment); other faults act as {@link Fault#NONE}. It is called as the request is issued, and
   * holds no lock.
   */
  @FunctionalInterface
  public interface PlainFaults {
    Fault next(PlainRequest request, String location);
  }

  /** How a read request fails, if it does. */
  public enum ReadFault {
    NONE,
    /** The request throws {@link UncheckedIOException}; the input file stays unbound. */
    FAIL,
    /**
     * A content request throws {@link IOException} from its stream halfway through the object. A
     * metadata request fails as {@link #FAIL} does.
     */
    FAIL_MID_STREAM,
    /**
     * A content request fails as {@link SupportsAtomicOperations.StaleReadException}, as on S3 when
     * a write lands between the lookup that chose the version a read asks for and its GET; the
     * input file stays unbound. A metadata request fails as {@link #FAIL} does.
     */
    STALE
  }

  /**
   * Chooses the fault for each read request, in order. A request is what reaches storage: binding
   * an input file ({@code exists} or {@code getLength} of an unbound file) and every GET (each
   * {@code newStream} in {@link ReadMode#OPEN}, else a stream's first read). It is called as the
   * request is issued and holds no lock: it may run other writers first.
   */
  @FunctionalInterface
  public interface ReadFaults {
    ReadFault next(String location);
  }

  /** How a stream reads its file's version (the class comment). */
  public enum ReadMode {
    /** The stream binds the version as it opens, one request (the default). */
    OPEN,
    /**
     * The stream's first read is the GET, of the version a lookup bound or else the live one,
     * which it binds; a GET of a version a write superseded fails as stale, as S3's and ADLS's
     * {@code If-Match} and GCS's {@code if-generation-match} do (TAIL_READS.md "Reads").
     */
    PINNED,
    /** As {@link #PINNED}, but the GET of a superseded version returns the live one's bytes. */
    LIVE,
    /**
     * As {@link #PINNED}, but the GET of a superseded version returns its bytes up to an offset
     * ({@link #spliceAt}) and the live one's from there.
     */
    SPLICE
  }

  /**
   * A stream of this store: the length of the bytes its GET served, sending the GET if it has not
   * yet (the first read would). A latency model prices the GET by it, without a lookup.
   */
  public interface Served {
    long servedLength() throws IOException;
  }

  /** Where a spliced read turns from the bound version's bytes to the live one's. */
  @FunctionalInterface
  public interface SpliceAt {
    /** An offset in {@code [0, bound.length]}. */
    int offset(byte[] bound, byte[] live);
  }

  /**
   * One version of an object; a new instance per write. Generations are unique in the store, so a
   * version is its generation: a tag of it ({@link #tag}) stands for it but for its bytes.
   */
  private static final class Version {
    /** The version's bytes; null in a tag ({@link #keepOnlyLiveBytes}). */
    final byte[] bytes;
    final long generation;
    /** Writes the object holds: 1 for the write that made it, plus 1 per append since. */
    final int segments;
    final long length;
    /** Whether an APPEND may extend it: not if a CREATE wrote it (the class comment). */
    final boolean appendable;

    Version(byte[] bytes, long generation, int segments, boolean appendable) {
      this(bytes, generation, segments, bytes.length, appendable);
    }

    private Version(
        byte[] bytes, long generation, int segments, long length, boolean appendable) {
      this.bytes = bytes;
      this.generation = generation;
      this.segments = segments;
      this.length = length;
      this.appendable = appendable;
    }

    /** This version without its bytes. */
    Version tag() {
      return bytes == null ? this : new Version(null, generation, segments, length, appendable);
    }

    /** Whether {@code other} is this version (or a tag of it). */
    boolean is(Version other) {
      return other != null && other.generation == generation;
    }
  }

  /** A successful conditional write: the version it replaced and the one it wrote. */
  public static final class Write {
    private final String location;
    private final AtomicOutputFile.Strategy strategy;
    private final byte[] before;
    private final byte[] after;

    Write(String location, AtomicOutputFile.Strategy strategy, byte[] before, byte[] after) {
      this.location = location;
      this.strategy = strategy;
      this.before = before;
      this.after = after;
    }

    public String location() {
      return location;
    }

    public AtomicOutputFile.Strategy strategy() {
      return strategy;
    }

    /** Bytes of the replaced version, or null if the write created the object. */
    public byte[] before() {
      return before;
    }

    public byte[] after() {
      return after;
    }
  }

  private final Map<String, Version> objects = new ConcurrentHashMap<>();
  // Successful conditional writes, in the order they took effect.
  private final List<Write> history = Lists.newArrayList();
  private int rejectedAppends = 0;
  private int rejectedCas = 0;
  private final AtomicLong generations = new AtomicLong(0);
  private final boolean supportsAppend;
  private volatile Faults faults = (location, strategy) -> Fault.NONE;
  private final Map<Fault, Integer> injected = Maps.newEnumMap(Fault.class);
  private volatile ReadFaults readFaults = location -> ReadFault.NONE;
  private volatile PlainFaults plainFaults = (request, location) -> Fault.NONE;
  private volatile boolean failSupersededReads = false;
  private volatile boolean keepOnlyLiveBytes = false;
  private volatile ReadMode readMode = ReadMode.OPEN;
  private volatile boolean readsRecordVersion = false;
  private final java.util.SplittableRandom spliceRandom = new java.util.SplittableRandom(0);
  private volatile SpliceAt spliceAt = (bound, live) -> {
    synchronized (spliceRandom) {
      return spliceRandom.nextInt(bound.length + 1);
    }
  };
  private final Map<ReadMode, Integer> servedReads = Maps.newEnumMap(ReadMode.class);
  private volatile int maxSegments = 0;
  private volatile Supplier<RuntimeException> segmentLimitError = null;
  private volatile int appendByteLimit = 0;
  private final Map<ReadFault, Integer> injectedReads = Maps.newEnumMap(ReadFault.class);
  private volatile boolean recordHistory = true;
  private volatile WriteListener listener = null;
  private volatile java.util.function.Predicate<String> pages =
      location -> location.contains(".committed/");
  private int pagesCreated = 0;
  private int pagesFound = 0;

  public InMemoryAtomicFileIO() {
    this(true);
  }

  // Java serialization within one JVM (a SerializableTable shipped to a "worker" in a test): the
  // copy is this FileIO itself, its objects included, as InMemoryFileIO's copies share its store.
  // Held weakly: a fuzzer serializes a store per try, and a store no test holds is garbage.
  private static final Map<Long, java.lang.ref.WeakReference<InMemoryAtomicFileIO>> SERIALIZED =
      new ConcurrentHashMap<>();
  private static final AtomicLong SERIAL_IDS = new AtomicLong();
  private final long serialId = SERIAL_IDS.incrementAndGet();

  private Object writeReplace() {
    SERIALIZED.values().removeIf(ref -> ref.get() == null);
    SERIALIZED.put(serialId, new java.lang.ref.WeakReference<>(this));
    return new Serialized(serialId);
  }

  private static final class Serialized implements java.io.Serializable {
    private final long id;

    Serialized(long id) {
      this.id = id;
    }

    private Object readResolve() {
      java.lang.ref.WeakReference<InMemoryAtomicFileIO> ref = SERIALIZED.get(id);
      InMemoryAtomicFileIO io = ref != null ? ref.get() : null;
      if (io == null) {
        throw new IllegalStateException("store " + id + " is gone: no test holds it");
      }
      return io;
    }
  }

  // Objects tests keep beside this store, for as long as it lives: the shared logs of the catalogs
  // over it (the catalog module's LocalCatalogMode). A registry keyed weakly by the store would
  // keep them forever once a test hook on one held the store.
  private final Map<String, Object> attachments = new ConcurrentHashMap<>();

  /** The object kept beside this store under {@code key}, made by {@code make} if there is none. */
  @SuppressWarnings("unchecked")
  public <T> T attachment(String key, java.util.function.Function<String, T> make) {
    return (T) attachments.computeIfAbsent(key, make);
  }

  /** Whether an object is kept beside this store under {@code key}. */
  public boolean hasAttachment(String key) {
    return attachments.containsKey(key);
  }

  /** The objects kept beside this store under keys that start with {@code prefix}. */
  public <T> List<T> attachments(String prefix, Class<T> type) {
    List<T> found = Lists.newArrayList();
    attachments.forEach((key, value) -> {
      if (key.startsWith(prefix)) {
        found.add(type.cast(value));
      }
    });
    return found;
  }

  /** @param supportsAppend false models a backend without an append primitive (GCS). */
  public InMemoryAtomicFileIO(boolean supportsAppend) {
    this.supportsAppend = supportsAppend;
  }

  @Override
  public boolean supportsAppend() {
    return supportsAppend;
  }

  @Override
  public InputFile newInputFile(String location) {
    return new BoundInputFile(location);
  }

  @Override
  public OutputFile newOutputFile(String location) {
    return new PlainOutputFile(location);
  }

  @Override
  public AtomicOutputFile newOutputFile(InputFile replace) {
    if (!(replace instanceof BoundInputFile) || ((BoundInputFile) replace).owner() != this) {
      throw new IllegalArgumentException("Not an input file of this FileIO: " + replace);
    }
    return new ConditionalOutputFile((BoundInputFile) replace);
  }

  @Override
  public void deleteFile(String location) {
    Fault fault = plainFaults.next(PlainRequest.DELETE, location);
    failPlain(fault == Fault.LOST_REPLY ? Fault.NONE : fault, PlainRequest.DELETE, location);
    synchronized (this) {
      objects.remove(location);
    }
    failPlain(fault == Fault.LOST_REPLY ? fault : Fault.NONE, PlainRequest.DELETE, location);
  }

  /** The objects whose locations start with {@code prefix}, as a listing finds them now. */
  @Override
  public Iterable<FileInfo> listPrefix(String prefix) {
    Fault fault = plainFaults.next(PlainRequest.LIST, prefix);
    failPlain(fault == Fault.LOST_REPLY ? Fault.FAIL_BEFORE : fault, PlainRequest.LIST, prefix);
    List<FileInfo> found = new ArrayList<>();
    synchronized (this) {
      for (Map.Entry<String, Version> entry : new java.util.TreeMap<>(objects).entrySet()) {
        if (entry.getKey().startsWith(prefix)) {
          found.add(new FileInfo(entry.getKey(), entry.getValue().bytes.length, 0L));
        }
      }
    }
    return found;
  }

  /** Throws for a plain request that {@code fault} fails now: before it lands, or after. */
  private void failPlain(Fault fault, PlainRequest request, String location) {
    if (fault != Fault.FAIL_BEFORE && fault != Fault.LOST_REPLY) {
      return;
    }
    synchronized (this) {
      injected.merge(fault, 1, Integer::sum);
    }
    throw new UncheckedIOException(new IOException("injected: " + request + " of " + location
        + (fault == Fault.LOST_REPLY ? " landed; its reply was lost" : " failed")));
  }

  @Override
  public synchronized void deletePrefix(String prefix) {
    objects.keySet().removeIf(location -> location.startsWith(prefix));
  }

  /** Fails conditional writes as {@code plan} chooses; {@link Fault#NONE} for all by default. */
  public void injectFaults(Faults plan) {
    this.faults = plan;
  }

  /** Number of faults injected so far, by kind (excluding {@link Fault#NONE}). */
  public synchronized int injected(Fault fault) {
    return injected.getOrDefault(fault, 0);
  }

  /**
   * Whether reading a bound generation that a later write replaced fails ({@link
   * SupportsAtomicOperations.StaleReadException}), as on real storage, instead of returning the
   * replaced bytes; and whether {@code exists()} of such a file is false, as GCS answers a lookup
   * of a generation (the input file a GCS write returns names the generation it wrote).
   */
  public void failSupersededReads(boolean fail) {
    this.failSupersededReads = fail;
  }

  /**
   * From now on, an input file bound to a version keeps only the version's tag (its generation,
   * length and writes), not its bytes (the class comment); by default it keeps them. The store
   * then holds the bytes of live versions alone, and those a read in flight was served; a read of
   * a version a write superseded (or a delete removed) fails as {@link
   * SupportsAtomicOperations.StaleReadException}, as {@link #failSupersededReads} makes it, since
   * nothing holds its bytes; {@link ReadMode#LIVE} still serves the live version. A lookup ({@code
   * exists}, {@code getLength}) answers as before, from the tag. It cannot be turned off, and
   * {@link ReadMode#SPLICE}, which serves a superseded version's bytes, cannot be on with it. Turn
   * it on before reading: a file bound before keeps the bytes it bound, though its reads of them
   * fail as stale once superseded.
   */
  public void keepOnlyLiveBytes() {
    if (readMode == ReadMode.SPLICE) {
      throw new IllegalStateException("A spliced read serves a superseded version's bytes");
    }
    this.keepOnlyLiveBytes = true;
  }

  /**
   * Whether a file's first GET has seen the version it bound, as S3's and ADLS's record the version
   * a read found; by default it has not, as on GCS (the class comment). Set it before reading.
   */
  public void setReadsRecordVersion(boolean records) {
    this.readsRecordVersion = records;
  }

  @Override
  public boolean readsRecordVersion() {
    return readsRecordVersion;
  }

  /** Reads streams as {@code mode} says, from now on ({@link ReadMode#OPEN} by default). */
  public void readMode(ReadMode mode) {
    if (mode == ReadMode.SPLICE && keepOnlyLiveBytes) {
      throw new IllegalStateException(
          "A spliced read serves a superseded version's bytes, which this store does not keep");
    }
    this.readMode = mode;
  }

  /** Where {@link ReadMode#SPLICE} splices a read (by default, a draw of a seeded random). */
  public void spliceAt(SpliceAt at) {
    this.spliceAt = at;
  }

  /** Number of reads served spliced or live since the store was made, by mode. */
  public synchronized int served(ReadMode mode) {
    return servedReads.getOrDefault(mode, 0);
  }

  /**
   * Caps the writes an object holds at {@code max}, as S3 Express caps an object at 10,000 parts
   * and an Azure Append Blob at 50,000 blocks: the write that creates or replaces the object is
   * one, and each append adds one. An append past the cap fails, before landing, with {@link
   * SegmentLimitException}, as the providers' FileIOs surface it. 0 removes the cap.
   */
  public void limitSegments(int max) {
    limitSegments(
        max,
        () -> new SegmentLimitException("injected: the object holds " + max + " writes", null));
  }

  /** As {@link #limitSegments(int)}, failing the append with {@code error}. */
  public void limitSegments(int max, Supplier<RuntimeException> error) {
    this.maxSegments = max;
    this.segmentLimitError = error;
  }

  /**
   * Caps the bytes one append writes at {@code max}, and reports the cap ({@link
   * #maxAppendBytes}), as Azure caps an {@code AppendBlock} (4 MiB before service version
   * 2022-11-02, 100 MiB since) and the ADLS FileIO reports it. A larger append fails, before
   * landing, as the ADLS FileIO refuses one (the service's 413: {@link StorageRefusedException});
   * a CAS is not capped, since the ADLS FileIO writes one in blocks of the cap. 0 removes the cap.
   */
  public void limitAppendBytes(int max) {
    this.appendByteLimit = max;
  }

  @Override
  public long maxAppendBytes(String location) {
    return appendByteLimit;
  }

  /** Fails plain requests as {@code plan} chooses; {@link Fault#NONE} for all by default. */
  public void injectPlainFaults(PlainFaults plan) {
    this.plainFaults = plan;
  }

  /** Fails read requests as {@code plan} chooses; {@link ReadFault#NONE} for all by default. */
  public void injectReadFaults(ReadFaults plan) {
    this.readFaults = plan;
  }

  /** Number of read faults injected so far, by kind (excluding {@link ReadFault#NONE}). */
  public synchronized int injected(ReadFault fault) {
    return injectedReads.getOrDefault(fault, 0);
  }

  /** The fault for the next read request of {@code location}, recorded if it is one. */
  private ReadFault readFault(String location) {
    ReadFault fault = readFaults.next(location);
    if (fault != ReadFault.NONE) {
      synchronized (this) {
        injectedReads.merge(fault, 1, Integer::sum);
      }
    }
    return fault;
  }

  private static UncheckedIOException readFailure(String location) {
    return new UncheckedIOException(new IOException("injected: read of " + location + " failed"));
  }

  /**
   * The bytes the object at {@code location} holds now, or null if there is none: for oracles,
   * read without a request, so no fault or hook sees it.
   */
  public byte[] bytes(String location) {
    Version v = objects.get(location);
    return v == null ? null : v.bytes.clone();
  }

  /**
   * A weak reference to the bytes the live version at {@code location} holds (the store's own
   * array, not a copy), or null if there is none: for tests of what keeps a version's bytes
   * reachable once a write superseded it.
   */
  public java.lang.ref.WeakReference<byte[]> liveBytesWeakly(String location) {
    Version v = objects.get(location);
    return v == null ? null : new java.lang.ref.WeakReference<>(v.bytes);
  }

  /** Number of objects currently stored. */
  public int size() {
    return objects.size();
  }

  /** Stores {@code bytes} at {@code location} unconditionally, as a new generation. */
  public void seed(String location, byte[] bytes) {
    put(location, bytes.clone());
  }

  /** The locations whose conditional creates are page puts (the class comment). */
  public void pages(java.util.function.Predicate<String> isPage) {
    this.pages = isPage;
  }

  /**
   * Page puts: those that created their page ({@code created}), else those that found it there
   * already and wrote nothing.
   */
  public synchronized int pagePuts(boolean created) {
    return created ? pagesCreated : pagesFound;
  }

  /** Number of conditional writes rejected because the object changed, by strategy. */
  public synchronized int rejected(AtomicOutputFile.Strategy strategy) {
    return strategy == AtomicOutputFile.Strategy.APPEND ? rejectedAppends : rejectedCas;
  }

  /** Sees each conditional write that lands, under the store's lock, so in the order they land. */
  public interface WriteListener {
    /** {@code data} is what the write sent: the bytes an append added, or a CAS's whole object. */
    void landed(String location, AtomicOutputFile.Strategy strategy, byte[] data);
  }

  /**
   * Calls {@code seen} with every conditional write that lands from now on (null: none). Unlike
   * {@link #history}, which keeps each version's bytes, it costs only the call: a benchmark that
   * keeps the records a log's writes add uses it.
   */
  public void onWrite(WriteListener seen) {
    this.listener = seen;
  }

  /**
   * Whether conditional writes are kept for {@link #history} (the default). A benchmark that commits
   * thousands of times to a large object turns it off: each kept write holds two versions of it.
   */
  public void recordHistory(boolean record) {
    this.recordHistory = record;
  }

  /** Every successful conditional write, in the order they took effect. */
  public synchronized List<Write> history() {
    return ImmutableList.copyOf(history);
  }

  /** The strategy of every successful conditional write, per location, in commit order. */
  public synchronized Map<String, List<AtomicOutputFile.Strategy>> conditionalWrites() {
    Map<String, List<AtomicOutputFile.Strategy>> writes = Maps.newLinkedHashMap();
    for (Write w : history) {
      writes.computeIfAbsent(w.location, k -> Lists.newArrayList()).add(w.strategy);
    }
    return ImmutableMap.copyOf(writes);
  }

  /**
   * The writes the object at {@code location} holds (the write that created or replaced it, and
   * its appends); 0 if there is none.
   */
  public synchronized int segments(String location) {
    Version v = objects.get(location);
    return v == null ? 0 : v.segments;
  }

  /** How many writes have landed, of any kind, on any object: each stored a generation. */
  public long writesLanded() {
    return generations.get();
  }

  private synchronized Version put(String location, byte[] bytes) {
    return put(location, bytes, 1, true);
  }

  private synchronized Version put(
      String location, byte[] bytes, int segments, boolean appendable) {
    Version v = new Version(bytes, generations.incrementAndGet(), segments, appendable);
    objects.put(location, v);
    return v;
  }

  /** What an input file keeps of the version it binds: all of it, or its tag. */
  private Version held(Version version) {
    return keepOnlyLiveBytes && version != null ? version.tag() : version;
  }

  private class BoundInputFile implements InputFile {
    private final String location;
    private boolean bound = false;
    // The bound version: with keepOnlyLiveBytes, its tag
    private Version version = null;
    // Whether a write returned the bound version or a lookup found it: what a conditional write
    // from this snapshot expects
    private boolean seen = false;

    BoundInputFile(String location) {
      this.location = location;
    }

    BoundInputFile(String location, Version version) {
      this.location = location;
      this.bound = true;
      this.version = held(version);
      this.seen = true;
    }

    InMemoryAtomicFileIO owner() {
      return InMemoryAtomicFileIO.this;
    }

    /** The bound version, binding it first if need be. Binding is a read request. */
    Version version() {
      synchronized (this) {
        if (bound) {
          return version;
        }
      }
      if (readFault(location) != ReadFault.NONE) {
        throw readFailure(location);
      }
      synchronized (this) {
        if (!bound) {
          bind();
        }
        return version;
      }
    }

    /** Binds the live version, keeping what {@link #held} says; returns it whole. */
    private Version bind() {
      Version found = objects.get(location);
      version = held(found);
      bound = true;
      return found;
    }

    /** The bound version, which a lookup has now seen. */
    private Version lookUp() {
      Version v = version();
      synchronized (this) {
        seen = true;
      }
      return v;
    }

    /**
     * The version a conditional write from this snapshot expects (null: no object): the one it has
     * seen; for one that has seen none, no object for a CAS, which assumes the object is absent,
     * and for an APPEND, which extends an existing object, the one a lookup finds now.
     */
    Version expected(AtomicOutputFile.Strategy strategy) {
      synchronized (this) {
        if (seen) {
          return version;
        }
      }
      return strategy == AtomicOutputFile.Strategy.APPEND ? objects.get(location) : null;
    }

    @Override
    public long getLength() {
      Version v = lookUp();
      if (v == null) {
        throw new NotFoundException("File does not exist: %s", location);
      }
      return v.length;
    }

    @Override
    public SeekableInputStream newStream() {
      ReadMode mode = readMode;
      return mode == ReadMode.OPEN ? get(mode) : new LazyStream(() -> get(mode));
    }

    /**
     * The GET: a request, of the bound version (binding the live one if none), served as {@code
     * mode} says.
     */
    private SeekableInputStream get(ReadMode mode) {
      ReadFault fault = readFault(location);
      if (fault == ReadFault.FAIL) {
        throw readFailure(location);
      }
      if (fault == ReadFault.STALE) {
        throw new SupportsAtomicOperations.StaleReadException(
            "The version a read of " + location + " asks for was replaced", null);
      }
      Version v;
      boolean wasBound;
      synchronized (this) {
        wasBound = bound;
        // a version this GET binds is served whole, whatever the file keeps of it
        v = bound ? version : bind();
        if (readsRecordVersion) {
          seen = true; // the response reported the version and its length
        }
      }
      if (v == null) {
        throw new NotFoundException("File does not exist: %s", location);
      }
      byte[] bytes = v.bytes;
      Version live = objects.get(location);
      if (wasBound && !v.is(live)) {
        if (live != null && (mode == ReadMode.LIVE || mode == ReadMode.SPLICE)) {
          bytes = mode == ReadMode.LIVE ? live.bytes : splice(v.bytes, live.bytes);
          synchronized (InMemoryAtomicFileIO.this) {
            servedReads.merge(mode, 1, Integer::sum);
          }
        } else if (failSupersededReads || keepOnlyLiveBytes || mode == ReadMode.PINNED) {
          throw new SupportsAtomicOperations.StaleReadException(
              "Generation " + v.generation + " of " + location + " was replaced", null);
        }
      } else if (bytes == null) {
        bytes = live.bytes; // a tag of the live version
      }
      ServedStream stream = new ServedStream(bytes);
      return fault == ReadFault.FAIL_MID_STREAM
          ? new BreakingInputStream(stream, location, bytes.length / 2)
          : stream;
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public boolean exists() {
      Version v = lookUp();
      if (v != null && failSupersededReads && !v.is(objects.get(location))) {
        return false; // a lookup of the generation, which a later write replaced
      }
      return v != null;
    }
  }

  private class PlainOutputFile implements OutputFile {
    private final String location;

    PlainOutputFile(String location) {
      this.location = location;
    }

    @Override
    public PositionOutputStream create() {
      if (objects.containsKey(location)) {
        throw new org.apache.iceberg.exceptions.AlreadyExistsException(
            "File already exists: %s", location);
      }
      return createOrOverwrite();
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      return new BufferingOutputStream(location);
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public InputFile toInputFile() {
      return newInputFile(location);
    }
  }

  private class ConditionalOutputFile extends PlainOutputFile implements AtomicOutputFile {
    private final BoundInputFile replace;
    private Strategy strategy;

    ConditionalOutputFile(BoundInputFile replace) {
      super(replace.location());
      this.replace = replace;
    }

    @Override
    public CAS prepare(Supplier<InputStream> source, Strategy howto) {
      if (howto == Strategy.APPEND && !supportsAppend) {
        throw new IllegalArgumentException("Append not supported");
      }
      this.strategy = howto;
      return new CAS() {
        @Override
        public long contentLength() {
          return 0;
        }

        @Override
        public byte[] contentChecksumBytes() {
          return new byte[0];
        }

        @Override
        public String contentHeaderString() {
          return "";
        }
      };
    }

    @Override
    public InputFile writeAtomic(CAS token, Supplier<InputStream> source) throws IOException {
      if (strategy == null) {
        throw new IllegalStateException("prepare() was not called");
      }
      String location = location();
      if (strategy == Strategy.CREATE && pages.test(location)) {
        return putPage(location, readAll(source.get()));
      }
      Fault fault = faults.next(location, strategy);
      byte[] data = readAll(source.get());
      // a CREATE expects no object, whatever its snapshot has seen
      Version expected = strategy == Strategy.CREATE ? null : replace.expected(strategy);
      synchronized (InMemoryAtomicFileIO.this) {
        if (fault != Fault.NONE) {
          injected.merge(fault, 1, Integer::sum);
        }
        if (fault == Fault.FAIL_BEFORE) {
          throw new IOException("injected: " + strategy + " at " + location + " failed before landing");
        }
        if (fault == Fault.THROTTLED) {
          String msg = "injected: " + strategy + " at " + location + " throttled";
          throw new StorageThrottleException(msg, new IOException(msg));
        }
        if (fault == Fault.REFUSED) {
          String msg = "injected: " + strategy + " at " + location + " refused (HTTP 403)";
          throw new StorageRefusedException(msg, new IOException(msg));
        }
        if (strategy == Strategy.APPEND && appendByteLimit > 0 && data.length > appendByteLimit) {
          // the service's 413 RequestBodyTooLarge, which the ADLS FileIO refuses
          String msg = String.format(
              "injected: an append of %d bytes at %s is larger than the store allows (%d)",
              data.length, location, appendByteLimit);
          throw new StorageRefusedException(msg, new IOException(msg));
        }
        Version live = objects.get(location);
        if (strategy == Strategy.APPEND && live != null && !live.appendable) {
          // the store's own error (Azure: 409 InvalidBlobType), which no retry of the append mends
          throw new IllegalStateException(
              "injected: an APPEND at " + location + ", which a CREATE wrote, takes no append");
        }
        long expectedGen = expected == null ? 0 : expected.generation;
        long liveGen = live == null ? 0 : live.generation;
        if (expectedGen != liveGen) {
          String msg =
              String.format(
                  "%s precondition failed at %s: expected generation %d, live %d",
                  strategy, location, expectedGen, liveGen);
          if (strategy == Strategy.APPEND) {
            rejectedAppends += 1;
            throw new AppendException(msg, new IOException(msg));
          }
          rejectedCas += 1;
          throw new StorageInvariantException(msg, new IOException(msg));
        }
        final byte[] next;
        int segments = strategy == Strategy.APPEND && live != null ? live.segments + 1 : 1;
        if (maxSegments > 0 && segments > maxSegments) {
          throw segmentLimitError.get();
        }
        if (strategy == Strategy.APPEND && live != null) {
          next = new byte[live.bytes.length + data.length];
          System.arraycopy(live.bytes, 0, next, 0, live.bytes.length);
          System.arraycopy(data, 0, next, live.bytes.length, data.length);
        } else {
          next = data;
        }
        if (recordHistory) {
          history.add(new Write(location, strategy, live == null ? null : live.bytes, next));
        }
        BoundInputFile written =
            new BoundInputFile(
                location, put(location, next, segments, strategy != Strategy.CREATE));
        WriteListener seen = listener;
        if (seen != null) {
          seen.landed(location, strategy, data);
        }
        String landed = "injected: " + strategy + " at " + location + " landed, but ";
        switch (fault) {
          case LOST_REPLY:
            throw new IOException(landed + "the reply was lost");
          case LOST_REPLY_RUNTIME:
            throw new UncheckedIOException(new IOException(landed + "the reply was lost"));
          case LANDED_THROTTLED:
            String throttled = landed + "the service replied that it was throttled";
            throw new StorageThrottleException(throttled, new IOException(throttled));
          case LANDED_AS_CONFLICT:
            String msg = landed + "a retry of it failed its precondition";
            if (strategy == Strategy.APPEND) {
              throw new AppendException(msg, new IOException(msg));
            }
            throw new StorageInvariantException(msg, new IOException(msg));
          default:
            return written;
        }
      }
    }
  }

  /**
   * A page put: a CREATE of {@code location} with {@code data}, as the plain-request faults say
   * ({@link Fault#THROTTLED} too); out of {@link #history}.
   */
  private InputFile putPage(String location, byte[] data) {
    Fault fault = plainFaults.next(PlainRequest.PUT, location);
    if (fault == Fault.FAIL_BEFORE) {
      failPlain(fault, PlainRequest.PUT, location);
    }
    if (fault == Fault.THROTTLED) {
      synchronized (this) {
        injected.merge(fault, 1, Integer::sum);
      }
      String msg = "injected: a put of page " + location + " throttled";
      throw new StorageThrottleException(msg, new IOException(msg));
    }
    Version written;
    synchronized (this) {
      if (objects.containsKey(location)) {
        pagesFound += 1;
        String msg = "CAS precondition failed at " + location + ": the page exists";
        throw new StorageInvariantException(msg, new IOException(msg));
      }
      pagesCreated += 1;
      written = put(location, data, 1, false);
    }
    if (fault == Fault.LOST_REPLY) {
      failPlain(fault, PlainRequest.PUT, location);
    }
    return new BoundInputFile(location, written);
  }

  /** Throws {@link IOException} once a read reaches {@code breakAt}. */
  /** {@code bound}'s bytes up to {@link #spliceAt}'s offset, then {@code live}'s from there. */
  private byte[] splice(byte[] bound, byte[] live) {
    int at = Math.max(0, Math.min(bound.length, spliceAt.offset(bound, live)));
    byte[] spliced = Arrays.copyOf(bound, Math.max(at, live.length));
    if (live.length > at) {
      System.arraycopy(live, at, spliced, at, live.length - at);
    }
    return spliced;
  }

  /**
   * The bytes a GET served: a stream that may seek past their end, where a read returns -1, as S3's
   * and ADLS's streams report a GET from past an object's end.
   */
  private static final class ServedStream extends SeekableInputStream implements Served {
    private final byte[] bytes;
    private long pos = 0;

    ServedStream(byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public long servedLength() {
      return bytes.length;
    }

    @Override
    public long getPos() {
      return pos;
    }

    @Override
    public void seek(long newPos) throws IOException {
      if (newPos < 0) {
        throw new IOException("Cannot seek to " + newPos);
      }
      pos = newPos;
    }

    @Override
    public int read() {
      return pos < bytes.length ? bytes[(int) pos++] & 0xFF : -1;
    }

    @Override
    public int read(byte[] b, int off, int len) {
      if (len == 0) {
        return 0;
      }
      if (pos >= bytes.length) {
        return -1;
      }
      int n = (int) Math.min(len, bytes.length - pos);
      System.arraycopy(bytes, (int) pos, b, off, n);
      pos += n;
      return n;
    }

    @Override
    public int available() {
      return (int) Math.max(0, bytes.length - pos);
    }
  }

  /**
   * A stream that sends its GET at its first read, from the position a seek left, as S3's does. A
   * GET from past the end of the bytes served (a live version shorter than the bound one, or a read
   * from past the object's end) reads nothing.
   */
  private static final class LazyStream extends SeekableInputStream implements Served {
    private final Supplier<SeekableInputStream> get;
    private SeekableInputStream in = null;
    private long pos = 0;

    LazyStream(Supplier<SeekableInputStream> get) {
      this.get = get;
    }

    private SeekableInputStream in() throws IOException {
      if (in == null) {
        in = get.get();
        in.seek(pos);
      }
      return in;
    }

    @Override
    public long servedLength() throws IOException {
      return ((Served) in()).servedLength();
    }

    @Override
    public long getPos() throws IOException {
      return in == null ? pos : in.getPos();
    }

    @Override
    public void seek(long newPos) throws IOException {
      if (in == null) {
        pos = newPos;
      } else {
        in.seek(newPos);
      }
    }

    @Override
    public int read() throws IOException {
      return in().read();
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      return in().read(b, off, len);
    }

    @Override
    public void close() throws IOException {
      if (in != null) {
        in.close();
      }
    }
  }

  private static class BreakingInputStream extends SeekableInputStream implements Served {
    private final ServedStream in;
    private final String location;
    private final long breakAt;

    BreakingInputStream(ServedStream in, String location, long breakAt) {
      this.in = in;
      this.location = location;
      this.breakAt = breakAt;
    }

    @Override
    public long servedLength() {
      return in.servedLength();
    }

    private void check(long pos) throws IOException {
      if (pos >= breakAt) {
        throw new IOException("injected: stream of " + location + " broke at byte " + breakAt);
      }
    }

    @Override
    public long getPos() throws IOException {
      return in.getPos();
    }

    @Override
    public void seek(long newPos) throws IOException {
      in.seek(newPos);
    }

    @Override
    public int read() throws IOException {
      check(in.getPos());
      return in.read();
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      long pos = in.getPos();
      check(pos);
      return in.read(b, off, (int) Math.min(len, breakAt - pos));
    }

    @Override
    public void close() throws IOException {
      in.close();
    }
  }

  private class BufferingOutputStream extends PositionOutputStream {
    private final String location;
    private final ByteArrayOutputStream buf = new ByteArrayOutputStream();
    private boolean closed = false;

    BufferingOutputStream(String location) {
      this.location = location;
    }

    @Override
    public long getPos() {
      return buf.size();
    }

    @Override
    public void write(int b) {
      buf.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      buf.write(b, off, len);
    }

    @Override
    public void close() throws IOException {
      if (!closed) {
        closed = true;
        super.close();
        Fault fault = plainFaults.next(PlainRequest.PUT, location);
        if (fault == Fault.FAIL_BEFORE) {
          failPlain(fault, PlainRequest.PUT, location);
        }
        put(location, buf.toByteArray());
        if (fault == Fault.LOST_REPLY) {
          failPlain(fault, PlainRequest.PUT, location);
        }
      }
    }
  }

  private static byte[] readAll(InputStream in) throws IOException {
    try (InputStream is = in) {
      return is.readAllBytes();
    }
  }
}
