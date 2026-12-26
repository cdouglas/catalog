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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.DoubleSupplier;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import org.apache.iceberg.ManifestListSink;
import org.apache.iceberg.ManifestListSink.ManifestListDelta;
import org.apache.iceberg.BaseMetastoreCatalog;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.InlineSnapshot;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.BaseCatalogTransaction;
import org.apache.iceberg.catalog.CatalogCommit;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.NamespaceChange;
import org.apache.iceberg.catalog.SupportsCatalogTransactions;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableChange;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.TableRead;
import org.apache.iceberg.catalog.ViewChange;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.view.BaseMetastoreViewCatalog;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewOperations;
import org.apache.iceberg.view.ViewUtil;
import org.intentlog.ReplayCheckError;
import org.intentlog.Replica;
import org.intentlog.RuntimeConfig;
import org.intentlog.SharedLog;

/**
 * An Iceberg catalog whose state is replicated through a shared log ({@link SharedLog}): its
 * namespaces, their properties, its tables and its views (docs/VIEWS.md), each with a pointer to a
 * metadata file or (with {@code fileio.catalog.inline}) its metadata inline. A namespace's tables
 * and views share one set of names. A read replays the log ({@link CatalogLog});
 * a change appends a transaction's intention to it, which takes effect where it lands if what it
 * read is unchanged there. Multi-table transactions commit the same way. Table files go to a
 * {@link FileIO} of their own.
 *
 * <p>A catalog is given its log and FileIO, or a subclass opens them from the catalog's
 * properties ({@link #openLog}): {@link FileIOCatalog} keeps the log in one object of a store
 * with conditional writes. Closing the catalog closes what it opened itself ({@link
 * #closeWithCatalog}); a log or FileIO it was given stays its caller's, who may share it with
 * other catalogs.
 */
public class LogCatalog extends BaseMetastoreViewCatalog
    implements SupportsNamespaces, SupportsCatalogTransactions {
  // TODO audit loadTable in BaseMetastoreCatalog
  // TODO buildTable overridden in BaseMetastoreCatalog?

  private static final String INLINE_ENABLED = "fileio.catalog.inline";
  private static final String INLINE_MANIFESTS = "fileio.catalog.inline.manifests";
  // When true, loadTable rejects a TableMetadata that has both inline-ML and
  // pointer-mode snapshots instead of warning. Default is the lenient warn path
  // because rejection breaks tables mid-migration.
  private static final String INLINE_STRICT = "fileio.catalog.inline.strict";
  // When true (the default), a load of an inline table makes what it holds only as it is used:
  // each snapshot's manifest list on first use (docs/SNAPSHOT_PAGING.md, "Loads"). False makes
  // every list at the load, as before, for ablation.
  static final String LOAD_LAZY = "fileio.catalog.load.lazy";

  /**
   * Selects the codec used to encode full inline {@link TableMetadata} bytes
   * (CreateTableInline / UpdateTableInline.full / checkpoint InlineTable).
   * Valid values are "structural" (default — see
   * {@link StructuralInlineMetadataCodec}) and "gzip" (Iceberg-style
   * gzip(JSON), see {@link GzipInlineMetadataCodec}). Decode is always driven
   * by the per-record codec discriminator on the wire, regardless of this
   * setting.
   */
  static final String INLINE_TM_CODEC = "fileio.catalog.inline.tm.codec";
  static final String DEFAULT_INLINE_TM_CODEC = "structural";

  /**
   * The largest inline table update the catalog writes, in bytes: a delta, or the full metadata
   * with the manifest lists of new snapshots. A table whose update does not fit gets a metadata
   * file instead and leaves inline storage until a later update fits in full. Defaults to {@link
   * InlineDeltaCodec#APPEND_LIMIT}, sized to the smallest provider append (ADLS AppendBlock).
   */
  static final String INLINE_MAX_UPDATE_SIZE = "fileio.catalog.inline.max.update.size";

  /**
   * Whether the catalog holds small manifests' content in their pool entries instead of writing
   * their files (docs/INLINE_MANIFESTS.md); it requires inline manifest lists. Default false.
   */
  static final String INLINE_MANIFEST_CONTENT = "fileio.catalog.inline.manifest.content";

  /**
   * The largest manifest a commit inlines, in bytes of its body (its Avro blocks); a larger one is
   * written to its file (INLINE_MANIFESTS.md MD3). Default 64 KiB, provisional.
   */
  static final String INLINE_MANIFEST_CONTENT_MAX_BYTES =
      "fileio.catalog.inline.manifest.content.max.bytes";

  static final int DEFAULT_INLINE_MANIFEST_CONTENT_MAX_BYTES = 64 * 1024;

  /**
   * The most content, in bytes of its manifests' bodies, a table's pool holds after a commit of
   * this catalog: a commit that would pass it first writes the table's oldest held manifests to
   * their files, and its record drops their content (INLINE_MANIFESTS.md MD4). A writer's own
   * setting: no record carries it. Default 256 KiB, provisional.
   */
  static final String INLINE_MANIFEST_CONTENT_TABLE_BYTES =
      "fileio.catalog.inline.manifest.content.table.bytes";

  static final int DEFAULT_INLINE_MANIFEST_CONTENT_TABLE_BYTES = 256 * 1024;

  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(LogCatalog.class);

  /**
   * The attempts a catalog operation makes, each staged on a fresh read, before it gives up on
   * commits that keep conflicting: as many as Iceberg makes of a table commit by default.
   */
  static final int OPERATION_ATTEMPTS =
      org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES_DEFAULT + 1;

  private String catalogName;
  private String warehouseLocation;
  private SharedLog sharedLog;
  private FileIO io;
  private CatalogLog log;
  private final Map<String, String> catalogProperties;
  // Whether its table commits pin what Iceberg commits once (FileIOTableOperations.doCommit)
  private boolean pinsCommitOnce = true;
  // Where its table commits' snapshot ids come from: null for Iceberg's random ones (snapshotIds)
  private LongSupplier snapshotIds = null;
  // What the names its writes bind require of their namespaces (fileio.catalog.create.condition)
  private CatalogMutation.CreateCondition createCondition = CatalogMutation.CreateCondition.NAME;
  // Whether its property changes apply by key, else on the properties as read
  // (fileio.catalog.property.merge)
  private boolean propertyMerge = LogCatalogProperties.DEFAULT_PROPERTY_MERGE;
  // When a commit's first attempt refreshes the table it stages on (fileio.catalog.commit.refresh)
  private LogCatalogProperties.CommitRefresh commitRefresh = LogCatalogProperties.CommitRefresh.AUTO;
  // The InlineSnapshots this catalog's loads of inline tables made, for later loads to reuse
  private final InlineSnapshots inlineSnapshots = new InlineSnapshots(-1, this::newestState);
  // The inline tables this catalog dropped keeping their files, which their FileIOs read as the
  // files the drops wrote (docs/ENGINE_INTEGRATION.md E4)
  private final InlineMetadataFileIO.Dropped droppedTables = new InlineMetadataFileIO.Dropped();
  // The clock the catalog's commits mint their ids from, and compact by; null for the system's
  private LongSupplier clock = null;
  private DoubleSupplier compactionDraws = null;
  // What the catalog opened itself, which it closes with it
  private final CloseableGroup closeables = new CloseableGroup();
  // Where the files written for commits that definitely failed are deleted: null for the pool
  // every catalog shares
  private java.util.concurrent.Executor cleanupExecutor = null;
  private CommitCleanup cleanup;
  // How a copy of a table's FileIO built again by name opens this catalog: null until made
  private volatile java.util.Optional<CatalogReach> reach = null;
  // What the catalog's own parallel work runs on (executeWith): null for Iceberg's worker pool
  private volatile java.util.concurrent.ExecutorService workers = null;
  // The reads the last catalog transaction's commit staged on, in order (commitTransactionOn): the
  // first, and the one it staged again on, if it did; for tests, which judge a rejection by what
  // moved between them
  final List<Replica<CatalogState>> transactionStagings =
      new java.util.concurrent.CopyOnWriteArrayList<>();

  /**
   * A catalog whose subclass opens its log and FileIO when it is initialized ({@link #openLog}).
   * The catalog keeps a copy of {@code catalogProperties}, to which {@link #initialize} adds its
   * properties.
   */
  protected LogCatalog(String catalogName, Map<String, String> catalogProperties) {
    this.catalogName = catalogName;
    this.catalogProperties =
        catalogProperties != null ? new HashMap<>(catalogProperties) : new HashMap<>();
  }

  /**
   * A catalog replicated through {@code log}, with its tables' files in {@code io}. {@link
   * #initialize} completes it, and creates the log if it does not exist.
   */
  public LogCatalog(
      String catalogName, SharedLog log, FileIO io, Map<String, String> catalogProperties) {
    this(catalogName, catalogProperties);
    open(log, io);
  }

  /**
   * Makes the catalog mint its commits' ids from {@code clockMs}, and compact by it, instead of the
   * system's clock: for tests of writers whose clocks disagree. Call it before {@link #initialize}.
   */
  LogCatalog clock(LongSupplier clockMs) {
    Preconditions.checkState(log == null, "The catalog's clock is set before it is initialized");
    this.clock = clockMs;
    return this;
  }

  /**
   * Makes the catalog's table commits take their snapshot ids from {@code ids} instead of Iceberg's
   * random ones: for tests whose bytes must repeat (the format manual's examples). It holds for
   * the tables the catalog opens after the call.
   */
  LogCatalog snapshotIds(LongSupplier ids) {
    this.snapshotIds = ids;
    return this;
  }

  /**
   * Makes the catalog draw where past the commit knobs it compacts after a commit from {@code
   * draws} (each in [0, 1)) instead of at random: for tests whose runs must repeat. Call it before
   * {@link #initialize}.
   */
  LogCatalog compactionDraws(DoubleSupplier draws) {
    Preconditions.checkState(log == null, "The catalog's draws are set before it is initialized");
    this.compactionDraws = draws;
    return this;
  }

  /**
   * Makes the catalog delete the files written for its commits that definitely failed on {@code
   * executor} ({@link CommitCleanup}) instead of the pool every catalog shares: a direct executor
   * deletes them on the operation's thread once its outcome is known, for tests whose runs must
   * repeat. Call it before {@link #initialize}.
   */
  LogCatalog cleanupExecutor(java.util.concurrent.Executor executor) {
    Preconditions.checkState(log == null, "The catalog's cleanup is set before it is initialized");
    this.cleanupExecutor = executor;
    return this;
  }

  /**
   * Runs the catalog's own parallel work on {@code executorService} instead of Iceberg's shared
   * worker pool ({@code ThreadPools.getWorkerPool()}), as a scan's {@code planWith} or an expiry's
   * {@code executeDeleteWith} runs an operation's: writing an inline table's manifest lists to
   * files when the table goes to a metadata file (a drop that keeps its files, an update or create
   * that does not fit inline, an eviction to fit the log's record bound). A direct executor runs
   * that work on the calling thread, where a benchmark attributes its requests to the operation.
   * Table operations loaded before the call keep the executor they had; a drop, a create and a
   * catalog transaction load theirs as they run. The deletes of what failed commits wrote run
   * apart from it, off every operation's thread ({@link CommitCleanup}).
   */
  public LogCatalog executeWith(java.util.concurrent.ExecutorService executorService) {
    Preconditions.checkNotNull(executorService, "Invalid executor service: null");
    this.workers = executorService;
    return this;
  }

  /**
   * Waits up to {@code timeoutMs} for the deletes of files written for commits that definitely
   * failed, handed over so far; returns whether they are done (tests).
   */
  boolean awaitCleanup(long timeoutMs) throws InterruptedException {
    return cleanup.await(timeoutMs);
  }

  @Override
  public void initialize(String name, Map<String, String> properties) {
    super.initialize(name, properties);
    Preconditions.checkNotNull(properties, "Properties are required");
    catalogProperties.putAll(properties);

    if (name != null) {
      catalogName = name;
    }

    inlineSettings(); // validates the inline properties
    LogCatalogProperties.dropForce(catalogProperties); // validates it
    createCondition = LogCatalogProperties.createCondition(catalogProperties);
    propertyMerge = LogCatalogProperties.propertyMerge(catalogProperties);
    commitRefresh = LogCatalogProperties.commitRefresh(catalogProperties);
    ConflictEncodings.Config conflictEncoding =
        LogCatalogProperties.conflictEncoding(catalogProperties);
    LogCatalogProperties.snapshotPaging(catalogProperties); // validates them
    inlineSnapshots.residency().budget(LogCatalogProperties.decodedBudget(catalogProperties));

    // Tables go under the warehouse without its trailing slash, as the catalog object does
    String warehouse = properties.get(CatalogProperties.WAREHOUSE_LOCATION);
    warehouseLocation = warehouse == null || warehouse.isEmpty()
        ? warehouse
        : LocationUtil.stripTrailingSlash(warehouse);
    if (sharedLog == null) {
      openLog(properties);
    }
    Preconditions.checkState(
        sharedLog != null && io != null, "%s opened no log", getClass().getSimpleName());
    cleanup = new CommitCleanup(io, cleanupExecutor);
    RuntimeConfig config = LogCatalogProperties.runtimeConfig(catalogProperties);
    if (clock != null) {
      config = config.withClock(clock);
    }
    if (compactionDraws != null) {
      config = config.withCompaction(config.compaction().withDraws(compactionDraws));
    }
    log = new CatalogLog(sharedLog, config,
        LogCatalogProperties.checkpointMemoize(catalogProperties),
        LogCatalogProperties.skippedRecords(catalogProperties));
    // Another catalog may create the log at once (two processes starting on a new warehouse):
    // either way, this one uses it.
    int[] paging = LogCatalogProperties.snapshotPaging(catalogProperties);
    // A log without a page store pages nothing: a compaction must put a sealed block's page
    log.bootstrap(conflictEncoding, log.pages() != null ? paging[0] : 0, paging[1]);
  }

  /**
   * Opens the catalog's log and the FileIO of its tables' files from its {@code properties}
   * ({@link #open}), for a catalog that was not given them.
   */
  protected void openLog(Map<String, String> properties) {
    throw new IllegalArgumentException(
        "Cannot initialize " + getClass().getSimpleName() + ": it has no log");
  }

  /** Uses {@code log} for the catalog's state, and {@code tableIO} for its tables' files. */
  protected final void open(SharedLog log, FileIO tableIO) {
    this.sharedLog = log;
    this.io = tableIO;
  }

  /**
   * Has {@link #close} close {@code resource}, which the catalog opened itself ({@link #openLog}):
   * not what it was given, which stays its caller's.
   */
  protected final void closeWithCatalog(java.io.Closeable resource) {
    closeables.addCloseable(resource);
  }

  /**
   * Closes what the catalog opened itself ({@link #closeWithCatalog}), and its metrics reporter;
   * first, it waits a moment for the deletes of files written for its commits that definitely
   * failed, and drops those still queued, leaving their files for a GC by listing ({@link
   * CommitCleanup#close}).
   */
  @Override
  public void close() throws java.io.IOException {
    try {
      if (cleanup != null) {
        cleanup.close();
      }
      closeables.close();
    } finally {
      super.close();
    }
  }

  /** The catalog's log, as {@link #initialize} opened it. */
  CatalogLog log() {
    return log;
  }

  /** The FileIO of the catalog's tables' files. */
  protected FileIO io() {
    return io;
  }

  @Override
  public String name() {
    return catalogName;
  }

  @Override
  protected Map<String, String> properties() {
    return catalogProperties;
  }

  /** Tables live in a namespace; the empty namespace is not supported. */
  @Override
  protected boolean isValidIdentifier(TableIdentifier tableIdentifier) {
    return !tableIdentifier.namespace().isEmpty();
  }

  /** A namespace's tables, on one read of the catalog, which also tells whether it exists. */
  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    CatalogState state = state();
    if (!namespace.isEmpty() && !state.containsNamespace(namespace)) {
      throw new NoSuchNamespaceException(
          "Cannot list tables for namespace. Namespace does not exist: %s", namespace);
    }
    return state.tables().stream()
        .filter(t -> t.namespace().equals(namespace))
        .sorted(Comparator.comparing(TableIdentifier::toString))
        .collect(Collectors.toList());
  }

  /**
   * Drops {@code identifier}. A drop does not depend on the table's state, but its record names
   * the version it read, so one that conflicts with a concurrent commit to the table is staged
   * again on a fresh read, after the commit loop's wait after a lost race, up to {@link
   * #OPERATION_ATTEMPTS} times. false means only that the table did not exist. What an attempt
   * that did not land wrote first (the version of an inline table it keeps the files of) goes to
   * the catalog's cleanup ({@link CommitCleanup}), unless the attempt may have landed.
   *
   * @throws ServiceUnavailableException if every attempt conflicted: nothing was dropped
   */
  @Override
  public boolean dropTable(TableIdentifier identifier, boolean purge) {
    for (int attempt = 1; ; attempt++) {
      final Replica<CatalogState> read = log.read();
      if (!read.state().containsTable(identifier)) {
        return false;
      }
      CatalogMutation mut = mutation(read);
      Purged purged;
      String kept = null;
      try {
        purged = purge ? purgedVersion(identifier, read) : null;
        if (!purge) {
          kept = keptVersion(identifier, read, mut::wroteAhead);
        }
        mut.dropTable(identifier).commit(log);
      } catch (RuntimeException e) {
        cleanup.delete(mut.abandonedFiles());
        if (e instanceof NoSuchTableException) {
          return false;
        }
        if (!(e instanceof CommitFailedException)) {
          throw e;
        }
        if (attempt >= OPERATION_ATTEMPTS || !log.waitBeforeRetry(attempt)) {
          throw unavailable((CommitFailedException) e, attempt, "drop table " + identifier);
        }
        continue;
      }
      if (kept != null) {
        LOG.info("Dropped inline table {}: register {} to bring it back", identifier, kept);
      }
      if (!purge && read.state().isInlineTable(identifier)) {
        // an engine that purges the table itself reads it from the location it loaded it at
        droppedTables.record(identifier.toString(), metadataLocation(read.state(), identifier), kept);
      }
      purge(identifier, purged);
      forget(read.state(), identifier);
      return true;
    }
  }

  /**
   * Forgets what the catalog keeps of {@code identifier}, as {@code read} has it, a table this
   * catalog dropped: the snapshots its loads made, the pages they read and where those are (Bug
   * 159; INLINE_MANIFESTS.md MD6).
   */
  private void forget(CatalogState read, TableIdentifier identifier) {
    Integer tblId = read.tableId(identifier);
    if (tblId != null) {
      inlineSnapshots.forget(tblId);
    }
  }

  /**
   * Writes the version of {@code identifier} that {@code read} holds, which a drop that keeps the
   * table's files removes, to the table's metadata directory as a pointer table's is (its lists,
   * then a metadata file), giving each file to {@code written}; returns the metadata file. Writes
   * nothing, and returns null, for a pointer table, whose metadata file and lists are in storage,
   * or where {@link LogCatalogProperties#DROP_MATERIALIZE} is off. A write that fails has what was
   * written deleted, and fails the drop; with {@link LogCatalogProperties#DROP_FORCE}, the drop
   * goes on with none, and leaves the table's files with no metadata file to register.
   */
  private String keptVersion(
      TableIdentifier identifier, Replica<CatalogState> read, Consumer<String> written) {
    if (!LogCatalogProperties.dropMaterialize(catalogProperties)
        || !read.state().isInlineTable(identifier)) {
      return null;
    }
    try {
      return tableOpsAsRead(identifier, read).materialize(written);
    } catch (NoSuchTableException | CommitFailedException e) {
      throw e; // the table changed since the read, which the drop reads again
    } catch (RuntimeException e) {
      if (!LogCatalogProperties.dropForce(catalogProperties)) {
        throw e;
      }
      LOG.warn("Cannot write {} to its metadata directory: dropping it anyway ({}), which leaves "
          + "its files with no metadata file to register", identifier,
          LogCatalogProperties.DROP_FORCE, e);
      return null;
    }
  }

  /**
   * The metadata a drop with purge deletes the files of: the version of {@code identifier} that
   * {@code read} holds, which the drop removes, with its history: a compaction after the drop lands
   * deletes the pages that hold its sealed snapshots (Bug 94). Null if its metadata file or a page
   * of its history is lost: the drop goes on and leaves the table's files, as Iceberg's metastores
   * drop such a table (apache/iceberg#5510; Bug 88). A file gone because the table changed since
   * {@code read} is that change (Bug 87).
   */
  private Purged purgedVersion(TableIdentifier identifier, Replica<CatalogState> read) {
    return purgedVersion(identifier, () -> tableOpsAsRead(identifier, read));
  }

  /**
   * A version a drop with purge deletes the files of, and the FileIO its operations read it with:
   * the table's, which serves the manifests whose content the catalog holds (INLINE_MANIFESTS.md).
   */
  private static final class Purged {
    private final TableMetadata version;
    private final FileIO io;

    Purged(TableMetadata version, FileIO io) {
      this.version = version;
      this.io = io;
    }
  }

  /**
   * As {@link #purgedVersion(TableIdentifier, Replica)}, of the version the operations {@code
   * load} makes load (which may fail as they are made: they load the table).
   */
  private static Purged purgedVersion(
      TableIdentifier identifier, java.util.function.Supplier<FileIOTableOperations> load) {
    try {
      FileIOTableOperations ops = load.get();
      TableMetadata version = ops.current();
      version.snapshots(); // now, while the catalog names their pages
      ops.keepSealedContent(); // and their manifests' content, which the purge reads
      return new Purged(version, ops.io());
    } catch (org.apache.iceberg.exceptions.NotFoundException | SnapshotPages.MissingPage e) {
      LOG.warn("Cannot load the metadata or history of {}: dropping it without purging its files",
          identifier, e);
      return null;
    }
  }

  /**
   * Deletes the files of {@code version}, the version of {@code identifier} that a drop which has
   * landed removed ({@link #purgedVersion}, read before the drop landed); nothing if null. A file
   * the purge cannot read or delete is left behind and logged, not reported: the drop has landed,
   * and work after a commit lands does not change its outcome (design.md I10; Bug 96).
   */
  private void purge(TableIdentifier identifier, Purged version) {
    if (version == null) {
      return;
    }
    try {
      // through the table's FileIO: the catalog's reads no manifest the catalog holds the content
      // of, and the purge would leave the files they name
      CatalogUtil.dropTableData(skippingInlinePaths(version.io), version.version);
    } catch (RuntimeException e) {
      LOG.warn("Dropped table {}, but could not delete all of its files", identifier, e);
    }
  }

  /**
   * {@code io}, ignoring deletes of the inline:// pseudo-locations an inline table's metadata
   * names.
   */
  private static FileIO skippingInlinePaths(FileIO io) {
    return new FileIO() {
      @Override
      public InputFile newInputFile(String path) {
        return io.newInputFile(path);
      }

      @Override
      public OutputFile newOutputFile(String path) {
        return io.newOutputFile(path);
      }

      @Override
      public void deleteFile(String path) {
        if (!path.startsWith("inline://")) {
          io.deleteFile(path);
        }
      }
    };
  }

  @Override
  public void renameTable(TableIdentifier from, TableIdentifier to) {
    commitOnAFreshRead("rename table " + from + " to " + to,
        read -> mutation(read).renameTable(from, to));
  }

  /**
   * Brings pointer table {@code identifier} back into inline storage, as a maintenance call
   * (docs/SNAPSHOT_PAGING.md, "Re-inlining"): a full update of its current metadata, unchanged,
   * whose history behind the sealing line goes to import pages in a catalog that pages, so a
   * table of any depth fits. Returns whether the table is inline afterwards: false in a catalog
   * that does not inline, or when its head does not fit in {@code
   * fileio.catalog.inline.max.update.size}, or its record in what the log stores, which leaves it
   * as it was. Retries a conflict with a concurrent commit to the table on a fresh read, as many
   * times as Iceberg retries a commit.
   */
  public boolean reinline(TableIdentifier identifier) {
    for (int attempt = 1; ; attempt++) {
      Replica<CatalogState> read = log.read();
      Integer tblId = read.state().tableId(identifier);
      if (tblId == null) {
        throw new NoSuchTableException("Table does not exist: %s", identifier);
      }
      if (read.state().isInlineTable(tblId)) {
        return true;
      }
      CatalogMutation mut = mutation(read);
      try {
        FileIOTableOperations ops = tableOpsAsRead(identifier, read);
        TableMetadata current = ops.current();
        if (!ops.stageUpdate(mut, current, current, false) || !fits(mut)) {
          return false;
        }
        mut.commit(log);
        return true;
      } catch (RuntimeException e) {
        // It writes no file ahead of its record (its import pages are pages, which only the sweep
        // deletes), but any it did would go as every operation's do
        cleanup.delete(mut.abandonedFiles());
        if (!(e instanceof CommitFailedException)
            || attempt >= org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES_DEFAULT + 1) {
          throw e;
        }
      }
    }
  }

  /**
   * Deletes the orphaned pages of the catalog's log, as Iceberg's orphan-file removal deletes the
   * files no metadata of a table names: a maintenance operation, for an operator to schedule,
   * which nothing in the catalog calls. Returns the names of the pages it deleted.
   *
   * <p>It reads the catalog, lists the log's page store once, and deletes each page that is garbage
   * under the catalog it read, and so under every catalog after it:
   *
   * <ul>
   *   <li>a page of the committed set (docs/COMMITTED_PAGING.md, "Orphans") that the set does not
   *       reference and whose ids end at or below its floor: one whose PageOut was refused, never
   *       sent, or lost with its compactor. A compaction that pages sweeps these too;
   *   <li>a page of a table's sealed snapshots (docs/SNAPSHOT_PAGING.md, "Page GC") of a table
   *       that is gone (dropped, or evicted to a pointer table), or sealed at a version of its
   *       table the catalog has reached and does not name: a block whose every snapshot expired,
   *       or an import page of a re-inlining whose record did not land. The compactor whose root
   *       drops a page deletes it once the root lands; a root does not record the pages it
   *       dropped, so one that compactor failed to delete, or did not get to, only this finds.
   * </ul>
   *
   * <p>Safe from any read, however stale, while other writers commit and compact: once garbage, a
   * page is never named again. A committed set's page whose PageOut may still land ends above the
   * floor; a snapshot page that a record after the read sealed is of a table, or a version of its
   * table, the read has not reached. A reader that holds an older read and needs a page this
   * deleted reads the table's snapshots as the table is now, as after any compactor's delete
   * ({@code PageCollectedException}). It deletes pages only: what commits that failed wrote among
   * the tables' files the catalog deletes as they fail ({@link CommitCleanup}).
   *
   * <p>Cost: a read of the catalog, a LIST of the page store, and a delete per page it deletes. Run
   * it now and then (as a table's orphan-file removal is run, daily or weekly), and after a writer
   * crashed or a store failed deletes; a store that cannot list its pages deletes nothing.
   *
   * @throws RuntimeException if the read, the listing or a delete failed: the pages deleted before
   *     it stay deleted, and the next run deletes the rest
   */
  public List<String> deleteOrphanPages() {
    return log.sweep(log.read());
  }

  /** Whether {@code mut}'s record fits in what the catalog's log stores (CatalogLog.commit). */
  private boolean fits(CatalogMutation mut) {
    long bound = log.maxRecordBytes();
    return bound <= 0 || log.recordBytes(mut) <= bound;
  }

  /**
   * Commits what {@code stage} stages on a fresh read of the catalog, and on another, after the
   * commit loop's wait after a lost race, if it conflicts with a concurrent change. A catalog
   * operation does not depend on what its caller read, but its record names what it read: the
   * version of its namespace, or of the parent of one it drops, which any change of its children
   * bumps (a table created in it, a sibling created); of a table it renames; and, for a name it
   * binds (a namespace created, a table's new name), the namespace's removals or its version, by
   * the catalog's create condition. A property change names the version of its namespace's
   * properties, versioned, or, by key, only its namespace, which it needs to exist (docs/SPEC.md
   * "Property Changes"). {@code stage} checks existence on each read.
   *
   * @throws ServiceUnavailableException if each of {@link #OPERATION_ATTEMPTS} commits conflicted
   *     (the callers of these operations expect no {@link CommitFailedException}): nothing was
   *     committed
   */
  private void commitOnAFreshRead(
      String operation, Function<Replica<CatalogState>, CatalogMutation> stage) {
    for (int attempt = 1; ; attempt++) {
      try {
        stage.apply(log.read()).commit(log);
        return;
      } catch (CommitFailedException e) {
        if (attempt >= OPERATION_ATTEMPTS || !log.waitBeforeRetry(attempt)) {
          throw unavailable(e, attempt, operation);
        }
      }
    }
  }

  /**
   * A transaction staged on {@code read}, whose names bind by the catalog's create condition and
   * whose property changes go in the catalog's form ({@link #propertyMerge}).
   */
  private CatalogMutation mutation(Replica<CatalogState> read) {
    return new CatalogMutation(read, createCondition, propertyMerge);
  }

  /** Whether this catalog's property changes apply by key ({@code fileio.catalog.property.merge}). */
  public boolean propertyMerge() {
    return propertyMerge;
  }

  /**
   * The failure of {@code operation}, whose {@code attempts} commits each conflicted with a
   * concurrent change, the last with {@code conflict}: the catalog is too busy for it now, and
   * nothing of it was committed, so it may be run again.
   */
  static ServiceUnavailableException unavailable(
      CommitFailedException conflict, int attempts, String operation) {
    return new ServiceUnavailableException(conflict,
        "Cannot %s: each of its %s commits conflicted with a concurrent change, and none took "
            + "effect (%s)", operation, attempts, conflict.getMessage());
  }

  @Override
  protected TableOperations newTableOps(TableIdentifier tableIdentifier) {
    return newTableOps(tableIdentifier, null);
  }

  /**
   * Whether a catalog transaction's create of a table its names found absent stages without looking
   * the table up ({@link #createTransactionOfAbsentTable}). Here it may: the transaction stages
   * the table's snapshots through these operations, which use nothing of a read (a refresh that
   * finds no table leaves them as made) and pass on that they are a {@code ManifestListSink} in an
   * inline-ML catalog, so a snapshot the transaction adds keeps its list inline; and its commit
   * stages the create on its own read, through operations of its own ({@link #commitTransaction}),
   * where the name is checked.
   */
  @Override
  protected boolean createsAbsentTablesUnread() {
    return true;
  }

  @Override
  public TableBuilder buildTable(TableIdentifier identifier, Schema schema) {
    return new LogTableBuilder(identifier, schema);
  }

  /**
   * Iceberg's table builder, whose replace transactions commit as replaces (Bug 81), and refuse a
   * view's name, as a view catalog's do.
   */
  private class LogTableBuilder extends BaseMetastoreViewCatalogTableBuilder {
    LogTableBuilder(TableIdentifier identifier, Schema schema) {
      super(identifier, schema);
    }

    @Override
    public Transaction replaceTransaction() {
      return replacing(super.replaceTransaction());
    }

    @Override
    public Transaction createOrReplaceTransaction() {
      return replacing(super.createOrReplaceTransaction());
    }

    private Transaction replacing(Transaction transaction) {
      ((FileIOTableOperations) ((BaseTransaction) transaction).underlyingOps()).replaces = true;
      return transaction;
    }
  }

  /**
   * How a copy of a table's FileIO built again by name opens this catalog ({@link CatalogReach}),
   * or null if it cannot ({@link #byNameProperties}); made once the catalog is initialized.
   */
  private CatalogReach reach() {
    java.util.Optional<CatalogReach> made = reach;
    if (made == null) {
      Map<String, String> byName = byNameProperties();
      made = byName == null
          ? java.util.Optional.empty()
          : java.util.Optional.of(
              new CatalogReach(getClass().getName(), name(), catalogObjectLocation(), byName));
      reach = made;
    }
    return made.orElse(null);
  }

  /**
   * The properties that load this catalog by name ({@code catalog-impl} its class, which has a
   * public no-arg constructor), or null if none do: a catalog over a log it was given.
   */
  protected Map<String, String> byNameProperties() {
    return null;
  }

  /**
   * The FileIO of table {@code tblId} as a fresh read of the catalog has it, with the table's
   * version there; null if there is no such table: what a copy of the table's FileIO built again
   * by name reads the manifests the catalog holds the content of through ({@link CatalogReach}).
   */
  CatalogReach.Loaded loadTableIO(int tblId) {
    Replica<CatalogState> read = log.read();
    TableIdentifier identifier = read.state().tableIdentifier(tblId);
    if (identifier == null) {
      return null;
    }
    return new CatalogReach.Loaded(
        read.state().tableVersion(tblId), newTableOps(identifier, read).tableIO);
  }

  /**
   * Operations on {@code tableIdentifier}: as {@code read} holds it, without refresh, or, if null,
   * as the next refresh finds it.
   */
  FileIOTableOperations newTableOps(TableIdentifier tableIdentifier, Replica<CatalogState> read) {
    InlineSettings inline = inlineSettings();
    FileIOTableOperations ops =
        inline.manifests
            ? new InlineManifestTableOperations(
                tableIdentifier, log, io, inline, inlineSnapshots, read, cleanup)
            : new FileIOTableOperations(
                tableIdentifier, log, io, inline, inlineSnapshots, read, cleanup);
    ops.pinsCommitOnce = pinsCommitOnce;
    ops.snapshotIds = snapshotIds;
    ops.workers = workers;
    ops.tableIO.readsDropsFrom(droppedTables);
    ops.tableIO.reaches(reach());
    ops.pinsExpiries = !LogCatalogProperties.expiryMerge(catalogProperties);
    ops.createCondition = createCondition;
    ops.propertyMerge = propertyMerge;
    ops.commitRefresh = commitRefresh;
    return ops;
  }

  /**
   * Operations on {@code identifier} as {@code read} holds it, for an operation staged on {@code
   * read}. If the metadata file {@code read}'s pointer names is gone, deleted by a drop with purge
   * or a commit that deletes old metadata files landing since {@code read} (Bug 87), the table has
   * changed since the read, as a conflict of the operation's record would say:
   * NoSuchTableException if a fresh read finds it dropped, else {@link ChangedSinceReadException}.
   * Throws the NotFoundException if the fresh read names the same file, which is lost.
   */
  private FileIOTableOperations tableOpsAsRead(
      TableIdentifier identifier, Replica<CatalogState> read) {
    try {
      return newTableOps(identifier, read);
    } catch (org.apache.iceberg.exceptions.NotFoundException missing) {
      String file = read.state().location(identifier);
      if (file == null) {
        // Not a pointer's metadata file: an inline table's (a collected snapshot page's)
        throw missing;
      }
      CatalogState now = log.read().state();
      if (!now.containsTable(identifier)) {
        throw new NoSuchTableException("Table does not exist: %s", identifier);
      }
      if (file.equals(now.location(identifier))) {
        throw missing;
      }
      throw new ChangedSinceReadException(missing, identifier);
    }
  }

  /**
   * A table changed since a read of the catalog, whose metadata file that read names is gone
   * ({@link #tableOpsAsRead}), or a page of its sealed snapshots that a staging there reads
   * ({@link PageCollectedException}): an operation staged on that read conflicts, as its record
   * would where it lands. Not a change of anything the operation read: one staged on a newer read
   * than {@code read} may find the table as it is now.
   */
  static final class ChangedSinceReadException extends CommitFailedException {
    ChangedSinceReadException(Throwable cause, TableIdentifier identifier) {
      super(cause, "Cannot commit: table %s changed since it was read", identifier);
    }

    ChangedSinceReadException(PageCollectedException collected, TableIdentifier identifier) {
      super(collected, "Cannot commit %s: %s", identifier, collected.getMessage());
    }
  }

  /**
   * Makes this catalog's table commits leave what Iceberg commits once unpinned, as a writer that
   * relies on replay to tell it from the delta ({@link TableChange#commitOnce}): for tests of that.
   * A catalog transaction still pins the tables it writes.
   */
  LogCatalog leavingCommitOnceUnpinned() {
    this.pinsCommitOnce = false;
    return this;
  }

  //
  // ViewCatalog (docs/VIEWS.md)
  //

  /**
   * Operations on view {@code identifier}, as the next refresh finds it: its whole metadata inline
   * where the catalog inlines ({@code fileio.catalog.inline}, which inlines tables and views
   * alike) and it fits, else in a metadata file.
   */
  @Override
  protected ViewOperations newViewOps(TableIdentifier identifier) {
    InlineSettings inline = inlineSettings();
    return new LogViewOperations(identifier, ViewUtil.fullViewName(name(), identifier), log, io,
        inline.metadata, inline.maxUpdateSize, cleanup, createCondition, propertyMerge);
  }

  @Override
  public List<TableIdentifier> listViews(Namespace namespace) {
    CatalogState state = state();
    if (!namespace.isEmpty() && !state.containsNamespace(namespace)) {
      throw new NoSuchNamespaceException(
          "Cannot list views for namespace. Namespace does not exist: %s", namespace);
    }
    return state.views().stream()
        .filter(v -> v.namespace().equals(namespace))
        .sorted(Comparator.comparing(TableIdentifier::toString))
        .collect(Collectors.toList());
  }

  /**
   * Drops view {@code identifier}, staged again on a fresh read after a conflict with a concurrent
   * change, as a table's drop is. Once the drop has landed, a pointer view's metadata file is
   * deleted, as JDBC's drop deletes it ({@code gc.enabled}); an inline view has none (V9). A drop
   * whose outcome is unknown keeps the file. false means only that the view did not exist.
   *
   * @throws ServiceUnavailableException if every attempt conflicted: nothing was dropped
   */
  @Override
  public boolean dropView(TableIdentifier identifier) {
    for (int attempt = 1; ; attempt++) {
      Replica<CatalogState> read = log.read();
      CatalogState.ViewEntry entry = read.state().viewEntry(identifier);
      if (entry == null) {
        return false;
      }
      ViewMetadata dropped = entry.isInline() ? null : droppedMetadata(identifier, entry);
      CatalogMutation mut = mutation(read);
      String kept = null;
      try {
        if (entry.isInline()) {
          kept = keptView(identifier, entry, mut::wroteAhead);
        }
        mut.dropView(identifier).commit(log);
      } catch (RuntimeException e) {
        cleanup.delete(mut.abandonedFiles());
        if (e instanceof NoSuchViewException) {
          return false;
        }
        if (!(e instanceof CommitFailedException)) {
          throw e;
        }
        if (attempt >= OPERATION_ATTEMPTS || !log.waitBeforeRetry(attempt)) {
          throw unavailable((CommitFailedException) e, attempt, "drop view " + identifier);
        }
        continue;
      }
      if (kept != null) {
        LOG.info("Dropped inline view {}: register {} to bring it back", identifier, kept);
      }
      if (dropped != null) {
        try {
          CatalogUtil.dropViewMetadata(io, dropped);
        } catch (RuntimeException e) {
          // the drop has landed: work after it does not change its outcome (design.md I10)
          LOG.warn("Dropped view {}, but could not delete its metadata file", identifier, e);
        }
      }
      return true;
    }
  }

  /**
   * Writes the inline view a drop removes to a metadata file in its metadata directory, as a pointer
   * view's is, if its {@code gc.enabled} is false: Iceberg keeps a dropped view's metadata file
   * then, for {@code registerView} to bring it back, and an inline view has none, as a non-purge
   * drop of an inline table writes one ({@link LogCatalogProperties#DROP_MATERIALIZE}). Returns the
   * file, given to {@code written} too; null if it writes none. A write that fails fails the drop;
   * with {@link LogCatalogProperties#DROP_FORCE}, the drop goes on with none.
   */
  private String keptView(
      TableIdentifier identifier, CatalogState.ViewEntry entry, Consumer<String> written) {
    if (!LogCatalogProperties.dropMaterialize(catalogProperties)) {
      return null;
    }
    ViewMetadata metadata = InlineViewMetadata.decode(entry.inlineMetadata(), entry.codec, null);
    if (PropertyUtil.propertyAsBoolean(metadata.properties(),
        org.apache.iceberg.TableProperties.GC_ENABLED,
        org.apache.iceberg.TableProperties.GC_ENABLED_DEFAULT)) {
      return null;
    }
    try {
      String file = ((LogViewOperations) newViewOps(identifier)).writeFile(metadata);
      written.accept(file);
      return file;
    } catch (RuntimeException e) {
      if (!LogCatalogProperties.dropForce(catalogProperties)) {
        throw e;
      }
      LOG.warn("Cannot write view {} to its metadata directory: dropping it anyway ({})",
          identifier, LogCatalogProperties.DROP_FORCE, e);
      return null;
    }
  }

  /**
   * The metadata of the pointer view a drop removes, whose file the drop deletes once it lands;
   * null if the file is gone (the drop goes on, deleting nothing).
   */
  private ViewMetadata droppedMetadata(TableIdentifier identifier, CatalogState.ViewEntry entry) {
    try {
      return org.apache.iceberg.view.ViewMetadataParser.read(io, entry.metadataLocation);
    } catch (org.apache.iceberg.exceptions.NotFoundException e) {
      LOG.warn("Cannot read the metadata file of view {}: dropping it without deleting the file",
          identifier, e);
      return null;
    }
  }

  /**
   * Registers a table as {@link BaseMetastoreCatalog#registerTable} does, refusing a view's name
   * first, as JDBC's does: the commit refuses it too, but only after reading the metadata file.
   */
  @Override
  public org.apache.iceberg.Table registerTable(
      TableIdentifier identifier, String metadataFileLocation) {
    if (isValidIdentifier(identifier) && state().containsView(identifier)) {
      throw new org.apache.iceberg.exceptions.AlreadyExistsException(
          "View with same name already exists: %s", identifier);
    }
    return super.registerTable(identifier, metadataFileLocation);
  }

  @Override
  public void renameView(TableIdentifier from, TableIdentifier to) {
    commitOnAFreshRead("rename view " + from + " to " + to,
        read -> mutation(read).renameView(from, to));
  }

  /** The InlineSnapshots its loads made (tests). */
  InlineSnapshots inlineSnapshots() {
    return inlineSnapshots;
  }

  /** The newest state the catalog has read, or null before it read one. */
  private CatalogState newestState() {
    CatalogLog current = log;
    Replica<CatalogState> newest = current != null ? current.newest() : null;
    return newest != null ? newest.state() : null;
  }

  /** How this catalog stores table metadata, from its {@code fileio.catalog.inline*} properties. */
  private InlineSettings inlineSettings() {
    return new InlineSettings(
        Boolean.parseBoolean(catalogProperties.getOrDefault(INLINE_ENABLED, "false")),
        Boolean.parseBoolean(catalogProperties.getOrDefault(INLINE_MANIFESTS, "false")),
        Boolean.parseBoolean(catalogProperties.getOrDefault(INLINE_STRICT, "false")),
        configuredInlineCodec(),
        Integer.parseInt(
            catalogProperties.getOrDefault(
                INLINE_MAX_UPDATE_SIZE, String.valueOf(InlineDeltaCodec.APPEND_LIMIT))),
        Boolean.parseBoolean(catalogProperties.getOrDefault(LOAD_LAZY, "true")),
        manifestBuffers(),
        manifestCounts);
  }

  // The manifests this catalog's producers wrote, held until their commits: one set for all its
  // tables' operations, since a catalog transaction commits through operations of its own
  private InlineManifests.Buffers manifestBuffers = null;
  // What it did with manifests' content, whether or not it inlines manifests itself
  private final InlineManifests.Counts manifestCounts = new InlineManifests.Counts();

  /** What this catalog did with manifests' content: inlined, written out, served (tests). */
  InlineManifests.Counts inlineManifestCounts() {
    return manifestCounts;
  }

  /** This catalog's held manifests, if it has made them (tests). */
  synchronized InlineManifests.Buffers inlineManifestBuffers() {
    return manifestBuffers;
  }

  /** This catalog's held manifests, or null if it does not inline manifests. */
  private synchronized InlineManifests.Buffers manifestBuffers() {
    if (!Boolean.parseBoolean(
        catalogProperties.getOrDefault(INLINE_MANIFEST_CONTENT, "false"))) {
      return null;
    }
    if (manifestBuffers == null) {
      int maxBytes = Integer.parseInt(catalogProperties.getOrDefault(
          INLINE_MANIFEST_CONTENT_MAX_BYTES,
          String.valueOf(DEFAULT_INLINE_MANIFEST_CONTENT_MAX_BYTES)));
      Preconditions.checkArgument(
          maxBytes >= 0, "Invalid %s: %s", INLINE_MANIFEST_CONTENT_MAX_BYTES, maxBytes);
      long tableBytes = Long.parseLong(catalogProperties.getOrDefault(
          INLINE_MANIFEST_CONTENT_TABLE_BYTES,
          String.valueOf(DEFAULT_INLINE_MANIFEST_CONTENT_TABLE_BYTES)));
      Preconditions.checkArgument(
          tableBytes >= 0, "Invalid %s: %s", INLINE_MANIFEST_CONTENT_TABLE_BYTES, tableBytes);
      manifestBuffers = new InlineManifests.Buffers(maxBytes, tableBytes, manifestCounts);
    }
    return manifestBuffers;
  }

  /**
   * A table's snapshots as a read of the catalog held them, which a page holds that has been
   * collected since: the table has moved past that version, or is gone (SNAPSHOT_PAGING.md, "Page
   * GC"). A load holding that read reads them from the table as it is now, and finds them gone
   * only with the table, which does not exist ({@link NoSuchTableException}, Bug 93); a commit
   * staged on that read fails as stale.
   */
  static final class PageCollectedException extends org.apache.iceberg.exceptions.NotFoundException {
    private final TableIdentifier table;
    private final int read;

    PageCollectedException(
        SnapshotPages.MissingPage cause, TableIdentifier table, int read, int now) {
      super(cause, "The snapshots of %s at version %s are gone (page %s; the table is %s)",
          table, read, cause.name, now == -1 ? "gone" : "at version " + now);
      this.table = table;
      this.read = read;
    }

    /**
     * The table that is gone, as Iceberg says so: a handle's snapshots, asked for once its table
     * was dropped, are a dropped table's (a REST catalog's lazy load loads the table again, and
     * finds none), as its commits and refreshes are.
     */
    NoSuchTableException asNoSuchTable() {
      return new NoSuchTableException(
          this, "Table does not exist: %s (dropped since a load of version %s)", table, read);
    }
  }

  /** How a catalog stores table metadata: in the catalog file (inline) or in metadata files. */
  static final class InlineSettings {
    /** Inline TableMetadata: table updates go to the catalog file, as long as they fit. */
    final boolean metadata;
    /** Inline manifest lists too: snapshots stage their lists instead of writing Avro files. */
    final boolean manifests;
    /** Reject loading a table with both inline and file manifest lists, instead of warning. */
    final boolean strict;
    /** Codec for full inline TableMetadata. */
    final InlineMetadataCodec codec;
    /** The largest inline table update, in bytes; a larger one writes a metadata file. */
    final int maxUpdateSize;
    /** A load makes what it holds as it is used ({@code fileio.catalog.load.lazy}). */
    final boolean lazyLoads;
    /**
     * The catalog's held manifests, if it inlines manifests' content
     * ({@code fileio.catalog.inline.manifest.content}); else null.
     */
    final InlineManifests.Buffers manifestContent;
    /** What the catalog did with manifests' content, whether or not it inlines manifests. */
    final InlineManifests.Counts manifestCounts;

    InlineSettings(
        boolean metadata,
        boolean manifests,
        boolean strict,
        InlineMetadataCodec codec,
        int maxUpdateSize) {
      this(metadata, manifests, strict, codec, maxUpdateSize, true, null,
          new InlineManifests.Counts());
    }

    InlineSettings(
        boolean metadata,
        boolean manifests,
        boolean strict,
        InlineMetadataCodec codec,
        int maxUpdateSize,
        boolean lazyLoads,
        InlineManifests.Buffers manifestContent,
        InlineManifests.Counts manifestCounts) {
      Preconditions.checkArgument(
          !manifests || metadata,
          "fileio.catalog.inline.manifests=true requires fileio.catalog.inline=true");
      Preconditions.checkArgument(
          manifestContent == null || manifests,
          "%s=true requires fileio.catalog.inline.manifests=true", INLINE_MANIFEST_CONTENT);
      Preconditions.checkArgument(
          maxUpdateSize > 0, "Invalid %s: %s", INLINE_MAX_UPDATE_SIZE, maxUpdateSize);
      this.metadata = metadata;
      this.manifests = manifests;
      this.strict = strict;
      this.codec = codec;
      this.maxUpdateSize = maxUpdateSize;
      this.lazyLoads = lazyLoads;
      this.manifestContent = manifestContent;
      this.manifestCounts = manifestCounts;
    }
  }

  @Override
  protected String defaultWarehouseLocation(TableIdentifier tableIdentifier) {
    boolean unique =
        PropertyUtil.propertyAsBoolean(
            catalogProperties,
            CatalogProperties.UNIQUE_TABLE_LOCATION,
            CatalogProperties.UNIQUE_TABLE_LOCATION_DEFAULT);
    String location = String.join(
        "/",
        defaultNamespaceLocation(tableIdentifier.namespace()),
        LocationUtil.tableLocation(tableIdentifier, unique));
    Preconditions.checkArgument(!takesTheCatalogObjects(location),
        "Cannot create table %s at its default location, %s: it is the catalog object's or under"
            + " it; give the table a location", tableIdentifier, location);
    return location;
  }

  private String defaultNamespaceLocation(Namespace namespace) {
    if (namespace.isEmpty()) {
      return warehouseLocation;
    }
    return warehouseLocation + "/" + String.join("/", namespace.levels());
  }

  /**
   * Where the catalog keeps an object of its own among its tables' files, which no namespace and
   * no table may take as its default location; null if it keeps none there (a log elsewhere). A
   * {@link FileIOCatalog} keeps its log's object at {@code <warehouse>/catalog}, unless it is given
   * another location.
   */
  protected String catalogObjectLocation() {
    return null;
  }

  /**
   * Whether {@code location}, a namespace's or a table's default location, is the catalog object's
   * or under it: a store with directories (ADLS with a hierarchical namespace) cannot hold a path
   * as a file and a directory at once.
   */
  private boolean takesTheCatalogObjects(String location) {
    String object = catalogObjectLocation();
    if (object == null || warehouseLocation == null || warehouseLocation.isEmpty()) {
      return false;
    }
    object = LocationUtil.stripTrailingSlash(object);
    return location.equals(object) || location.startsWith(object + "/");
  }

  /**
   * Refuses to create {@code namespace} if its default location is the catalog object's or under
   * it: the top-level namespace {@code catalog} of a FileIOCatalog at its default location, and
   * any namespace under it, which would create it as a missing ancestor.
   */
  private void checkNamespaceLocation(Namespace namespace) {
    if (namespace.isEmpty()) {
      return; // CatalogMutation refuses it
    }
    String location = defaultNamespaceLocation(namespace);
    Preconditions.checkArgument(!takesTheCatalogObjects(location),
        "Cannot create namespace %s: its location, %s, is the catalog object's or under it",
        namespace, location);
  }

  /**
   * The location {@code table}'s metadata loads from in {@code state}, or null if it has no table
   * of that name. It names the table's version: a pointer table gets a new metadata file on
   * every commit, and an inline table's location is {@code inline://<table>#<id>.<version>}. The
   * table id tells apart tables that held the name in turn, whose versions each count from 1:
   * BaseMetastoreTableOperations reloads only when the location changes, so a handle to a table
   * that was dropped or renamed away must not see the same location for its successor.
   */
  static String metadataLocation(CatalogState state, TableIdentifier table) {
    String location = state.location(table);
    if (location != null || !state.isInlineTable(table)) {
      return location;
    }
    Integer numId = state.tableId(table);
    return "inline://" + table + "#" + numId + "." + state.tableVersion(numId);
  }

  /** The catalog's state, as a fresh read of its log finds it. */
  private CatalogState state() {
    return log.read().state();
  }

  /**
   * Resolves the codec used for new full inline-TM writes from the catalog
   * properties (defaults to {@link #DEFAULT_INLINE_TM_CODEC}). Decode is
   * always driven by the per-record codec discriminator on the wire — this
   * setting only affects encode paths.
   */
  private InlineMetadataCodec configuredInlineCodec() {
    String shortName = catalogProperties.getOrDefault(INLINE_TM_CODEC, DEFAULT_INLINE_TM_CODEC);
    return InlineMetadataCodecs.byShortName(shortName);
  }

  //
  // SupportsNamespaces
  //

  @Override
  public void createNamespace(Namespace namespace, Map<String, String> metadata) {
    checkNamespaceLocation(namespace);
    commitOnAFreshRead("create namespace " + namespace,
        read -> mutation(read).createNamespace(namespace, metadata));
  }

  @Override
  public List<Namespace> listNamespaces(Namespace namespace) throws NoSuchNamespaceException {
    CatalogState state = state();
    if (!namespace.isEmpty() && !state.namespaces().contains(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }
    return state.namespaces().stream()
        .filter(ns -> !ns.isEmpty())
        .filter(ns -> ns.length() == namespace.length() + 1)
        .filter(ns -> {
          // Direct child: prefix matches `namespace` and has exactly one extra level
          for (int i = 0; i < namespace.length(); i++) {
            if (!ns.level(i).equals(namespace.level(i))) {
              return false;
            }
          }
          return true;
        })
        .sorted(Comparator.comparing(Namespace::toString))
        .collect(Collectors.toList());
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(Namespace namespace)
      throws NoSuchNamespaceException {
    CatalogState state = state();
    if (state.namespaces().contains(namespace)) {
      return state.namespaceProperties(namespace);
    } else {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }
  }

  @Override
  public boolean dropNamespace(Namespace namespace) throws NamespaceNotEmptyException {
    try {
      commitOnAFreshRead("drop namespace " + namespace,
          read -> mutation(read).dropNamespace(namespace));
    } catch (NoSuchNamespaceException e) {
      return false;
    }
    return true;
  }

  @Override
  public boolean setProperties(Namespace namespace, Map<String, String> properties)
      throws NoSuchNamespaceException {
    commitOnAFreshRead("change the properties of namespace " + namespace,
        read -> mutation(read).updateProperties(namespace, properties));
    return true;
  }

  @Override
  public boolean removeProperties(Namespace namespace, Set<String> properties)
      throws NoSuchNamespaceException {
    return setProperties(
        namespace,
        properties.stream().collect(Maps::newHashMap, (m, k) -> m.put(k, null), Map::putAll));
  }

  /**
   * Whether two tables' JSON heads (TableMetadataParser's) are one table's: the same JSON values,
   * but for the order of what Iceberg's builder keeps in hash maps, which is no part of a table and
   * differs between a writer's builder and the catalog's form of the same version: properties (a
   * JSON object, whose keys compare unordered), and statistics and partition statistics files,
   * kept by snapshot (compared by snapshot and path, whatever their order).
   */
  static boolean sameHead(String one, String other) {
    try {
      com.fasterxml.jackson.databind.ObjectMapper mapper = org.apache.iceberg.util.JsonUtil.mapper();
      return unordered(mapper.readTree(one)).equals(unordered(mapper.readTree(other)));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private static com.fasterxml.jackson.databind.JsonNode unordered(
      com.fasterxml.jackson.databind.JsonNode head) {
    if (head instanceof com.fasterxml.jackson.databind.node.ObjectNode) {
      com.fasterxml.jackson.databind.node.ObjectNode object =
          (com.fasterxml.jackson.databind.node.ObjectNode) head;
      for (String field : List.of("statistics", "partition-statistics")) {
        com.fasterxml.jackson.databind.JsonNode files = object.get(field);
        if (files != null && files.isArray()) {
          List<com.fasterxml.jackson.databind.JsonNode> sorted = new ArrayList<>();
          files.forEach(sorted::add);
          sorted.sort(Comparator.comparingLong(
                  (com.fasterxml.jackson.databind.JsonNode file) -> file.path("snapshot-id").asLong())
              .thenComparing(file -> file.path("statistics-path").asText()));
          com.fasterxml.jackson.databind.node.ArrayNode array = object.putArray(field);
          sorted.forEach(array::add);
        }
      }
    }
    return head;
  }

  /**
   * Operations on a table of the catalog. Each holds the read of the catalog's log its table was
   * loaded from, which a commit to the table is staged on.
   */
  static class FileIOTableOperations extends BaseMetastoreTableOperations {
    private final TableIdentifier tableId;
    private final CatalogLog log;
    private final InlineMetadataFileIO tableIO;
    private final InlineSettings inline;
    private final InlineSnapshots inlineSnapshots;
    // Where what a commit through these operations wrote goes once the commit definitely failed
    private final CommitCleanup cleanup;
    private volatile Replica<CatalogState> lastRead = null;
    // When these operations read lastRead (System.nanoTime() as the read, or the commit it landed
    // in, returned); NOT_READ where they were given it, of unknown age
    private volatile long lastReadNanos = NOT_READ;
    // Whether these operations have loaded the table inline: the first load is a use of it
    // (docs/CLIENT_MEMORY.md, rule 2)
    private boolean usedInline = false;
    // The replica the last commit through these operations landed in, until commit() adopts it
    private Replica<CatalogState> landed = null;
    // The metadata file this commit wrote, as TableMetadataParser.read returns it: adoptLanded
    // takes it where the landed catalog names that file instead of reading it back
    private TableMetadata written = null;
    // The read this commit staged a delta of the inline table on, or null if it staged another
    // form: adoptLanded adopts the commit's metadata where the record applied on it (adoptable)
    private Replica<CatalogState> stagedOn = null;
    // Whether the last update staged through these operations was a delta (stageOn)
    private boolean stagedDelta = false;
    // The pool the last load looked at for the content it holds, and that content (heldOf)
    private Map<String, ManifestFile> heldPool = null;
    private Map<String, InlineMetadataFileIO.Held> poolHeld = Map.of();
    // The snapshots the commit that just ended added: the load of the table it landed in holds them
    // besides its refs' targets, since the producer looks its own up there after the commit
    // (SnapshotProducer.commit), which a lazy load not holding it answers by reading every snapshot,
    // sealed pages included, where another writer's commit has moved the ref on since
    private Set<Long> ownSnapshots = Set.of();
    // The manifests held in the producers' buffers that this commit's record inlines: once it
    // lands, the buffers forget them (forgetInlined)
    private final Set<String> inlining = new HashSet<>();
    // Whether a read found the table: once one has, a read that does not finds it dropped
    private boolean loaded = false;
    // Whether a commit of what Iceberg commits once pins it (LogCatalog.leavingCommitOnceUnpinned)
    private boolean pinsCommitOnce = true;
    // Where its commits' snapshot ids come from: null for Iceberg's (LogCatalog.snapshotIds)
    private LongSupplier snapshotIds = null;
    // What these operations' parallel work runs on (LogCatalog.executeWith): null for Iceberg's
    // worker pool
    private java.util.concurrent.ExecutorService workers = null;
    // Whether an expiry pins the version it read (fileio.catalog.expiry.merge false, an ablation)
    private boolean pinsExpiries = false;
    // Whether these are a replace transaction's, whose commit restates the table (Bug 81)
    private boolean replaces = false;
    // What a create through these operations requires of its namespace
    private CatalogMutation.CreateCondition createCondition = CatalogMutation.CreateCondition.NAME;
    // Whether a commit of its properties alone sends them by key (fileio.catalog.property.merge)
    private boolean propertyMerge = LogCatalogProperties.DEFAULT_PROPERTY_MERGE;
    // When a commit's first attempt may stage on the table these hold (canStageOnCurrent)
    private LogCatalogProperties.CommitRefresh commitRefresh =
        LogCatalogProperties.CommitRefresh.AUTO;
    private static final long NOT_READ = Long.MIN_VALUE;

    @Override
    public long newSnapshotId() {
      return snapshotIds != null ? snapshotIds.getAsLong() : super.newSnapshotId();
    }

    /**
     * Operations on {@code tableId}, as {@link LogCatalog#newTableOps} makes them, handing what a
     * commit that definitely failed wrote to {@code cleanup} (null for operations that only read).
     */
    FileIOTableOperations(
        TableIdentifier tableId,
        CatalogLog log,
        FileIO io,
        InlineSettings inline,
        InlineSnapshots inlineSnapshots,
        Replica<CatalogState> read,
        CommitCleanup cleanup) {
      this.tableIO = InlineMetadataFileIO.of(io);
      this.tableIO.buffers(inline.manifestContent);
      this.tableIO.counts(inline.manifestCounts);
      this.log = log;
      this.tableId = tableId;
      this.inline = inline;
      this.inlineSnapshots = inlineSnapshots;
      this.cleanup = cleanup;
      this.lastRead = read;
      if (read != null) {
        loadFrom(read.state());
        disableRefresh();
      }
    }

    /** The catalog's FileIO, through which this table's current inline metadata has a length. */
    @Override
    public FileIO io() {
      return tableIO;
    }

    /**
     * Has the table's FileIO serve the manifests whose content the table's pool holds in {@code
     * state} (INLINE_MANIFESTS.md MD1), whether or not this catalog inlines manifests itself, and
     * forgets the held manifests the pool now names: their commits landed. If {@code state} is
     * where a commit through these operations landed ({@code ownCommit}), it also serves what the
     * pool held before and does not now, which the commit's cleanup reads (an expiry's, the
     * manifests of the snapshots it removed), until it deletes them or these operations commit
     * again: what another writer's commit dropped is that writer's to clean up. {@code next}: the
     * pool the load served as it made the version current, or null if the version was current.
     */
    private void serveHeldManifests(
        CatalogState state, int tblId, boolean ownCommit, InlineMetadataFileIO.Served next) {
      Map<String, ManifestFile> pool = state.manifestPool(tblId);
      if (ownCommit) {
        // what left the pool: one still pooled without its content was exported to its file (MD4)
        Map<String, InlineMetadataFileIO.Held> dropped = new java.util.HashMap<>();
        tableIO.lastPooled().forEach((path, content) -> {
          if (!pool.containsKey(path)) {
            dropped.put(path, content);
          }
        });
        tableIO.droppedContent(dropped);
        if (inlineSnapshots != null) {
          inlineSnapshots.ownDrops(tblId, dropped.keySet());
        }
      }
      if (inlineSnapshots != null) {
        // what this version holds, served while the catalog's newest read reaches it
        InlineSnapshots snapshots = inlineSnapshots;
        CatalogLog catalogLog = log;
        int version = state.tableVersion(tblId);
        tableIO.newest(new InlineMetadataFileIO.NewestReach() {
          @Override
          public boolean gone(String path, long sequenceNumber) {
            Replica<CatalogState> newest = catalogLog.newest();
            return newest != null && snapshots.gone(
                newest.state(), catalogLog.pages(), tblId, version, path, sequenceNumber);
          }

          @Override
          public void deleted(String path) {
            snapshots.deleted(tblId, path);
          }

          @Override
          public InlineMetadataFileIO.Held pooled(String path) {
            Replica<CatalogState> newest = catalogLog.newest();
            CatalogState at = newest != null ? newest.state() : null;
            if (at == null || !at.isInlineTable(tblId) || at.tableVersion(tblId) <= version) {
              return null;
            }
            ManifestFile manifest = at.manifestPool(tblId).get(path);
            return manifest != null ? InlineMetadataFileIO.Held.of(manifest) : null;
          }
        });
      }
      // the pages first, then the pool, then the producers' buffers: each serves what the one
      // after it stops serving, to readers on other threads too (Bug 160)
      if (inlineSnapshots != null) {
        Map<Long, SnapshotPages.SealedBlock> sealed = state.sealedBlocks(tblId);
        org.intentlog.PageStore store = log.pages();
        inlineSnapshots.pagesOf(tblId, state.tableVersion(tblId), sealed,
            state.allManifestPrefixes().getOrDefault(tblId, ""), store);
        tableIO.paged(sealed.isEmpty() || store == null
            ? inlineSnapshots.pagedManifestsIfAny(tblId)
            : inlineSnapshots.pagedManifests(tblId, store));
      }
      tableIO.served(next != null ? next : heldManifests(state, tblId, current()));
      InlineManifests.Buffers producers = inline.manifestContent;
      if (producers != null) {
        producers.landed(tblId, pool::containsKey);
      }
    }

    /**
     * The manifests whose content the table's pool holds in {@code state}, with the schemas and
     * specs of {@code metadata}, its version there, which regenerate them: even with none, since a
     * sealed snapshot's manifests come from its page with their content
     * (InlineManifests.contentOf), which they regenerate.
     */
    private InlineMetadataFileIO.Served heldManifests(
        CatalogState state, int tblId, TableMetadata metadata) {
      return new InlineMetadataFileIO.Served(
          heldOf(state.manifestPool(tblId)), metadata.schemasById(), metadata.specsById());
    }

    /**
     * The content {@code pool}'s manifests hold, by path. Of the pool the last load through these
     * operations looked at, it looks only at the entries that changed since
     * ({@link PersistentMap#diff}), as a pool one commit on from it changes few: a load after each
     * commit cost a walk of the whole pool, every manifest the table's inline lists name.
     */
    private synchronized Map<String, InlineMetadataFileIO.Held> heldOf(
        Map<String, ManifestFile> pool) {
      Map<String, ManifestFile> last = heldPool;
      Map<String, InlineMetadataFileIO.Held> held;
      if (last == pool) {
        held = poolHeld;
      } else if (last instanceof PersistentMap && pool instanceof PersistentMap) {
        Map<String, InlineMetadataFileIO.Held> before = poolHeld;
        Map<String, InlineMetadataFileIO.Held> after = new java.util.HashMap<>(before);
        PersistentMap.diff(
            (PersistentMap<String, ManifestFile>) last,
            (PersistentMap<String, ManifestFile>) pool,
            (path, was, now) -> {
              InlineMetadataFileIO.Held content =
                  now != null ? InlineMetadataFileIO.Held.of(now) : null;
              if (content != null) {
                after.put(path, content);
              } else {
                after.remove(path);
              }
            });
        held = after.equals(before) ? before : java.util.Collections.unmodifiableMap(after);
      } else {
        Map<String, InlineMetadataFileIO.Held> all = new java.util.HashMap<>();
        for (ManifestFile manifest : pool.values()) {
          InlineMetadataFileIO.Held content = InlineMetadataFileIO.Held.of(manifest);
          if (content != null) {
            all.put(manifest.path(), content);
          }
        }
        held = java.util.Collections.unmodifiableMap(all);
      }
      if (NativeDelta.CHECK) {
        Map<String, InlineMetadataFileIO.Held> all = new java.util.HashMap<>();
        for (ManifestFile manifest : pool.values()) {
          InlineMetadataFileIO.Held content = InlineMetadataFileIO.Held.of(manifest);
          if (content != null) {
            all.put(manifest.path(), content);
          }
        }
        if (!all.keySet().equals(held.keySet())) {
          throw new org.intentlog.ReplayCheckError("A pool's content, as its last load's changed,"
              + " is not what the pool holds: " + held.keySet() + ", not " + all.keySet());
        }
      }
      heldPool = pool;
      poolHeld = held;
      return held;
    }

    /**
     * {@code manifest}, which the commit of {@code metadata} adds to a list, with its content if a
     * producer of this catalog wrote it and it regenerates from {@code metadata} byte for byte
     * (INLINE_MANIFESTS.md MD2, MD5); else as it is, a file: one held is written to its file now,
     * before the record that names it.
     */
    private ManifestFile inlined(ManifestFile manifest, TableMetadata metadata) {
      InlineManifests.Buffers producers = inline.manifestContent;
      if (producers == null || InlineManifests.contentOf(manifest) != null) {
        return manifest;
      }
      byte[] file = producers.get(manifest.path());
      if (file == null) {
        return manifest;
      }
      InlineManifests.Content content =
          manifest.keyMetadata() == null && manifest.length() == file.length
              ? InlineManifests.inlinable(
                  file,
                  manifest.content(),
                  metadata.specsById().get(manifest.partitionSpecId()),
                  metadata.schemasById())
              : null;
      if (content == null) {
        producers.flush(manifest.path(), tableIO.delegate());
        inline.manifestCounts.add(InlineManifests.Counts.WRITTEN_THROUGH);
        return manifest;
      }
      inline.manifestCounts.add(InlineManifests.Counts.INLINED);
      inlining.add(manifest.path());
      return new InlineManifests.WithContent(manifest, content);
    }

    /** The bytes of manifests' content {@code updates} inline (none for null). */
    private static long contentBytes(List<InlineDeltaCodec.DeltaUpdate> updates) {
      long bytes = 0;
      if (updates != null) {
        for (InlineDeltaCodec.DeltaUpdate update : updates) {
          if (update instanceof InlineDeltaCodec.AddManifestUpdate) {
            InlineManifests.Content content =
                InlineManifests.contentOf(((InlineDeltaCodec.AddManifestUpdate) update).manifest);
            bytes += content != null ? content.size() : 0;
          }
        }
      }
      return bytes;
    }

    /**
     * Takes the content out of the update in {@code updates} that inlines the largest manifest,
     * writing the manifest to its file: a record past the update size, or past its log's bound,
     * inlines the manifests that fit, largest out first (INLINE_MANIFESTS.md MD3), counting each
     * as {@code why}. False if none inlines one.
     */
    private boolean dropLargestContent(List<InlineDeltaCodec.DeltaUpdate> updates, String why) {
      int largest = largestContent(updates);
      if (largest < 0) {
        return false;
      }
      InlineDeltaCodec.AddManifestUpdate add =
          (InlineDeltaCodec.AddManifestUpdate) updates.get(largest);
      InlineManifests.WithContent manifest = (InlineManifests.WithContent) add.manifest;
      inline.manifestContent.flush(manifest.path(), tableIO.delegate());
      inline.manifestCounts.add(why);
      updates.set(largest, new InlineDeltaCodec.AddManifestUpdate(
          add.snapshotId, manifest.manifest(), add.pathPrefix, add.position));
      return true;
    }

    /** The index in {@code updates} of the update inlining the largest manifest; -1 if none. */
    private static int largestContent(List<InlineDeltaCodec.DeltaUpdate> updates) {
      int largest = -1;
      int size = -1;
      for (int i = 0; i < updates.size(); i++) {
        if (updates.get(i) instanceof InlineDeltaCodec.AddManifestUpdate) {
          ManifestFile manifest = ((InlineDeltaCodec.AddManifestUpdate) updates.get(i)).manifest;
          if (manifest instanceof InlineManifests.WithContent
              && ((InlineManifests.WithContent) manifest).inlineContent().size() > size) {
            largest = i;
            size = ((InlineManifests.WithContent) manifest).inlineContent().size();
          }
        }
      }
      return largest;
    }

    /**
     * How the update staged as {@code updates}, which {@code encode} encodes as it is staged, writes
     * its largest manifest's content to its file, if its record is larger than the log stores
     * ({@link CatalogMutation#shedLargest}); null if it holds no content. Its own copy of {@code
     * updates}, so the form staged on another read of the catalog is the one first built.
     */
    private CatalogMutation.Shedding shedding(
        List<InlineDeltaCodec.DeltaUpdate> updates,
        java.util.function.Function<List<InlineDeltaCodec.DeltaUpdate>, byte[]> encode) {
      if (contentBytes(updates) == 0) {
        return null;
      }
      List<InlineDeltaCodec.DeltaUpdate> own = new java.util.ArrayList<>(updates);
      return new CatalogMutation.Shedding() {
        @Override
        public long largest() {
          int largest = largestContent(own);
          return largest < 0 ? 0 : InlineManifests.contentOf(
              ((InlineDeltaCodec.AddManifestUpdate) own.get(largest)).manifest).size();
        }

        @Override
        public byte[] shed() {
          Preconditions.checkState(
              dropLargestContent(own, InlineManifests.Counts.SHED_RECORD), "No content to shed");
          return encode.apply(own);
        }
      };
    }

    /**
     * Writes each manifest the lists of {@code snapshots} name whose content is held (a producer's,
     * or the table's) to its file, which a metadata file must name (INLINE_MANIFESTS.md MD7). A
     * manifest already a file is left as it is.
     */
    private void writeHeldManifests(Iterable<Snapshot> snapshots, String why) {
      Map<String, ManifestFile> named = new java.util.LinkedHashMap<>();
      for (Snapshot snapshot : snapshots) {
        for (ManifestFile manifest : snapshot.allManifests(io())) {
          named.putIfAbsent(manifest.path(), manifest);
        }
      }
      writeHeldManifests(named.values(), why);
    }

    /**
     * What a commit adding {@code updates} to table {@code tblId}, as {@code read} holds it, exports
     * to keep the table's pool within its writer's budget (INLINE_MANIFESTS.md MD4): its oldest held
     * manifests, by the sequence number that added each, each written to its file now, as its
     * writer wrote it, until the pool's content and the commit's together fit; null if they fit
     * already, or the catalog inlines no content. A manifest that does not regenerate here (its
     * schema or spec gone, which a commit removing them writes first: MD9) is passed over. Only
     * what was written is named; what was written stays if the record never lands (its path is its
     * own, and another writer's export of it writes the same bytes).
     */
    private InlineDeltaCodec.ExportManifestsUpdate budgetExport(
        CatalogState read, int tblId, List<InlineDeltaCodec.DeltaUpdate> updates, String prefix) {
      InlineManifests.Buffers producers = inline.manifestContent;
      if (producers == null) {
        return null;
      }
      List<ManifestFile> held = new ArrayList<>();
      long total = contentBytes(updates);
      for (ManifestFile entry : read.manifestPool(tblId).values()) {
        InlineManifests.Content content = InlineManifests.contentOf(entry);
        if (content != null) {
          held.add(entry);
          total += content.size();
        }
      }
      if (total <= producers.tableBytes()) {
        return null;
      }
      held.sort(Comparator.comparingLong(ManifestFile::sequenceNumber)
          .thenComparing(ManifestFile::path));
      Map<String, byte[]> files = new java.util.LinkedHashMap<>();
      for (ManifestFile entry : held) {
        if (total <= producers.tableBytes()) {
          break;
        }
        byte[] file = tableIO.held(entry);
        if (file != null) {
          files.put(entry.path(), file);
          total -= InlineManifests.contentOf(entry).size();
        }
      }
      if (files.isEmpty()) {
        return null;
      }
      org.apache.iceberg.util.Tasks.foreach(files.entrySet())
          .stopOnFailure()
          .throwFailureWhenFinished()
          .executeWith(
              workers != null ? workers : org.apache.iceberg.util.ThreadPools.getWorkerPool())
          .run(file -> {
            InlineManifests.Buffers.write(file.getKey(), file.getValue(), tableIO.delegate());
            inline.manifestCounts.add(InlineManifests.Counts.EXPORTED_BUDGET);
          });
      return new InlineDeltaCodec.ExportManifestsUpdate(new ArrayList<>(files.keySet()), prefix);
    }

    /**
     * Writes each of {@code manifests} whose content is held to its file, counting it as {@code
     * why} ({@link InlineManifests.Counts}).
     */
    private void writeHeldManifests(java.util.Collection<ManifestFile> manifests, String why) {
      org.apache.iceberg.util.Tasks.foreach(manifests)
          .stopOnFailure()
          .throwFailureWhenFinished()
          .executeWith(
              workers != null ? workers : org.apache.iceberg.util.ThreadPools.getWorkerPool())
          .run(manifest -> {
            byte[] file = tableIO.held(manifest);
            if (file != null) {
              InlineManifests.Buffers.write(manifest.path(), file, tableIO.delegate());
              inline.manifestCounts.add(why);
              if (inline.manifestContent != null) {
                inline.manifestContent.remove(manifest.path());
              }
            }
          });
    }

    /**
     * Writes to its file each manifest whose content the table holds that a list file of a new
     * snapshot in {@code change} names: one Iceberg's producer wrote, as a writer that does not
     * inline lists does, naming the manifests of the list it built on. A list file names only
     * files (INLINE_MANIFESTS.md MI2): once the inline lists that name such a manifest are gone,
     * nothing would hold its content. Reads those lists only where the table holds content.
     */
    private void writeManifestsOfListFiles(SnapshotChange change) {
      if (!tableIO.servesContent()) {
        return;
      }
      List<Snapshot> listFiles = new java.util.ArrayList<>();
      for (Snapshot snapshot : change.added) {
        String list = snapshot.manifestListLocation();
        if (!(snapshot instanceof InlineSnapshot) && list != null
            && !list.startsWith("inline://")) {
          listFiles.add(snapshot);
        }
      }
      if (!listFiles.isEmpty()) {
        writeHeldManifests(listFiles, InlineManifests.Counts.EXPORTED_LIST_FILE);
      }
    }

    /**
     * Writes to its file each manifest whose content {@code base} holds that was written with a
     * schema {@code metadata} removes: its content no longer regenerates from the table once the
     * record lands, so the file serves it (INLINE_MANIFESTS.md MI2). A commit that removes schemas
     * is one Iceberg commits once, so the table where it lands is {@code base}. Whatever this
     * writer's own settings: one that keeps lists in files, or inlines no manifest, removes a
     * schema from a table holding content all the same.
     */
    private void writeManifestsOfRemovedSchemas(TableMetadata base, TableMetadata metadata) {
      if (base == null) {
        return;
      }
      Set<Integer> removed = new HashSet<>(base.schemasById().keySet());
      removed.removeAll(metadata.schemasById().keySet());
      if (removed.isEmpty()) {
        return;
      }
      Map<String, ManifestFile> written = new java.util.LinkedHashMap<>();
      for (Snapshot snapshot : base.snapshots()) {
        if (snapshot instanceof InlineSnapshot) {
          for (ManifestFile manifest : snapshot.allManifests(io())) {
            Integer schemaId = tableIO.heldSchemaId(manifest);
            if (schemaId != null && removed.contains(schemaId)) {
              written.putIfAbsent(manifest.path(), manifest);
            }
          }
        }
      }
      writeHeldManifests(written.values(), InlineManifests.Counts.EXPORTED_SCHEMA);
    }

    /** This table's inline metadata in {@code state}, its location and stored length, or null. */
    private InlineMetadataFileIO.Metadata inlineMetadata(CatalogState state) {
      if (!state.isInlineTable(tableId)) {
        return null;
      }
      String location = metadataLocation(state, tableId);
      if (!inline.lazyLoads) {
        return new InlineMetadataFileIO.Metadata(location, state.inlineMetadata(tableId).length);
      }
      // A table that replay holds as fields is encoded only if something asks for the length; the
      // table's FileIO keeps it for the versions after, as earlier versions' (EARLIER_VERSIONS),
      // so it holds what the encoding is made of, not the version's load
      InlineTable table = state.inlineTable(state.tableId(tableId));
      return new InlineMetadataFileIO.Metadata(location, table.encodedLength());
    }

    /**
     * Loads the table's metadata as {@code state} holds it: a pointer table's, or an inline one's.
     * Throws NoSuchTableException if an earlier read found the table and {@code state} has none:
     * {@link BaseMetastoreTableOperations#refresh} drops the metadata when it throws, and the
     * next read must not take the table for one not created yet, which has no metadata to update
     * (Bug 78: an update read a null base) and whose commit creates it.
     */
    private synchronized void loadFrom(CatalogState state) {
      loadFrom(state, null, false, null);
    }

    /**
     * As {@link #loadFrom(CatalogState)}, taking {@code written} (the metadata of a file this
     * table's operations wrote) as the pointer table's metadata where {@code state} names its file.
     * {@code ownCommit}: {@code state} is where a commit through these operations landed, whose
     * cleanup may read what the table's pool dropped ({@link #serveHeldManifests}). {@code
     * committed}: the metadata Iceberg's builder made for that commit, if its record landed on the
     * version it read and nothing changed the table after it in {@code state}, which a lazy load
     * of the inline table adopts ({@link #adopted}); else null.
     */
    private synchronized void loadFrom(
        CatalogState state, TableMetadata written, boolean ownCommit, TableMetadata committed) {
      Replica<CatalogState> newest = log.newest();
      if (inlineSnapshots != null && newest != null && newest.state() == state) {
        inlineSnapshots.forgetGone(state);
      }
      tableIO.current(inlineMetadata(state));
      // The pool served until now stays served until the new version's is (Bug 160)
      if (ownCommit) {
        // What the commit before dropped is read no more: an inline table's load sets what this
        // one dropped (serveHeldManifests). A commit that moved the table to a metadata file from
        // inline storage (a writer that keeps no table inline, an update past the inline size)
        // left all of what its base pooled, whose files the metadata file's version names only
        // where it still does (MD7): its cleanup reads the rest
        Replica<CatalogState> base = lastRead;
        boolean evicted = !state.isInlineTable(tableId)
            && base != null && base.state().isInlineTable(tableId);
        tableIO.droppedContent(evicted ? tableIO.lastPooled() : Map.of());
      }
      String metadataFile = state.location(tableId);
      if (metadataFile != null) {
        loaded = true;
        // Pointer table: load metadata from external file, or hold the one this commit wrote
        if (written != null && metadataFile.equals(written.metadataFileLocation())) {
          refreshFromMetadataLocation(metadataFile, null, 0, location -> written);
        } else {
          refreshFromMetadataLocation(metadataFile);
        }
        tableIO.served(InlineMetadataFileIO.Served.NONE);
        InlineManifests.Buffers producers = inline.manifestContent;
        if (producers != null) {
          // what a catalog transaction pooled of it, the commit that moved it wrote to files
          producers.landed(state.tableId(tableId), path -> false);
        }
      } else if (state.isInlineTable(tableId)) {
        // Inline table: load metadata from catalog bytes.
        // The synthetic location is the cache key for
        // BaseMetastoreTableOperations.refreshFromMetadataLocation: it must be
        // identical across reads of the same logical state and distinct after
        // any commit, and distinct for another table that later holds the
        // name. The catalog already tracks all three — TblEntry.version bumps
        // on every commit, and each table has its own id — so we derive the
        // location from (name, id, version) directly; see metadataLocation.
        // No content hashing, no collision worry.
        loaded = true;
        InlineTable inlineTable = state.inlineTable(state.tableId(tableId));
        String syntheticLoc = metadataLocation(state, tableId);
        int tblId = state.tableId(tableId);
        // A table with sealed blocks loads through the supplier, which reads their pages; an
        // eager load asks it for every snapshot at once
        boolean sealed = !state.sealedBlocks(tblId).isEmpty();
        InlineMetadataFileIO.Served[] next = {null};
        refreshFromMetadataLocation(syntheticLoc, null, 0, loc -> {
          TableMetadata made = inline.lazyLoads || sealed
              ? inlineTable.loadedAs(loc, at -> {
                  Set<Long> own = ownCommit ? ownSnapshots : Set.of();
                  TableMetadata lazy = committed != null
                      ? adopted(state, tblId, inlineTable.fields(), at, committed, own)
                      : null;
                  if (lazy == null) {
                    lazy = lazyMetadata(state, tblId, inlineTable.fields(), at, own);
                  }
                  if (!inline.lazyLoads) {
                    lazy.snapshots();
                  }
                  return lazy;
                })
              : inlineTable.loaded(loc, parsed -> wrapInlineManifests(parsed, state));
          // what the version reaches is served before readers on other threads can hold it
          next[0] = heldManifests(state, tblId, made);
          tableIO.serving(next[0]);
          return made;
        });
        serveHeldManifests(state, tblId, ownCommit, next[0]);
        if (inlineSnapshots != null) {
          // A handle's first load is a use of the table; its refreshes and commits touch it
          boolean use = !usedInline;
          usedInline = true;
          inlineSnapshots.loaded(tblId, inlineTable, use);
        }
      } else if (loaded || currentMetadataLocation() != null) {
        // Table used to exist but is now missing
        tableIO.served(InlineMetadataFileIO.Served.NONE);
        throw new NoSuchTableException("Table %s was deleted", tableId);
      } else {
        // Table does not exist yet
        disableRefresh();
      }
    }

    @Override
    protected String tableName() {
      return tableId.toString();
    }

    @Override
    protected void doRefresh() {
      Replica<CatalogState> read = log.read();
      long readAt = System.nanoTime();
      while (true) {
        try {
          loadFrom(read.state());
          // Only once the table is loaded from it: a commit stages on the read its base came
          // from, and a load that fails leaves both as they were (Bug 95)
          lastRead = read;
          lastReadNanos = readAt;
          return;
        } catch (org.apache.iceberg.exceptions.NotFoundException e) {
          read = readPastMissing(read, e);
          readAt = System.nanoTime();
        }
      }
    }

    /**
     * Whether a commit's first attempt through Iceberg's snapshot producers stages on the table as
     * these operations hold it ({@code fileio.catalog.commit.refresh}; docs/TAIL_READS.md "A
     * commit's first attempt"): never under {@code always}, nor while they hold no table; else,
     * under {@code auto} (the default), however long ago they read it where the log's appends are
     * blind (its record lands either way, and is judged by its table alone), and where they read
     * it (a load, a refresh, or the replica their last commit landed in) less than one read of the
     * log ago, by the log's observed read latency, where its writes are conditioned on the whole
     * catalog object (a commit to any table since the read makes the write lose); under {@code
     * stale}, by that latency on any log; under {@code never}, however long ago. Its record is
     * judged where it lands, as one raced between a refresh and its write is: staged on an older
     * version it may conflict more, never land what a retry would not commit. A first attempt that
     * fails as it applies there (a file of the held version another writer's expiry deleted) is
     * applied again on a refresh; a retry, and {@code Table.refresh()}, refresh.
     */
    @Override
    public boolean canStageOnCurrent() {
      switch (commitRefresh) {
        case ALWAYS:
          return false;
        case NEVER:
          return current() != null;
        case AUTO:
          return current() != null
              && (log.appendsBlind() || readWithin(log.readLatencyNanos()));
        default:
          return current() != null && readWithin(log.readLatencyNanos());
      }
    }

    /** Whether these operations read the table they hold less than {@code nanos} ago. */
    private boolean readWithin(long nanos) {
      long at = lastReadNanos;
      return at != NOT_READ && nanos > 0 && System.nanoTime() - at < nanos;
    }

    /**
     * A fresh read of the catalog, for a load from {@code read} whose pointer names a metadata file
     * that is gone: a drop with purge, or a commit deleting old metadata files
     * ({@code write.metadata.delete-after-commit.enabled}), landed after {@code read} and deleted
     * it (Bug 86). The load goes on from the fresh read: the table dropped is NoSuchTableException,
     * a pointer moved on loads the file it names. Throws {@code missing} if the fresh read names
     * the same file, which is lost, not superseded. Iceberg's own refresh reported such a race as
     * the missing file (C29 (load racing a purge), fixed on the fork's core-fixes); this does not
     * depend on that fix.
     */
    private Replica<CatalogState> readPastMissing(
        Replica<CatalogState> read, org.apache.iceberg.exceptions.NotFoundException missing) {
      String file = read.state().location(tableId);
      if (file == null) {
        // Not a pointer's metadata file: an inline table's (a collected snapshot page's)
        throw missing;
      }
      Replica<CatalogState> again = log.read();
      if (file.equals(again.state().location(tableId))) {
        throw missing;
      }
      return again;
    }

    /** The read these operations last loaded the table from (tests). */
    Replica<CatalogState> lastRead() {
      return lastRead;
    }

    /**
     * Writes {@code metadata} to a new metadata file and returns its location. A metadata file can
     * name only manifest list files, so first each inline-ML snapshot's list, which the catalog
     * held inline or a producer staged, is written to one: the table is leaving inline storage, or
     * a writer that does not inline is committing to it. Gives each list file to {@code opened} as
     * it is opened, and the metadata file once written: none for a create whose metadata names its
     * file already (a registered table's), which exists. Each is under a name of its own.
     */
    private String writeUpdateMetadata(
        boolean isCreate, TableMetadata metadata, Consumer<String> opened) {
      TableMetadata lists = withManifestListFiles(metadata, opened);
      boolean exists = isCreate && lists.metadataFileLocation() != null;
      TableMetadata file = exists ? lists : withoutInlineVersions(lists);
      String location = writeNewMetadataIfRequired(isCreate, file);
      if (!exists) {
        opened.accept(location);
      }
      // what TableMetadataParser.read returns for the file just written, as core-perf's
      // JdbcTableOperations builds it, before the commit stages it
      written = TableMetadata.buildFrom(file)
          .withMetadataLocation(location)
          .discardChanges()
          .build();
      return location;
    }

    /**
     * Writes the table as these operations hold it to its metadata directory as a pointer table's
     * is: each inline-ML snapshot's list to a file, then a metadata file naming them. Returns the
     * metadata file, and gives each file written to {@code written}. For a drop that keeps the
     * table's files. A write that fails has the files written before it deleted ({@link
     * CommitCleanup}), whatever the drop does next, and throws.
     */
    String materialize(Consumer<String> written) {
      TableMetadata metadata = current();
      java.util.Queue<String> lists = new java.util.concurrent.ConcurrentLinkedQueue<>();
      String location;
      try {
        TableMetadata file = withoutInlineVersions(withManifestListFiles(metadata, lists::add));
        location = writeNewMetadataIfRequired(false, file);
      } catch (RuntimeException e) {
        cleanup.delete(lists);
        throw e;
      }
      written.accept(location);
      lists.forEach(written);
      return location;
    }

    /**
     * How the inline update or create of {@code metadata} that these operations stage goes to a
     * metadata file instead, if the record it is staged on is larger than the log stores ({@link
     * CatalogMutation#evictLargest}): written as {@link #writeUpdateMetadata} writes an update too
     * large to inline, its files deleted ({@link CommitCleanup}) if the record does not land.
     */
    private CatalogMutation.Eviction eviction(boolean isCreate, TableMetadata metadata) {
      return new CatalogMutation.Eviction() {
        @Override
        public String write(List<String> out) {
          java.util.Queue<String> files = new java.util.concurrent.ConcurrentLinkedQueue<>();
          try {
            String location = writeUpdateMetadata(isCreate, metadata, files::add);
            out.addAll(files);
            return location;
          } catch (RuntimeException e) {
            cleanup.delete(files);
            throw e;
          }
        }

        @Override
        public void delete(List<String> files) {
          cleanup.delete(files);
        }
      };
    }

    /**
     * Where a file of {@code metadata}'s metadata directory goes, as {@link
     * BaseMetastoreTableOperations} places metadata files. Taken from the new metadata, not {@link
     * #current()}, which a create does not have.
     */
    private static String metadataDirectoryFile(TableMetadata metadata, String filename) {
      String dir =
          metadata.properties().get(org.apache.iceberg.TableProperties.WRITE_METADATA_LOCATION);
      return dir != null
          ? LocationUtil.stripTrailingSlash(dir) + "/" + filename
          : metadata.location() + "/metadata/" + filename;
    }

    /**
     * {@code metadata} with a metadata log of files alone, for a metadata file the catalog writes:
     * the versions the table kept inline ({@code inline://} locations) name no file. A metadata
     * file's log names the files of the table's earlier versions, which engines read back (Spark's
     * purge reads each until one reads, logging an error with a stack trace for each that does
     * not: docs/ENGINE_INTEGRATION.md E7), so the file the catalog writes for a table leaving
     * inline storage (an eviction, a commit through a writer that does not inline, a drop that
     * writes the table out) leaves them out: its log names the files the table had before it went
     * inline, if any, and the files written after it name these. The table's inline versions stay
     * in its log only while it is inline.
     */
    static TableMetadata withoutInlineVersions(TableMetadata metadata) {
      if (metadata.previousFiles().stream().noneMatch(entry -> isInlineLocation(entry.file()))) {
        return metadata;
      }
      try {
        com.fasterxml.jackson.databind.node.ObjectNode node =
            (com.fasterxml.jackson.databind.node.ObjectNode)
                org.apache.iceberg.util.JsonUtil.mapper()
                    .readTree(TableMetadataParser.toJson(metadata));
        com.fasterxml.jackson.databind.node.ArrayNode files =
            org.apache.iceberg.util.JsonUtil.mapper().createArrayNode();
        node.get("metadata-log")
            .forEach(
                entry -> {
                  if (!isInlineLocation(entry.get("metadata-file").asText())) {
                    files.add(entry);
                  }
                });
        node.set("metadata-log", files);
        return TableMetadataParser.fromJson(metadata.metadataFileLocation(), node);
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }

    private static boolean isInlineLocation(String location) {
      return location.startsWith("inline://");
    }

    private TableMetadata withManifestListFiles(TableMetadata metadata) {
      return withManifestListFiles(metadata, file -> { });
    }

    /**
     * {@code metadata} with each inline-ML snapshot's list written to a file, each of which is
     * given to {@code opened} as it is opened.
     */
    private TableMetadata withManifestListFiles(TableMetadata metadata, Consumer<String> opened) {
      List<Snapshot> inlineSnapshots = Lists.newArrayList();
      for (Snapshot s : metadata.snapshots()) {
        if (s instanceof InlineSnapshot) {
          inlineSnapshots.add(s);
        } else if (s.manifestListLocation() != null
            && s.manifestListLocation().startsWith("inline://")) {
          throw new IllegalStateException(
              "Snapshot " + s.snapshotId() + " of " + tableId + " has no manifest list: "
                  + s.manifestListLocation());
        }
      }
      if (inlineSnapshots.isEmpty()) {
        return metadata;
      }
      writeHeldManifests(inlineSnapshots, InlineManifests.Counts.EXPORTED_POINTER);
      Map<Long, Snapshot> replacements = new java.util.concurrent.ConcurrentHashMap<>();
      org.apache.iceberg.util.Tasks.foreach(inlineSnapshots)
          .stopOnFailure()
          .throwFailureWhenFinished()
          .executeWith(
              workers != null ? workers : org.apache.iceberg.util.ThreadPools.getWorkerPool())
          .run(
              s -> {
                String name =
                    String.format("snap-%d-%s.avro", s.snapshotId(), java.util.UUID.randomUUID());
                String file = metadataDirectoryFile(metadata, name);
                OutputFile out = io().newOutputFile(file);
                opened.accept(file);
                replacements.put(
                    s.snapshotId(),
                    org.apache.iceberg.ManifestListFiles.write(
                        metadata.formatVersion(), s, s.allManifests(io()), out));
              });
      TableMetadata.Builder builder = TableMetadata.buildFrom(metadata);
      builder.replaceSnapshots(replacements);
      builder.withMetadataLocation(metadata.metadataFileLocation());
      return builder.discardChanges().build();
    }

    /**
     * Wraps {@link BaseMetastoreTableOperations#commit} so the post-commit
     * metadata-file cleanup step (driven by
     * {@code TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED}) skips
     * {@code inline://} pseudo-URIs. Those entries appear in
     * {@link TableMetadata#previousFiles} for inline TM tables but don't
     * correspond to real storage objects; handing them to
     * {@code FileIO.deleteFiles} surfaces as a {@code BulkDeletionFailure} on
     * S3 / GCS / ADLS. We re-implement the upstream commit logic instead of
     * post-filtering inside {@link CatalogUtil#deleteRemovedMetadataFiles}
     * because the upstream method consumes {@link TableMetadata} directly.
     */
    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {
      if (base != current()) {
        if (base != null) {
          throw new CommitFailedException("Cannot commit: stale table metadata");
        } else {
          throw new org.apache.iceberg.exceptions.AlreadyExistsException(
              "Table already exists: %s", tableName());
        }
      }
      if (base == metadata) {
        return;
      }
      landed = null;
      written = null;
      stagedOn = null;
      inlining.clear();
      ownSnapshots = addedSnapshots(metadata);
      try {
        doCommit(base, metadata);
      } catch (CommitStateUnknownException e) {
        // Iceberg neither retries the commit nor cleans up after it: if its record landed, its
        // manifests are where a landed commit's are; if not, nothing names them
        forgetInlined();
        throw e;
      }
      TableMetadata adopted;
      try {
        adopted = adoptLanded(metadata);
      } finally {
        ownSnapshots = Set.of();
      }
      forgetInlined();
      deleteRemovedRealMetadataFiles(base, adopted);
    }

    /** The ids of the snapshots {@code metadata} adds to its base. */
    private static Set<Long> addedSnapshots(TableMetadata metadata) {
      Set<Long> ids = null;
      for (org.apache.iceberg.MetadataUpdate change : metadata.changes()) {
        if (change instanceof org.apache.iceberg.MetadataUpdate.AddSnapshot) {
          if (ids == null) {
            ids = new HashSet<>();
          }
          ids.add(((org.apache.iceberg.MetadataUpdate.AddSnapshot) change).snapshot().snapshotId());
        }
      }
      return ids == null ? Set.of() : ids;
    }

    /**
     * Has the producers' buffers forget the manifests the commit that just ended inlined (MD5):
     * once it landed, the table's pool holds their content, or, where another writer's commit moved
     * the table to a metadata file since, their files do (MD7), which the table's load does not
     * forget them by. Held on, they would be taken for manifests not written yet: a purge or a
     * cleanup would delete them from the buffers and leave their files. After the load of the
     * replica the commit landed in, which serves the pool first (Bug 160).
     */
    private void forgetInlined() {
      InlineManifests.Buffers producers = inline.manifestContent;
      if (producers != null && !inlining.isEmpty()) {
        producers.forget(inlining);
      }
      inlining.clear();
    }

    /**
     * Takes the replica the commit just landed in as the table's current state, as Iceberg's REST
     * operations take the metadata a commit returns, so a look at the table after the commit reads
     * nothing ({@code SnapshotProducer} finds its snapshot in {@link #current()}). A pointer table
     * whose landed catalog names the metadata file this commit wrote holds that file's metadata
     * rather than reading it back, as JDBC's operations on core-perf hold the table their commit
     * wrote; one that names another file reads it. A {@link #refresh} still reads the log. The
     * commit has landed whatever happens here: if the table cannot be loaded from the replica (a
     * pointer table's metadata file unreadable, or the table dropped just after the commit, which a
     * read through it can see), the next {@link #current()} refreshes instead. Returns the table as
     * the replica holds it, or null if it was not loaded. An inline table whose record landed on
     * the version it read, with nothing after it in the replica, holds {@code metadata}, which
     * Iceberg's builder made for the commit ({@link #adoptable}).
     */
    private TableMetadata adoptLanded(TableMetadata metadata) {
      Replica<CatalogState> committed = landed;
      TableMetadata wrote = written;
      TableMetadata adoptable = adoptable(stagedOn, committed, metadata);
      landed = null;
      written = null;
      stagedOn = null;
      if (committed != null) {
        // The commit landed, so the table was there: one gone from the replica (a read through a
        // write reads on to the log's end) was dropped since, not yet to be created (Bug 92)
        loaded = true;
        try {
          loadFrom(committed.state(), wrote, true, adoptable);
          lastRead = committed;
          lastReadNanos = System.nanoTime();
          return current();
        } catch (NoSuchTableException e) {
          // dropped just after the commit landed: the refresh reports it
        } catch (RuntimeException e) {
          LOG.warn("Cannot load {} from the catalog its commit landed in; refreshing", tableId, e);
        }
      }
      requestRefresh();
      return null;
    }

    /**
     * {@code metadata}, which Iceberg's builder made for the commit that just landed as {@code
     * committed}, if the table there is the version it describes: the commit staged a delta on
     * {@code read}, which held the table inline, and its record is the one record that changed the
     * table since (the table's version is the next), so the record applied on the version it read,
     * with nothing merged into it, and no later record its read through its write folded changed
     * the table. Else null, and the table is loaded from the catalog's form of it, as any load is:
     * a record admitted onto a table changed since its read (a merge, a merged expiry) lands as
     * replay made it, and later records come with the replica. Replay leaves a record applied on
     * its base as its writer built it (sequence numbers, row ids, the metadata log, snapshots it
     * seals into pages and brings back alike), which the replay check holds it to ({@link
     * #checkAdopted}).
     */
    private TableMetadata adoptable(
        Replica<CatalogState> read, Replica<CatalogState> committed, TableMetadata metadata) {
      if (read == null || committed == null || metadata == null) {
        return null;
      }
      CatalogState before = read.state();
      CatalogState after = committed.state();
      Integer tblId = before.tableId(tableId);
      if (tblId == null || !tblId.equals(after.tableId(tableId))
          || !before.isInlineTable(tblId) || !after.isInlineTable(tblId)) {
        return null;
      }
      return after.tableVersion(tblId) == before.tableVersion(tblId) + 1 ? metadata : null;
    }

    /**
     * After a commit that read {@code base} and landed as {@code landed}, deletes the metadata files
     * ({@code write.metadata.delete-after-commit.enabled}) the metadata log of {@code base} names
     * and that of {@code landed} does not: the table that landed, not the metadata the commit was
     * built from, whose log may drop more (Bug 110): a delta merged onto a changed table lands with
     * the log replay keeps, under the bound ({@code write.metadata.previous-versions-max}) the
     * table has there. Nothing if the landed table is unknown (not loaded) or another table (a
     * read through the commit that found its name taken again), whose log is not this one's.
     */
    private void deleteRemovedRealMetadataFiles(TableMetadata base, TableMetadata landed) {
      if (base == null || landed == null
          || !java.util.Objects.equals(base.uuid(), landed.uuid())) {
        return;
      }
      boolean deleteAfterCommit =
          landed.propertyAsBoolean(
              org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
              org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED_DEFAULT);
      if (!deleteAfterCommit) {
        return;
      }
      Set<TableMetadata.MetadataLogEntry> removed = new HashSet<>(base.previousFiles());
      removed.removeAll(landed.previousFiles());
      // Drop inline:// pseudo-URIs -- they don't correspond to real files.
      removed.removeIf(entry -> entry.file() != null && entry.file().startsWith("inline://"));
      if (removed.isEmpty()) {
        return;
      }
      // The commit landed: a file that cannot be deleted is logged, not thrown.
      CatalogUtil.deleteFiles(
          io(),
          removed.stream().map(TableMetadata.MetadataLogEntry::file).collect(Collectors.toSet()),
          "metadata");
    }

    @Override
    public void doCommit(TableMetadata base, TableMetadata metadata) {
      if (base == null) {
        commitCreate(metadata);
        return;
      }
      Replica<CatalogState> read = lastRead;
      if (!holds(read, base)) {
        // Built on metadata other than the version this handle last read: another thread's
        // refresh moved the read on between the check of base and here (Bug 95)
        throw new CommitFailedException(
            "Cannot commit %s: stale table metadata (not the version last read)", tableId);
      }
      // The catalog's newest read, where it holds the same version of the table: the record names
      // the same version either way, and the commit's read through its write then folds only what
      // landed after that read, onto it. Staged on these operations' own read, the commits of a
      // client's handles would each fold the others' records onto a replica of their own,
      // decoding them anew (docs/CLIENT_MEMORY.md "What a client holds")
      Replica<CatalogState> newest = log.newest();
      if (newest != null && newest != read && holds(newest, base)) {
        read = newest;
      }
      CatalogMutation mut = new CatalogMutation(read, createCondition, propertyMerge);
      try {
        stagedDelta = false;
        // pinned before it is staged, which then sends no change by key (stageOn)
        if ((pinsCommitOnce && (replaces || commitsOnce(metadata.changes())))
            || (pinsExpiries && removesSnapshots(metadata.changes()))) {
          mut.pin(tableId);
        }
        stageUpdate(mut, base, metadata);
        stagedOn = stagedDelta ? read : null;
        // what its cleanup reads after the compaction that may follow it deleted their pages
        Map<String, InlineMetadataFileIO.Held> removing =
            removedSealedContent(read.state(), metadata.changes());
        landed = mut.commit(log);
        retire(read.state(), removing, base);
      } catch (RuntimeException e) {
        // What it wrote ahead of a record that never takes effect: Iceberg's retry writes anew
        cleanup.delete(mut.abandonedFiles());
        throw e;
      }
    }

    /**
     * Whether {@code read} holds {@code base}, the metadata a commit was built on: whether this
     * table's metadata loads from {@code base}'s location there, which names the table's id and
     * version. A commit stages its record on {@code read}, whose version of the table the record
     * names; staged on any other, it would apply a change made from {@code base} to a version
     * that has others' commits since, and lose them (Bug 95).
     */
    private boolean holds(Replica<CatalogState> read, TableMetadata base) {
      String location = base.metadataFileLocation();
      return read != null && location != null
          && location.equals(metadataLocation(read.state(), tableId));
    }

    /**
     * The content of the manifests that the snapshots {@code changes} remove name, those of them
     * that the table's sealed blocks hold in {@code state}, by path ({@link
     * InlineSnapshots#removedContent}).
     */
    private Map<String, InlineMetadataFileIO.Held> removedSealedContent(
        CatalogState state, List<org.apache.iceberg.MetadataUpdate> changes) {
      Integer tblId = state.tableId(tableId);
      if (tblId == null || inlineSnapshots == null) {
        return Map.of();
      }
      return inlineSnapshots.removedContent(log.pages(), state, tblId, changes);
    }

    /**
     * Has the table's page index keep {@code content}, that of the sealed manifests a commit that
     * landed removed from {@code left}, for the commit's cleanup ({@link PagedManifests#retire}).
     */
    private void retire(
        CatalogState state, Map<String, InlineMetadataFileIO.Held> content, TableMetadata left) {
      Integer tblId = state.tableId(tableId);
      if (!content.isEmpty() && tblId != null && log.pages() != null) {
        inlineSnapshots.pagedManifests(tblId, log.pages()).retire(content,
            InlineMetadataFileIO.Served.context(left.schemasById(), left.specsById()));
      }
    }

    /**
     * Has the table's page index keep the content of every manifest the table's sealed blocks hold,
     * in the version these operations read: a drop with purge reads them all after its compaction
     * may have deleted their pages (INLINE_MANIFESTS.md MD1).
     */
    void keepSealedContent() {
      Replica<CatalogState> read = lastRead;
      Integer tblId = read != null ? read.state().tableId(tableId) : null;
      org.intentlog.PageStore store = log.pages();
      if (tblId == null || store == null || inlineSnapshots == null) {
        return;
      }
      Map<Long, SnapshotPages.SealedBlock> sealed = read.state().sealedBlocks(tblId);
      if (!sealed.isEmpty()) {
        PagedManifests index = inlineSnapshots.pagedManifests(tblId, store);
        TableMetadata dropping = current();
        index.retire(inlineSnapshots.sealedContent(store, tblId, sealed,
                read.state().allManifestPrefixes().getOrDefault(tblId, ""), null),
            InlineMetadataFileIO.Served.context(dropping.schemasById(), dropping.specsById()));
        tableIO.paged(index);
      }
    }

    /** Whether {@code changes}, a commit's, remove snapshots: an expiry's do. */
    static boolean removesSnapshots(List<org.apache.iceberg.MetadataUpdate> changes) {
      for (org.apache.iceberg.MetadataUpdate change : changes) {
        if (change instanceof org.apache.iceberg.MetadataUpdate.RemoveSnapshots) {
          return true;
        }
      }
      return false;
    }

    /**
     * Whether Iceberg commits {@code changes}, the updates of a commit (all of a table
     * transaction's), only on the version of the table they read: it fails them on any other, so no
     * conflict encoding may apply them there. A schema or partition-spec update does, and a ref
     * change through {@code manageSnapshots}: any but a snapshot producer's move of a branch to the
     * snapshot it just added (a ref created at, or moved to, an existing snapshot, removed, or given
     * new retention).
     */
    static boolean commitsOnce(List<org.apache.iceberg.MetadataUpdate> changes) {
      org.apache.iceberg.MetadataUpdate previous = null;
      for (org.apache.iceberg.MetadataUpdate change : changes) {
        if (change instanceof org.apache.iceberg.MetadataUpdate.AddSchema
            || change instanceof org.apache.iceberg.MetadataUpdate.SetCurrentSchema
            || change instanceof org.apache.iceberg.MetadataUpdate.AddPartitionSpec
            || change instanceof org.apache.iceberg.MetadataUpdate.SetDefaultPartitionSpec
            || change instanceof org.apache.iceberg.MetadataUpdate.RemoveSnapshotRef) {
          return true;
        }
        if (change instanceof org.apache.iceberg.MetadataUpdate.SetSnapshotRef) {
          long target = ((org.apache.iceberg.MetadataUpdate.SetSnapshotRef) change).snapshotId();
          boolean producers =
              previous instanceof org.apache.iceberg.MetadataUpdate.AddSnapshot
                  && ((org.apache.iceberg.MetadataUpdate.AddSnapshot) previous)
                          .snapshot()
                          .snapshotId()
                      == target;
          if (!producers) {
            return true;
          }
        }
        previous = change;
      }
      return false;
    }

    /**
     * Commits the creation of this table with {@code metadata}. Its record names, by the catalog's
     * create condition, the namespace's removals as it read them, which a table dropped or renamed
     * out of its name there moves, and its name free; or the namespace's version, which any change
     * there bumps (another table created or dropped in it, its properties set). Iceberg takes a
     * create's conflict to mean the table exists. So one that conflicts is staged again on a fresh
     * read, after the commit loop's wait after a lost race, which fails if the table exists by then
     * ({@link org.apache.iceberg.exceptions.AlreadyExistsException}). After {@link
     * #OPERATION_ATTEMPTS} conflicts it reads the catalog again: if the table exists, it throws
     * the conflict, which Iceberg reports as the table created concurrently; if not, it throws
     * {@link ServiceUnavailableException}, which Iceberg passes on, so a table that does not exist
     * is never reported as existing (Bug 107 (create conflict reported as exists)). A create that
     * failed, unless its last attempt may have landed, has the metadata file it wrote for every
     * attempt deleted ({@link CommitCleanup}).
     */
    private void commitCreate(TableMetadata metadata) {
      java.util.Queue<String> written = new java.util.concurrent.ConcurrentLinkedQueue<>();
      CatalogMutation mut = null;
      try {
        Consumer<CatalogMutation> create = stageCreate(metadata, written::add);
        Replica<CatalogState> read = lastRead;
        for (int attempt = 1; ; attempt++) {
          mut = new CatalogMutation(read, createCondition, propertyMerge);
          create.accept(mut);
          try {
            landed = mut.commit(log);
            return;
          } catch (CommitFailedException e) {
            if (attempt >= OPERATION_ATTEMPTS || !log.waitBeforeRetry(attempt)) {
              if (log.read().state().containsTable(tableId)) {
                throw e;
              }
              throw unavailable(e, attempt, "create table " + tableId);
            }
            read = log.read();
          }
        }
      } catch (RuntimeException e) {
        // Each attempt's record named the file; only the last may have landed
        if (mut == null || !mut.mayHaveLanded()) {
          cleanup.delete(written);
        }
        throw e;
      }
    }

    /**
     * Stages the creation of this table with {@code metadata}: inline, or in a metadata file that
     * it writes now, giving each file it writes to {@code written}, so the step stages the same
     * create on any read of the catalog.
     */
    private Consumer<CatalogMutation> stageCreate(
        TableMetadata metadata, Consumer<String> written) {
      if (inline.metadata) {
        // An inline-ML createTransaction with one or more
        // newFastAppend calls puts InlineSnapshots into `metadata`. Two things
        // must happen for those snapshots to round-trip on reload:
        //   1. The encoded TableMetadata must carry a sentinel manifest-list
        //      location (inline://<snapId>) — not v1-embedded `manifests`
        //      paths — so wrapInlineManifests can swap in the pool's
        //      InlineSnapshot (rewriteInlineSnapshotsForFullEncode).
        //   2. The catalog's manifest pool and per-snapshot ref list must be
        //      populated atomically with the create. We achieve this by
        //      bundling AddManifestUpdate entries (built from the lists the
        //      InlineSnapshots hold) into a delta payload that
        //      CreateTableInlineAction.apply feeds through
        //      InlineDeltaCodec.applyManifestsOnly — the same hook a full-mode
        //      update uses.
        SnapshotChange all = SnapshotChange.of(null, metadata);
        List<InlineDeltaCodec.DeltaUpdate> manifests =
            manifestUpdates(null, null, metadata, "", true, all);
        byte[] manifestBytes =
            manifests == null
                ? null
                : InlineDeltaCodec.encodeDelta(manifests, metadata.lastUpdatedMillis());
        byte[] metadataBytes = inline.codec.encode(rewriteInlineSnapshotsForFullEncode(metadata));
        while (manifestBytes != null
            && metadataBytes.length + manifestBytes.length > inline.maxUpdateSize
            && dropLargestContent(manifests, InlineManifests.Counts.SHED)) {
          manifestBytes = InlineDeltaCodec.encodeDelta(manifests, metadata.lastUpdatedMillis());
        }
        if (metadataBytes.length + (manifestBytes != null ? manifestBytes.length : 0)
                <= inline.maxUpdateSize
            && !restatesAManifest(null, null, metadata, true, all, List.of())) {
          if (manifestBytes != null) {
            byte[] sent = manifestBytes;
            long content = contentBytes(manifests);
            long millis = metadata.lastUpdatedMillis();
            return mut -> mut.createTableInlineWithManifests(
                    tableId, metadataBytes, inline.codec.tag(), sent)
                .evictable(tableId, eviction(true, metadata))
                .holdingContent(tableId, content, shedding(
                    manifests, updates -> InlineDeltaCodec.encodeDelta(updates, millis)));
          }
          return mut -> mut.createTableInline(tableId, metadataBytes, inline.codec.tag())
              .evictable(tableId, eviction(true, metadata));
        }
      }
      String location = writeUpdateMetadata(true, metadata, written);
      return mut -> mut.createTable(tableId, location);
    }

    /**
     * Stages on {@code mut} the commit of {@code metadata}, built on {@code base}, to this table as
     * {@code mut}'s read holds it. In an inline catalog the update takes the first form that
     * fits in
     * {@code fileio.catalog.inline.max.update.size}: a delta, if the table is inline (the common
     * case); the full metadata, inline, which re-inlines a pointer table; else a metadata file,
     * which evicts the table from inline storage. An inline form goes to a metadata file too if the
     * record it is committed in turns out larger than the log stores ({@link CatalogLog#commit}).
     */
    void stageUpdate(CatalogMutation mut, TableMetadata base, TableMetadata metadata) {
      stageUpdate(mut, base, metadata, true);
    }

    /**
     * As {@link #stageUpdate(CatalogMutation, TableMetadata, TableMetadata)}; with {@code
     * orFile} false, an update that does not fit inline stages nothing (a re-inlining that
     * cannot). Returns whether it staged an inline update.
     */
    boolean stageUpdate(
        CatalogMutation mut, TableMetadata base, TableMetadata metadata, boolean orFile) {
      try {
        return stageOn(mut, base, metadata, orFile);
      } catch (PageCollectedException e) {
        // The version it read is gone: a refresh reads the table as it is, and a catalog
        // transaction stages again on a fresh read (Bug 191 (collected page refused txn unsent))
        throw new ChangedSinceReadException(e, tableId);
      }
    }

    private boolean stageOn(
        CatalogMutation mut, TableMetadata base, TableMetadata metadata, boolean orFile) {
      writeManifestsOfRemovedSchemas(base, metadata);
      writeManifestsOfListFiles(SnapshotChange.of(base, metadata));
      if (inline.metadata) {
        CatalogState proto = mut.base().state();
        Integer tblId = proto.tableId(tableId);
        boolean isInline = tblId != null && proto.isInlineTable(tblId);
        String prefix = isInline && proto.manifestListPrefix(tblId) != null
            ? proto.manifestListPrefix(tblId)
            : "";
        // What the commit does to the table's snapshots, learned without making those of a lazy
        // load that it does not touch, which a paged table holds in pages (SNAPSHOT_PAGING.md,
        // "Sizes"): a delta reads only these
        SnapshotChange change = SnapshotChange.of(base, metadata);
        // The sealed snapshots the commit brings back inline, in a delta or a full update alike
        List<SnapshotPages.BroughtBack> back =
            isInline ? broughtBack(proto, tblId, base, metadata, change) : List.of();
        List<InlineDeltaCodec.DeltaUpdate> manifests =
            manifestUpdates(isInline ? proto : null, base, metadata, prefix, false, change);
        if (manifests != null
            && restatesAManifest(isInline ? proto : null, base, metadata, false, change, back)) {
          return toFile(mut, metadata, orFile);
        }
        // the oldest content the table holds, written to its files if the commit would take the
        // table past its writer's budget (MD4)
        InlineDeltaCodec.ExportManifestsUpdate export =
            isInline ? budgetExport(proto, tblId, manifests, prefix) : null;
        if (isInline) {
          // Null if delta encoding cannot express the change (a concurrent replace's id
          // collision, SPEC_TM.md): full mode then.
          // Manifest lists' paths whole: the table's prefix is its manifests' (manifestUpdates)
          List<InlineDeltaCodec.DeltaUpdate> delta =
              InlineDeltaCodec.computeDelta(base, metadata, "", change);
          if (delta != null) {
            if (replaces) {
              restateReplacement(delta, metadata);
            }
            if (manifests != null) {
              delta.addAll(manifests);
            }
            if (export != null) {
              delta.add(export);
            }
            if (propertyMerge && !mut.pins(tableId)
                && org.apache.iceberg.io.TableChange.propertiesAlone(delta)) {
              // a change of properties alone goes by key, as its writer sends it (docs/SPEC.md
              // "Property Changes"); versioned, it reads the properties. A pinned one goes
              // versioned: by key says it applies on a later version, which its pin refuses, and
              // replay refuses that form. Updates Iceberg commits once that cancelled (a spec
              // moved and back) leave one (Bug 207 (pinned change sent by key))
              delta = org.apache.iceberg.io.TableChange.byKey(delta);
            }
            // A new snapshot's manifest counts derive from its parent's inline list where its
            // record lands, which on its base is the list in proto, or the one it brings back
            java.util.function.LongToIntFunction listSizes = parentId -> {
              List<String> paths = proto.snapshotManifests(tblId).get(parentId);
              if (paths != null) {
                return paths.size();
              }
              List<ManifestFile> list = parentList(proto, base, metadata, parentId, false, change);
              return list != null ? list.size() : 0;
            };
            byte[] deltaBytes =
                InlineDeltaCodec.encodeDelta(delta, metadata.lastUpdatedMillis(), base, listSizes);
            while (deltaBytes.length > inline.maxUpdateSize
                && dropLargestContent(delta, InlineManifests.Counts.SHED)) {
              deltaBytes = InlineDeltaCodec.encodeDelta(
                  delta, metadata.lastUpdatedMillis(), base, listSizes);
            }
            if (deltaBytes.length <= inline.maxUpdateSize) {
              if (restatesThePool(proto, tblId, back)) {
                return toFile(mut, metadata, orFile);
              }
              mut.updateTableInlineDelta(tableId, deltaBytes);
              stagedDelta = true;
              mut.bringingBack(tableId, back);
              mut.holdingContent(tableId, contentBytes(delta), shedding(delta,
                  updates -> InlineDeltaCodec.encodeDelta(
                      updates, metadata.lastUpdatedMillis(), base, listSizes)));
              evictable(mut, metadata, orFile);
              return true;
            }
          }
        }
        // Full mode keeps the manifest pool (I3) and lands the new snapshots' lists with the
        // metadata: the replay registers each new inline snapshot on its parent's list, even one
        // with no updates of its own. It also sends the list of any inline snapshot the table
        // holds no list for, which the full metadata names by its sentinel (Bug 62).
        manifests = manifestUpdates(isInline ? proto : null, base, metadata, prefix, true, change);
        if (manifests != null
            && restatesAManifest(isInline ? proto : null, base, metadata, true, change, back)) {
          return toFile(mut, metadata, orFile);
        }
        if (export != null) {
          manifests = manifests != null ? new ArrayList<>(manifests) : new ArrayList<>();
          manifests.add(export);
        }
        // On an inline table, the metadata goes with only the snapshots the version read lacks
        // and its refs' targets, naming those of that version's it drops: replay keeps the rest
        // (NativeDelta.full). A pointer table returns to inline storage whole. The head is cut from
        // the metadata as the whole of it would be encoded (its inline snapshots' lists named by
        // sentinel, through the builder), so the two encode the same head: the builder rebuilds
        // the properties in a hash map sized for them all, whose order the writer's map, sized
        // before the update added some, need not have (round sp1-r0).
        TableMetadata encoded = rewriteInlineSnapshotsForFullEncode(metadata);
        TableFields held = isInline ? proto.inlineTable(tblId).fields() : null;
        // A sealed snapshot the version holds counts as held: replay keeps it in its block
        java.util.function.LongPredicate sealed = held != null
            ? id -> proto.sealedBlockOf(tblId, id) != null
            : id -> false;
        TableMetadata sent = held != null ? withNewSnapshots(held, encoded, sealed) : encoded;
        // A pointer table comes back inline with its history in import pages, at any depth
        Import imported = held == null ? importBlocks(proto, tblId, encoded) : null;
        if (imported != null) {
          sent = imported.head;
        }
        byte[] fullBytes = inline.codec.encode(sent);
        long[] removed =
            held != null ? removedSnapshots(held, proto.sealedBlocks(tblId), metadata) : null;
        // The check rebuilds the whole table from its fields: one with sealed blocks has part
        if (held != null && NativeDelta.CHECK && proto.sealedBlocks(tblId).isEmpty()) {
          checkFullUpdate(held, encoded, fullBytes, removed);
        }
        byte[] manifestBytes =
            manifests == null
                ? null
                : InlineDeltaCodec.encodeDelta(manifests, metadata.lastUpdatedMillis());
        while (manifestBytes != null
            && fullBytes.length + manifestBytes.length > inline.maxUpdateSize
            && dropLargestContent(manifests, InlineManifests.Counts.SHED)) {
          manifestBytes = InlineDeltaCodec.encodeDelta(manifests, metadata.lastUpdatedMillis());
        }
        if (fullBytes.length + (manifestBytes != null ? manifestBytes.length : 0)
            <= inline.maxUpdateSize) {
          if (restatesThePool(proto, tblId, back)) {
            return toFile(mut, metadata, orFile);
          }
          if (manifestBytes != null) {
            mut.updateTableInlineWithManifests(
                tableId, fullBytes, inline.codec.tag(), manifestBytes);
          } else {
            mut.updateTableInline(tableId, fullBytes, inline.codec.tag());
          }
          if (removed != null) {
            mut.removingSnapshots(tableId, removed);
          }
          if (held != null) {
            mut.bringingBack(tableId, back);
          }
          if (imported != null) {
            mut.importingBlocks(tableId, imported.put(log.pages(), tblId));
          }
          mut.holdingContent(tableId, contentBytes(manifests), shedding(manifests,
              updates -> InlineDeltaCodec.encodeDelta(updates, metadata.lastUpdatedMillis())));
          evictable(mut, metadata, orFile);
          return true;
        }
      }
      return toFile(mut, metadata, orFile);
    }

    /**
     * Makes the inline update of {@code metadata} just staged on {@code mut} go to a metadata file
     * if its record is larger than the log stores, as one that does not fit in {@code
     * fileio.catalog.inline.max.update.size} does, if {@code orFile}: the update stays inline only
     * where it fits in both (CatalogLog.commit).
     */
    private void evictable(CatalogMutation mut, TableMetadata metadata, boolean orFile) {
      if (orFile) {
        mut.evictable(tableId, eviction(false, metadata));
      }
    }

    /**
     * What a page missing from the store means for the table's snapshots as {@code read} holds
     * them (SNAPSHOT_PAGING.md, "Page GC"): collected, if the table has since moved past that
     * version or is gone, and the catalog no longer names the page ({@link
     * PageCollectedException}: a load then reads the snapshots from the table as it is now, and a
     * commit fails as stale); else lost, which is never right ({@code e}).
     */
    private RuntimeException missing(SnapshotPages.MissingPage e, CatalogState read) {
      return missing(log, tableId, read.tableVersion(e.tableId), e);
    }

    /**
     * {@link #missing(SnapshotPages.MissingPage, CatalogState)} of a read in which the table was at
     * version {@code readVersion}: what a lazy load's supplier keeps of its read.
     */
    private static RuntimeException missing(
        CatalogLog log, TableIdentifier tableId, int readVersion, SnapshotPages.MissingPage e) {
      CatalogState now = log.read().state();
      int version = now.tableVersion(e.tableId);
      boolean moved = version == -1 || version > readVersion;
      if (moved) {
        boolean named = false;
        for (SnapshotPages.SealedBlock block : now.sealedBlocks(e.tableId).values()) {
          named |= block.pageName(e.tableId).equals(e.name);
        }
        if (!named) {
          return new PageCollectedException(e, tableId, readVersion, version);
        }
      }
      return e;
    }

    /**
     * Stages the update as a metadata file, if {@code orFile}, written ahead of {@code mut}'s
     * record ({@link CatalogMutation#wroteAhead}); it is not inline either way.
     */
    private boolean toFile(CatalogMutation mut, TableMetadata metadata, boolean orFile) {
      if (orFile) {
        mut.updateTable(tableId, writeUpdateMetadata(false, metadata, mut::wroteAhead));
      }
      return false;
    }

    /** A pointer table's head, and the blocks of its history in import pages. */
    private static final class Import {
      private final TableMetadata head;
      private final List<SnapshotPages.SealedBlock> blocks;

      Import(TableMetadata head, List<SnapshotPages.SealedBlock> blocks) {
        this.head = head;
        this.blocks = blocks;
      }

      /** Puts the pages, before the record that names them is sent; returns their entries. */
      List<SnapshotPages.SealedBlock> put(org.intentlog.PageStore store, int tblId) {
        List<SnapshotPages.SealedBlock> entries = new ArrayList<>(blocks.size());
        for (SnapshotPages.SealedBlock block : blocks) {
          store.put(block.pageName(tblId), block.pending.bytes());
          entries.add(new SnapshotPages.SealedBlock(block.block, block.version, block.digest,
              block.merkleRoot, block.leaves, block.liveIds, null));
        }
        return entries;
      }
    }

    /**
     * The import of pointer table {@code tblId}'s history as it comes back inline
     * (SNAPSHOT_PAGING.md, "Re-inlining"), or null: in a catalog that pages, the snapshots of
     * {@code metadata} in the blocks behind its sealing line go to import pages, sealed at the
     * version the full update makes, but those a ref targets and those without a list file (a
     * snapshot whose list the update sends inline), which stay inline. The record then holds the
     * head with the rest.
     */
    private Import importBlocks(CatalogState proto, Integer tblId, TableMetadata metadata) {
      int block = proto.snapshotBlock();
      if (tblId == null || block == 0 || metadata.formatVersion() < 2 || log.pages() == null) {
        return null;
      }
      long through = SnapshotPages.sealedThrough(
          metadata.lastSequenceNumber(), block, proto.snapshotWindow());
      if (through < 0) {
        return null;
      }
      Set<Long> targets = new HashSet<>();
      for (SnapshotRef ref : metadata.refs().values()) {
        targets.add(ref.snapshotId());
      }
      java.util.TreeMap<Long, List<Snapshot>> byBlock = new java.util.TreeMap<>();
      List<Snapshot> kept = new ArrayList<>();
      for (Snapshot snapshot : metadata.snapshots()) {
        long k = SnapshotPages.blockOf(snapshot.sequenceNumber(), block);
        String list = snapshot.manifestListLocation();
        if (k <= through && !targets.contains(snapshot.snapshotId()) && list != null
            && !list.startsWith("inline://")) {
          byBlock.computeIfAbsent(k, b -> new ArrayList<>()).add(snapshot);
        } else {
          kept.add(snapshot);
        }
      }
      if (byBlock.isEmpty()) {
        return null;
      }
      int version = proto.tableVersion(tblId) + 1;
      List<SnapshotPages.SealedBlock> blocks = new ArrayList<>(byBlock.size());
      for (Map.Entry<Long, List<Snapshot>> entry : byBlock.entrySet()) {
        blocks.add(SnapshotPages.seal(metadata.uuid(), tblId, version, entry.getKey(),
            entry.getValue(), Map.of(), Map.of(), ""));
      }
      TableMetadata head =
          TableFields.of(metadata).withSnapshots(kept).toMetadata(metadata.metadataFileLocation());
      return new Import(head, blocks);
    }

    /**
     * The sealed snapshots of the table, as {@code proto} holds it, that a commit of {@code
     * metadata} on {@code base} brings back ({@link #bringsBack}), each with the proof replay
     * checks it by (SNAPSHOT_PAGING.md, "Bringing a sealed snapshot back"). Read from its block's
     * page.
     */
    private List<SnapshotPages.BroughtBack> broughtBack(
        CatalogState proto, Integer tblId, TableMetadata base, TableMetadata metadata,
        SnapshotChange change) {
      Set<Long> ids = bringsBack(proto, tblId, base, metadata, change);
      if (ids.isEmpty()) {
        return List.of();
      }
      String prefix = proto.allManifestPrefixes().getOrDefault(tblId, "");
      List<SnapshotPages.BroughtBack> back = new ArrayList<>();
      for (long id : ids) {
        back.add(bringBack(proto, tblId, id, prefix));
      }
      return back;
    }

    /** Sealed snapshot {@code id} with its proof, read from its block's page. */
    private SnapshotPages.BroughtBack bringBack(
        CatalogState proto, int tblId, long id, String prefix) {
      SnapshotPages.SealedBlock block = proto.sealedBlockOf(tblId, id);
      SnapshotPages.Page page;
      try {
        page = inlineSnapshots
            .pages(log.pages(), tblId, Map.of(block.block, block), prefix)
            .get(0);
      } catch (SnapshotPages.MissingPage e) {
        throw missing(e, proto);
      }
      return SnapshotPages.bringBack(page, id, prefix);
    }

    /**
     * The ids of the sealed snapshots of the table, as {@code proto} holds it, that a commit of
     * {@code metadata} on {@code base} brings back inline, in order: the targets of the refs it
     * moves, as a ref moved onto one (a rollback, a tag or branch on an old snapshot, a
     * fast-forward) needs; and the parents of the snapshots it adds ({@code change}), on whose
     * lists and summaries replay builds them: a transaction that moves a ref onto a sealed
     * snapshot and commits on it moves the ref on past it (Bug 172 (sealed parent not brought
     * back): replay refused the record, {@code sealed: parent}, on its base). Not the target of a
     * ref it leaves as {@code base} has it, which its record does not move: a catalog
     * transaction's delta from the version it loaded, staged on a newer read whose commits since
     * sealed that target, would otherwise bring it back, and apply only on that version (Bug 190
     * (unmoved ref's target brought back)). On {@code proto}'s version itself, a ref's target is
     * never sealed. Empty for a table with no sealed block.
     */
    private static Set<Long> bringsBack(
        CatalogState proto, Integer tblId, TableMetadata base, TableMetadata metadata,
        SnapshotChange change) {
      if (proto == null || tblId == null || proto.sealedBlocks(tblId).isEmpty()) {
        return Set.of();
      }
      Set<Long> ids = new java.util.LinkedHashSet<>();
      for (Map.Entry<String, SnapshotRef> ref : metadata.refs().entrySet()) {
        long target = ref.getValue().snapshotId();
        SnapshotRef was = base != null ? base.ref(ref.getKey()) : null;
        boolean moves = was == null || was.snapshotId() != target;
        if (moves && proto.sealedBlockOf(tblId, target) != null) {
          ids.add(target);
        }
      }
      for (Snapshot added : change.added) {
        Long parent = added.parentId();
        if (parent != null && !change.adds(parent) && proto.sealedBlockOf(tblId, parent) != null) {
          ids.add(parent);
        }
      }
      return ids;
    }

    /**
     * Whether the list of a snapshot {@code back} brings inline names a manifest with another entry
     * than the table's pool, as {@code proto} holds the table, or the list of a snapshot it brings
     * back before, holds for it: a list from before the table's upgrade to v3, whose manifest a
     * later inline list pools with row ids (Bug 130 (bring-back restates pooled manifest); replay
     * refuses the record), or the two lists, each sealed in its own page (Bug 183 (brought-back
     * lists restate each other); replay refuses that record too, Bug 184 (replay kept restated
     * brought-back entry)). The pool's entries never change, so the commit writes a metadata file,
     * as for a list it adds that would restate one.
     */
    private static boolean restatesThePool(
        CatalogState proto, Integer tblId, List<SnapshotPages.BroughtBack> back) {
      if (back.isEmpty()) {
        return false;
      }
      String prefix = proto.allManifestPrefixes().getOrDefault(tblId, "");
      Map<String, ManifestFile> pool = proto.manifestPool(tblId);
      Map<String, ManifestFile> broughtBefore = new HashMap<>();
      for (SnapshotPages.BroughtBack brought : back) {
        SnapshotPages.Leaf leaf = SnapshotPages.decodeLeaf(brought.leaf, prefix);
        if (leaf.manifests == null) {
          continue;
        }
        for (ManifestFile manifest : leaf.manifests) {
          ManifestFile pooled = pool.get(manifest.path());
          if (pooled == null) {
            pooled = broughtBefore.putIfAbsent(manifest.path(), manifest);
          }
          if (pooled != null && !CatalogState.Builder.samePoolEntry(pooled, manifest)) {
            return true;
          }
        }
      }
      return false;
    }

    /**
     * {@code metadata} with only the snapshots {@code held} (the table as the update's version holds
     * it) lacks, and those its refs target, which a {@code TableMetadata} must hold: what a full
     * update of an inline table sends.
     */
    private static TableMetadata withNewSnapshots(
        TableFields held, TableMetadata metadata, java.util.function.LongPredicate sealed) {
      Set<Long> targets = new HashSet<>();
      for (SnapshotRef ref : metadata.refs().values()) {
        targets.add(ref.snapshotId());
      }
      List<Snapshot> sent = new ArrayList<>();
      for (Snapshot snapshot : metadata.snapshots()) {
        if ((held.snapshot(snapshot.snapshotId()) == null && !sealed.test(snapshot.snapshotId()))
            || targets.contains(snapshot.snapshotId())) {
          sent.add(snapshot);
        }
      }
      if (sent.size() == metadata.snapshots().size()) {
        return metadata;
      }
      return TableFields.of(metadata).withSnapshots(sent)
          .toMetadata(metadata.metadataFileLocation());
    }

    /**
     * The ids of {@code held}'s snapshots that {@code metadata} drops, in their order, then those of
     * the version's sealed blocks it drops, by block.
     */
    private static long[] removedSnapshots(
        TableFields held, Map<Long, SnapshotPages.SealedBlock> sealed, TableMetadata metadata) {
      List<Long> removed = new ArrayList<>();
      for (Snapshot snapshot : held.snapshots) {
        if (metadata.snapshot(snapshot.snapshotId()) == null) {
          removed.add(snapshot.snapshotId());
        }
      }
      for (SnapshotPages.SealedBlock block : sealed.values()) {
        for (long id : block.liveIds) {
          if (metadata.snapshot(id) == null) {
            removed.add(id);
          }
        }
      }
      return removed.stream().mapToLong(Long::longValue).toArray();
    }

    /**
     * Checks ({@link NativeDelta#CHECK}) that replay of the full update ({@code fullBytes} and
     * {@code removed} on {@code held}) makes the metadata the whole of {@code metadata} (as it is
     * encoded) would.
     */
    private void checkFullUpdate(
        TableFields held, TableMetadata metadata, byte[] fullBytes, long[] removed) {
      TableMetadata whole = inline.codec.decodeFull(inline.codec.encode(metadata), null);
      TableFields replayed =
          NativeDelta.full(held, inline.codec.decodeFull(fullBytes, null), removed);
      String expected = TableMetadataParser.toJson(whole);
      String actual = TableMetadataParser.toJson(replayed.toMetadata(null));
      if (!expected.equals(actual)) {
        throw new ReplayCheckError(
            "A full update's replay differs from its metadata:\n  metadata: " + expected
                + "\n  replay:   " + actual);
      }
    }

    /**
     * Adds to a replace's {@code delta} the current schema, default partition spec and default
     * sort order of its replacement, {@code metadata}, where the delta does not set them. A replace
     * restates them, but a delta from the version it read carries them only where they differ
     * there: replacing a table that has no snapshot with its own schema gives the delta of a first
     * append to an empty table, which a merging encoding may land on a version where another writer
     * changed the schema, keeping the change (Bug 81). Replay commits a delta that sets any of them
     * only on the version it read (TableChange), as Iceberg's REST client restates them for a
     * server that applies a replace's updates to the table it holds.
     */
    private static void restateReplacement(
        List<InlineDeltaCodec.DeltaUpdate> delta, TableMetadata metadata) {
      boolean schema = false;
      boolean spec = false;
      boolean order = false;
      for (InlineDeltaCodec.DeltaUpdate update : delta) {
        schema |= update instanceof InlineDeltaCodec.SetCurrentSchemaUpdate;
        spec |= update instanceof InlineDeltaCodec.SetDefaultSpecUpdate;
        order |= update instanceof InlineDeltaCodec.SetDefaultSortOrderUpdate;
      }
      if (!schema) {
        delta.add(new InlineDeltaCodec.SetCurrentSchemaUpdate(metadata.currentSchemaId()));
      }
      if (!spec) {
        delta.add(new InlineDeltaCodec.SetDefaultSpecUpdate(metadata.defaultSpecId()));
      }
      if (!order) {
        delta.add(new InlineDeltaCodec.SetDefaultSortOrderUpdate(metadata.defaultSortOrderId()));
      }
    }

    /**
     * The manifest list updates for the inline-ML snapshots {@code metadata} adds, those not in
     * {@code base}. Each is an {@link InlineSnapshot} that its producer returned, holding its whole
     * list; a committed snapshot's list never changes, so one in {@code base} sends nothing. The
     * catalog builds a new snapshot's list on its parent's inline list ({@code
     * InlineDeltaCodec.NewSnapshotManifests}), so a snapshot sends the manifests it adds to and
     * removes from its parent's list: one new in this commit, or one inline in {@code proto} (the
     * table's state the update applies to, null if the table is not inline). A snapshot whose
     * parent has no inline list sends its whole list: its parent's list is a file, written by a
     * writer that does not inline manifest lists or by an eviction.
     *
     * <p>With {@code full}, for a commit of the full metadata, which replaces the table's, the
     * updates also hold the list of each inline snapshot in {@code base} that the table holds no
     * inline list for (see {@link #sendsList}).
     *
     * <p>Returns null if the commit adds no inline snapshot; else the updates, which are none if
     * the new snapshots change no manifests (a delete that matched nothing) but must still be
     * sent, so that the catalog registers their lists.
     */
    private List<InlineDeltaCodec.DeltaUpdate> manifestUpdates(
        CatalogState proto,
        TableMetadata base,
        TableMetadata metadata,
        String prefix,
        boolean full,
        SnapshotChange change) {
      List<InlineDeltaCodec.DeltaUpdate> updates = null;
      for (Snapshot snapshot : sendCandidates(metadata, full, change)) {
        if (!sendsList(snapshot, proto, base, full, change)) {
          continue;
        }
        if (updates == null) {
          updates = new java.util.ArrayList<>();
        }
        List<ManifestFile> manifests = snapshot.allManifests(io());
        List<ManifestFile> parent =
            parentList(proto, base, metadata, snapshot.parentId(), full, change);
        Set<String> paths = manifests.stream().map(ManifestFile::path).collect(Collectors.toSet());
        // The list is rebuilt in order: the parent's, less what the snapshot removes, with what it
        // adds at the positions it has. If the manifests it keeps are not in the parent's order,
        // it replaces the parent's list whole.
        List<String> kept =
            parent == null
                ? List.of()
                : parent.stream()
                    .map(ManifestFile::path)
                    .filter(paths::contains)
                    .collect(Collectors.toList());
        Set<String> keptPaths = new HashSet<>(kept);
        boolean inOrder =
            kept.equals(
                manifests.stream()
                    .map(ManifestFile::path)
                    .filter(keptPaths::contains)
                    .collect(Collectors.toList()));
        List<ManifestFile> added = new java.util.ArrayList<>();
        List<Integer> positions = new java.util.ArrayList<>();
        for (int i = 0; i < manifests.size(); i++) {
          if (!inOrder || !keptPaths.contains(manifests.get(i).path())) {
            added.add(inlined(manifests.get(i), metadata));
            positions.add(i);
          }
        }
        List<String> removed =
            parent == null
                ? List.of()
                : parent.stream()
                    .map(ManifestFile::path)
                    .filter(path -> !inOrder || !paths.contains(path))
                    .collect(Collectors.toList());
        // A delta names what it removes by index in its parent's list where replay holds that list
        // before the delta: the parent's inline list in proto, which a parent in base has (its
        // list never changes), not a list the commit sends
        List<String> parentPaths =
            !full && parent != null && snapshot.parentId() != null && base != null
                    && base.snapshot(snapshot.parentId()) != null
                ? parent.stream().map(ManifestFile::path).collect(Collectors.toList())
                : null;
        InlineDeltaCodec.attachManifestDelta(
            updates, snapshot.snapshotId(), added, positions, removed, parentPaths, prefix);
      }
      return updates;
    }

    /**
     * Whether a list the commit of {@code metadata} sends names a manifest with another entry than
     * the table's pool, a list the commit brings back ({@code back}), or another list it sends,
     * holds for its path, in any field replay compares ({@link CatalogState.Builder#samePoolEntry}):
     * the first snapshot of a table upgraded to v3, which gives row ids to the data manifests it
     * keeps, or two snapshots naming one manifest at different sequence numbers (Bug 137 (writer
     * compared only row ids)). The inline lists share one entry per path, and changing it would
     * change the lists that hold it (design.md I3a); replay refuses such a record (Bug 136), so the
     * commit writes a metadata file, which holds each snapshot's list as it is. A brought-back
     * list joins the inline lists before the lists the commit sends, and a new snapshot on it
     * keeps its manifests by path, so one whose list gives row ids to a manifest the brought-back
     * list names without them (a snapshot from before the upgrade, sealed since, which the pool
     * then no longer holds) would read it without them (Bug 182 (brought-back list drops row
     * ids)). Replay refuses a list that sends such a manifest with another entry than a list its
     * record brings back (Bug 184 (replay kept restated brought-back entry)), but one that keeps
     * it by path says nothing of its entry.
     */
    private boolean restatesAManifest(
        CatalogState proto,
        TableMetadata base,
        TableMetadata metadata,
        boolean full,
        SnapshotChange change,
        List<SnapshotPages.BroughtBack> back) {
      Integer tblId = proto != null ? proto.tableId(tableId) : null;
      Map<String, ManifestFile> pool = tblId != null ? proto.manifestPool(tblId) : Map.of();
      Map<String, ManifestFile> named = new HashMap<>();
      if (!back.isEmpty()) {
        String prefix = proto.allManifestPrefixes().getOrDefault(tblId, "");
        for (SnapshotPages.BroughtBack brought : back) {
          List<ManifestFile> list = SnapshotPages.decodeLeaf(brought.leaf, prefix).manifests;
          if (list != null) {
            list.forEach(m -> named.putIfAbsent(m.path(), m));
          }
        }
      }
      for (Snapshot snapshot : sendCandidates(metadata, full, change)) {
        if (!sendsList(snapshot, proto, base, full, change)) {
          continue;
        }
        for (ManifestFile m : snapshot.allManifests(io())) {
          ManifestFile earlier = named.putIfAbsent(m.path(), m);
          if (earlier == null) {
            earlier = pool.get(m.path());
          }
          if (earlier != null && earlier != m && !CatalogState.Builder.samePoolEntry(earlier, m)) {
            return true;
          }
        }
      }
      return false;
    }

    /**
     * Whether a commit of {@code metadata} on {@code base} sends {@code snapshot}'s list: if it is
     * an inline-ML snapshot the commit adds, or, with {@code full}, one the table, as {@code proto}
     * holds it (null if the table is not inline), has no inline list for. Full metadata names
     * every inline snapshot by its sentinel, and a commit's handle can hold one whose list the
     * table no longer has: it loaded the table inline, and another writer has since evicted it,
     * which wrote the lists to files and dropped them (Bug 62: a replace transaction commits the
     * snapshots it loaded). A delta keeps each snapshot in {@code base} as the table has it.
     */
    private boolean sendsList(
        Snapshot snapshot,
        CatalogState proto,
        TableMetadata base,
        boolean full,
        SnapshotChange change) {
      if (isNew(snapshot, base, change)) {
        return true;
      }
      if (!full || !(snapshot instanceof InlineSnapshot)) {
        return false;
      }
      Integer tblId = proto != null ? proto.tableId(tableId) : null;
      // A sealed snapshot's list is in its page, which replay keeps
      return tblId == null
          || (!proto.hasInlineManifests(tblId, snapshot.snapshotId())
              && proto.sealedBlockOf(tblId, snapshot.snapshotId()) == null);
    }

    /** Whether {@code snapshot} is an inline-ML snapshot that a commit on {@code base} adds. */
    private static boolean isNew(Snapshot snapshot, TableMetadata base, SnapshotChange change) {
      return snapshot instanceof InlineSnapshot
          && change.inBase(base, snapshot.snapshotId()) == null;
    }

    /**
     * The snapshots of {@code metadata} whose lists a commit may send, in its order: with {@code
     * full}, every one (a full update can send the list of a snapshot the table has lost); else
     * those the commit adds, the only ones a delta sends, so that a delta makes no other.
     */
    private static List<Snapshot> sendCandidates(
        TableMetadata metadata, boolean full, SnapshotChange change) {
      return full ? metadata.snapshots() : change.added;
    }

    /**
     * The inline list a new snapshot's list is built on: none for a snapshot without a parent, a
     * parent's this commit sends (a new one, or with {@code full}, one whose list the table has
     * lost: Bug 68), a parent's inline in {@code proto}, or a sealed parent's the commit brings
     * back ({@link #bringsBack}: a ref moves onto it, or a snapshot it adds builds on it), which
     * replay holds inline before the delta applies (Bug 135 (brought-back parent's list added
     * twice)): the list its leaf carries, as replay takes it, also where the commit removes the
     * parent, which its metadata then lacks (Bug 172 (sealed parent not brought back)). A sealed
     * snapshot whose list was a file when it was sealed (its table's history while a pointer
     * writer had evicted it) comes back with its leaf naming the file, and replay holds no inline
     * list for it (Bug 138 (staged on brought-back file list)). Null if the parent's list is not
     * inline.
     */
    private List<ManifestFile> parentList(
        CatalogState proto,
        TableMetadata base,
        TableMetadata metadata,
        Long parentId,
        boolean full,
        SnapshotChange change) {
      if (parentId == null) {
        return List.of();
      }
      Snapshot parent = metadata.snapshot(parentId);
      if (parent != null && sendsList(parent, proto, base, full, change)) {
        return parent.allManifests(io());
      }
      Integer tblId = proto != null ? proto.tableId(tableId) : null;
      if (tblId != null && proto.hasInlineManifests(tblId, parentId)) {
        return proto.inlineManifests(tblId, parentId);
      }
      if (bringsBack(proto, tblId, base, metadata, change).contains(parentId)) {
        String prefix = proto.allManifestPrefixes().getOrDefault(tblId, "");
        return SnapshotPages.decodeLeaf(bringBack(proto, tblId, parentId, prefix).leaf, prefix)
            .manifests;
      }
      return null;
    }

    /**
     * Checks {@code snapshots} of inline table {@code tblId} against the lists {@code proto} holds,
     * and returns whether any has one ({@code inlineKnown}: some snapshot not among these has).
     * Any snapshot with an inline:// sentinel manifest-list location must have a list: the
     * sentinel is only written when the sink path is active, and the pool and sentinel are
     * committed atomically. A sentinel without one means the pool was
     * lost (a format bug), and loading the snapshot as-is would fail with FileNotFound when
     * allManifests() reads {@code inline://<id>}: fail loudly instead. A table with both inline and
     * file lists (mixed mode, §2.7) is logged, or rejected in strict mode
     * (fileio.catalog.inline.strict=true): rejection would break tables mid-migration.
     */
    private boolean checkInlineSnapshots(
        Map<Long, List<String>> lists, List<Snapshot> snapshots, boolean inlineKnown) {
      return checkInlineSnapshots(inline, tableId, lists, snapshots, inlineKnown);
    }

    private static boolean checkInlineSnapshots(
        InlineSettings inline, TableIdentifier tableId,
        Map<Long, List<String>> lists, List<Snapshot> snapshots, boolean inlineKnown) {
      boolean hasInline = inlineKnown;
      boolean hasPointer = false;
      for (Snapshot s : snapshots) {
        String loc = s.manifestListLocation();
        if (lists.containsKey(s.snapshotId())) {
          hasInline = true;
        } else if (loc != null && loc.startsWith("inline://")) {
          throw new IllegalStateException(
              "Inline snapshot " + s.snapshotId() + " has sentinel manifest-list "
                  + "location '" + loc + "' but no pool entry — catalog state corrupt");
        } else if (loc != null) {
          hasPointer = true;
        }
      }
      if (hasInline && hasPointer) {
        if (inline.strict) {
          throw new ValidationException(
              "Table %s is in mixed mode: has both inline and pointer-mode "
                  + "snapshots. Strict mode (fileio.catalog.inline.strict=true) "
                  + "rejects mixed-mode loads.",
              tableId);
        }
        LOG.warn(
            "Table {} is in mixed mode: has both inline and pointer-mode snapshots. "
                + "Reload is supported but migration utilities may misbehave.",
            tableId);
      }
      return hasInline;
    }

    /**
     * A lazy load of inline table {@code tblId} ({@code fileio.catalog.load.lazy}): metadata at
     * {@code location} holding only the snapshots its refs target (TableMetadata must hold them)
     * and {@code own}, those a commit through these operations added (the producer looks its own up
     * after the commit, where another writer's may have moved the ref on, so the lookup reads no
     * history), and a supplier of all of them, which Iceberg calls when something asks for another
     * snapshot or for every one (history, time travel, expiry, a commit's builder). The checks a
     * whole load makes read the snapshots without a list here, and the rest in the supplier; the
     * supplier holds the version's fields, lists and pool, not the catalog's state nor these
     * operations ({@link #allSnapshots}).
     */
    private TableMetadata lazyMetadata(
        CatalogState state, int tblId, TableFields fields, String location, Set<Long> own) {
      Map<Long, List<String>> lists = state.snapshotManifests(tblId);
      Set<Long> targets = new HashSet<>();
      if (fields.currentSnapshotId >= 0) {
        targets.add(fields.currentSnapshotId);
      }
      for (SnapshotRef ref : fields.refs.values()) {
        targets.add(ref.snapshotId());
      }
      targets.addAll(own);
      Chain<Snapshot> snapshots = fields.snapshots;
      List<Snapshot> held = new ArrayList<>(targets.size());
      for (long id : targets) {
        Snapshot snapshot = snapshots.byKey(id);
        if (snapshot != null) {
          held.add(snapshot);
        }
      }
      held.sort(Comparator.comparingInt(snapshot -> snapshots.indexOfKey(snapshot.snapshotId())));
      List<Snapshot> unlisted = unlisted(snapshots, lists);
      // A table with no list has nothing to wrap: its snapshots' checks wait for the supplier
      if (!lists.isEmpty()) {
        checkInlineSnapshots(lists, unlisted, true);
      } else {
        checkInlineSnapshots(lists, held, false);
      }
      return lazyOf(state, tblId, fields, held,
          (wrapped, all) -> fields.toMetadata(location, wrapped, all));
    }

    /**
     * The inline snapshots of {@code snapshots} that {@code lists} hold no list for: none where they
     * hold as many lists as there are snapshots, since a list is only ever a snapshot's that the
     * table holds inline (a record adds a snapshot's list with it; sealing, an expiry and a drop
     * take it away with it), so the load of a table whose every snapshot has its list walks none
     * of them; else each found by a walk. The replay check walks them anyway, and holds the count
     * to it.
     */
    private static List<Snapshot> unlisted(
        Chain<Snapshot> snapshots, Map<Long, List<String>> lists) {
      if (lists.size() == snapshots.size() && !NativeDelta.CHECK) {
        return List.of();
      }
      List<Snapshot> unlisted = new ArrayList<>();
      for (int i = 0; i < snapshots.size(); i++) {
        if (!lists.containsKey(snapshots.keyAt(i))) {
          unlisted.add(snapshots.get(i));
        }
      }
      if (lists.size() == snapshots.size() && !unlisted.isEmpty()) {
        throw new org.intentlog.ReplayCheckError(
            "A table holds as many lists as snapshots, yet " + unlisted.size()
                + " of its snapshots have none: a list of a snapshot it does not hold");
      }
      return unlisted;
    }

    /**
     * The metadata of a lazy load of inline table {@code tblId} in {@code state}, whose fields are
     * {@code fields}, that holds {@code held} (its refs' targets, and the snapshots a commit through
     * these operations added), each with a list as an InlineSnapshot, and a supplier of every
     * snapshot: {@code make} makes it of those.
     */
    private TableMetadata lazyOf(
        CatalogState state, int tblId, TableFields fields, List<Snapshot> held,
        java.util.function.BiFunction<List<Snapshot>, LazySnapshots, TableMetadata> make) {
      Map<Long, List<String>> lists = state.snapshotManifests(tblId);
      Map<String, ManifestFile> pool = state.manifestPool(tblId);
      Chain<Snapshot> snapshots = fields.snapshots;
      boolean listed = !lists.isEmpty();
      boolean lazy = inline.lazyLoads;
      InlineSnapshots made = inlineSnapshots;
      List<Snapshot> wrapped = listed ? made.wrap(tblId, lists, pool, held, lazy, false) : held;
      // A sealed block's snapshots are in its page (SNAPSHOT_PAGING.md, "Loads")
      Map<Long, SnapshotPages.SealedBlock> sealed = state.sealedBlocks(tblId);
      String prefix = state.allManifestPrefixes().getOrDefault(tblId, "");
      org.intentlog.PageStore store = sealed.isEmpty() ? null : log.pages();
      // A copy for a worker ships the inline snapshots and where the pages are, if they are files,
      // with the table's index of what its pages hold, which every FileIO of the table serves
      // from (these operations' among them: serveHeldManifests). Not these operations' FileIO,
      // which holds them and so their last read: the metadata is kept on the version's
      // InlineTable for every later load, as allSnapshots says (Bug 171)
      FileIO pagesIO = tableIO.delegate();
      PagedManifests index = sealed.isEmpty() ? null : made.pagedManifests(tblId, store);
      java.util.function.Supplier<org.apache.iceberg.util.SerializableSupplier<List<Snapshot>>>
          shipped = sealed.isEmpty() ? null
              : () -> PagedSnapshots.of(fields.uuid, tblId, prefix, List.copyOf(snapshots), lists,
                  pool, sealed, store, pagesIO, index);
      LazySnapshots all = new LazySnapshots(
          allSnapshots(log, tableId, pagesIO, inline, made, tblId, state.tableVersion(tblId),
              snapshots, listed, lists, pool, lazy, sealed, store, prefix),
          shipped);
      return make.apply(wrapped, all);
    }

    /**
     * {@code committed}, the metadata Iceberg's builder made for the commit through these
     * operations whose record landed on the version it read as inline table {@code tblId}'s
     * version in {@code state} ({@link #adoptable}), adopted as that version's metadata at {@code
     * location}: what {@link #lazyMetadata} makes of the version, without making it again from
     * {@code fields}, the catalog's form of it. It holds the snapshots that a lazy load holds, its
     * refs' targets and {@code own} (those the commit added), as the catalog holds them: wrapped
     * from the state's lists, which hold the sequence numbers the commit assigned (a producer's own
     * snapshot holds its new manifests as it wrote them, unassigned); and the same supplier of every
     * snapshot. The rest are {@code committed}'s fields, not copies. Null where the state holds
     * one of those snapshots in no inline form (a load makes the version then). Under the replay
     * check, it must hold what the load holds ({@link #checkAdopted}).
     */
    private TableMetadata adopted(
        CatalogState state, int tblId, TableFields fields, String location,
        TableMetadata committed, Set<Long> own) {
      Set<Long> targets = new HashSet<>(own);
      Snapshot current = committed.currentSnapshot();
      if (current != null) {
        targets.add(current.snapshotId());
      }
      for (SnapshotRef ref : committed.refs().values()) {
        targets.add(ref.snapshotId());
      }
      Chain<Snapshot> snapshots = fields.snapshots;
      List<Snapshot> held = new ArrayList<>(targets.size());
      for (long id : targets) {
        Snapshot snapshot = snapshots.byKey(id);
        if (snapshot == null) {
          return null;
        }
        held.add(snapshot);
      }
      // in the table's order, as a load holds them
      held.sort(Comparator.comparingInt(snapshot -> snapshots.indexOfKey(snapshot.snapshotId())));
      Map<Long, List<String>> lists = state.snapshotManifests(tblId);
      if (!lists.isEmpty()) {
        // the snapshots the version before held were checked as it was loaded: the commit's own
        List<Snapshot> unlisted = new ArrayList<>();
        for (Snapshot snapshot : held) {
          if (own.contains(snapshot.snapshotId()) && !lists.containsKey(snapshot.snapshotId())) {
            unlisted.add(snapshot);
          }
        }
        checkInlineSnapshots(lists, unlisted, true);
      } else {
        checkInlineSnapshots(lists, held, false);
      }
      TableMetadata adopted;
      try {
        adopted = lazyOf(state, tblId, fields, held,
            (wrapped, all) -> org.apache.iceberg.InlineTableMetadata.adopt(
                committed, location, wrapped, all));
      } catch (RuntimeException e) {
        if (NativeDelta.CHECK) {
          throw new org.intentlog.ReplayCheckError(
              "The metadata a commit built does not make the version it landed as", e);
        }
        throw e; // the commit landed: the table is refreshed (adoptLanded)
      }
      if (NativeDelta.CHECK) {
        checkAdopted(adopted, lazyMetadata(state, tblId, fields, location, own), fields, own);
      }
      return adopted;
    }

    /**
     * The replay check of an adoption: {@code adopted} must be {@code load}, the lazy load of the
     * same version, but for the objects that hold its fields: the same location and head, holding
     * the same snapshots (the same InlineSnapshots, which both made of the state's lists). The heads
     * compare as {@link #sameHead} compares them.
     */
    private static void checkAdopted(
        TableMetadata adopted, TableMetadata load, TableFields fields, Set<Long> own) {
      String problem = null;
      if (!java.util.Objects.equals(adopted.metadataFileLocation(), load.metadataFileLocation())
          || !adopted.changes().isEmpty()) {
        problem = "location " + adopted.metadataFileLocation() + " with "
            + adopted.changes().size() + " changes, not " + load.metadataFileLocation();
      } else {
        List<Long> adoptedIds = heldIds(adopted, own);
        List<Long> loadIds = heldIds(load, own);
        if (!adoptedIds.equals(loadIds)) {
          problem = "holds " + adoptedIds + ", not " + loadIds;
        } else {
          List<Snapshot> states = new ArrayList<>();
          for (long id : adoptedIds) {
            Snapshot held = org.apache.iceberg.InlineTableMetadata.heldSnapshot(adopted, id);
            if (held == null
                || held != org.apache.iceberg.InlineTableMetadata.heldSnapshot(load, id)) {
              problem = "holds another snapshot " + id;
              break;
            }
            states.add(fields.snapshots.byKey(id));
          }
          if (problem == null) {
            String head = headJson(adopted, states);
            String loaded = headJson(load, states);
            if (!sameHead(head, loaded)) {
              problem = "head\n  adopted: " + head + "\n  loaded:  " + loaded;
            }
          }
        }
      }
      if (problem != null) {
        throw new org.intentlog.ReplayCheckError(
            "The metadata a commit adopted is not the version it landed as: " + problem);
      }
    }

    /** The ids of {@code metadata}'s refs' targets and {@code own}, in order. */
    private static List<Long> heldIds(TableMetadata metadata, Set<Long> own) {
      java.util.TreeSet<Long> ids = new java.util.TreeSet<>(own);
      Snapshot current = metadata.currentSnapshot();
      if (current != null) {
        ids.add(current.snapshotId());
      }
      for (SnapshotRef ref : metadata.refs().values()) {
        ids.add(ref.snapshotId());
      }
      return new ArrayList<>(ids);
    }

    /** {@link org.apache.iceberg.InlineTableMetadata#headJson}, or what made it fail. */
    private static String headJson(TableMetadata metadata, List<Snapshot> held) {
      try {
        return org.apache.iceberg.InlineTableMetadata.headJson(metadata, held);
      } catch (RuntimeException e) {
        return e.toString();
      }
    }

    /**
     * The supplier of every snapshot that a lazy load's metadata holds. It is static so that it
     * holds only what it is given: the version's snapshots, lists, pool and sealed blocks, the
     * table's version in the read, and the client's log, FileIO, settings and InlineSnapshots. It
     * never holds the read's state or these operations, whose last read is a replica: the catalog
     * object's bytes and its state. The metadata is kept on the version's {@link InlineTable},
     * which later states share while the table is unchanged, so whatever the supplier held of the
     * read would be held as long. Through that read's other tables it would hold their loads' reads
     * in turn: 95 replicas held by 8 clients in catalog-bench's e3-sp, an OutOfMemoryError at
     * 7,200 snapshots unpaged (Bug 83).
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    private static java.util.function.Supplier<List<Snapshot>> allSnapshots(
        CatalogLog log, TableIdentifier tableId, FileIO io, InlineSettings inline,
        InlineSnapshots made, int tblId, int readVersion, Chain<Snapshot> snapshots,
        boolean listed, Map<Long, List<String>> lists, Map<String, ManifestFile> pool,
        boolean lazy, Map<Long, SnapshotPages.SealedBlock> sealed,
        org.intentlog.PageStore store, String prefix) {
      return () -> {
        List<Snapshot> every = List.copyOf(snapshots);
        List<Snapshot> inlined;
        if (!listed) {
          checkInlineSnapshots(inline, tableId, lists, every, false);
          inlined = every;
        } else {
          inlined = made.wrap(tblId, lists, pool, every, lazy, true);
        }
        if (sealed.isEmpty()) {
          return historyRead(made, tblId, inlined);
        }
        try {
          return historyRead(
              made, tblId, withSealed(inlined, made.pages(store, tblId, sealed, prefix), sealed));
        } catch (SnapshotPages.MissingPage e) {
          RuntimeException failure = missing(log, tableId, readVersion, e);
          if (failure instanceof PageCollectedException) {
            return asNow(log, io, inline, made, inlined, sealed, tblId,
                (PageCollectedException) failure);
          }
          throw failure;
        }
      };
    }

    /** {@code history}, every snapshot a load of table {@code tblId} made, weighed. */
    private static List<Snapshot> historyRead(
        InlineSnapshots made, int tblId, List<Snapshot> history) {
      if (made != null) {
        made.historyRead(tblId, history.size());
      }
      return history;
    }

    /**
     * The snapshots of a version whose pages were collected since its load (SNAPSHOT_PAGING.md,
     * "Page GC"): {@code inlined}, and those of its sealed blocks' live snapshots that the table
     * still has, from a load of the table as it is now (a snapshot never changes, wherever the
     * table keeps it: inline, in a page, in a metadata file). Those expired since are gone, as they
     * are from a REST catalog's lazy load, whose supplier loads the table as it is when asked
     * (TableMetadata keeps what the supplier gives of the snapshots it inherited). If the table is
     * gone, it does not exist, as it does not for that supplier (Bug 93).
     */
    private static List<Snapshot> asNow(
        CatalogLog log, FileIO io, InlineSettings inline, InlineSnapshots inlineSnapshots,
        List<Snapshot> inlined, Map<Long, SnapshotPages.SealedBlock> sealed, int tblId,
        PageCollectedException collected) {
      Replica<CatalogState> now = log.read();
      TableIdentifier named = null;
      for (TableIdentifier ident : now.state().tables()) {
        if (Integer.valueOf(tblId).equals(now.state().tableId(ident))) {
          named = ident;
          break;
        }
      }
      if (named == null) {
        throw collected.asNoSuchTable();
      }
      Map<Long, Snapshot> current = new HashMap<>();
      // it only reads: it commits nothing, so has nothing to clean up
      FileIOTableOperations ops = new FileIOTableOperations(
          named, log, io, inline, inlineSnapshots, now, null);
      for (Snapshot snapshot : ops.current().snapshots()) {
        current.put(snapshot.snapshotId(), snapshot);
      }
      List<Snapshot> every = new ArrayList<>(inlined);
      for (SnapshotPages.SealedBlock block : sealed.values()) {
        for (long id : block.liveIds) {
          Snapshot snapshot = current.get(id);
          if (snapshot != null) {
            every.add(snapshot);
          }
        }
      }
      every.sort(Comparator.comparingLong(Snapshot::sequenceNumber));
      return every;
    }

    /**
     * {@code inlined} and the live snapshots of the sealed blocks' {@code pages}, in the table's
     * order: by sequence number (a format 2 table's snapshots are in the order of theirs).
     */
    private static List<Snapshot> withSealed(
        List<Snapshot> inlined, List<SnapshotPages.Page> pages,
        Map<Long, SnapshotPages.SealedBlock> sealed) {
      List<Snapshot> every = new ArrayList<>(inlined);
      for (SnapshotPages.Page page : pages) {
        SnapshotPages.SealedBlock block = sealed.get(page.block);
        for (Snapshot snapshot : page.loaded()) {
          if (block.isLive(snapshot.snapshotId())) {
            every.add(snapshot);
          }
        }
      }
      every.sort(java.util.Comparator.comparingLong(Snapshot::sequenceNumber));
      return every;
    }

    /**
     * Replaces snapshots with InlineSnapshot when the catalog has inline manifest list data.
     * Snapshots without inline ML data keep their original manifestListLocation (Avro pointer).
     */
    private TableMetadata wrapInlineManifests(TableMetadata parsed, CatalogState proto) {
      Integer tblId = proto.tableId(tableId);
      if (tblId == null) {
        return parsed;
      }

      boolean hasAny =
          checkInlineSnapshots(proto.snapshotManifests(tblId), parsed.snapshots(), false);
      if (!hasAny) {
        return parsed;
      }

      List<Snapshot> snapshots =
          inlineSnapshots.wrap(proto, tblId, parsed.snapshots(), inline.lazyLoads);

      // The same metadata, at the same location (BaseCatalogTransaction.validateSerializableIsolation
      // compares it), with these snapshots in place of the others
      return TableFields.of(parsed).withSnapshots(snapshots).toMetadata(parsed.metadataFileLocation());
    }
  }

  /**
   * A lazy load's supplier of a table's snapshots: makes them once, when first asked for, and
   * drops what it made them from. A copy serialized with the metadata (Java serialization) holds
   * the snapshots, made then.
   */
  static final class LazySnapshots implements org.apache.iceberg.ShippableSnapshots {
    private transient java.util.function.Supplier<List<Snapshot>> make;
    // The form a copy of the table ships to a worker, made when asked; null: none (it ships all)
    private transient java.util.function.Supplier<
            org.apache.iceberg.util.SerializableSupplier<List<Snapshot>>> shipped;
    private List<Snapshot> made;

    LazySnapshots(java.util.function.Supplier<List<Snapshot>> make) {
      this(make, null);
    }

    LazySnapshots(
        java.util.function.Supplier<List<Snapshot>> make,
        java.util.function.Supplier<org.apache.iceberg.util.SerializableSupplier<List<Snapshot>>>
            shipped) {
      this.make = make;
      this.shipped = shipped;
    }

    @Override
    public synchronized org.apache.iceberg.util.SerializableSupplier<List<Snapshot>> shippable() {
      return made == null && shipped != null ? shipped.get() : null;
    }

    @Override
    public synchronized List<Snapshot> get() {
      if (made == null) {
        made = List.copyOf(make.get());
        make = null;
        shipped = null;
      }
      return made;
    }

    private void writeObject(java.io.ObjectOutputStream out) throws java.io.IOException {
      get();
      out.defaultWriteObject();
    }
  }

  /**
   * The {@link InlineSnapshot}s a catalog's loads of inline tables made, which later loads reuse.
   * A load makes every snapshot with an inline list an InlineSnapshot holding it, of
   * GenericManifestFile copies (made when the snapshot's manifests are first asked for, in a lazy
   * load: {@code fileio.catalog.load.lazy}): Iceberg compares manifests by equality, which for
   * GenericManifestFile is by path. Expiry's ReachableFileCleanup finds the manifests that retained
   * snapshots still use that way; the catalog's own entries, equal only to themselves, were never
   * found in use, and their files were deleted. One copy per pool entry, which every list naming
   * it shares, until copies of earlier pools' entries pass a bound and are dropped (the snapshots
   * made keep theirs).
   *
   * <p>A committed snapshot's list never changes, and a state shares the lists that did not change
   * with the state before it (the same objects), so a load reuses the InlineSnapshot it made for a
   * snapshot whose list is still the same object: a pooled path's entry never changes, and a path
   * added again keeps the pool's object (CatalogState.Builder#addManifestToPool), so while a list
   * names a path the path resolves to the entry it did. It makes only the snapshots that are new
   * since the last load, where it used to make every retained snapshot's list on each load (most of
   * a writer's CPU under fast appends).
   */
  static final class InlineSnapshots {
    /** The estimate of a decoded table's head: its schemas, specs, refs and properties. */
    static final long TABLE_BYTES = 4096;
    /**
     * The estimate of a decoded snapshot (its summary the most of it), as a catalog holds it after a
     * history read: its page's and its load's copies, its list (RetainedSizes, docs/CLIENT_MEMORY.md:
     * 20 tables of 1,000 merge appends, paging block 64 and window 128).
     */
    static final long SNAPSHOT_BYTES = 1856;
    /** The estimate of an entry of a decoded manifest list. */
    static final long LIST_ENTRY_BYTES = 8;

    private final Map<Integer, TableSnapshots> tables =
        new java.util.concurrent.ConcurrentHashMap<>();
    // The newest state it forgot the tables gone from (forgetGone), not to look again
    private volatile java.lang.ref.WeakReference<CatalogState> swept =
        new java.lang.ref.WeakReference<>(null);
    // Which tables' decoded forms it keeps (docs/CLIENT_MEMORY.md, rule 2)
    private final DecodedResidency residency;
    // The newest state its catalog has read, whose inline tables an eviction drops forms of
    private final java.util.function.Supplier<CatalogState> newest;

    /** With no bound and no catalog: it keeps what it makes (tests). */
    InlineSnapshots() {
      this(-1, () -> null);
    }

    /**
     * Keeping the decoded forms of its catalog's tables within {@code budget} estimated bytes
     * (negative: no bound); {@code newest} the newest state its catalog has read, or null.
     */
    InlineSnapshots(long budget, java.util.function.Supplier<CatalogState> newest) {
      this.residency = new DecodedResidency(budget);
      this.newest = newest;
    }

    /** Which tables' decoded forms it keeps. */
    DecodedResidency residency() {
      return residency;
    }

    // Which page holds the content of each manifest the pages of a table read so far hold
    // (INLINE_MANIFESTS.md MD6), by table: every FileIO of the table serves it from the page, as a
    // load of a version shares the snapshots an earlier load of it made from the pages, and ships
    // where the pages are with a copy for a worker, whose loaded snapshots hold copies of the
    // entries without it. It holds no content: that is in the pages kept above, or read again
    private final Map<Integer, PagedManifests> paged =
        new java.util.concurrent.ConcurrentHashMap<>();

    // The manifests the last commit of its catalog to each table dropped from the table's pool,
    // by table, until their deletes (ownDrops)
    private final Map<Integer, java.util.Set<String>> ownDrops =
        new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Where the content of table {@code tblId}'s sealed manifests is, as far as its pages read so
     * far say, those in {@code store}.
     */
    PagedManifests pagedManifests(int tblId, org.intentlog.PageStore store) {
      return paged.computeIfAbsent(
          tblId, id -> new PagedManifests(id, (name, at) -> page(store, id, name, at)));
    }

    /** Where the content of table {@code tblId}'s sealed manifests is, if it has kept any. */
    PagedManifests pagedManifestsIfAny(int tblId) {
      return paged.get(tblId);
    }

    /**
     * Notes the manifests a commit of its catalog dropped from table {@code tblId}'s pool, in place
     * of what the table's commit before dropped: the commit's cleanup reads them after it, through
     * FileIOs of the table that loaded a version before it (a catalog transaction's tables), so
     * none of its FileIOs stops serving them ({@link #gone}) until a delete of the manifest.
     */
    void ownDrops(int tblId, java.util.Collection<String> paths) {
      if (paths.isEmpty()) {
        ownDrops.remove(tblId);
      } else {
        java.util.Set<String> dropped = java.util.concurrent.ConcurrentHashMap.newKeySet();
        dropped.addAll(paths);
        ownDrops.put(tblId, dropped);
      }
    }

    /** A FileIO of table {@code tblId} deleted the manifest at {@code path}: its cleanup ran. */
    void deleted(int tblId, String path) {
      java.util.Set<String> dropped = ownDrops.get(tblId);
      if (dropped != null) {
        dropped.remove(path);
      }
    }

    /**
     * Whether {@code state}, the newest its catalog has read, holds a later version of table
     * {@code tblId} than {@code loaded} that no longer reaches the manifest at {@code path}, added
     * at sequence number {@code sequenceNumber}, in its pool or in a page of a sealed block with a
     * live snapshot at or after that number, and no commit of this catalog dropped it for its
     * cleanup to read ({@link #ownDrops}). An expiry removed every snapshot that named it, whose
     * writer's cleanup may have deleted the data files it names (INLINE_MANIFESTS.md MD1). A table
     * moved to a metadata file since reaches none: the store answers, which holds the file of each
     * manifest a retained snapshot named as it moved (MD7), and none of one an expiry removed
     * before. False if the state holds no table of {@code tblId} (dropped), or a page cannot be
     * read.
     */
    boolean gone(
        CatalogState state, org.intentlog.PageStore store, int tblId, int loaded, String path,
        long sequenceNumber) {
      if (state.tableVersion(tblId) <= loaded || state.manifestPool(tblId).containsKey(path)) {
        return false;
      }
      java.util.Set<String> dropped = ownDrops.get(tblId);
      if (dropped != null && dropped.contains(path)) {
        return false;
      }
      if (!state.isInlineTable(tblId)) {
        return true;
      }
      java.util.SortedMap<Long, SnapshotPages.SealedBlock> sealed = state.sealedBlocks(tblId);
      if (!sealed.isEmpty()) {
        // a snapshot that names it has a sequence number at least the one that added it
        int block = state.snapshotBlock();
        long first = block > 0 && sequenceNumber > 0
            ? SnapshotPages.blockOf(sequenceNumber, block) : Long.MIN_VALUE;
        String prefix = state.allManifestPrefixes().getOrDefault(tblId, "");
        for (SnapshotPages.SealedBlock live : sealed.tailMap(first).values()) {
          if (live.liveIds.length == 0) {
            continue;
          }
          try {
            String name = live.pageName(tblId);
            if (page(store, tblId, name, pageAt(store, tblId, live, prefix)).manifest(path)
                != null) {
              return false;
            }
          } catch (RuntimeException e) {
            return false;
          }
        }
      }
      return true;
    }

    /**
     * Has what the catalog keeps of where table {@code tblId}'s sealed manifests are follow the
     * table's {@code version}, whose {@code sealed} blocks' pages are in {@code store}.
     */
    void pagesOf(
        int tblId, int version, Map<Long, SnapshotPages.SealedBlock> sealed, String prefix,
        org.intentlog.PageStore store) {
      PagedManifests index = paged.get(tblId);
      if (index == null || !index.before(version)) {
        return;
      }
      Map<String, SnapshotPages.SealedBlock> live = new HashMap<>();
      for (SnapshotPages.SealedBlock block : sealed.values()) {
        live.put(block.pageName(tblId), block);
      }
      index.retain(version, live, block -> pageAt(store, tblId, block, prefix));
    }

    /**
     * Forgets what it keeps of each table that {@code state}, the newest state its catalog has
     * read, holds no inline table of: dropped (by any writer), or moved to a metadata file (Bug
     * 159); and where the pages of a table with no sealed block in {@code state} are (every block
     * expired). Not what a commit removed (PagedManifests#retire), which that commit's cleanup
     * reads. Once a state: a load of the same state finds nothing new to forget.
     */
    void forgetGone(CatalogState state) {
      if (swept.get() == state) {
        return;
      }
      swept = new java.lang.ref.WeakReference<>(state);
      for (Integer tblId : tables.keySet()) {
        if (!state.isInlineTable(tblId)) {
          tables.remove(tblId);
          residency.forget(tblId);
          forgetPages(tblId);
        }
      }
      for (Integer tblId : paged.keySet()) {
        if (state.sealedBlocks(tblId).isEmpty()) {
          forgetPages(tblId);
        }
      }
    }

    /**
     * Forgets what it keeps of table {@code tblId}, which its catalog dropped: the snapshots it
     * made, the pages it read and where they are.
     */
    void forget(int tblId) {
      tables.remove(tblId);
      residency.forget(tblId);
      paged.remove(tblId);
      ownDrops.remove(tblId);
    }

    // The pages of table tblId it read, and where they are unless a commit's cleanup needs it
    private void forgetPages(int tblId) {
      PagedManifests index = paged.get(tblId);
      if (index != null && !index.retiring()) {
        paged.remove(tblId, index);
      }
      TableSnapshots held = tables.get(tblId);
      if (held != null) {
        synchronized (held) {
          held.pages.clear();
        }
      }
    }

    /**
     * The content of the manifests that the snapshots {@code changes} remove name (an expiry's),
     * those of them that table {@code tblId}'s sealed blocks hold in {@code state}, by path, read
     * from their pages in {@code store}: what a commit keeps before it is sent, since its cleanup
     * reads them after the compaction that may follow it deleted the pages, which the catalog may
     * no longer keep. Best effort: a page it cannot read (collected since the read) leaves its
     * manifests unread, as files deleted since would be.
     */
    Map<String, InlineMetadataFileIO.Held> removedContent(
        org.intentlog.PageStore store, CatalogState state, int tblId,
        List<org.apache.iceberg.MetadataUpdate> changes) {
      Map<Long, SnapshotPages.SealedBlock> sealed = state.sealedBlocks(tblId);
      if (store == null || sealed.isEmpty()) {
        return Map.of();
      }
      java.util.Set<Long> removed = new java.util.HashSet<>();
      for (org.apache.iceberg.MetadataUpdate change : changes) {
        if (change instanceof org.apache.iceberg.MetadataUpdate.RemoveSnapshots) {
          removed.addAll(
              ((org.apache.iceberg.MetadataUpdate.RemoveSnapshots) change).snapshotIds());
        }
      }
      if (removed.isEmpty()) {
        return Map.of();
      }
      try {
        return sealedContent(store, tblId, sealed,
            state.allManifestPrefixes().getOrDefault(tblId, ""), removed);
      } catch (RuntimeException e) {
        LOG.warn("Cannot read the pages of the snapshots a commit to table {} removes", tblId, e);
        return Map.of();
      }
    }

    /** Where the page of {@code block}, a sealed block of table {@code tblId}, is. */
    static PagedManifests.PageAt pageAt(
        org.intentlog.PageStore store, int tblId, SnapshotPages.SealedBlock block,
        String prefix) {
      if (block.pending != null) {
        return new PagedManifests.PageAt(block.block, prefix, null, block.pending.bytes(), true);
      }
      String name = block.pageName(tblId);
      String location = store != null ? store.location(name) : null;
      // a store whose pages are not files (a shared log in memory): a copy reads its bytes
      byte[] bytes = location == null && store != null ? store.get(name).orElse(null) : null;
      return new PagedManifests.PageAt(block.block, prefix, location, bytes, false);
    }

    /**
     * The page {@code name} of table {@code tblId}, at {@code at}: kept, or read and kept with the
     * table's, which is weighed again (docs/CLIENT_MEMORY.md).
     */
    private SnapshotPages.Page page(
        org.intentlog.PageStore store, int tblId, String name, PagedManifests.PageAt at) {
      TableSnapshots held = tables.computeIfAbsent(tblId, id -> new TableSnapshots());
      SnapshotPages.Page page;
      synchronized (held) {
        page = held.pages.get(name);
      }
      if (page == null) {
        byte[] bytes = at.bytes();
        if (bytes == null) {
          if (store == null) {
            throw new SnapshotPages.MissingPage(name, tblId);
          }
          bytes = store.get(name).orElseThrow(() -> new SnapshotPages.MissingPage(name, tblId));
        }
        page = SnapshotPages.decode(name, tblId, at.block(), bytes, at.prefix());
        long weight;
        synchronized (held) {
          held.pages.put(name, page);
          weight = held.weight();
        }
        evict(residency.touch(tblId, weight));
      }
      return page;
    }

    /**
     * The content of the manifests of the snapshots {@code removed} names (null: every one) that
     * {@code sealed}, blocks of table {@code tblId} in {@code store}, hold, by path: what a commit
     * that removes them (an expiry, a drop with purge) keeps for its cleanup, which reads them
     * after the compaction that may follow the commit deleted their pages.
     */
    Map<String, InlineMetadataFileIO.Held> sealedContent(
        org.intentlog.PageStore store, int tblId, Map<Long, SnapshotPages.SealedBlock> sealed,
        String prefix, java.util.Set<Long> removed) {
      Map<String, InlineMetadataFileIO.Held> content = new HashMap<>();
      for (SnapshotPages.SealedBlock block : sealed.values()) {
        boolean holds = removed == null;
        for (long id : block.liveIds) {
          if (holds || removed.contains(id)) {
            holds = true;
            break;
          }
        }
        if (!holds) {
          continue;
        }
        SnapshotPages.Page page =
            page(store, tblId, block.pageName(tblId), pageAt(null, tblId, block, prefix));
        page.lists.forEach((id, list) -> {
          if (removed == null || removed.contains(id)) {
            for (ManifestFile manifest : list) {
              InlineMetadataFileIO.Held held = InlineMetadataFileIO.Held.of(manifest);
              if (held != null) {
                content.putIfAbsent(manifest.path(), held);
              }
            }
          }
        });
      }
      return content;
    }

    /** The bytes of the content the pages it keeps of every table hold (tests). */
    long pagedContentBytes() {
      long bytes = 0;
      for (TableSnapshots held : tables.values()) {
        synchronized (held) {
          for (SnapshotPages.Page page : held.pages.values()) {
            bytes += page.contentBytes();
          }
        }
      }
      return bytes;
    }

    /** How many manifests' content it keeps for the pages of every table (tests). */
    int pagedContentHeld() {
      int content = 0;
      for (TableSnapshots held : tables.values()) {
        synchronized (held) {
          for (SnapshotPages.Page page : held.pages.values()) {
            content += page.withContent();
          }
        }
      }
      return content;
    }

    /**
     * Whether it keeps anything of table {@code tblId}: snapshots it made, pages it read (tests).
     */
    boolean holdsAnythingOf(int tblId) {
      return tables.containsKey(tblId);
    }

    /**
     * Table {@code tblId} was loaded at {@code table} by its catalog's operations: by a new handle
     * ({@code use}: the handle's first load) or a handle's refresh or commit. It is weighed and
     * held, and the tables over the budget are evicted.
     */
    void loaded(int tblId, InlineTable table, boolean use) {
      TableSnapshots held = tables.computeIfAbsent(tblId, id -> new TableSnapshots());
      long weight;
      synchronized (held) {
        InlineTable last = held.table.get();
        if (last != table) {
          // the history read was of another version, whose loaded metadata this one does not hold
          held.history = 0;
          held.table = new java.lang.ref.WeakReference<>(table);
        }
        weight = held.weight();
      }
      evict(use ? residency.use(tblId, weight) : residency.touch(tblId, weight));
    }

    /**
     * A load of table {@code tblId} made its history: {@code snapshots} snapshots, sealed ones
     * included. It is weighed again and held, and the tables over the budget are evicted.
     */
    void historyRead(int tblId, int snapshots) {
      TableSnapshots held = tables.computeIfAbsent(tblId, id -> new TableSnapshots());
      long weight;
      synchronized (held) {
        held.history = snapshots;
        weight = held.weight();
      }
      evict(residency.touch(tblId, weight));
    }

    /**
     * Drops what it keeps of each of {@code given}, tables its residency gave up: the snapshots it
     * made and the pages it read, and the forms of the table's last loaded version and of its
     * version in the newest state that are made again when asked for ({@link
     * InlineTable#dropDerived}).
     */
    private void evict(List<Integer> given) {
      if (given.isEmpty()) {
        return;
      }
      CatalogState state = newest.get();
      for (int tblId : given) {
        TableSnapshots held = tables.remove(tblId);
        if (held != null) {
          InlineTable last = held.table.get();
          if (last != null) {
            last.dropDerived();
          }
        }
        InlineTable current = state != null ? state.inlineTable(tblId) : null;
        if (current != null) {
          current.dropDerived();
        }
      }
    }

    /** How many copies of table {@code tblId}'s pool entries it keeps (tests). */
    int copiesHeld(int tblId) {
      TableSnapshots held = tables.get(tblId);
      if (held == null) {
        return 0;
      }
      synchronized (held) {
        return held.copies.size();
      }
    }

    /** Whether it keeps anything of table {@code tblId}'s pages (tests). */
    boolean holdsPagesOf(int tblId) {
      PagedManifests index = paged.get(tblId);
      if (index != null && !index.isEmpty()) {
        return true;
      }
      TableSnapshots held = tables.get(tblId);
      if (held == null) {
        return false;
      }
      synchronized (held) {
        return !held.pages.isEmpty();
      }
    }

    /** The pages of {@code sealed}, blocks of table {@code tblId}, read once each. */
    List<SnapshotPages.Page> pages(
        org.intentlog.PageStore store, int tblId, Map<Long, SnapshotPages.SealedBlock> sealed,
        String prefix) {
      TableSnapshots held = tables.computeIfAbsent(tblId, id -> new TableSnapshots());
      List<SnapshotPages.Page> read = new ArrayList<>(sealed.size());
      PagedManifests index = pagedManifests(tblId, store);
      for (SnapshotPages.SealedBlock block : sealed.values()) {
        String name = block.pageName(tblId);
        SnapshotPages.Page page;
        synchronized (held) {
          page = held.pages.get(name);
        }
        if (page == null) {
          page = SnapshotPages.read(store, tblId, block, prefix);
          synchronized (held) {
            held.pages.put(name, page);
          }
        }
        if (!index.has(name)) {
          index.add(name, page, pageAt(store, tblId, block, prefix));
        }
        read.add(page);
      }
      return read;
    }

    /**
     * What loads of one table made: its snapshots, the pages its history reads read, and how many
     * snapshots its last history read made; and the version it was last loaded at. Guarded by
     * itself.
     */
    private static final class TableSnapshots {
      // Each snapshot made of the lists below, by id: its list there is the one it was made of
      private final Map<Long, Made> made = new java.util.HashMap<>();
      // The entries of made's lists, all told
      private long madeEntries = 0;
      // pool entry (by identity) -> its copy
      private final Map<ManifestFile, ManifestFile> copies = new java.util.IdentityHashMap<>();
      // the lists of the state the last load was of (by identity), which made's entries hold, and
      // that state's pool, which a list made's entries have not made yet is made of
      private Map<Long, List<String>> lists;
      private Map<String, ManifestFile> pool;
      // Pages read, by name: a page never changes
      private final Map<String, SnapshotPages.Page> pages = new java.util.HashMap<>();
      // The snapshots the last history read of the version below made, sealed ones included
      private int history = 0;
      private java.lang.ref.WeakReference<InlineTable> table =
          new java.lang.ref.WeakReference<>(null);

      /** The bytes it holds decoded, estimated (docs/CLIENT_MEMORY.md, "Weights"). */
      long weight() {
        long snapshots = made.size();
        long entries = madeEntries;
        long content = 0;
        for (SnapshotPages.Page page : pages.values()) {
          snapshots += page.snapshots.size();
          entries += page.listEntries();
          content += page.contentBytes();
        }
        return TABLE_BYTES + SNAPSHOT_BYTES * Math.max(history, snapshots)
            + LIST_ENTRY_BYTES * entries + content;
      }

      /**
       * The list {@code made} was made lazily with, of its pool's entries: the pool of the lists it
       * is among, or the one it held as it left them ({@link #drop}); then it holds none.
       */
      synchronized List<ManifestFile> manifests(Made made) {
        List<ManifestFile> manifests = manifests(made.paths, made.pool != null ? made.pool : pool);
        made.pool = null;
        made.pending = false;
        return manifests;
      }

      /** Keeps {@code making}, made of the lists below, for snapshot {@code id}. */
      void keep(long id, Made making) {
        Made replaced = made.put(id, making);
        if (replaced != null) {
          left(replaced);
        }
        madeEntries += making.paths.size();
      }

      /** Drops what it made for snapshot {@code id}, if anything. */
      void drop(long id) {
        Made dropped = made.remove(id);
        if (dropped != null) {
          left(dropped);
        }
      }

      /**
       * {@code dropped} leaves the snapshots made of the lists below: one whose list is not made
       * yet takes their pool along, which resolves its list (the pool a later load moves to may
       * lack it), and holds it only while something holds the snapshot (Bug 84).
       */
      private void left(Made dropped) {
        madeEntries -= dropped.paths.size();
        if (dropped.pending) {
          dropped.pool = pool;
        }
      }

      /**
       * Moves onto {@code next}, the lists of another state, and its {@code nextPool}: drops each
       * snapshot made whose list there is not the one it was made of (expired, sealed, or another
       * state's decode), as no load of those lists can reuse it, and keeps the rest, whose lists
       * {@code nextPool} resolves to the same entries (a pooled path's entry never changes). Where
       * both are persistent maps, as the lists of a state and of one that a fold made of it are,
       * only the lists that differ between them are looked at ({@link PersistentMap#diff}), so a
       * load after a commit costs what the commit changed, not the table's history.
       */
      void follow(Map<Long, List<String>> next, Map<String, ManifestFile> nextPool) {
        Map<Long, List<String>> last = lists;
        if (last instanceof PersistentMap && next instanceof PersistentMap) {
          PersistentMap.diff(
              (PersistentMap<Long, List<String>>) last,
              (PersistentMap<Long, List<String>>) next,
              (id, before, after) -> {
                Made each = made.get(id);
                if (each != null && each.paths != after) {
                  drop(id);
                }
              });
        } else if (!made.isEmpty()) {
          List<Long> gone = new ArrayList<>();
          made.forEach((id, each) -> {
            if (next.get(id) != each.paths) {
              gone.add(id);
            }
          });
          gone.forEach(this::drop);
        }
        lists = next;
        pool = nextPool;
      }

      /** The list of {@code paths}, as copies of {@code pool}'s entries, one copy per entry. */
      synchronized List<ManifestFile> manifests(
          List<String> paths, Map<String, ManifestFile> pool) {
        List<ManifestFile> manifests = new java.util.ArrayList<>(paths.size());
        for (String path : paths) {
          ManifestFile entry = pool.get(path);
          if (entry != null) {
            manifests.add(copies.computeIfAbsent(
                entry, m -> org.apache.iceberg.GenericManifestFile.copyOf(m).build()));
          }
        }
        return manifests;
      }
    }

    /**
     * An InlineSnapshot, the list of manifest paths it was made from, and whether that list is
     * still to make (made lazily): of its TableSnapshots' pool while it is among the snapshots
     * made of its lists, else of the pool it took along as it left them (Bug 84). Guarded by its
     * TableSnapshots.
     */
    private static final class Made {
      private final List<String> paths;
      private InlineSnapshot snapshot;
      private boolean pending;
      private Map<String, ManifestFile> pool;

      Made(List<String> paths, boolean pending) {
        this.paths = paths;
        this.pending = pending;
      }
    }

    /**
     * {@code parsed}, a load of inline table {@code tblId} in {@code state}, with each snapshot that
     * has an inline list as an InlineSnapshot holding it: made on first use if {@code lazy}.
     */
    List<Snapshot> wrap(CatalogState state, int tblId, List<Snapshot> parsed, boolean lazy) {
      return wrap(
          tblId, state.snapshotManifests(tblId), state.manifestPool(tblId), parsed, lazy, true);
    }

    /**
     * {@code parsed}, snapshots of inline table {@code tblId} whose lists and pool are these, each
     * that has a list as an InlineSnapshot holding it. {@code all}: these are all of the table's
     * snapshots, so the InlineSnapshots made for others are dropped; else (a lazy load's refs'
     * targets) they are kept.
     */
    List<Snapshot> wrap(
        int tblId,
        Map<Long, List<String>> lists,
        Map<String, ManifestFile> pool,
        List<Snapshot> parsed,
        boolean lazy,
        boolean all) {
      TableSnapshots table = tables.computeIfAbsent(tblId, id -> new TableSnapshots());
      synchronized (table) {
        if (table.copies.size() > 2 * pool.size() + 64) {
          // Copies of entries of pools before this one (a decode makes every entry anew) pile up:
          // drop them, not the snapshots made, which hold their own copies and are still their
          // lists' (follow drops those that are not). A wrap of the lists the last one wrapped
          // holds what that one made: a commit's adoption and the load of the same version
          // (Bug 192 (cache bound dropped adoption))
          table.copies.clear();
        }
        if (table.lists != lists) {
          // What loads made from lists this state does not hold is never reused: drop those (a
          // lazy load wraps only its refs' targets, so nothing else drops them); the rest are this
          // state's too, and their lists are made of its pool, which resolves them alike
          table.follow(lists, pool);
        }
        List<Snapshot> snapshots = new java.util.ArrayList<>(parsed.size());
        java.util.Set<Long> loaded = new java.util.HashSet<>();
        for (Snapshot s : parsed) {
          List<String> paths = lists.get(s.snapshotId());
          if (paths == null) {
            snapshots.add(s);
            continue;
          }
          loaded.add(s.snapshotId());
          Made made = table.made.get(s.snapshotId());
          if (made == null || made.paths != paths || !sameSnapshot(made.snapshot, s)) {
            Made making = new Made(paths, lazy);
            making.snapshot = lazy
                ? new InlineSnapshot(
                    s.sequenceNumber(), s.snapshotId(), s.parentId(),
                    s.timestampMillis(), s.operation(), s.summary(),
                    s.schemaId(), s.firstRowId(), s.addedRows(), s.keyId(),
                    () -> table.manifests(making))
                : new InlineSnapshot(
                    s.sequenceNumber(), s.snapshotId(), s.parentId(),
                    s.timestampMillis(), s.operation(), s.summary(),
                    s.schemaId(), s.firstRowId(), s.addedRows(), s.keyId(),
                    table.manifests(paths, pool));
            made = making;
            table.keep(s.snapshotId(), made);
          }
          snapshots.add(made.snapshot);
        }
        if (all) {
          List<Long> unloaded = new ArrayList<>();
          for (Long id : table.made.keySet()) {
            if (!loaded.contains(id)) {
              unloaded.add(id);
            }
          }
          unloaded.forEach(table::drop);
        }
        return snapshots;
      }
    }

    /** Whether an InlineSnapshot made before holds what {@code parsed} would make it with. */
    private static boolean sameSnapshot(InlineSnapshot made, Snapshot parsed) {
      return made.sequenceNumber() == parsed.sequenceNumber()
          && made.timestampMillis() == parsed.timestampMillis()
          && java.util.Objects.equals(made.parentId(), parsed.parentId())
          && java.util.Objects.equals(made.schemaId(), parsed.schemaId())
          && java.util.Objects.equals(made.firstRowId(), parsed.firstRowId())
          && java.util.Objects.equals(made.addedRows(), parsed.addedRows())
          && java.util.Objects.equals(made.keyId(), parsed.keyId())
          && java.util.Objects.equals(made.operation(), parsed.operation())
          && (made.summary() == parsed.summary() || made.summary().equals(parsed.summary()));
    }
  }

  /**
   * Table operations of a catalog that inlines manifest lists (fileio.catalog.inline.manifests).
   * As a {@link ManifestListSink}, they make {@link org.apache.iceberg.SnapshotProducer} write no
   * manifest list file but return an {@link InlineSnapshot} that holds the list, from which the
   * commit takes it ({@link FileIOTableOperations#manifestUpdates}). The delta the producer
   * offers is not kept: a commit would have to find it through the handle that received it, and
   * a catalog transaction's commit has only the snapshots.
   */
  static class InlineManifestTableOperations extends FileIOTableOperations
      implements ManifestListSink {

    InlineManifestTableOperations(
        TableIdentifier tableId,
        CatalogLog log,
        FileIO io,
        InlineSettings inline,
        InlineSnapshots inlineSnapshots,
        Replica<CatalogState> read,
        CommitCleanup cleanup) {
      super(tableId, log, io, inline, inlineSnapshots, read, cleanup);
    }

    @Override
    public void stageManifestListDelta(
        long sequenceNumber, long snapshotId, Long parentSnapshotId,
        Long nextRowId, ManifestListDelta delta, Long nextRowIdAfter) {}
  }

  /**
   * Rewrites any {@link InlineSnapshot} (i.e. snapshots whose
   * {@link Snapshot#manifestListLocation()} is {@code null}) to a
   * {@link org.apache.iceberg.BaseSnapshot} carrying the
   * {@code inline://<snapshotId>} sentinel, then returns a rebuilt
   * {@link TableMetadata}. Called immediately before
   * {@code InlineMetadataCodec.encode} on the full-mode commit paths
   * ({@code stageCreate} and {@code stageUpdate}) so the on-disk bytes are
   * codec-agnostic.
   *
   * <p>Without this rewrite the gzip codec's {@code SnapshotParser.toJson}
   * falls into the v1-embedded-manifests branch (no {@code manifest-list}
   * field, an explicit {@code "manifests": [...]} array), and any reader
   * that decodes those bytes without the catalog's {@code wrapInlineManifests}
   * rewrap reconstructs {@code GenericManifestFile(specId=0, ...)} — multi-spec
   * tables silently lose {@code partitionSpecId}. The structural codec
   * already writes the sentinel via {@code planPaths}; this aligns the gzip
   * encoding with the structural codec and matches the create-path rewrite
   * ({@code stageCreate}).
   */
  private static TableMetadata rewriteInlineSnapshotsForFullEncode(TableMetadata metadata) {
    Map<Long, Snapshot> sentinelReplacements = null;
    for (Snapshot s : metadata.snapshots()) {
      if (s.manifestListLocation() != null) {
        continue;
      }
      if (sentinelReplacements == null) {
        sentinelReplacements = new HashMap<>();
      }
      Map<String, String> summary = s.summary() != null
          ? new HashMap<>(s.summary())
          : new HashMap<>();
      if (s.operation() != null && !summary.containsKey("operation")) {
        summary.put("operation", s.operation());
      }
      Snapshot replacement = org.apache.iceberg.InlineDeltaSnapshots.create(
          s.sequenceNumber(), s.snapshotId(), s.parentId(),
          s.timestampMillis(), summary, s.schemaId(),
          "inline://" + s.snapshotId(),
          s.firstRowId(), s.addedRows(), s.keyId());
      sentinelReplacements.put(s.snapshotId(), replacement);
    }
    if (sentinelReplacements == null) {
      return metadata;
    }
    TableMetadata.Builder b = TableMetadata.buildFrom(metadata);
    b.replaceSnapshots(sentinelReplacements);
    b.withMetadataLocation(metadata.metadataFileLocation());
    return b.discardChanges().build();
  }

  // SupportsCatalogTransaction

  /**
   * The content of the sealed manifests a catalog transaction's expiry removes from a table, and
   * the schemas and specs of the version it left, which regenerate it for the expiry's cleanup.
   */
  private record Retiring(
      Map<String, InlineMetadataFileIO.Held> content, InlineMetadataFileIO.Served left) {}

  /**
   * Commits a catalog transaction as one record, staged on a fresh read of the log: its namespace
   * changes, table updates, renames and drops, created tables and reads, which replay applies all
   * of where it lands, or none (docs/CATALOG_TRANSACTIONS.md).
   *
   * <p>Each table the transaction changed must be the table it read (its uuid) on this read. Its
   * updates were staged on the version the transaction first read: those Iceberg would retry
   * (snapshots and the moves of their branches) go as a delta from that version, which the
   * conflict encoding judges where the record lands; any other is checked by its requirements and
   * must find the table at that version, which the record pins (errata D12). A rename or drop
   * applies to the table as this read has it: the transaction's writes that read nothing (drops,
   * renames, namespace drops and property changes, the names it binds) take effect at the commit,
   * bound to this read's versions. Each read must be unchanged from the version the
   * transaction first read to this read ({@link TableRead#unchangedIn}: a scan read's ref and the
   * schema it read with), and the record holds it until it lands: a
   * scan read by the refs it read (a read witness, which the encoding judges by what changed of
   * them and of the schema; under {@code lamport}, any change), a declared read by the table's
   * version (a read pin). A commit with no changes checks its reads on this read and writes
   * nothing. Not retried: a change it conflicts with is a real conflict. A commit that fails,
   * unless it may have landed, has what it wrote ahead of its record deleted ({@link
   * CommitCleanup}): the metadata files of the updates and creates that do not go inline, and the
   * versions of the inline tables it drops keeping their files. A transaction of this catalog
   * ({@link #createTransaction}) stages its commit on the newest read the catalog has instead,
   * unless it has no changes, and again, once, on a newer read where that one may be what fails it
   * (a change refused there, a table there whose metadata file or snapshot page is gone, a record
   * rejected only on its writes that read nothing).
   */
  @Override
  public void commitTransaction(CatalogCommit commit) {
    commitTransactionOn(commit, log.read(), false);
  }

  /**
   * Commits {@code commit} as {@link #commitTransaction(CatalogCommit)} does, staged on {@code
   * current}: a read at least as new as every read the transaction took, its loads' and its names'
   * and those it asked the catalog again before a refusal, so that what they let it stage, the
   * commit stages too. If {@code restages} ({@code current} is the newest read this catalog has,
   * which may be older than the catalog), the commit stages again, once, on a newer read where
   * the newest one's may be what fails it:
   *
   * <ul>
   *   <li>a refusal of a change as it stages there ({@link #refusal}) is not the commit's answer:
   *       it stages again on a fresh read, and refuses only if that refuses too, as the
   *       transaction asked the catalog again before any refusal of its own. Nor is a table there
   *       whose metadata file is gone ({@link ChangedSinceReadException}: one another writer's
   *       commits since deleted), which the commit loads to stage what it changes, a drop too,
   *       or whose page of sealed snapshots the staging reads is (a snapshot it brings back
   *       inline, the parent of one it adds: a page collected since, Bug 191 (collected page
   *       refused txn unsent)): the fresh read has the table as it is now, which its writes that
   *       read nothing bind to, and which its updates and reads must find as the transaction read
   *       it;
   *   <li>a record rejected as a conflict only on conditions of its writes that read nothing
   *       ({@link CatalogMutation#failsOnBlindWritesAlone}: a drop's or a rename's table version,
   *       a namespace's version or removals, or its existence for a property change, a name's
   *       binding) is staged again on the read it was rejected on, and sent under a new id. One
   *       that fails a table update's or a read's condition is a real conflict, as is one
   *       rejected again, or staged on a fresh read already; and one whose rejection that read
   *       explains by its names (a name taken, a table gone: {@link CatalogMutation#explain}),
   *       which a staging there refuses as well, fails as that.
   * </ul>
   *
   * <p>The writes that read nothing bind to the versions of the newer read, as on any read the
   * commit stages on; the table updates, view changes and reads stay bound to the transaction's
   * read, which the newer read must still hold as it does ({@link TableRead#unchangedIn}). The
   * transaction applies at most once: its rejected record never applies, since an action's verify,
   * once false, stays false over every later record (S2, SPEC.md "Action Verification Rules";
   * checked as N1), and so does a copy
   * of it landing late; the record staged again has an id of its own. What the rejected record
   * wrote ahead (the version of an inline table dropped keeping its files, the metadata files of
   * its updates) is deleted once the record staged again has been sent, whatever its outcome,
   * since the rejected record never applies, and the one staged again wrote files of its own.
   */
  private void commitTransactionOn(
      CatalogCommit commit, Replica<CatalogState> current, boolean restages) {
    transactionStagings.clear();
    StagedTransaction staged;
    try {
      staged = stageTransaction(commit, current);
    } catch (RuntimeException e) {
      if (!restages || !(refusal(e) || e instanceof ChangedSinceReadException)) {
        throw e;
      }
      log.restaged(true);
      restages = false; // staged on a fresh read: a conflict there is a real one
      staged = stageTransaction(commit, log.read());
    }
    if (staged == null) {
      return;
    }
    // What the rejected record of a staging the commit staged again wrote ahead
    List<String> superseded = List.of();
    Replica<CatalogState> landed;
    try {
      try {
        landed = staged.mutation.commit(log);
      } catch (RuntimeException e) {
        Replica<CatalogState> lostTo = staged.mutation.rejectedOn();
        if (!restages || !(e instanceof CommitFailedException) || lostTo == null
            || !staged.mutation.failsOnBlindWritesAlone(lostTo.state())) {
          throw e;
        }
        log.restaged(false);
        StagedTransaction again = stageTransaction(commit, lostTo);
        superseded = staged.mutation.abandonedFiles();
        staged = again;
        landed = staged.mutation.commit(log);
      }
    } catch (RuntimeException e) {
      cleanup.delete(staged.mutation.abandonedFiles());
      // the rejected record's, whatever became of the one staged again (before, Bug 200: kept
      // where its outcome was unknown)
      cleanup.delete(superseded);
      throw e;
    }
    cleanup.delete(superseded);
    current = staged.on;
    Map<TableIdentifier, Purged> purged = staged.purged;
    Map<TableIdentifier, ViewMetadata> droppedViews = staged.droppedViews;
    Map<Integer, Retiring> retiring = staged.retiring;

    // The commit landed: the manifests it pooled are no longer its producers', its expiries'
    // cleanups read what they removed, and a purge that cannot read or delete a file logs it
    // (Bug 96)
    forgetLanded(landed.state(), commit);
    keepOwnDrops(current.state(), landed.state(), commit);
    retiring.forEach((tblId, retired) ->
        inlineSnapshots.pagedManifests(tblId, log.pages()).retire(retired.content, retired.left));
    purged.forEach(this::purge);
    for (TableChange change : commit.tableChanges()) {
      if (change.dropped()) {
        forget(current.state(), change.identifier());
      }
    }
    droppedViews.forEach((view, metadata) -> {
      try {
        CatalogUtil.dropViewMetadata(io, metadata);
      } catch (RuntimeException e) {
        // the drop has landed: work after it does not change its outcome (design.md I10)
        LOG.warn("Dropped view {}, but could not delete its metadata file", view, e);
      }
    });
  }

  /**
   * Keeps as landed the manifests this catalog's producers wrote that {@code state}, where a
   * catalog transaction landed, pools for the tables {@code commit} created or changed: their
   * commit landed (INLINE_MANIFESTS.md MD5). One held as not yet written would be taken for a
   * manifest with no file once another writer wrote it to its file (a commit that moved the table
   * to a metadata file, MD7), and a delete of it, a purge's, would leave the file; a landed one's
   * delete deletes its file too. The transaction's expiries' cleanups, which run once it has
   * landed, read them through the FileIOs of the tables it loaded, which serve those tables' pools
   * as they were before it, until a load of the table serves its pool (Bug 162).
   */
  private void forgetLanded(CatalogState state, CatalogCommit commit) {
    InlineManifests.Buffers producers = manifestBuffers();
    if (producers == null) {
      return;
    }
    List<TableIdentifier> tables = new ArrayList<>(commit.createdTables().keySet());
    for (TableChange change : commit.tableChanges()) {
      if (!change.dropped()) {
        tables.add(change.renamedTo() != null ? change.renamedTo() : change.identifier());
      }
    }
    for (TableIdentifier table : tables) {
      if (state.containsTable(table)) {
        int tblId = state.tableId(table);
        producers.landedThrough(tblId, state.manifestPool(tblId)::containsKey);
      }
    }
  }

  /**
   * Notes the manifests the pools of the tables {@code commit} changed held in {@code read}, which
   * a catalog transaction was staged on, and not in {@code state}, where it landed: its expiries'
   * cleanups read them once it has landed, through the FileIOs of the tables it loaded, whose
   * versions are older than {@code state}'s, and so would otherwise no longer serve them
   * (INLINE_MANIFESTS.md MD1).
   */
  private void keepOwnDrops(CatalogState read, CatalogState state, CatalogCommit commit) {
    for (TableChange change : commit.tableChanges()) {
      TableIdentifier table = change.renamedTo() != null ? change.renamedTo() : change.identifier();
      if (change.dropped() || !read.containsTable(change.identifier())
          || !state.containsTable(table)) {
        continue;
      }
      int tblId = state.tableId(table);
      Map<String, ManifestFile> after = state.manifestPool(tblId);
      List<String> dropped = new ArrayList<>();
      for (String path : read.manifestPool(read.tableId(change.identifier())).keySet()) {
        if (!after.containsKey(path)) {
          dropped.add(path);
        }
      }
      inlineSnapshots.ownDrops(tblId, dropped);
    }
  }

  /**
   * A catalog transaction's commit staged on {@code on}: its mutation, and what it does once its
   * record lands.
   */
  private static final class StagedTransaction {
    private final Replica<CatalogState> on;
    private final CatalogMutation mutation;
    // The tables dropped with purge, each with the version it drops and its history (Bug 96)
    private final Map<TableIdentifier, Purged> purged = new HashMap<>();
    // The pointer views dropped, whose metadata files go once the drop lands (VIEWS.md V9)
    private final Map<TableIdentifier, ViewMetadata> droppedViews = new HashMap<>();
    // The content of the sealed manifests its expiries remove, by table id, which their cleanups
    // read once it lands (INLINE_MANIFESTS.md MD1)
    private final Map<Integer, Retiring> retiring = new HashMap<>();

    private StagedTransaction(Replica<CatalogState> on, CatalogMutation mutation) {
      this.on = on;
      this.mutation = mutation;
    }
  }

  /**
   * Stages {@code commit} on {@code current} ({@link #stageTransaction(CatalogCommit,
   * Replica, CatalogMutation, Map, Map, Map)}); null if it has no changes, once its reads are
   * checked. What it wrote ahead before a failure is deleted ({@link CommitCleanup}): nothing was
   * sent.
   */
  private StagedTransaction stageTransaction(CatalogCommit commit, Replica<CatalogState> current) {
    transactionStagings.add(current);
    StagedTransaction staged = new StagedTransaction(current, mutation(current));
    try {
      return stageTransaction(commit, current, staged.mutation, staged.purged,
          staged.droppedViews, staged.retiring) ? staged : null;
    } catch (RuntimeException e) {
      cleanup.delete(staged.mutation.abandonedFiles());
      throw e;
    }
  }

  /**
   * Whether {@code e}, which staging a catalog transaction's commit threw, refuses a change by what
   * the read it staged on holds of the catalog's names (a table, a view or a namespace there or
   * not, a namespace empty or not), which a newer read may hold otherwise: unlike a change of what
   * the transaction read, which a newer read holds too.
   */
  private static boolean refusal(RuntimeException e) {
    return e instanceof org.apache.iceberg.exceptions.AlreadyExistsException
        || e instanceof NoSuchTableException
        || e instanceof NoSuchViewException
        || e instanceof NoSuchNamespaceException
        || e instanceof NamespaceNotEmptyException;
  }

  /**
   * Stages {@code commit} on {@code newCatalog}, a transaction on {@code current}, as {@link
   * #commitTransaction} commits it, writing ahead of its record what goes to files ({@link
   * CatalogMutation#wroteAhead}); adds the tables it drops with purge to {@code purged}, the
   * pointer views it drops to {@code droppedViews}, and the content of the sealed manifests its
   * expiries remove to {@code retiring}, by table id. Returns false, staging nothing, if it has no
   * changes, once its reads are checked.
   */
  private boolean stageTransaction(
      CatalogCommit commit,
      Replica<CatalogState> current,
      CatalogMutation newCatalog,
      Map<TableIdentifier, Purged> purged,
      Map<TableIdentifier, ViewMetadata> droppedViews,
      Map<Integer, Retiring> retiring) {
    boolean witness = LogCatalogProperties.txnReadWitness(catalogProperties);

    for (TableRead read : commit.reads()) {
      TableMetadata now = currentMetadata(read.identifier(), current);
      if (!read.unchangedIn(now)) {
        String reason = readChange(read, now);
        log.readChanged(reason);
        throw new CommitFailedException(
            "Cannot commit transaction: table %s changed since the transaction read it%s (%s)",
            read.identifier(),
            read.isScan() ? " on " + read.ref() : "",
            reason);
      }
    }
    if (!commit.hasChanges()) {
      return false;
    }

    for (NamespaceChange change : commit.namespaceChanges()) {
      switch (change.kind()) {
        case CREATE:
          checkNamespaceLocation(change.namespace());
          newCatalog.createNamespace(change.namespace(), change.properties());
          break;
        case SET_PROPERTIES:
          newCatalog.updateProperties(change.namespace(), change.properties());
          break;
        case REMOVE_PROPERTIES:
          Map<String, String> removals = new HashMap<>();
          change.removals().forEach(key -> removals.put(key, null));
          newCatalog.updateProperties(change.namespace(), removals);
          break;
        case DROP:
          break;
      }
    }

    // The tables dropped keeping their files, which are written once the record is staged
    List<TableIdentifier> keeping = new ArrayList<>();
    List<TableChange> renames = new ArrayList<>();
    for (TableChange change : commit.tableChanges()) {
      TableIdentifier tableId = change.identifier();
      FileIOTableOperations ops = tableOpsAsRead(tableId, current);
      TableMetadata currentMetadata = ops.current();
      if (currentMetadata == null) {
        throw new NoSuchTableException("Table does not exist: %s", tableId);
      }
      if (!java.util.Objects.equals(currentMetadata.uuid(), change.base().uuid())) {
        throw new CommitFailedException(
            "Cannot commit transaction: table %s was replaced since the transaction read it",
            tableId);
      }

      if (change.dropped()) {
        newCatalog.dropTable(tableId);
        if (change.purge()) {
          purged.put(tableId, purgedVersion(tableId, () -> ops));
        } else {
          keeping.add(tableId);
        }
        continue;
      }

      TableCommit updates = change.commit();
      if (updates != null) {
        Integer tblId = current.state().tableId(tableId);
        Map<String, InlineMetadataFileIO.Held> removing = tblId == null ? Map.of()
            : inlineSnapshots.removedContent(log.pages(), current.state(), tblId,
                updates.updates());
        if (!removing.isEmpty()) {
          retiring.put(tblId, new Retiring(removing, InlineMetadataFileIO.Served.context(
              currentMetadata.schemasById(), currentMetadata.specsById())));
        }
      }
      if (updates != null && !stageJudged(ops, newCatalog, current, change.base(), updates)) {
        updates.requirements().forEach(req -> req.validate(currentMetadata));
        // Any other update applies only on the version the transaction first read: checked after
        // the requirements, which say more specifically what changed, and pinned until the
        // commit lands. Applying it to a version changed since, checked only by the
        // requirements, lost what the change did (Bug 70).
        if (!java.util.Objects.equals(
            currentMetadata.metadataFileLocation(), change.base().metadataFileLocation())) {
          throw new CommitFailedException(
              "Cannot commit transaction: table %s changed since the transaction read it", tableId);
        }

        TableMetadata.Builder newMetadataBuilder = TableMetadata.buildFrom(currentMetadata);
        updates.updates().forEach(update -> update.applyTo(newMetadataBuilder));
        TableMetadata newMetadata = newMetadataBuilder.build();
        if (!newMetadata.changes().isEmpty()) {
          checkAddedSnapshots(tableId, currentMetadata, newMetadata, ops.io());
          // The table's new inline-ML snapshots hold their manifest lists. Pinned first, so
          // its properties go versioned (stageOn)
          newCatalog.pin(tableId);
          ops.stageUpdate(newCatalog, currentMetadata, newMetadata);
        }
      }

      if (change.renamedTo() != null) {
        renames.add(change);
      }
    }
    // The views' drops and updates; their renames and creates follow
    List<ViewChange> viewRenames = stageViewChanges(commit, current, newCatalog, droppedViews);

    // Renames, tables' and views', after every drop and update, and each out of a name before any
    // into it, so a rename takes a name the transaction frees, of either kind, in whatever order it
    // staged them (Bug 124 (rename into freed name fails)); one into a name still held (a swap)
    // fails as the catalog's renameTable or renameView would
    List<Map.Entry<TableIdentifier, TableIdentifier>> pending = new ArrayList<>();
    Set<TableIdentifier> viewsRenamed = new HashSet<>();
    renames.forEach(c -> pending.add(Map.entry(c.identifier(), c.renamedTo())));
    viewRenames.forEach(c -> {
      pending.add(Map.entry(c.identifier(), c.renamedTo()));
      viewsRenamed.add(c.identifier());
    });
    while (!pending.isEmpty()) {
      Map.Entry<TableIdentifier, TableIdentifier> next = pending.stream()
          .filter(r -> !newCatalog.nameHeld(r.getValue()))
          .findFirst()
          .orElse(pending.get(0));
      pending.remove(next);
      if (viewsRenamed.contains(next.getKey())) {
        newCatalog.renameView(next.getKey(), next.getValue());
      } else {
        newCatalog.renameTable(next.getKey(), next.getValue());
      }
    }

    // Creates, into names free once its drops and renames apply
    for (Map.Entry<TableIdentifier, TableMetadata> created : commit.createdTables().entrySet()) {
      tableOpsAsRead(created.getKey(), current)
          .stageCreate(created.getValue(), newCatalog::wroteAhead)
          .accept(newCatalog);
    }
    for (Map.Entry<TableIdentifier, ViewMetadata> created : commit.createdViews().entrySet()) {
      ((LogViewOperations) newViewOps(created.getKey()))
          .stageCreate(newCatalog, created.getValue());
    }

    for (NamespaceChange change : commit.namespaceChanges()) {
      if (change.kind() == NamespaceChange.Kind.DROP) {
        newCatalog.dropNamespace(change.namespace());
      }
    }

    for (TableRead read : commit.reads()) {
      if (commit.tableChanges().stream()
              .anyMatch(c -> c.dropped() && c.identifier().equals(read.identifier()))) {
        // a drop holds the table to its version on this read
        continue;
      }
      SnapshotRef then = read.isScan() ? read.metadata().ref(read.ref()) : null;
      if (witness && then != null) {
        newCatalog.readRef(read.identifier(), read.ref());
      } else {
        newCatalog.readTable(read.identifier());
      }
    }

    // Each inline table dropped keeping its files is written last, once the record is staged
    for (TableIdentifier tableId : keeping) {
      keptVersion(tableId, current, newCatalog::wroteAhead);
    }
    return true;
  }

  /**
   * Stages a catalog transaction's changes to the views it had on {@code newCatalog} (VIEWS.md),
   * but their renames, which it returns, to stage with the tables' (a view's create is
   * staged with the tables' creates): each applies only to the view at the version the transaction
   * read, which must be the view {@code current} has (a view's metadata is replaced whole, V6), and
   * the record holds it until it lands; but a change of an inline view's properties alone (and no
   * rename) goes as one, read at the version the transaction read, as a commit of the view sends
   * it (V13): by key, whatever {@code current} has of the view since; versioned, where {@code
   * current} has the view the transaction read. A drop of an inline view whose {@code
   * gc.enabled} is false writes it to a file first, as {@link #dropView} does; a pointer view's
   * file is deleted once the drop lands ({@code droppedViews}). An update goes inline, or to a
   * metadata file written ahead, as a view's commit sends it.
   */
  private List<ViewChange> stageViewChanges(
      CatalogCommit commit,
      Replica<CatalogState> current,
      CatalogMutation newCatalog,
      Map<TableIdentifier, ViewMetadata> droppedViews) {
    List<ViewChange> renames = new ArrayList<>();
    for (ViewChange change : commit.viewChanges()) {
      TableIdentifier viewId = change.identifier();
      CatalogState.ViewEntry entry = current.state().viewEntry(viewId);
      if (entry == null) {
        throw new NoSuchViewException("View does not exist: %s", viewId);
      }
      boolean unchanged = java.util.Objects.equals(
          LogViewOperations.location(current.state(), viewId),
          change.base().metadataFileLocation());
      int[] read = CatalogState.inlineViewVersion(change.base().metadataFileLocation());
      if (!change.dropped() && change.updated() != null && change.renamedTo() == null
          && read != null && read[0] == current.state().viewId(viewId)
          && (newCatalog.propertyMerge() || unchanged)) {
        // A change of an inline view's properties alone goes as one, read at the version the
        // transaction read, which replay judges where it lands: by key, on that version or a
        // later one; versioned, on that version, which current still has
        ViewPropertyChange properties = ((LogViewOperations) newViewOps(viewId))
            .propertyChange(current.state(), change.base(), change.updated());
        if (properties != null) {
          newCatalog.changeViewProperties(viewId, read[1], properties);
          continue;
        }
      }
      if (!unchanged) {
        throw new CommitFailedException(
            "Cannot commit transaction: view %s changed since the transaction read it", viewId);
      }

      if (change.dropped()) {
        if (entry.isInline()) {
          keptView(viewId, entry, newCatalog::wroteAhead);
        } else {
          droppedViews.put(viewId, change.base());
        }
        newCatalog.dropView(viewId);
        continue;
      }
      if (change.updated() != null) {
        ((LogViewOperations) newViewOps(viewId)).stageUpdate(newCatalog, change.updated());
      }
      if (change.renamedTo() != null) {
        renames.add(change);
      }
    }
    return renames;
  }

  /**
   * What changed of a table a catalog transaction read, which {@link #commitTransaction} found on
   * the read it staged on, as the conflict's reason: the table dropped, or replaced by another of
   * its name; a declared read's version; or a scan's ref removed, reset (onto a snapshot that does
   * not descend from the one the scan read), or advanced, by the operations of the snapshots it
   * advanced by ({@code read: advanced by append+replace}: an append to any partition, and a
   * rewrite, which a read judged by its filter would tell apart; errata D12); or, the ref where it
   * was, the schema the scan read with ({@code read: schema}, Bug 120).
   */
  static String readChange(TableRead read, TableMetadata now) {
    if (now == null) {
      return "read: dropped";
    }
    if (!java.util.Objects.equals(now.uuid(), read.metadata().uuid())) {
      return "read: replaced";
    }
    if (!read.isScan()) {
      return "read: version";
    }
    SnapshotRef ref = now.ref(read.ref());
    if (java.util.Objects.equals(ref != null ? ref.snapshotId() : null, read.snapshotId())) {
      return "read: schema";
    }
    if (ref == null) {
      return "read: removed";
    }
    Set<String> operations = new TreeSet<>();
    Long id = ref.snapshotId();
    while (id != null && !id.equals(read.snapshotId())) {
      Snapshot snapshot = now.snapshot(id);
      if (snapshot == null) {
        return "read: reset";
      }
      operations.add(snapshot.operation() != null ? snapshot.operation() : "unknown");
      id = snapshot.parentId();
    }
    return java.util.Objects.equals(id, read.snapshotId())
        ? "read: advanced by " + String.join("+", operations)
        : "read: reset";
  }

  private TableMetadata currentMetadata(TableIdentifier table, Replica<CatalogState> current) {
    if (!current.state().containsTable(table)) {
      return null;
    }
    return tableOpsAsRead(table, current).current();
  }

  /**
   * Stages {@code commit}, the updates a transaction staged on {@code firstRead}, as an inline
   * delta from that version, which the catalog's conflict encoding judges where the record lands:
   * on a table changed since, it commits them only where a retry of them would commit the same,
   * as it does a table commit's (errata D12). That takes an inline table and updates Iceberg
   * would retry: snapshots and the moves of their branches. Returns false, staging nothing, for
   * any other: a schema, partition-spec or ref change, which Iceberg commits only on the version
   * it read, and an update that goes as full metadata or a metadata file, which applies only on
   * the version it was built on.
   */
  private boolean stageJudged(
      FileIOTableOperations ops,
      CatalogMutation mut,
      Replica<CatalogState> current,
      TableMetadata firstRead,
      TableCommit commit) {
    if (FileIOTableOperations.commitsOnce(commit.updates())) {
      return false;
    }
    if (!java.util.Objects.equals(ops.current().uuid(), firstRead.uuid())) {
      throw new CommitFailedException(
          "Cannot commit transaction: table %s was replaced since the transaction read it",
          commit.identifier());
    }
    // The version it read, which the record names as its base: an inline table's
    int[] read = inlineVersion(firstRead.metadataFileLocation());
    Integer tblId = current.state().tableId(commit.identifier());
    if (read == null || tblId == null || read[0] != tblId) {
      return false;
    }
    TableMetadata.Builder builder = TableMetadata.buildFrom(firstRead);
    commit.updates().forEach(update -> update.applyTo(builder));
    TableMetadata intended = builder.build();
    if (intended.changes().isEmpty()) {
      return true;
    }
    // Staged once to learn the form it takes, with no file written
    CatalogMutation trial = new CatalogMutation(current);
    if (!ops.stageUpdate(trial, firstRead, intended, false)
        || !trial.stagedADelta(commit.identifier())) {
      return false;
    }
    ops.stageUpdate(mut, firstRead, intended);
    mut.builtOn(commit.identifier(), read[1]);
    return true;
  }

  /**
   * The table id and version an inline table's metadata location names ({@code
   * inline://<table>#<id>.<version>}); null for any other location, a metadata file's.
   */
  static int[] inlineVersion(String location) {
    if (location == null || !location.startsWith("inline://")) {
      return null;
    }
    int hash = location.lastIndexOf('#');
    int dot = location.lastIndexOf('.');
    if (hash < 0 || dot < hash) {
      return null;
    }
    try {
      return new int[] {
        Integer.parseInt(location.substring(hash + 1, dot)),
        Integer.parseInt(location.substring(dot + 1))
      };
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /**
   * Checks that each snapshot a transaction adds to {@code tableId} names a schema and partition
   * specs that {@code updated} has. The transaction built its snapshots on the version of the
   * table it read, and its updates apply to the current version, checked only against the
   * requirements Iceberg derives from them; an append's are that its branch is unchanged. An
   * expiry that cleaned expired metadata since may have removed the schema or a partition spec a
   * snapshot uses, and the table could not read it (Bug 69).
   */
  private static void checkAddedSnapshots(
      TableIdentifier tableId, TableMetadata current, TableMetadata updated, FileIO io) {
    for (Snapshot snapshot : updated.snapshots()) {
      if (current.snapshot(snapshot.snapshotId()) != null) {
        continue;
      }
      Integer schemaId = snapshot.schemaId();
      if (schemaId != null && !updated.schemasById().containsKey(schemaId)) {
        throw new ValidationException(
            "Cannot commit snapshot %s of %s: its schema %s was removed concurrently",
            snapshot.snapshotId(), tableId, schemaId);
      }
      for (ManifestFile manifest : snapshot.allManifests(io)) {
        if (!updated.specsById().containsKey(manifest.partitionSpecId())) {
          throw new ValidationException(
              "Cannot commit snapshot %s of %s: its partition spec %s was removed concurrently",
              snapshot.snapshotId(), tableId, manifest.partitionSpecId());
        }
      }
    }
  }

  /**
   * Creates a catalog transaction of either isolation level ({@link BaseCatalogTransaction}) that
   * reads the catalog's log once, when it first needs the catalog (docs/CATALOG_TRANSACTIONS.md
   * "One read"): its checks of the names it stages (a create's name free, its namespace present, a
   * namespace empty before its drop) and its listings read the catalog's names from that read
   * ({@link CatalogStateNames}), and it loads every table it touches from it ({@link
   * #loadTableAsRead}), each at the version that read has, which its updates are staged on (errata
   * D12). It asks the catalog again, as it is now, before it refuses an operation on its names, and
   * for a table that read lacks: one another writer created since loads in the transaction, as any
   * other. Its commit stages on the newest read the catalog has, which is that read unless the
   * transaction or another operation of this catalog read since, and checks every name where it
   * lands; a change refused there, or a table there whose metadata file or snapshot page is gone,
   * is staged again on a fresh read, and refused only if it is there too, and a record rejected
   * only on its writes that read nothing is staged again on the read it was rejected on ({@link
   * #commitTransactionOn}). A commit with no changes checks its reads on a fresh read.
   */
  @Override
  public CatalogTransaction createTransaction(CatalogTransaction.IsolationLevel isolationLevel) {
    java.util.function.Supplier<Replica<CatalogState>> read =
        org.apache.iceberg.relocated.com.google.common.base.Suppliers.memoize(log::read);
    return new BaseCatalogTransaction(
        this, isolationLevel, () -> new CatalogStateNames(read.get().state())) {
      @Override
      protected org.apache.iceberg.Table loadFromOrigin(TableIdentifier identifier) {
        return loadTableAsRead(identifier, read.get());
      }

      @Override
      protected void commitToOrigin(CatalogCommit commit) {
        if (!commit.hasChanges()) {
          // its reads alone, which hold where it commits only if they hold on a fresh read
          commitTransactionOn(commit, log.read(), false);
          return;
        }
        read.get();
        commitTransactionOn(commit, log.newest(), true);
      }
    };
  }

  /**
   * Table {@code identifier} as {@code read} holds it, or a metadata table of a table it holds,
   * for a catalog transaction that took {@code read} ({@link #createTransaction}): its operations
   * hold that version and stage on that read, with no refresh. A table {@code read} lacks, and one
   * whose metadata file is gone since it (a purge, or a commit that deletes old metadata files),
   * loads as the catalog has it now ({@link #loadTable}): a transaction finds a table absent only
   * where the catalog has none now.
   */
  private org.apache.iceberg.Table loadTableAsRead(
      TableIdentifier identifier, Replica<CatalogState> read) {
    CatalogState state = read.state();
    try {
      if (isValidIdentifier(identifier) && state.containsTable(identifier)) {
        return new org.apache.iceberg.BaseTable(newTableOps(identifier, read),
            fullTableName(name(), identifier), metricsReporter());
      }
      org.apache.iceberg.MetadataTableType type =
          org.apache.iceberg.MetadataTableType.from(identifier.name());
      if (type != null && !identifier.namespace().isEmpty()) {
        TableIdentifier base = TableIdentifier.of(identifier.namespace().levels());
        if (isValidIdentifier(base) && state.containsTable(base)) {
          return org.apache.iceberg.MetadataTableUtils.createMetadataTableInstance(
              newTableOps(base, read), name(), base, identifier, type);
        }
      }
    } catch (org.apache.iceberg.exceptions.NotFoundException gone) {
      // its metadata file deleted since the read: the table as the catalog has it now, if any
    }
    return loadTable(identifier);
  }
}
