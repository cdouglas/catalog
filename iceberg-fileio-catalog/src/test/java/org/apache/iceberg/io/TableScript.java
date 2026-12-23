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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.RandomDistribution;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;

/**
 * Generated schedules of Iceberg operations on one table, for the properties that check how an
 * inline catalog stores what they commit ({@link TestInlineDeltaProperties}, {@link
 * TestInlineDifferentialProperties}): appends (fast, merge, staged, to a branch), deletes (by a
 * row filter, and by name, of files the table may lack), equality and position deletes (deletion
 * vectors in v3), schema, partition-spec and sort-order evolution, properties (some too big to keep
 * inline), branches and tags, rollbacks, cherry-picks, snapshot expiry, location changes, upgrades
 * to v3 and replace transactions, alone or several in a table transaction. Some validate against concurrent commits as engines configure them: an
 * overwrite of a partition and a merge-on-read row delta as Spark's copy-on-write and
 * merge-on-read writes do, an insert-only row delta that validates the data added under its
 * filter, a compaction that keeps its starting sequence number, a validated dynamic overwrite, and
 * an append with an exactly-once sink's ancestry check. New files go to one of four partitions,
 * with bounds for {@code cat}. A {@link Runner} runs them on a table of a catalog; two runners
 * given one schedule make the same calls with the same file names and values.
 */
final class TableScript {
  static final TableIdentifier ID = TableIdentifier.of("ns", "t");
  /**
   * The values of a summary entry a sink writes: integers as the structural codec types them (text
   * that Long.toString gives back), and text that parses as a long but is not one (SummaryMap).
   */
  static final String[] ENTRY_TEXTS = {
      "7", "-12", "0", "9223372036854775807", "007", "-0", "+1", "9223372036854775808", "1e3"};
  /** A second table, which the odd members of a catalog transaction change. */
  static final TableIdentifier OTHER = TableIdentifier.of("ns", "u");
  static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()),
          optional(2, "data", Types.StringType.get()),
          optional(3, "cat", Types.IntegerType.get()),
          optional(4, "ts", Types.TimestampType.withZone()));

  private TableScript() {}

  /** Schedules of 1 to 30 commands. */
  static Arbitrary<List<Cmd>> schedules() {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    return Combinators.combine(Arbitraries.of(Kind.values()), small, small, small)
        .as(Cmd::new)
        .list()
        .ofMinSize(1)
        .ofMaxSize(30)
        .withSizeDistribution(RandomDistribution.uniform());
  }

  /**
   * The kinds of change conflict encodings tell apart from a table's other changes: property,
   * statistics, sort-order and location changes, commits and refs on other branches, staged
   * snapshots, appends, and a branch's retention.
   */
  static final java.util.Set<Kind> SEPARABLE =
      java.util.EnumSet.of(Kind.SET_PROPERTY, Kind.REMOVE_PROPERTY, Kind.STATISTICS,
          Kind.PARTITION_STATISTICS, Kind.SORT_ORDER, Kind.SET_LOCATION, Kind.BRANCH_APPEND,
          Kind.STAGED_APPEND, Kind.CREATE_BRANCH, Kind.CREATE_TAG, Kind.FAST_APPEND,
          Kind.RETENTION);

  /**
   * Single commands of the kinds {@code kinds} admits, half of them of the {@link #SEPARABLE}
   * kinds: windows a commit races, which conflict encodings may let it land after.
   */
  static Arbitrary<Cmd> windowCommands(java.util.function.Predicate<Kind> kinds) {
    return Arbitraries.oneOf(commands(kinds), commands(k -> kinds.test(k) && SEPARABLE.contains(k)));
  }

  /** Single commands of the kinds {@code kinds} admits. */
  static Arbitrary<Cmd> commands(java.util.function.Predicate<Kind> kinds) {
    Arbitrary<Integer> small = Arbitraries.integers().between(0, 11);
    return Combinators.combine(Arbitraries.of(Kind.values()).filter(kinds::test), small, small,
            small)
        .as(Cmd::new);
  }

  enum Kind {
    FAST_APPEND,
    MERGE_APPEND,
    /**
     * Stages an append (no ref moves to it) on main, or on branch {@code b % 2} if {@code b % 4 >=
     * 2}.
     */
    STAGED_APPEND,
    BRANCH_APPEND,
    DELETE_FILE,
    /**
     * Deletes data files by name, as a job does that names the files another reader listed: the
     * {@code c}-th live data file by path ({@code b % 3} 0 or 2) and a name another writer gives
     * one of its files ({@code b % 3} 1 or 2; the {@code b / 3}-th of those {@link Runner#naming}
     * gives), which the table may lack: Iceberg deletes nothing for a name its table lacks, where
     * its retry, on a table that has the file, deletes it. By path ({@code a % 4} 0), by data file
     * (1), by an overwrite's data file (2), or by a row delta's removed rows (3); a data file for a
     * name the table lacks is in partition {@code c % 4}.
     */
    DELETE_BY_NAME,
    /** Adds an equality delete file. */
    EQUALITY_DELETE,
    /** Adds a position delete file for a live data file: in v3, a deletion vector. */
    POSITION_DELETE,
    ADD_COLUMN,
    DELETE_COLUMN,
    RENAME_COLUMN,
    /** Widens an added int column to long, or makes one optional. */
    UPDATE_COLUMN,
    ADD_PARTITION_FIELD,
    REMOVE_PARTITION_FIELD,
    SORT_ORDER,
    /**
     * Sets property {@code k<b % 3>}; or, if {@code b % 6} is 5 (outside transactions), the
     * metadata log's bound; or, if it is 4, a column's metrics mode, which Iceberg's update checks
     * against the schema it applies to.
     */
    SET_PROPERTY,
    REMOVE_PROPERTY,
    CREATE_BRANCH,
    CREATE_TAG,
    REMOVE_REF,
    FAST_FORWARD,
    ROLLBACK,
    CHERRY_PICK,
    EXPIRE_SNAPSHOTS,
    SET_LOCATION,
    UPGRADE,
    /** Sets a property to random characters of about 3 KiB. */
    BIG_PROPERTY,
    /** Replaces a live data file with a new one, as compaction does. */
    REWRITE_FILES,
    /** Overwrites every row with a new file. */
    OVERWRITE,
    /** Replaces the partitions of a new file (a dynamic overwrite). */
    REPLACE_PARTITIONS,
    /**
     * Sets a snapshot's statistics file; or, when {@code c} is odd and the table has one, removes
     * one (of the {@code b}th snapshot with one) and, when {@code c % 4 == 3}, sets another
     * snapshot's in the same commit, as a job that refreshes a table's statistics does.
     */
    STATISTICS,
    /** As {@link #STATISTICS}, with partition statistics files. */
    PARTITION_STATISTICS,
    /**
     * Overwrites partition {@code c % 4} (rows with that {@code cat}) with a new file, validating
     * from the current snapshot as Spark's copy-on-write overwrite does: no conflicting deletes,
     * and under serializable isolation ({@code b} even) no conflicting data.
     */
    OVERWRITE_PARTITION,
    /**
     * A merge-on-read update of a live data file: a position delete (a deletion vector in v3) for
     * it and a new file in its partition, validated as Spark's merge-on-read write does: the file
     * still exists and isn't deleted, no conflicting delete files, and under serializable isolation
     * ({@code c} even) no conflicting data under the file's partition.
     */
    MERGE_ROW_DELTA,
    /**
     * An insert-only row delta into partition {@code c % 4} that validates no data was added under
     * its filter since the current snapshot: a serializable MERGE whose matches were all inserts.
     * Its snapshot's operation is append.
     */
    INSERT_ROW_DELTA,
    /**
     * A merge-on-read delete that matched every row of a live data file of partition {@code c % 4}
     * (the {@code b}-th by path) and rows of others: a row delta that removes the file and adds an
     * equality delete in its partition, validating from the current snapshot that no delete files
     * and, under serializable isolation ({@code a} even), no data were added under the partition. A
     * manifest that held no other live file is left without live files at the delete's sequence
     * number.
     */
    REMOVE_ROW_DELTA,
    /** Deletes the rows of partition {@code c % 4} by a row filter, which a retry re-evaluates. */
    DELETE_PARTITION,
    /**
     * Appends a file as checkpoint {@code b % 3} of an exactly-once sink, which validates that no
     * ancestor committed that checkpoint, with a summary entry of text {@code c} picks from {@link
     * #ENTRY_TEXTS}: integers, and text that only looks like one.
     */
    CHECKPOINT_APPEND,
    /**
     * Overwrites partition {@code c % 4} as a job that read the table before its latest commit
     * does: validating from the current snapshot's parent that no conflicting deletes (and, {@code
     * b} even, data) were added since. A retry after that parent expired cannot tell the history
     * and fails.
     */
    LONG_OVERWRITE,
    /** Sets the retention of main ({@code b} even) or a branch: snapshots to keep, max age. */
    RETENTION,
    REPLACE,
    /** Runs the next {@code a % 3 + 2} commands in one table transaction. */
    TRANSACTION,
    /**
     * Runs the next {@code a % 3 + 2} commands in a catalog transaction, the odd ones on {@link
     * #OTHER}, serializable if {@code b} is even, else snapshot isolation; in a table transaction
     * in a catalog without them.
     */
    CATALOG_TXN,
    /**
     * Runs the next command on a handle loaded at the previous STALE step (or at creation), from
     * the runner's other catalog, whose commit retries on the current metadata or fails.
     */
    STALE
  }

  /** One generated command; {@code a}, {@code b} and {@code c} pick operands by index. */
  /** The kinds whose commands pick among their table's snapshots ({@link Runner#run}). */
  private static final java.util.EnumSet<Kind> PICKS = java.util.EnumSet.of(
      Kind.CHERRY_PICK, Kind.CREATE_BRANCH, Kind.CREATE_TAG, Kind.EXPIRE_SNAPSHOTS,
      Kind.PARTITION_STATISTICS, Kind.ROLLBACK, Kind.STAGED_APPEND, Kind.STATISTICS);

  static final class Cmd {
    final Kind kind;
    final int a;
    final int b;
    final int c;

    Cmd(Kind kind, int a, int b, int c) {
      this.kind = kind;
      this.a = a;
      this.b = b;
      this.c = c;
    }

    @Override
    public String toString() {
      return String.format("%s(%d,%d,%d)", kind, a, b, c);
    }
  }


  /**
   * The steps of {@code schedule}: each command alone, but a TRANSACTION or CATALOG_TXN command
   * with the next {@code a % 3 + 2} commands, which run in one transaction, and a STALE command
   * with the next.
   */
  static List<List<Cmd>> steps(List<Cmd> schedule) {
    List<List<Cmd>> steps = new ArrayList<>();
    for (int i = 0; i < schedule.size(); i++) {
      Cmd cmd = schedule.get(i);
      if (cmd.kind == Kind.TRANSACTION || cmd.kind == Kind.CATALOG_TXN
          || cmd.kind == Kind.STALE) {
        int n = Math.min(
            cmd.kind == Kind.STALE ? 1 : cmd.a % 3 + 2, schedule.size() - i - 1);
        steps.add(new ArrayList<>(schedule.subList(i, i + 1 + n)));
        i += n;
      } else {
        steps.add(List.of(cmd));
      }
    }
    return steps;
  }

  /**
   * A command that does not apply to the table as it is (no live data file, no snapshot to pick):
   * the step is skipped, as one Iceberg rejects is.
   */
  static final class NotApplicable extends RuntimeException {
    NotApplicable(String message) {
      super(message);
    }
  }

  /**
   * Whether {@code e}, which a step threw, rejects it as a step may be rejected: a conflict, a
   * validation, an argument Iceberg refuses, or a command that does not apply. Anything else (an
   * {@code IllegalStateException} or a {@code NullPointerException} from the catalog, a commit
   * whose outcome is unknown where nothing failed) is a bug, and fails the run rather than read as
   * a rejection; a failed self-check is an {@code Error} and is never caught.
   */
  static boolean rejects(RuntimeException e) {
    return e instanceof org.apache.iceberg.exceptions.CommitFailedException
        || e instanceof org.apache.iceberg.exceptions.ValidationException
        || e instanceof IllegalArgumentException
        || e instanceof NotApplicable;
  }

  /** Runs commands on a table of a catalog: {@link #ID}, unless it was made for another. */
  static final class Runner {
    private final Catalog catalog;
    private final Catalog other;
    /** The table its commands run on, and its stale handles load. */
    private final TableIdentifier id;
    final StringBuilder trace;
    Table table;
    private Table stale;
    /** Where the files this runner adds go: the start of their paths. */
    private final String names;
    private int nextFile = 0;
    // The names a rejected step takes, whatever it wrote (run)
    private static final int REJECTED_STEP_NAMES = 100;
    // The ranges of file numbers rejected steps took, [from, to): their files were never committed
    private final List<int[]> rejectedNames = new ArrayList<>();
    private static final java.util.regex.Pattern FILE_NUMBER =
        java.util.regex.Pattern.compile("(\\d+)\\.[a-z]+$");
    private int nextValue = 0;
    // A transaction's members leave the metadata log's bound alone (ICEBERG_ISSUES.md A6)
    private boolean inTransaction = false;
    // Whether a data command adds one to three files, by its a (severalFiles)
    private boolean severalFiles = false;
    // Whether a transaction with a member that changed nothing is not applicable (noOpMembers)
    private boolean refuseNoOpMembers = false;
    // Whether a transaction with a member skipped is not applicable (refusingSkippedMembers)
    private boolean refuseSkippedMembers = false;
    // Whether a CATALOG_TXN runs as a table transaction of each table (asTableTransactions)
    private boolean asTableTransactions = false;
    // The names other writers give their files, which a delete by name may name (DELETE_BY_NAME)
    private List<String> othersNames = List.of("mem:///data/nowhere/f0.parquet");

    /**
     * Creates the tables, in {@code formatVersion}, partitioned by cat if {@code partitioned}.
     */
    Runner(Catalog catalog, int formatVersion, boolean partitioned, StringBuilder trace) {
      this(catalog, catalog, formatVersion, partitioned, trace);
    }

    /** Like the other, with STALE commands loading handles from {@code other}. */
    Runner(Catalog catalog, Catalog other, int formatVersion, boolean partitioned,
        StringBuilder trace) {
      this.catalog = catalog;
      this.other = other;
      this.id = ID;
      this.trace = trace;
      this.names = "mem:///data/";
      PartitionSpec spec =
          partitioned
              ? PartitionSpec.builderFor(SCHEMA).identity("cat").build()
              : PartitionSpec.unpartitioned();
      this.table =
          catalog
              .buildTable(ID, SCHEMA)
              .withPartitionSpec(spec)
              .withProperty(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion))
              .create();
      catalog
          .buildTable(OTHER, SCHEMA)
          .withPartitionSpec(spec)
          .withProperty(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion))
          .create();
      this.stale = loadStale();
    }

    /**
     * A handle on the table from the other catalog, its current snapshot's manifest list read, as a
     * reader's is once it planned a scan. An inline catalog's loads of one version share its
     * snapshots ({@code InlineTable.loaded}), so a commit through another handle that read the list
     * leaves it cached for this one, where each of a pointer catalog's loads parses its own: a
     * handle whose snapshot an expiry removes would read on in one catalog and fail in the other
     * (round p26-r0). Read here, it holds the list in both, as a handle that scanned does; its
     * manifests it reads as the table has them.
     */
    private Table loadStale() {
      Table handle = other.loadTable(id);
      Snapshot current = handle.currentSnapshot();
      if (current != null) {
        current.allManifests(handle.io());
      }
      return handle;
    }

    /**
     * Has this runner's own handle hold its current snapshot's manifest list, as {@link
     * #loadStale} has a stale handle hold it, and for the same reason: an inline-ML catalog's
     * handle holds the lists of the version it loaded, where a pointer catalog's reads one from its
     * file when first asked, and a step may leave it unread (a fast append reads nothing back; a
     * step rejected after its refresh). Other handles' commits (a stale step's, a catalog
     * transaction's, a replace's) then leave the handle behind, and once one of them expired its
     * snapshot and cleaned up the snapshot's files, the runner's next scan (a delete by name's, a
     * rewrite's) planned on in the inline catalog and failed in the pointer catalog (round p60-r0).
     * Read at the end of each step (the handle moves only in this runner's steps), it holds the
     * list in both, as a handle that scanned does; its manifests it reads as the table has them. A
     * list already gone there is a stale read ({@link #staleRead}), as a scan's would be.
     */
    private void holdCurrentList() {
      try {
        Snapshot current = table.currentSnapshot();
        if (current != null) {
          current.allManifests(table.io());
        }
      } catch (RuntimeException e) {
        if (!staleRead(e)) {
          throw unexpected(e);
        }
      }
    }

    /**
     * Runs commands on the tables another runner created, through {@code catalog}, with the files it
     * adds under {@code mem:///data/<names>/}, apart from that runner's.
     */
    Runner(Catalog catalog, String names, StringBuilder trace) {
      this(catalog, names, trace, ID);
    }

    /** Like the other, its commands on table {@code id}: {@link #ID} or {@link #OTHER}. */
    Runner(Catalog catalog, String names, StringBuilder trace, TableIdentifier id) {
      this.catalog = catalog;
      this.other = catalog;
      this.id = id;
      this.trace = trace;
      this.names = "mem:///data/" + names + "/";
      this.table = catalog.loadTable(id);
      this.stale = table;
      holdCurrentList();
    }

    /** The catalog this runner commits through. */
    Catalog catalog() {
      return catalog;
    }

    /**
     * Has a transaction with a member that left the transaction's table as it was (a property
     * removed that it lacked, the sort order it had) not apply ({@link NotApplicable}), if {@code
     * refuse}. Its record carries nothing of that member, so a merge where it lands leaves the
     * table there as it is, where Iceberg's {@code BaseTransaction} retry commits the member again
     * on the table as it is, with effect (or fails, a schema update made on the stale table): no
     * catalog that judges records can do as that retry does. The rebase oracle's R refuses them.
     */
    Runner refusingNoOpMembers(boolean refuse) {
      this.refuseNoOpMembers = refuse;
      return this;
    }

    /**
     * Has a transaction with a member skipped (one that did not apply, or that Iceberg refused as
     * it staged) not apply ({@link NotApplicable}), if {@code refuse}: a catalog transaction and
     * the table transactions of its tables ({@link #asTableTransactions}) refuse the members after
     * a skipped one differently, so the two would stage different members.
     */
    Runner refusingSkippedMembers(boolean refuse) {
      this.refuseSkippedMembers = refuse;
      return this;
    }

    /**
     * Has a {@link Kind#CATALOG_TXN} step run, if {@code tables}, as one Iceberg table transaction
     * for each table its members change, each loaded fresh from the catalog as the catalog
     * transaction loads it, its members staged in the same order on the same tables, and
     * committed in turn, this runner's table first: what the catalog transaction's members,
     * committed table by table, commit. A conflict is Iceberg's {@code BaseTransaction} retry's,
     * which applies the table's members again on the table as it is (the rebase oracle's
     * reference for a catalog transaction, errata D12). The step fails at the first commit that
     * fails, after any before it committed.
     */
    Runner asTableTransactions(boolean tables) {
      this.asTableTransactions = tables;
      return this;
    }

    private static TableMetadata metadataOf(Table t) {
      return t instanceof HasTableOperations ? ((HasTableOperations) t).operations().current()
          : null;
    }

    /**
     * Has deletes by name ({@link Kind#DELETE_BY_NAME}) name {@code names}, the names other writers
     * give their files, as well as the table's live files; by default one no writer gives.
     */
    Runner naming(List<String> names) {
      this.othersNames = List.copyOf(names);
      return this;
    }

    /**
     * Has the appends, overwrites and insert-only row deltas this runner runs add {@code a % 3 + 1}
     * files to their partition, not one, if {@code several}: manifests of several files, which a
     * later commit that removes one of them rewrites, keeping the others.
     */
    Runner severalFiles(boolean several) {
      this.severalFiles = several;
      return this;
    }

    /** Runs {@code step}; returns the exception that rejected it, or null if it committed. */
    RuntimeException run(List<Cmd> step) {
      // A rejected step's files take their names from a range of its own, so how far it got before
      // its rejection (a stale read before it wrote, a validation after) leaves the names of later
      // steps alike in every catalog that rejected it (round p27-s, diff.4)
      int start = nextFile;
      RuntimeException rejected = runStep(step);
      // A step rejected as a stale read was rejected before its commit refreshed the handle, where a
      // catalog that served the read rejected it after (a validation): the handle then moved in one
      // catalog and not in the other, and the next step built its files on another spec (round
      // main8im-s-1, diff.5). It refreshes, as the reader of a manifest that is gone does, so a
      // rejected step leaves the handle alike in every catalog that rejected it
      if (rejected != null && rejected == staleRejection) {
        table.refresh();
      }
      holdCurrentList();
      if (rejected != null) {
        if (nextFile - start >= REJECTED_STEP_NAMES) {
          throw new AssertionError("a rejected step named " + (nextFile - start) + " files");
        }
        nextFile = start + REJECTED_STEP_NAMES;
        rejectedNames.add(new int[] {start, nextFile});
      }
      return rejected;
    }

    /**
     * Whether {@code location} names a file a rejected step of this runner may have written: one
     * no commit took, which stays where the step wrote it, or was never written where the step
     * was rejected before it wrote (a stale read in one catalog, a validation in another).
     */
    boolean writtenByARejectedStep(String location) {
      java.util.regex.Matcher number =
          FILE_NUMBER.matcher(location.substring(location.lastIndexOf('/') + 1));
      if (!number.find()) {
        return false;
      }
      int n = Integer.parseInt(number.group(1));
      for (int[] range : rejectedNames) {
        if (n >= range[0] && n < range[1]) {
          return true;
        }
      }
      return false;
    }

    /** The ids of the snapshots the table has as {@code through} loads it now. */
    private Set<Long> stillHas(Catalog through) {
      Set<Long> still = new HashSet<>();
      through.loadTable(id).snapshots().forEach(s -> still.add(s.snapshotId()));
      return still;
    }

    private RuntimeException runStep(List<Cmd> step) {
      staleRejection = null;
      Cmd first = step.get(0);
      if (first.kind == Kind.STALE) {
        trace.append("stale ").append(step.subList(1, step.size())).append('\n');
        Table handle = stale;
        this.stale = loadStale();
        try {
          Cmd member = step.size() > 1 ? step.get(1) : null;
          // a stale handle runs one table command: not a replace, a transaction or another STALE
          if (member == null || member.kind == Kind.REPLACE || member.kind == Kind.STALE
              || member.kind == Kind.TRANSACTION || member.kind == Kind.CATALOG_TXN) {
            throw new NotApplicable("no command for the stale handle");
          }
          // A stale handle's history is its version's, less what expired since: a paging catalog's
          // lazy load reads collected pages as the table is now, as REST's does (SNAPSHOT_PAGING.md,
          // "Page GC"), where a pointer handle holds them all. Both pick among those it still has
          run(member, handle, stillHas(other));
        } catch (RuntimeException e) {
          if (!rejectsHere(e)) {
            throw unexpected(e);
          }
          trace.append("  skipped: ").append(e).append('\n');
          return e;
        }
        return null;
      }
      if (first.kind == Kind.TRANSACTION || first.kind == Kind.CATALOG_TXN) {
        List<Cmd> group = step.subList(1, step.size());
        // a catalog transaction run as its tables' table transactions (asTableTransactions)
        boolean tables = first.kind == Kind.CATALOG_TXN && asTableTransactions;
        org.apache.iceberg.catalog.CatalogTransaction catalogTxn =
            first.kind == Kind.CATALOG_TXN && !tables
                && catalog instanceof org.apache.iceberg.catalog.SupportsCatalogTransactions
                ? ((org.apache.iceberg.catalog.SupportsCatalogTransactions) catalog)
                    .createTransaction(first.b % 2 == 0
                        ? org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SERIALIZABLE
                        : org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT)
                : null;
        trace.append(catalogTxn != null ? "catalog transaction (" + catalogTxn.isolationLevel()
            + ") " : tables ? "a table transaction a table " : "transaction ").append(group)
            .append('\n');
        // Once a member fails part way, Iceberg's BaseTransaction refuses every later operation
        // and the commit ("last operation has not committed"): an IllegalStateException then is
        // the skipped member's, not a bug
        boolean[] memberSkipped = {false};
        String[] firstSkip = {null}; // the first member skipped, and why
        try {
          TableIdentifier otherId = id.equals(ID) ? OTHER : ID;
          Transaction txn = catalogTxn != null ? null
              : tables ? catalog.loadTable(id).newTransaction() : table.newTransaction();
          Transaction otherTxn = tables ? catalog.loadTable(otherId).newTransaction() : null;
          Table target = txn != null ? txn.table() : catalogTxn.asCatalog().loadTable(id);
          Table second = otherTxn != null ? otherTxn.table()
              : txn != null ? target : catalogTxn.asCatalog().loadTable(otherId);
          boolean[] stagedOn = {false, false}; // whether a member staged on target, on second
          int staged = 0;
          Cmd noOp = null;
          long tried = commitsTried();
          inTransaction = true;
          try {
            for (int i = 0; i < group.size(); i++) {
              Cmd member = group.get(i);
              if (member.kind == Kind.TRANSACTION || member.kind == Kind.CATALOG_TXN
                  || member.kind == Kind.REPLACE || member.kind == Kind.STALE) {
                continue;
              }
              Table onto = i % 2 == 1 ? second : target;
              TableMetadata was = refuseNoOpMembers ? metadataOf(onto) : null;
              try {
                run(member, onto);
                staged += 1;
                stagedOn[i % 2] = true;
                if (was != null && was == metadataOf(onto)) {
                  noOp = member;
                }
              } catch (RuntimeException e) {
                // A transaction's table also refuses snapshot management and scans (Iceberg's
                // BaseTransaction.TransactionTable): the member does not apply there
                if (!rejectsHere(e) && !(e instanceof UnsupportedOperationException)
                    && !(memberSkipped[0] && e instanceof IllegalStateException)) {
                  throw unexpected(e);
                }
                memberSkipped[0] = true;
                if (firstSkip[0] == null) {
                  firstSkip[0] = member.kind + ": " + e.getClass().getSimpleName();
                }
                trace.append("  member skipped: ").append(e).append('\n');
              }
            }
          } finally {
            inTransaction = false;
          }
          // A member's update is staged in the transaction, so it commits with it (Bug 91)
          if (commitsTried() != tried) {
            throw new AssertionError(
                "a member of " + group + " committed outside its transaction\n" + trace);
          }
          if (staged == 0) {
            throw new NotApplicable("no member staged");
          }
          if (noOp != null) {
            throw new NotApplicable(
                noOp + " changed nothing in the transaction (refusingNoOpMembers)");
          }
          if (memberSkipped[0] && refuseSkippedMembers) {
            throw new NotApplicable(
                "a member skipped (refusingSkippedMembers), first " + firstSkip[0]);
          }
          if (otherTxn != null) {
            if (stagedOn[0]) {
              txn.commitTransaction();
            }
            if (stagedOn[1]) {
              otherTxn.commitTransaction();
            }
          } else if (txn != null) {
            txn.commitTransaction();
          } else {
            catalogTxn.commitTransaction();
          }
        } catch (RuntimeException e) {
          if (!rejectsHere(e) && !(memberSkipped[0] && e instanceof IllegalStateException)) {
            throw unexpected(e);
          }
          trace.append("  skipped: ").append(e).append('\n');
          return e;
        }
      } else {
        trace.append(first).append('\n');
        try {
          if (first.kind == Kind.REPLACE) {
            replace(first);
          } else {
            // This runner's handle is stale once another commits (a stale step, a catalog
            // transaction through others), and its lazy history then differs as a stale
            // handle's does: a command that picks a snapshot picks, as one does, among the
            // snapshots the table still has (the others load nothing more)
            run(first, table, PICKS.contains(first.kind) ? stillHas(catalog) : null);
          }
        } catch (RuntimeException e) {
          if (!rejectsHere(e)) {
            throw unexpected(e);
          }
          trace.append("  skipped: ").append(e).append('\n');
          return e;
        }
      }
      return null;
    }

    /**
     * A step's exception that no rejection throws, as an {@code Error}: a step may run inside a
     * commit (a window run just before another writer's record is appended), and the commit loop
     * maps a {@code RuntimeException} it cannot classify to an outcome of that commit.
     */
    /** {@link TableScript#rejects}, or a read of metadata the table as it is no longer has. */
    private boolean rejectsHere(RuntimeException e) {
      if (rejects(e)) {
        return true;
      }
      if (staleRead(e)) {
        staleRejection = e;
        return true;
      }
      return false;
    }

    // The rejection of the step running that was a stale read ({@link #staleRead}), if one was
    private RuntimeException staleRejection = null;

    /**
     * Whether {@code rejected}, what {@link #run} returned, was a stale read: a handle's read of a
     * manifest list or manifest an expiry deleted, which rejects the step before its own checks
     * do. Another catalog that keeps the list inline reads on, and may reject the step otherwise.
     */
    boolean rejectedAsStale(RuntimeException rejected) {
      return rejected != null && rejected == staleRejection;
    }

    /**
     * Whether {@code e} is a read of a manifest list or manifest that no snapshot of the tables as
     * they are reaches: a handle that holds a snapshot an expiry since removed, and whose files it
     * cleaned up (half of them do, since gap plan 2.7), fails so, as Iceberg's readers do once an
     * expiry deletes what they read; a refresh would read on. A handle not refreshed after a
     * catalog transaction committed through others is one (round p21-r0). A file a live snapshot
     * reaches, missing, is no such read, nor is a data file.
     */
    private boolean staleRead(RuntimeException e) {
      Throwable t = e;
      while (t != null && !(t instanceof org.apache.iceberg.exceptions.NotFoundException)) {
        t = t.getCause();
      }
      if (t == null || t.getMessage() == null) {
        return false;
      }
      String message = t.getMessage();
      String missing = message.substring(message.lastIndexOf(": ") + 2).trim();
      if (!missing.contains("/metadata/")) {
        return false;
      }
      for (TableIdentifier id : List.of(ID, OTHER)) {
        Table live;
        try {
          live = catalog.loadTable(id);
        } catch (org.apache.iceberg.exceptions.NoSuchTableException gone) {
          continue;
        } catch (RuntimeException fail) {
          return false;
        }
        for (Snapshot snapshot : live.snapshots()) {
          if (missing.equals(snapshot.manifestListLocation())) {
            return false;
          }
          try {
            for (org.apache.iceberg.ManifestFile manifest : snapshot.allManifests(live.io())) {
              if (missing.equals(manifest.path())) {
                return false;
              }
            }
          } catch (RuntimeException fail) {
            return false; // a live snapshot's list is unreadable: not a stale handle's read
          }
        }
      }
      trace.append("  (a stale read: ").append(missing)
          .append(" is in no snapshot of the tables as they are)\n");
      return true;
    }

    private AssertionError unexpected(RuntimeException e) {
      return new AssertionError("a step threw what no rejection throws: " + e + "\n" + trace, e);
    }

    /** The commits this runner's catalog has tried, landed or not; 0 for a catalog not a log's. */
    private long commitsTried() {
      if (!(catalog instanceof LogCatalog)) {
        return 0;
      }
      CatalogLog.CommitCounts counts = ((LogCatalog) catalog).log().counts();
      return counts.committed() + counts.conflicts() + counts.rejected() + counts.unknown();
    }

    private void run(Cmd cmd, Table target) {
      run(cmd, target, null);
    }

    /** Runs {@code cmd} on {@code target}, picking among its snapshots in {@code still}, if any. */
    private void run(Cmd cmd, Table target, Set<Long> still) {
      List<Snapshot> snapshots = new ArrayList<>();
      target.snapshots().forEach(snapshots::add);
      if (still != null) {
        snapshots.removeIf(s -> !still.contains(s.snapshotId()));
      }
      switch (cmd.kind) {
        case FAST_APPEND:
          org.apache.iceberg.AppendFiles fast = target.newFastAppend();
          newFiles(target, cmd).forEach(fast::appendFile);
          fast.commit();
          break;
        case MERGE_APPEND:
          org.apache.iceberg.AppendFiles merged = target.newAppend();
          newFiles(target, cmd).forEach(merged::appendFile);
          merged.commit();
          break;
        case STAGED_APPEND:
          org.apache.iceberg.AppendFiles staged = target.newFastAppend();
          newFiles(target, cmd).forEach(staged::appendFile);
          if (cmd.b % 4 >= 2) {
            // staged on a branch: its parent is the branch's head (main's if it has none), which
            // its record does not name (Landing.unmergeable's staged snapshots; gap plan 2.8)
            staged.toBranch(ref(cmd.b));
          }
          staged.stageOnly().commit();
          break;
        case BRANCH_APPEND:
          org.apache.iceberg.AppendFiles branched = target.newFastAppend();
          newFiles(target, cmd).forEach(branched::appendFile);
          branched.toBranch(ref(cmd.b)).commit();
          break;
        case DELETE_FILE:
          target.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()).commit();
          break;
        case DELETE_BY_NAME:
          deleteByName(cmd, target);
          break;
        case EQUALITY_DELETE:
          target.newRowDelta().addDeletes(
                  org.apache.iceberg.FileMetadata.deleteFileBuilder(target.spec())
                      .ofEqualityDeletes(1)
                      .withPath(written(target, names + "eq" + nextFile++ + ".parquet"))
                      .withFileSizeInBytes(10)
                      .withRecordCount(1)
                      .withPartitionPath(partitionPath(target.spec(), cmd.c))
                      .build())
              .commit();
          break;
        case REWRITE_FILES:
          List<DataFile> rewritten = liveFiles(target);
          if (rewritten.isEmpty()) {
            throw new NotApplicable("no live data file");
          }
          DataFile compacted = rewritten.get(cmd.b % rewritten.size());
          org.apache.iceberg.RewriteFiles rewrite =
              target.newRewrite().validateFromSnapshot(target.currentSnapshot().snapshotId());
          if (cmd.c % 2 == 1) {
            // a compaction that keeps its starting sequence number, as Spark's does by default
            rewrite.dataSequenceNumber(target.currentSnapshot().sequenceNumber());
          }
          rewrite
              .deleteFile(compacted)
              .addFile(DataFiles.builder(target.specs().get(compacted.specId()))
                  .withPath(written(target, names + "r" + nextFile++ + ".parquet"))
                  .withFileSizeInBytes(10)
                  .withRecordCount(compacted.recordCount())
                  .withPartition(compacted.partition())
                  .withMetrics(catMetrics(compacted.recordCount(), cat(compacted)))
                  .build())
              .commit();
          break;
        case OVERWRITE:
          org.apache.iceberg.OverwriteFiles everything =
              target.newOverwrite().overwriteByRowFilter(Expressions.alwaysTrue());
          newFiles(target, cmd).forEach(everything::addFile);
          everything.commit();
          break;
        case REPLACE_PARTITIONS:
          org.apache.iceberg.ReplacePartitions replace = target.newReplacePartitions();
          newFiles(target, cmd).forEach(replace::addFile);
          if (cmd.b % 2 == 1 && target.currentSnapshot() != null) {
            replace.validateFromSnapshot(target.currentSnapshot().snapshotId())
                .validateNoConflictingData()
                .validateNoConflictingDeletes();
          }
          replace.commit();
          break;
        case OVERWRITE_PARTITION:
          org.apache.iceberg.expressions.Expression partition = inPartition(cmd.c);
          org.apache.iceberg.OverwriteFiles overwrite =
              target.newOverwrite().overwriteByRowFilter(partition);
          newFiles(target, cmd).forEach(overwrite::addFile);
          if (target.currentSnapshot() != null) {
            overwrite.validateFromSnapshot(target.currentSnapshot().snapshotId());
          }
          overwrite.conflictDetectionFilter(partition).validateNoConflictingDeletes();
          if (cmd.b % 2 == 0) {
            overwrite.validateNoConflictingData();
          }
          overwrite.commit();
          break;
        case RETENTION:
          String retained = cmd.b % 2 == 0 ? org.apache.iceberg.SnapshotRef.MAIN_BRANCH : ref(cmd.b);
          target.manageSnapshots()
              .setMinSnapshotsToKeep(retained, cmd.c % 3 + 1)
              .setMaxSnapshotAgeMs(retained, (cmd.c + 1) * 3_600_000L)
              .commit();
          break;
        case LONG_OVERWRITE:
          org.apache.iceberg.expressions.Expression overwritten = inPartition(cmd.c);
          org.apache.iceberg.OverwriteFiles job =
              target.newOverwrite().overwriteByRowFilter(overwritten);
          newFiles(target, cmd).forEach(job::addFile);
          Snapshot read = target.currentSnapshot();
          if (read != null) {
            job.validateFromSnapshot(
                read.parentId() != null ? read.parentId() : read.snapshotId());
          }
          job.conflictDetectionFilter(overwritten).validateNoConflictingDeletes();
          if (cmd.b % 2 == 0) {
            job.validateNoConflictingData();
          }
          job.commit();
          break;
        case MERGE_ROW_DELTA:
          org.apache.iceberg.FileScanTask updatedTask = pickLive(target, cmd.b);
          DataFile updated = updatedTask.file();
          org.apache.iceberg.expressions.Expression updatedPartition =
              Expressions.equal("cat", cat(updated));
          org.apache.iceberg.RowDelta merge = target.newRowDelta();
          // a writer merges the file's deletion vector into the new one, which replaces it
          for (org.apache.iceberg.DeleteFile previous : updatedTask.deletes()) {
            if (previous.format() == org.apache.iceberg.FileFormat.PUFFIN) {
              merge.removeDeletes(previous);
            }
          }
          merge
              .addDeletes(positionDelete(target, updated))
              .addRows(newFile(target, cat(updated) - 1))
              .validateFromSnapshot(target.currentSnapshot().snapshotId())
              .conflictDetectionFilter(updatedPartition)
              .validateDataFilesExist(List.of(updated.location()))
              .validateDeletedFiles()
              .validateNoConflictingDeleteFiles();
          if (cmd.c % 2 == 0) {
            merge.validateNoConflictingDataFiles();
          }
          merge.commit();
          break;
        case INSERT_ROW_DELTA:
          org.apache.iceberg.RowDelta insert = target.newRowDelta();
          newFiles(target, cmd).forEach(insert::addRows);
          if (target.currentSnapshot() != null) {
            insert.validateFromSnapshot(target.currentSnapshot().snapshotId());
          }
          insert.conflictDetectionFilter(inPartition(cmd.c)).validateNoConflictingDataFiles()
              .commit();
          break;
        case REMOVE_ROW_DELTA:
          int removedCat = Math.floorMod(cmd.c, 4) + 1;
          List<DataFile> inPartition = new ArrayList<>();
          for (DataFile file : liveFiles(target)) {
            if (cat(file) == removedCat) {
              inPartition.add(file);
            }
          }
          if (inPartition.isEmpty()) {
            throw new NotApplicable("no live data file in partition " + (removedCat - 1));
          }
          DataFile removedFile = inPartition.get(Math.floorMod(cmd.b, inPartition.size()));
          org.apache.iceberg.RowDelta removal = target.newRowDelta()
              .removeRows(removedFile)
              .addDeletes(
                  org.apache.iceberg.FileMetadata.deleteFileBuilder(
                          target.specs().get(removedFile.specId()))
                      .ofEqualityDeletes(1)
                      .withPath(written(target, names + "eq" + nextFile++ + ".parquet"))
                      .withFileSizeInBytes(10)
                      .withRecordCount(1)
                      .withPartition(removedFile.partition())
                      .build())
              .validateFromSnapshot(target.currentSnapshot().snapshotId())
              .conflictDetectionFilter(inPartition(cmd.c))
              .validateNoConflictingDeleteFiles();
          if (cmd.a % 2 == 0) {
            removal.validateNoConflictingDataFiles();
          }
          removal.commit();
          break;
        case DELETE_PARTITION:
          target.newDelete().deleteFromRowFilter(inPartition(cmd.c)).commit();
          break;
        case CHECKPOINT_APPEND:
          String checkpoint = "cp" + cmd.b % 3;
          org.apache.iceberg.AppendFiles sink = target.newFastAppend();
          newFiles(target, cmd).forEach(sink::appendFile);
          sink.set("checkpoint", checkpoint)
              .set("sink-entry", ENTRY_TEXTS[Math.floorMod(cmd.c, ENTRY_TEXTS.length)])
              .validateWith(new org.apache.iceberg.SnapshotAncestryValidator() {
                @Override
                public boolean validate(Iterable<Snapshot> ancestors) {
                  for (Snapshot ancestor : ancestors) {
                    if (checkpoint.equals(ancestor.summary().get("checkpoint"))) {
                      return false;
                    }
                  }
                  return true;
                }

                @Override
                public String errorMessage() {
                  return "checkpoint " + checkpoint + " is already committed";
                }
              })
              .commit();
          break;
        case POSITION_DELETE:
          List<DataFile> live = new ArrayList<>();
          try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
              target.newScan().planFiles()) {
            tasks.forEach(task -> live.add(task.file()));
          } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
          }
          if (live.isEmpty()) {
            throw new NotApplicable("no live data file");
          }
          live.sort(java.util.Comparator.comparing(DataFile::location));
          DataFile data = live.get(cmd.b % live.size());
          target.newRowDelta().addDeletes(positionDelete(target, data)).commit();
          break;
        case ADD_COLUMN:
          target.updateSchema().addColumn("c" + nextValue++, Types.IntegerType.get()).commit();
          break;
        case DELETE_COLUMN:
          target.updateSchema().deleteColumn(addedColumn(target, cmd.b)).commit();
          break;
        case UPDATE_COLUMN: {
          String column = addedColumn(target, cmd.b);
          Types.NestedField field = target.schema().findField(column);
          // A schema update that changes nothing (a column already long, or optional) commits
          // nothing alone. In a table transaction, though, Iceberg's retry commits it again on the
          // table as it is, which fails it (an update made on the stale table: "refresh is
          // required"), where the transaction's record carries nothing a catalog could judge it
          // by: none can do as that retry does (the rebase oracle's R, gap plan 2.6), so a
          // transaction leaves it out
          if (inTransaction && (cmd.c % 2 == 0
              ? field.type().equals(Types.LongType.get()) : field.isOptional())) {
            throw new NotApplicable("a schema update that changes nothing");
          }
          if (cmd.c % 2 == 0) {
            target.updateSchema().updateColumn(column, Types.LongType.get()).commit();
          } else {
            target.updateSchema().makeColumnOptional(column).commit();
          }
          break;
        }
        case RENAME_COLUMN:
          target.updateSchema().renameColumn(addedColumn(target, cmd.b), "r" + nextValue++)
              .commit();
          break;
        case ADD_PARTITION_FIELD:
          switch (cmd.b % 6) {
            case 0:
              target.updateSpec().addField("cat").commit();
              break;
            case 1:
              target.updateSpec().addField(Expressions.bucket("id", 4)).commit();
              break;
            case 2:
              target.updateSpec().addField(Expressions.truncate("id", 10)).commit();
              break;
            case 3:
              target.updateSpec().addField(Expressions.day("ts")).commit();
              break;
            case 4:
              target.updateSpec().addField(Expressions.hour("ts")).commit();
              break;
            default:
              target.updateSpec().addField(Expressions.truncate("data", 3)).commit();
          }
          break;
        case REMOVE_PARTITION_FIELD:
          List<PartitionField> fields = target.spec().fields();
          if (fields.isEmpty()) {
            throw new NotApplicable("no partition field");
          }
          target.updateSpec().removeField(fields.get(cmd.b % fields.size()).name()).commit();
          break;
        case SORT_ORDER:
          org.apache.iceberg.NullOrder nulls =
              cmd.c % 2 == 0 ? org.apache.iceberg.NullOrder.NULLS_FIRST
                  : org.apache.iceberg.NullOrder.NULLS_LAST;
          switch (cmd.b % 5) {
            case 0:
              target.replaceSortOrder().asc("id", nulls).commit();
              break;
            case 1:
              target.replaceSortOrder().desc("cat", nulls).asc("id").commit();
              break;
            case 2:
              target.replaceSortOrder().asc(Expressions.bucket("id", 8), nulls).commit();
              break;
            case 3:
              target.replaceSortOrder().desc(Expressions.truncate("data", 4), nulls)
                  .asc(Expressions.day("ts")).commit();
              break;
            default:
              target.replaceSortOrder().commit(); // unsorted
          }
          break;
        case SET_PROPERTY:
          if (cmd.b % 6 == 5 && !inTransaction) { // the metadata log's bound (replay's Window)
            target.updateProperties()
                .set(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, String.valueOf(cmd.c % 4))
                .commit();
          } else if (cmd.b % 6 == 4) {
            // a column's metrics mode, which Iceberg's update checks against the schema it applies
            // to: one of the added columns (which schema changes drop and rename) if there are
            // any and c is even, else one of the table's
            List<String> columns = new ArrayList<>();
            target.schema().columns().forEach(c -> columns.add(c.name()));
            String column = cmd.c % 2 == 0 && columns.size() > 3
                ? addedColumn(target, cmd.c / 2) : columns.get(cmd.c % columns.size());
            target.updateProperties()
                .set(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + column,
                    cmd.c % 4 < 2 ? "counts" : "full")
                .commit();
          } else {
            target.updateProperties().set("k" + cmd.b % 3, "v" + nextValue++).commit();
          }
          break;
        case REMOVE_PROPERTY:
          boolean bound = cmd.b % 6 == 5 && !inTransaction;
          target.updateProperties()
              .remove(bound ? TableProperties.METADATA_PREVIOUS_VERSIONS_MAX
                  : cmd.b % 4 == 3 ? "big" : "k" + cmd.b % 3)
              .commit();
          break;
        case CREATE_BRANCH:
          target.manageSnapshots().createBranch(ref(cmd.b), pick(snapshots, cmd.c).snapshotId())
              .commit();
          break;
        case CREATE_TAG:
          target.manageSnapshots().createTag(tag(cmd.b), pick(snapshots, cmd.c).snapshotId())
              .commit();
          break;
        case REMOVE_REF:
          List<String> refs = new ArrayList<>(target.refs().keySet());
          refs.remove("main");
          if (refs.isEmpty()) {
            throw new NotApplicable("no ref to remove");
          }
          refs.sort(String::compareTo);
          String removed = refs.get(cmd.b % refs.size());
          if (target.refs().get(removed).isBranch()) {
            target.manageSnapshots().removeBranch(removed).commit();
          } else {
            target.manageSnapshots().removeTag(removed).commit();
          }
          break;
        case FAST_FORWARD:
          if (cmd.c % 2 == 0) {
            target.manageSnapshots().fastForwardBranch("main", ref(cmd.b)).commit();
          } else {
            target.manageSnapshots().fastForwardBranch(ref(cmd.b), "main").commit();
          }
          break;
        case ROLLBACK:
          target.manageSnapshots().rollbackTo(pick(snapshots, cmd.b).snapshotId()).commit();
          break;
        case CHERRY_PICK:
          // A snapshot off main's history: a staged append or a branch's. The history is walked
          // through the snapshots the table still has, as they are picked from: past one expired
          // since, a paging catalog's lazy history has no parent to walk to, where an unpaged
          // handle's has, so an older main snapshot the table still keeps (a tag's, a branch's
          // ancestor) would count as off main in one and not in the other (soak main15c-a3f5-s-5)
          java.util.Set<Long> mainHistory = new java.util.HashSet<>();
          if (target.currentSnapshot() != null) {
            for (Snapshot s : org.apache.iceberg.util.SnapshotUtil.ancestorsOf(
                target.currentSnapshot().snapshotId(),
                id -> still == null || still.contains(id) ? target.snapshot(id) : null)) {
              mainHistory.add(s.snapshotId());
            }
          }
          List<Snapshot> off = new ArrayList<>();
          snapshots.forEach(s -> {
            if (!mainHistory.contains(s.snapshotId())) {
              off.add(s);
            }
          });
          target.manageSnapshots().cherrypick(pick(off, cmd.b).snapshotId()).commit();
          break;
        case EXPIRE_SNAPSHOTS:
          // Every snapshot is old enough: the wall clock is not consulted, since after a step back
          // "now" would precede the snapshots stamped just before the step (ClockSteps), and two
          // runs of one schedule would expire different snapshots. Half of them clean up the files
          // the expired snapshots alone reach, which must spare every file a snapshot still does
          // (TableViews.logical's "files gone"; a merged expiry cleans up on its base).
          target.expireSnapshots()
              .expireOlderThan(Long.MAX_VALUE)
              .retainLast(cmd.b % 3 + 1)
              .cleanExpiredFiles(cmd.c / 2 % 2 == 1)
              .cleanExpiredMetadata(cmd.c % 2 == 0)
              .commit();
          break;
        case SET_LOCATION:
          target.updateLocation().setLocation("mem:///loc" + nextValue++).commit();
          break;
        case UPGRADE:
          target.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();
          break;
        case BIG_PROPERTY:
          java.util.Random random = new java.util.Random(nextValue++);
          StringBuilder big = new StringBuilder();
          for (int i = 0; i < 3000; i++) {
            big.append((char) ('!' + random.nextInt(90)));
          }
          target.updateProperties().set("big", big.toString()).commit();
          break;
        case STATISTICS:
          // A removal drops a file the table has (one of a snapshot with none commits nothing);
          // with c % 4 == 3 another snapshot's is set in the same commit, so its delta has an
          // update besides the removal (a delta that lost a lone removal would be empty: full mode)
          Set<Long> measured = new HashSet<>();
          target.statisticsFiles().forEach(file -> measured.add(file.snapshotId()));
          Snapshot dropped = cmd.c % 2 == 1 ? pickAmong(snapshots, measured, cmd.b) : null;
          if (dropped != null) {
            org.apache.iceberg.UpdateStatistics update =
                target.updateStatistics().removeStatistics(dropped.snapshotId());
            Snapshot remeasured = cmd.c % 4 == 3 ? pickOther(snapshots, dropped, cmd.a) : null;
            if (remeasured != null) {
              update.setStatistics(statisticsFile(remeasured));
            }
            update.commit();
          } else {
            target.updateStatistics().setStatistics(statisticsFile(pick(snapshots, cmd.b)))
                .commit();
          }
          break;
        case PARTITION_STATISTICS:
          Set<Long> partitioned = new HashSet<>();
          target.partitionStatisticsFiles().forEach(file -> partitioned.add(file.snapshotId()));
          Snapshot unpartitioned = cmd.c % 2 == 1 ? pickAmong(snapshots, partitioned, cmd.b) : null;
          if (unpartitioned != null) {
            org.apache.iceberg.UpdatePartitionStatistics update =
                target.updatePartitionStatistics()
                    .removePartitionStatistics(unpartitioned.snapshotId());
            Snapshot repartitioned =
                cmd.c % 4 == 3 ? pickOther(snapshots, unpartitioned, cmd.a) : null;
            if (repartitioned != null) {
              update.setPartitionStatistics(partitionStatisticsFile(repartitioned));
            }
            update.commit();
          } else {
            target.updatePartitionStatistics()
                .setPartitionStatistics(partitionStatisticsFile(pick(snapshots, cmd.b)))
                .commit();
          }
          break;
        default:
          throw new IllegalStateException("Unknown kind " + cmd.kind);
      }
    }

    /** A replace transaction to one of three schemas and specs, with an append if b is odd. */
    private void replace(Cmd cmd) {
      Schema schema =
          cmd.a % 2 == 0
              ? SCHEMA
              : new Schema(
                  required(1, "id", Types.IntegerType.get()),
                  optional(2, "data", Types.StringType.get()),
                  optional(3, "cat", Types.IntegerType.get()),
                  optional(4, "extra", Types.LongType.get()));
      PartitionSpec spec =
          cmd.c % 3 == 0
              ? PartitionSpec.unpartitioned()
              : cmd.c % 3 == 1
                  ? PartitionSpec.builderFor(schema).identity("cat").build()
                  : PartitionSpec.builderFor(schema).bucket("id", 4).build();
      Catalog.TableBuilder builder =
          catalog.buildTable(id, schema).withPartitionSpec(spec)
              .withSortOrder(cmd.a % 3 == 0 ? SortOrder.unsorted()
                  : SortOrder.builderFor(schema).asc("id").build());
      Transaction replace = builder.replaceTransaction();
      if (cmd.b % 2 == 1) {
        replace.newFastAppend().appendFile(newFile(replace.table(), cmd.c)).commit();
      }
      replace.commitTransaction();
    }

    /** A {@link Kind#DELETE_BY_NAME}: the files it names, and how it deletes them. */
    private void deleteByName(Cmd cmd, Table target) {
      List<DataFile> live = liveFiles(target);
      List<DataFile> named = new ArrayList<>();
      if (cmd.b % 3 != 1 && !live.isEmpty()) {
        named.add(live.get(cmd.c % live.size()));
      }
      if (cmd.b % 3 != 0) {
        String name = othersNames.get(cmd.b / 3 % othersNames.size());
        named.add(live.stream().filter(file -> file.location().equals(name)).findFirst()
            .orElseGet(() -> namedFile(target, name, cmd.c)));
      }
      if (named.isEmpty()) {
        throw new NotApplicable("no live data file");
      }
      switch (cmd.a % 4) {
        case 0:
          org.apache.iceberg.DeleteFiles byPath = target.newDelete();
          named.forEach(file -> byPath.deleteFile(file.location()));
          byPath.commit();
          break;
        case 1:
          org.apache.iceberg.DeleteFiles byFile = target.newDelete();
          named.forEach(byFile::deleteFile);
          byFile.commit();
          break;
        case 2:
          org.apache.iceberg.OverwriteFiles overwrite = target.newOverwrite();
          named.forEach(overwrite::deleteFile);
          overwrite.commit();
          break;
        default:
          org.apache.iceberg.RowDelta delta = target.newRowDelta();
          named.forEach(delta::removeRows);
          delta.commit();
      }
    }

    /**
     * A data file of one row named {@code path}, in partition {@code index % 4} of the table's
     * spec, as another writer's {@link #newFile} there: one this runner did not write.
     */
    private static DataFile namedFile(Table target, String path, int index) {
      int k = Math.floorMod(index, 4);
      return DataFiles.builder(target.spec())
          .withPath(path)
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .withPartitionPath(partitionPath(target.spec(), k))
          .withMetrics(catMetrics(1, k + 1))
          .build();
    }

    /** The live data files of the main branch, by path, with their column bounds ({@link #cat}). */
    private static List<DataFile> liveFiles(Table target) {
      List<DataFile> live = new ArrayList<>();
      try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
          target.newScan().includeColumnStats().planFiles()) {
        tasks.forEach(task -> live.add(task.file()));
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      live.sort(java.util.Comparator.comparing(DataFile::location));
      return live;
    }

    /**
     * Branch {@code index % 2}: b2 or b3, whose ref buckets differ from each other's, from main's
     * and from the tags' ({@link #tag}) at the default 16 (Iceberg's bucket hash of the name), so
     * that commits and resets on them race apart under the encodings that bucket refs.
     */
    static String ref(int index) {
      return "b" + (2 + index % 2);
    }

    /** Tag {@code index % 2}: t4 or t5, in buckets of their own as {@link #ref}'s branches. */
    static String tag(int index) {
      return "t" + (4 + index % 2);
    }

    private static String addedColumn(Table target, int index) {
      List<String> added = new ArrayList<>();
      target.schema().columns().forEach(c -> {
        if (c.fieldId() > 3) {
          added.add(c.name());
        }
      });
      if (added.isEmpty()) {
        throw new NotApplicable("no added column");
      }
      return added.get(index % added.size());
    }

    private static Snapshot pick(List<Snapshot> snapshots, int index) {
      if (snapshots.isEmpty()) {
        throw new NotApplicable("no snapshot");
      }
      return snapshots.get(index % snapshots.size());
    }

    /** The {@code index}th of {@code snapshots} whose id is in {@code ids}, cyclically, or null. */
    private static Snapshot pickAmong(List<Snapshot> snapshots, Set<Long> ids, int index) {
      List<Snapshot> among = new ArrayList<>();
      for (Snapshot s : snapshots) {
        if (ids.contains(s.snapshotId())) {
          among.add(s);
        }
      }
      return among.isEmpty() ? null : among.get(index % among.size());
    }

    /** The {@code index}th of {@code snapshots} other than {@code not}, cyclically, or null. */
    private static Snapshot pickOther(List<Snapshot> snapshots, Snapshot not, int index) {
      List<Snapshot> others = new ArrayList<>(snapshots);
      others.removeIf(s -> s.snapshotId() == not.snapshotId());
      return others.isEmpty() ? null : others.get(index % others.size());
    }

    private org.apache.iceberg.StatisticsFile statisticsFile(Snapshot measured) {
      return new org.apache.iceberg.GenericStatisticsFile(
          measured.snapshotId(), names + "stats-s" + nextFile++ + ".puffin", 100, 10,
          List.of(new org.apache.iceberg.GenericBlobMetadata(
              "apache-datasketches-theta-v1", measured.snapshotId(),
              measured.sequenceNumber(), List.of(1), Map.of("ndv", "3"))));
    }

    private org.apache.iceberg.PartitionStatisticsFile partitionStatisticsFile(
        Snapshot partitioned) {
      return org.apache.iceberg.ImmutableGenericPartitionStatisticsFile.builder()
          .snapshotId(partitioned.snapshotId())
          .path(names + "stats-p" + nextFile++ + ".parquet")
          .fileSizeInBytes(42)
          .build();
    }

    /**
     * The files a data command {@code cmd} adds: one in partition {@code cmd.c % 4} ({@link
     * #newFile}), or {@code cmd.a % 3 + 1} there with {@link #severalFiles}.
     */
    /**
     * Writes the one-byte object a data or delete file names, as an engine writes a file before it
     * commits it, so a cleanup that deletes a file a snapshot still reaches shows ({@link
     * TableViews#logical}'s "files gone").
     */
    private static String written(Table target, String path) {
      try (org.apache.iceberg.io.PositionOutputStream out =
          target.io().newOutputFile(path).createOrOverwrite()) {
        out.write(1);
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      return path;
    }

    private List<DataFile> newFiles(Table target, Cmd cmd) {
      List<DataFile> files = new ArrayList<>();
      for (int i = severalFiles ? cmd.a % 3 + 1 : 1; i > 0; i--) {
        files.add(newFile(target, cmd.c));
      }
      return files;
    }

    /**
     * A one-row file in the table's current spec, in partition {@code index % 4}: its {@code cat} is
     * {@code index % 4 + 1}, with bounds that say so, and each partition field has the value of
     * that row ({@link #partitionPath}).
     */
    DataFile newFile(Table target, int index) {
      int k = Math.floorMod(index, 4);
      return DataFiles.builder(target.spec())
          .withPath(written(target, names + "f" + nextFile++ + ".parquet"))
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .withPartitionPath(partitionPath(target.spec(), k))
          .withMetrics(catMetrics(1, k + 1))
          .build();
    }

    /** Metrics of a file of {@code records} rows whose {@code cat} is {@code cat}. */
    private static org.apache.iceberg.Metrics catMetrics(long records, int cat) {
      java.nio.ByteBuffer bound = org.apache.iceberg.types.Conversions.toByteBuffer(
          Types.IntegerType.get(), cat);
      return new org.apache.iceberg.Metrics(
          records, null, Map.of(3, records), Map.of(3, 0L), null, Map.of(3, bound),
          Map.of(3, bound));
    }

    /**
     * The {@code cat} of a file {@link #newFile} wrote: its lower bound, else 1. A scan's files
     * have their bounds only if it includes column stats.
     */
    private static int cat(DataFile file) {
      java.nio.ByteBuffer bound = file.lowerBounds() == null ? null : file.lowerBounds().get(3);
      return bound == null ? 1
          : org.apache.iceberg.types.Conversions.<Integer>fromByteBuffer(
              Types.IntegerType.get(), bound);
    }

    /** The rows of partition {@code index % 4}: those whose {@code cat} is {@code index % 4 + 1}. */
    private static org.apache.iceberg.expressions.Expression inPartition(int index) {
      return Expressions.equal("cat", Math.floorMod(index, 4) + 1);
    }

    /**
     * The scan task of a live data file of the main branch, the {@code index}-th by path, its file
     * with its column bounds ({@link #cat}).
     */
    private static org.apache.iceberg.FileScanTask pickLive(Table target, int index) {
      List<org.apache.iceberg.FileScanTask> live = new ArrayList<>();
      try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
          target.newScan().includeColumnStats().planFiles()) {
        tasks.forEach(live::add);
      } catch (java.io.IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
      if (live.isEmpty()) {
        throw new NotApplicable("no live data file");
      }
      live.sort(java.util.Comparator.comparing(t -> t.file().location()));
      return live.get(Math.floorMod(index, live.size()));
    }

    /** A position delete of one row of {@code data}: in v3, a deletion vector. */
    private org.apache.iceberg.DeleteFile positionDelete(Table target, DataFile data) {
      org.apache.iceberg.FileMetadata.Builder delete =
          org.apache.iceberg.FileMetadata.deleteFileBuilder(target.specs().get(data.specId()))
              .ofPositionDeletes()
              .withFileSizeInBytes(10)
              .withRecordCount(1)
              .withPartition(data.partition());
      if (((HasTableOperations) target).operations().current().formatVersion() >= 3) {
        delete.withFormat(org.apache.iceberg.FileFormat.PUFFIN)
            .withPath(written(target, names + "dv" + nextFile++ + ".puffin"))
            .withReferencedDataFile(data.location())
            .withContentOffset(4)
            .withContentSizeInBytes(6);
      } else {
        delete.withPath(written(target, names + "pos" + nextFile++ + ".parquet"));
      }
      return delete.build();
    }

    /**
     * The partition of a row whose {@code cat} is {@code k + 1}, as {@link #newFile} writes it: one
     * value for each transform, the k-th (a day or an hour k after the first).
     */
    private static String partitionPath(PartitionSpec spec, int k) {
      List<String> path = new ArrayList<>();
      for (PartitionField field : spec.fields()) {
        String transform = field.transform().toString();
        String value;
        if (transform.equals("identity")) {
          value = String.valueOf(k + 1);
        } else if (transform.equals("void")) {
          value = "null";
        } else if (transform.equals("day")) {
          value = java.time.LocalDate.of(2026, 10, 16).plusDays(k).toString();
        } else if (transform.equals("hour")) {
          value = java.time.LocalDateTime.of(2026, 10, 16, 3, 0).plusHours(k)
              .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd-HH"));
        } else if (transform.startsWith("truncate") && spec.schema().findType(field.sourceId())
            .typeId() == org.apache.iceberg.types.Type.TypeID.STRING) {
          value = "ab" + (char) ('c' + k);
        } else if (transform.startsWith("truncate")) {
          value = String.valueOf(10 * k);
        } else {
          value = String.valueOf(k); // a bucket of four or more
        }
        path.add(field.name() + "=" + value);
      }
      return String.join("/", path);
    }
  }
}
