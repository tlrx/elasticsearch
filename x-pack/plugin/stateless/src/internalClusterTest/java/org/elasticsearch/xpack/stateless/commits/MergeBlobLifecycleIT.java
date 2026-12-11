/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.FilterMergePolicy;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.store.IOContext;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.PrefetchMergeBlobRequest;
import org.elasticsearch.xpack.stateless.action.TransportPrefetchMergeBlobAction;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.junit.After;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.stream.Collectors.toUnmodifiableSet;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.stateless.StatelessPlugin.MERGE_BLOBS_ENABLED;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/// Tests the lifecycle of merge blobs, on a node whose merges and whose merged segment warmer are controlled by the test:
///
/// - no merge happens unless the test selects the segments to merge, with
///   [MergeBlobLifecyclePlugin#setMergeFinder(MergeFinder)];
/// - what happens to the merged segments, which the merge thread waits for, is decided by the test, with
///   [MergeBlobLifecyclePlugin#setMergedSegmentWarmer(IndexWriter.IndexReaderWarmer)], or by completing the merges held by
///   [MergeBlobLifecyclePlugin#delayMerges()].
public class MergeBlobLifecycleIT extends AbstractStatelessPluginIntegTestCase {

    /// Selects the segments that a merge merges, when the merge policy is asked for the merges to run. It is called each time the index
    /// writer looks for merges, so it must not select the same segments twice: see [#mergeSegmentsOnce(int...)].
    @FunctionalInterface
    public interface MergeFinder {

        /// @return the merges to run, or `null` if there is none
        MergePolicy.MergeSpecification findMerges(SegmentInfos segmentInfos, MergePolicy.MergeContext mergeContext) throws IOException;

        /// A finder that never selects any merge, which is the default one.
        MergeFinder NO_MERGES = (segmentInfos, mergeContext) -> null;

        /// A finder that merges, once, the segments at the given positions among the segments that are not merging, in the order of the
        /// segments of the index, as soon as there are enough of them.
        static MergeFinder mergeSegmentsOnce(int... positions) {
            final var found = new AtomicBoolean();
            return (segmentInfos, mergeContext) -> {
                final List<SegmentCommitInfo> candidates = segmentInfos.asList()
                    .stream()
                    .filter(segment -> mergeContext.getMergingSegments().contains(segment) == false)
                    .toList();
                final int required = Arrays.stream(positions).max().orElseThrow() + 1;
                if (candidates.size() < required || found.compareAndSet(false, true) == false) {
                    return null;
                }
                final var segments = new ArrayList<SegmentCommitInfo>();
                for (int position : positions) {
                    segments.add(candidates.get(position));
                }
                final var spec = new MergePolicy.MergeSpecification();
                spec.add(new MergePolicy.OneMerge(segments));
                return spec;
            };
        }
    }

    /// A merge whose merged segment reached the warmer, and that the merge thread holds until the test completes or fails it.
    ///
    /// @param segment the merged segment, which is only valid until the merge is released
    private record DelayedMerge(SegmentReader segment, PlainActionFuture<Void> release) {

        /// Releases the merge, which goes on and is committed unless it was aborted meanwhile, or ends with the given failure: a
        /// [MergePolicy.MergeAbortedException] aborts the merge, which is discarded, and any other failure fails the merge, and with
        /// it the engine.
        ///
        /// @param exception the failure that ends the merge, or `null` to let it go on
        void complete(@Nullable Exception exception) {
            if (exception == null) {
                release.onResponse(null);
            } else {
                release.onFailure(exception);
            }
        }
    }

    /// A warmer that holds each merge that reaches it, until the test completes it. Merges are handed one by one to the test, in the
    /// order they arrive, with [#awaitMerge()], which waits for the next merge to arrive without polling.
    public static final class DelayedMerges implements IndexWriter.IndexReaderWarmer {

        private final BlockingQueue<DelayedMerge> queue = new LinkedBlockingQueue<>();

        @Override
        public void warm(LeafReader reader) throws IOException {
            // assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.MERGE);
            final var merge = new DelayedMerge(Lucene.segmentReader(reader), new PlainActionFuture<>());
            queue.add(merge);
            try {
                merge.release().get();
                System.out.println();
            } catch (Exception e) {
                // a MergeAbortedException, which is an IOException, aborts the merge, any other failure fails it
                if (e.getCause() instanceof IOException ioException) {
                    throw ioException;
                }
                if (e.getCause() instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw new IOException(e.getCause());
            }
        }

        /// Waits for the next merge to arrive, which is the oldest that was not handed to the test yet.
        DelayedMerge awaitMerge() throws InterruptedException {
            final var merge = queue.poll(SAFE_AWAIT_TIMEOUT.millis(), TimeUnit.MILLISECONDS);
            assertNotNull("no merge arrived in " + SAFE_AWAIT_TIMEOUT, merge);
            return merge;
        }

        /// @return the number of merges that arrived and that the test did not take with [#awaitMerge()] yet
        int pendingMerges() {
            return queue.size();
        }
    }

    /// The plugin that lets the test choose which segments are merged, and what happens to the merged segments.
    public static class MergeBlobLifecyclePlugin extends TestUtils.StatelessPluginWithTrialLicense {

        private static volatile MergeFinder mergeFinder = MergeFinder.NO_MERGES;
        private static volatile IndexWriter.IndexReaderWarmer mergedSegmentWarmer = reader -> {};

        public MergeBlobLifecyclePlugin(Settings settings) {
            super(settings);
        }

        @Override
        public List<ActionHandler> getActions() {
            var actions = new ArrayList<ActionHandler>(super.getActions());
            actions.add(new ActionHandler(TransportPrefetchMergeBlobAction.TYPE, TransportPrefetchMergeBlobAction.class));
            return actions;
        }

        static void setMergeFinder(MergeFinder finder) {
            mergeFinder = finder;
        }

        static void setMergedSegmentWarmer(IndexWriter.IndexReaderWarmer warmer) {
            mergedSegmentWarmer = warmer;
        }

        /// Holds the merges that reach the warmer, to complete them from the test.
        static DelayedMerges delayMerges() {
            final var delayedMerges = new DelayedMerges();
            setMergedSegmentWarmer(delayedMerges);
            return delayedMerges;
        }

        static void reset() {
            mergeFinder = MergeFinder.NO_MERGES;
            mergedSegmentWarmer = reader -> {};
        }

        @Override
        protected MergePolicy getMergePolicy(EngineConfig engineConfig) {
            return new FilterMergePolicy(super.getMergePolicy(engineConfig)) {
                @Override
                public MergeSpecification findMerges(MergeTrigger mergeTrigger, SegmentInfos segmentInfos, MergeContext mergeContext)
                    throws IOException {
                    return mergeFinder.findMerges(segmentInfos, mergeContext);
                }
            };
        }

        @Override
        protected IndexWriter.IndexReaderWarmer mergedSegmentWarmer(ShardId shardId) {
            // the warmer of the test can change while the engine of the shard is running
            return reader -> mergedSegmentWarmer.warm(reader);
        }
    }

    /// The result of [#uploadMergeBlob]
    private record UploadedMergeBlob(
        MergeBlob blob,
        Map<String, BlobLocation> locations,
        int size,
        StatelessCommitService.ShardCommitState.BlobReference reference
    ) {}

    /// Simulates the upload of the merge blob of a merged segment, which the merge thread does from the merged segment warmer: the files of
    /// the merged segment are written back to back in a single blob of the object store, then the merge blob is tracked by the commit
    /// service and the given search nodes are registered on it.
    ///
    /// TODO(merge-blobs) replace with the real upload once it is implemented
    private UploadedMergeBlob uploadMergeBlob(SegmentReader segment, String indexNode, IndexShard indexShard, Set<String> searchNodeIds)
        throws IOException {
        final var shardId = indexShard.shardId();
        final var segmentInfo = segment.getSegmentInfo();
        final var indexDirectory = IndexDirectory.unwrapDirectory(segment.directory());
        final var mergeBlob = new MergeBlob(MergeBlob.blobName(segmentInfo.info.getId()), indexShard.getOperationPrimaryTerm());
        final var locations = new HashMap<String, BlobLocation>();
        final var content = new ByteArrayOutputStream();
        for (var file : segmentInfo.files()) {
            final byte[] fileContent = new byte[Math.toIntExact(indexDirectory.fileLength(file))];
            try (var input = indexDirectory.openInput(file, IOContext.READONCE)) {
                input.readBytes(fileContent, 0, fileContent.length);
            }
            locations.put(file, new BlobLocation(mergeBlob, content.size(), fileContent.length));
            content.write(fileContent);
        }
        // the merge thread is not allowed to write blobs
        final var threadPool = internalCluster().getInstance(ThreadPool.class, indexNode);
        safeAwait(
            (ActionListener<Void> listener) -> threadPool.generic()
                .execute(
                    ActionRunnable.run(
                        listener,
                        () -> getObjectStoreService(indexNode).getProjectBlobContainer(shardId, mergeBlob.primaryTerm())
                            .writeBlob(OperationPurpose.INDICES, mergeBlob.blobName(), new BytesArray(content.toByteArray()), true)
                    )
                )
        );
        final var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        final var reference = commitService.getSafe(shardId).createBlobReference(mergeBlob, locations, searchNodeIds);
        return new UploadedMergeBlob(mergeBlob, locations, content.size(), reference);
    }

    @Override
    protected boolean injectMergeBlobs() {
        return !MERGE_BLOBS_ENABLED && super.injectMergeBlobs();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(MergeBlobLifecyclePlugin.class);
        return plugins;
    }

    @Override
    protected Settings.Builder nodeSettings() {
        // Keeps the VBCC open, so that the commits created by the refreshes of the test are all appended to the same VBCC until the test
        // flushes it
        return super.nodeSettings().put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_VBCC_MAX_AGE.getKey(), TimeValue.timeValueDays(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_MONITOR_INTERVAL.getKey(), TimeValue.timeValueDays(1))
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 100)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings());
    }

    @After
    public void resetPlugin() {
        MergeBlobLifecyclePlugin.reset();
    }

    /// The segments that the test selects are the only ones that are merged, and each merged segment reaches the warmer of the test,
    /// which holds the merge until the test completes it, with or without a failure. Successive merges are handed to the test in the order they arrive.
    public void testSelectedSegmentsAreMergedAndReachTheWarmer() throws Exception {
        assumeTrue("merge blobs are not enabled", MERGE_BLOBS_ENABLED);
        final var indexNode = startMasterAndIndexNode();
        final int numReplicas = randomIntBetween(0, 3);
        final Set<String> searchNodeIds = startSearchNodes(numReplicas).stream()
            .map(ESIntegTestCase::getNodeId)
            .collect(toUnmodifiableSet());
        ensureStableCluster(1 + numReplicas);
        final String indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, numReplicas).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build()
        );
        ensureGreen(indexName);

        final var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        final var indexShard = findIndexShard(indexName);
        final var shardId = indexShard.shardId();
        final var merges = MergeBlobLifecyclePlugin.delayMerges();

        // create some segments
        for (int i = 0; i < 3; i++) {
            indexDocs(indexName, randomIntBetween(50, 200));
            flush(indexName);
        }

        // no merges yet
        assertThat(indexShard.mergeStats().getTotal(), equalTo(0L));
        assertThat(indexShard.mergeStats().getCurrent(), equalTo(0L));
        assertThat(merges.pendingMerges(), equalTo(0));

        // allows merging the first and last segments
        MergeBlobLifecyclePlugin.setMergeFinder(MergeFinder.mergeSegmentsOnce(0, 2));

        // create a new segment to kick off the merge policy
        indexDocs(indexName, randomIntBetween(50, 200));
        flush(indexName);

        // waits for the new merge to reach the warmer
        var merge = merges.awaitMerge();
        assertThat(indexShard.mergeStats().getTotal(), equalTo(0L));
        assertThat(indexShard.mergeStats().getCurrent(), equalTo(1L));
        assertThat(merges.pendingMerges(), equalTo(0));

        // check that files of the new merge segment exist on disk as non-uploaded local files
        var segmentCommitInfo = merge.segment().getSegmentInfo();
        var indexDirectory = IndexDirectory.unwrapDirectory(merge.segment.directory());
        var indexPath = indexShard.shardPath().resolveIndex();
        var cacheDirectory = BlobStoreCacheDirectory.unwrapDirectory(merge.segment.directory());
        assertThat(cacheDirectory, notNullValue());

        var mergeFiles = new HashSet<String>();
        for (var mergeFile : segmentCommitInfo.files()) {
            assertThat(cacheDirectory.containsFile(mergeFile), equalTo(false));
            assertThat(Files.exists(indexPath.resolve(mergeFile)), equalTo(true));
            assertThat(indexDirectory.fileLength(mergeFile), greaterThan(0L));
            assertThat(commitService.getBlobLocation(shardId, mergeFile), nullValue());
            mergeFiles.add(mergeFile);
        }

        // check that the files of the new merge segment are not uploaded yet: the merge blob does not exist in the object store, and the
        // commit service does not track any merge blob
        final var mergeBlob = new MergeBlob(MergeBlob.blobName(segmentCommitInfo.info.getId()), indexShard.getOperationPrimaryTerm());
        final var shardContainer = getObjectStoreService(indexNode).getProjectBlobContainer(shardId, mergeBlob.primaryTerm());
        assertThat(shardContainer.blobExists(OperationPurpose.INDICES, mergeBlob.blobName()), equalTo(false));
        assertThat(commitService.getSafe(shardId).getBlobReferenceMap().containsKey(mergeBlob), equalTo(false));
        assertThat(commitService.getSafe(shardId).getPendingMergeBlobReferences().isEmpty(), equalTo(true));

        // check that files of the new merge segment are not published in a commit yet
        try (var indexCommitRef = indexShard.acquireLastIndexCommit(false)) {
            for (var commitFile : indexCommitRef.getIndexCommit().getFileNames()) {
                assertThat(mergeFiles.contains(commitFile), equalTo(false));
            }
        }

        // Simulates the upload of the merge blob, which the merge thread does while it is held by the warmer
        final var uploaded = uploadMergeBlob(merge.segment(), indexNode, indexShard, searchNodeIds);
        final var mergeBlobLocations = uploaded.locations();
        final var mergeBlobContentSize = uploaded.size();
        final var mergeBlobReference = uploaded.reference();
        assertThat(shardContainer.blobExists(OperationPurpose.INDICES, mergeBlob.blobName()), equalTo(true));

        // the merge blob is tracked, retained until a commit includes the merged segment, and the files of the merged segment are located
        // in it
        assertThat(commitService.getSafe(shardId).getBlobReferenceMap().get(mergeBlob), sameInstance(mergeBlobReference));
        assertThat(commitService.getSafe(shardId).getPendingMergeBlobReferences().contains(mergeBlobReference), equalTo(true));
        assertThat(mergeBlobReference.firstReferencingBcc(), nullValue());
        // the search nodes that are about to be asked to prefetch the merge blob are registered on it
        assertThat(mergeBlobReference.getSearchNodes(), equalTo(searchNodeIds));

        for (var mergeFile : mergeFiles) {
            // Merge files have a blob location now
            assertThat(commitService.getBlobLocation(shardId, mergeFile), equalTo(mergeBlobLocations.get(mergeFile)));
            // Merge files are kept on disk until a BCC that references the merge blob is uploaded
            assertThat(cacheDirectory.containsFile(mergeFile), equalTo(false));
            assertThat(Files.exists(indexPath.resolve(mergeFile)), equalTo(true));
            assertThat(indexDirectory.fileLength(mergeFile), equalTo(mergeBlobLocations.get(mergeFile).fileLength()));
        }

        final boolean createCommitAfterMergeUpload = randomBoolean();
        if (createCommitAfterMergeUpload) {
            int n = randomIntBetween(1, 3);
            for (int i = 0; i < n; i++) {
                indexDocs(indexName, randomIntBetween(50, 200));
                refresh(indexName);
            }
        }

        try (var indexCommitRef = indexShard.acquireLastIndexCommit(false)) {
            for (var commitFile : indexCommitRef.getIndexCommit().getFileNames()) {
                assertThat(mergeFiles.contains(commitFile), equalTo(false));
            }
        }

        // if a BCC was created after the merge upload but before prefetching is completed, it doesn't reference any of the new merge files
        // yet
        assertThat(mergeBlobReference.firstReferencingBcc(), nullValue());
        // and its commit notification neither retains nor releases the search nodes of a merge blob that is in no commit
        assertThat(mergeBlobReference.getSearchNodes(), equalTo(searchNodeIds));
        if (createCommitAfterMergeUpload) {
            var bcc = commitService.getLatestUploadedBcc(indexShard.shardId());
            Set<String> bccAllInternalFiles = bcc.getAllInternalFiles();
            for (var mergeFile : mergeFiles) {
                assertThat(bccAllInternalFiles.contains(mergeFile), equalTo(false));
            }
        }

        // The merge thread, which is held by the warmer, asks the search shards to prefetch the merge blob once it is uploaded.
        // TODO(merge-blobs) replace with the real request once it is sent by the indexing shard
        if (numReplicas > 0) {
            final var shardRoutingTable = clusterService().state().routingTable().shardRoutingTable(shardId);
            final var prefetchRequest = new PrefetchMergeBlobRequest(shardRoutingTable, mergeBlob, mergeBlobContentSize, null);
            client(indexNode).execute(TransportPrefetchMergeBlobAction.TYPE, prefetchRequest).actionGet();
            // the search nodes stay registered until they are released
            assertThat(mergeBlobReference.getSearchNodes(), equalTo(searchNodeIds));
        }
        // once the search nodes responded, they are released: no search node retains the merge blob, but it can still be registered again
        mergeBlobReference.releaseSearchNodes(searchNodeIds);
        assertThat(mergeBlobReference.getSearchNodes(), equalTo(Set.of()));

        final boolean abortMergeAfterMergeUpload = randomBoolean();
        if (abortMergeAfterMergeUpload) {
            merge.complete(new MergePolicy.MergeAbortedException("Drop merge after upload"));
        } else {
            merge.complete(null);
        }

        // waits for the merge thread to complete
        assertBusy(() -> assertThat(indexShard.mergeStats().getCurrent(), equalTo(0L)));

        if (abortMergeAfterMergeUpload) {
            // the aborted merge is discarded: its segment is not published in a commit
            try (var indexCommitRef = indexShard.acquireLastIndexCommit(false)) {
                for (var commitFile : indexCommitRef.getIndexCommit().getFileNames()) {
                    assertThat(mergeFiles.contains(commitFile), equalTo(false));
                }
            }

            // the merge blob that was uploaded for the aborted merge is released, which no longer tracks it nor locates its files
            assertBusy(() -> {
                assertThat(commitService.getSafe(shardId).getBlobReferenceMap().containsKey(mergeBlob), equalTo(false));
                assertThat(commitService.getSafe(shardId).getPendingMergeBlobReferences().contains(mergeBlobReference), equalTo(false));
                for (var mergeFile : mergeFiles) {
                    assertThat(commitService.getBlobLocation(shardId, mergeFile), nullValue());
                }
            });
            assertThat(mergeBlobReference.hasReferences(), equalTo(false));
            return;
        }

        // publishes the merged segment in a commit
        assertThat(mergeBlobReference.firstReferencingBcc(), nullValue());
        refresh(indexName);

        // the commit references the files of the merged segment in the merge blob, instead of copying them in the VBCC
        var virtualBcc = commitService.getCurrentVirtualBcc(shardId);
        for (var mergeFile : mergeFiles) {
            assertThat(virtualBcc.getInternalLocations().containsKey(mergeFile), equalTo(false));
            assertThat(virtualBcc.lastCompoundCommit().commitFiles().get(mergeFile), equalTo(mergeBlobLocations.get(mergeFile)));
        }

        // once the VBCC is uploaded, the cache directory serves the files of the merged segment from the merge blob
        flush(indexName);
        // and the notification of the uploaded BCC registers the search nodes again on the merge blob that its commit references
        assertBusy(() -> assertThat(mergeBlobReference.getSearchNodes(), equalTo(searchNodeIds)));
        assertBusy(() -> {
            final var cachedLocations = cacheDirectory.getBlobFileRanges().stream().map(BlobFileRanges::blobLocation).toList();
            for (var mergeFile : mergeFiles) {
                assertThat(cacheDirectory.containsFile(mergeFile), equalTo(true));
                assertThat(cachedLocations.contains(mergeBlobLocations.get(mergeFile)), equalTo(true));
            }
        });

        // the local files are released, and the merge blob is now retained by a BCC rather than pending
        assertBusy(() -> {
            for (var mergeFile : mergeFiles) {
                assertThat(mergeFile + " should not be on disk anymore", Files.exists(indexPath.resolve(mergeFile)), equalTo(false));
            }
        });
        assertThat(commitService.getSafe(shardId).getPendingMergeBlobReferences().contains(mergeBlobReference), equalTo(false));
        assertThat(mergeBlobReference.firstReferencingBcc(), equalTo(virtualBcc.blob()));
        assertThat(commitService.getSafe(shardId).getBlobReferenceMap().get(mergeBlob), sameInstance(mergeBlobReference));
        // the local files are released, so the merge blob is now retained by the search nodes registered by the commit notification
        // (and the BCC that references it), and the response of the search nodes does not release it as the BCC is in use
        assertThat(mergeBlobReference.hasReferences(), equalTo(true));
        assertThat(mergeBlobReference.getSearchNodes(), equalTo(searchNodeIds));

        // Randomly, a local reader is opened on the commit that references the merge blob, and is kept until the merge blob is expected to
        // be only retained by it
        final boolean holdLocalReader = randomBoolean();
        final Releasable heldReader = Releasables.releaseOnce(
            holdLocalReader ? indexShard.acquireSearcher("MergeBlobLifecycleIT") : () -> {}
        );
        try {
            // creates more segments, commits and BCCs, randomly
            for (int i = 0, rounds = randomIntBetween(2, 6); i < rounds; i++) {
                indexDocs(indexName, randomIntBetween(50, 200));
                final int action = randomIntBetween(0, 2);
                if (action == 0) {
                    refresh(indexName);
                } else if (action == 1) {
                    flush(indexName);
                }
            }

            // The latest commits still reference the merge blob: the notification of the last BCC keeps the search nodes registered on it
            flush(indexName);
            assertBusy(() -> assertThat(mergeBlobReference.getSearchNodes(), equalTo(searchNodeIds)));

            // A force merge merges the merged segment away: no new commit references the merge blob anymore. Merges are not held anymore.
            MergeBlobLifecyclePlugin.setMergeFinder(MergeFinder.NO_MERGES);
            // The merged segment of the force merge is uploaded in a merge blob too, without being held.
            MergeBlobLifecyclePlugin.setMergedSegmentWarmer(
                reader -> uploadMergeBlob(Lucene.segmentReader(reader), indexNode, indexShard, searchNodeIds)
            );
            assertNoFailures(client().admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).get());
            refresh(indexName);
            // The BCC that is uploaded and notified does not reference the merge blob: once the search nodes use it, they release the
            // merge blob
            flush(indexName);
            try (var indexCommitRef = indexShard.acquireLastIndexCommit(false)) {
                for (var commitFile : indexCommitRef.getIndexCommit().getFileNames()) {
                    assertThat(mergeFiles.contains(commitFile), equalTo(false));
                }
            }

            if (holdLocalReader) {
                // The local reader still uses the files of the merge blob, so the merge blob is retained until the reader is released
                assertThat(commitService.getSafe(shardId).getBlobReferenceMap().get(mergeBlob), sameInstance(mergeBlobReference));
                heldReader.close();
            }
        } finally {
            heldReader.close();
        }

        // Nothing retains the merge blob anymore: it is released, and the commit service does not locate its files anymore
        assertBusy(() -> {
            assertThat(mergeBlobReference.getSearchNodes(), nullValue());
            assertThat(commitService.getSafe(shardId).getBlobReferenceMap().containsKey(mergeBlob), equalTo(false));
            for (var mergeFile : mergeFiles) {
                assertThat(commitService.getBlobLocation(shardId, mergeFile), nullValue());
                assertThat(Files.exists(indexPath.resolve(mergeFile)), equalTo(false));
            }
        });
    }
}
