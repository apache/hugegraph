/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hugegraph.backend.page;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Function;

import org.apache.commons.lang.NotImplementedException;
import org.apache.hugegraph.id.Id;
import org.apache.hugegraph.query.ConditionQuery;
import org.apache.hugegraph.query.Query;
import org.apache.hugegraph.backend.query.QueryBatch;
import org.apache.hugegraph.backend.store.BackendEntry;
import org.apache.hugegraph.iterator.CIter;
import org.apache.hugegraph.iterator.Metadatable;
import org.apache.hugegraph.util.E;
import org.apache.tinkerpop.gremlin.structure.util.CloseableIterator;

public abstract class IdHolder {

    protected final Query query;
    private final boolean keepOrder;
    protected boolean exhausted;

    public IdHolder(Query query) {
        this(query, false);
    }

    public IdHolder(Query query, boolean keepOrder) {
        E.checkNotNull(query, "query");
        this.query = query;
        this.keepOrder = keepOrder;
        this.exhausted = false;
    }

    public Query query() {
        return this.query;
    }

    public boolean keepOrder() {
        return this.keepOrder;
    }

    @Override
    public String toString() {
        return String.format("%s{origin:%s,final:%s}",
                             this.getClass().getSimpleName(),
                             this.query.originQuery(), this.query);
    }

    public abstract boolean paging();

    public abstract Set<Id> all();

    public abstract PageIds fetchNext(String page, long pageSize);

    public static class FixedIdHolder extends IdHolder {

        // Used by Joint Index
        private final Set<Id> ids;

        public FixedIdHolder(Query query, Set<Id> ids) {
            super(query);
            E.checkArgumentNotNull(ids, "The ids can't be null");
            this.ids = ids;
        }

        @Override
        public boolean paging() {
            return false;
        }

        @Override
        public Set<Id> all() {
            return this.ids;
        }

        @Override
        public PageIds fetchNext(String page, long pageSize) {
            throw new NotImplementedException("FixedIdHolder.fetchNext");
        }
    }

    public static class PagingIdHolder extends IdHolder {

        private final Function<ConditionQuery, PageIds> fetcher;

        public PagingIdHolder(ConditionQuery query,
                              Function<ConditionQuery, PageIds> fetcher) {
            this(query, fetcher, false);
        }

        public PagingIdHolder(ConditionQuery query,
                              Function<ConditionQuery, PageIds> fetcher,
                              boolean keepOrder) {
            super(query.copy(), keepOrder);
            E.checkArgument(query.paging(),
                            "Query '%s' must include page info", query);
            this.fetcher = fetcher;
        }

        @Override
        public boolean paging() {
            return true;
        }

        @Override
        public PageIds fetchNext(String page, long pageSize) {
            if (this.exhausted) {
                return PageIds.EMPTY;
            }

            this.query.page(page);
            this.query.limit(pageSize);

            PageIds result = this.fetcher.apply((ConditionQuery) this.query);
            assert result != null;
            // Not the size of ids, two index entries of a page can have the same id
            if (result.pageState().total() < pageSize || result.page() == null) {
                this.exhausted = true;
            }
            return result;
        }

        @Override
        public Set<Id> all() {
            throw new NotImplementedException("PagingIdHolder.all");
        }
    }

    public static class BatchIdHolder extends IdHolder
            implements CIter<IdHolder> {

        private final Iterator<BackendEntry> entries;
        private final Function<Long, Set<Id>> fetcher;
        private long count;
        private PageIds currentBatch;
        // Reads the index after the limit, null if it isn't supported
        private Function<ConditionQuery, PageIds> pageFetcher;
        private boolean started;
        private String nextPage;

        public BatchIdHolder(ConditionQuery query,
                             Iterator<BackendEntry> entries,
                             Function<Long, Set<Id>> fetcher) {
            this(query, entries, fetcher, false);
        }

        public BatchIdHolder(ConditionQuery query,
                             Iterator<BackendEntry> entries,
                             Function<Long, Set<Id>> fetcher,
                             boolean keepOrder) {
            super(query, keepOrder);
            this.entries = entries;
            this.fetcher = fetcher;
            this.count = 0L;
            this.currentBatch = null;
        }

        /**
         * The limit is for results, but some index entries don't lead to one,
         * like the old entries of an overwritten element. So read on after the
         * limit as long as the query needs more results.
         */
        public BatchIdHolder continueAfterLimit(Function<ConditionQuery, PageIds> pageFetcher) {
            this.pageFetcher = pageFetcher;
            return this;
        }

        @Override
        public boolean paging() {
            return false;
        }

        @Override
        public boolean hasNext() {
            if (this.currentBatch != null) {
                return true;
            }
            if (this.exhausted) {
                return false;
            }
            boolean hasNext = (this.nextPage == null && this.entries.hasNext()) ||
                              this.hasNextPage();
            if (!hasNext) {
                this.close();
            }
            return hasNext;
        }

        private boolean hasNextPage() {
            if (this.pageFetcher == null || !this.started) {
                return false;
            }
            for (Query q = this.query; q != null; q = q.originQuery()) {
                if (q.remaining() <= 0L) {
                    return false;
                }
            }
            if (this.nextPage == null) {
                this.nextPage = PageInfo.pageState(this.entries).toString();
                this.query.limit(Query.NO_LIMIT);
            }
            return this.nextPage != null;
        }

        private PageIds fetchNextPage(long pageSize) {
            // Mostly a few results are missing, so start with a small page
            pageSize = Math.min(pageSize, 2L * this.count + 10L);
            ConditionQuery pageQuery = (ConditionQuery) this.query.copy();
            // The caller skips the offset
            pageQuery.offset(0L);
            pageQuery.page(this.nextPage);
            pageQuery.limit(pageSize);
            PageIds result = this.pageFetcher.apply(pageQuery);
            this.count += result.pageState().total();
            this.nextPage = result.page();
            if (this.nextPage == null) {
                this.close();
            }
            return result;
        }

        @Override
        public IdHolder next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return this;
        }

        @Override
        public PageIds fetchNext(String page, long batchSize) {
            E.checkArgument(page == null,
                            "Not support page parameter by BatchIdHolder");
            E.checkArgument(batchSize >= 0L,
                            "Invalid batch size value: %s", batchSize);

            if (this.currentBatch != null) {
                return this.getFromCurrentBatch(batchSize);
            }
            if (this.nextPage != null) {
                return this.fetchNextPage(batchSize);
            }

            if (!this.query.noLimit()) {
                long remaining = this.remaining();
                if (remaining < batchSize) {
                    batchSize = remaining;
                }
            }
            assert batchSize >= 0L : batchSize;
            this.started = true;
            Set<Id> ids = this.fetcher.apply(batchSize);
            int size = ids.size();
            this.count += size;
            // The size of the batch is 0 if other holders have returned enough
            if (batchSize == 0L || (this.pageFetcher == null && size < batchSize)) {
                this.close();
            }

            // If there is no data, the entries is not a Metadatable object
            if (size == 0) {
                return PageIds.EMPTY;
            } else {
                return new PageIds(ids, PageState.EMPTY);
            }
        }

        @Override
        public Set<Id> all() {
            Set<Id> ids;
            try {
                ids = this.fetcher.apply(this.remaining());
                if (this.currentBatch != null) {
                    ids.addAll(this.getFromCurrentBatch(Query.NO_LIMIT).ids());
                }
                this.count += ids.size();
            } catch (Throwable failure) {
                try {
                    this.close();
                } catch (Throwable closing) {
                    if (closing != failure) {
                        failure.addSuppressed(closing);
                    }
                }
                throw QueryBatch.propagate(failure);
            }
            this.close();
            return ids;
        }

        public PageIds peekNext(long size) {
            E.checkArgument(this.currentBatch == null,
                            "Can't call peekNext() twice");
            this.currentBatch = this.fetchNext(null, size);
            return this.currentBatch;
        }

        private PageIds getFromCurrentBatch(long batchSize) {
            assert this.currentBatch != null;
            PageIds result = this.currentBatch;
            this.currentBatch = null;
            return result;
        }

        private long remaining() {
            if (this.query.noLimit()) {
                return Query.NO_LIMIT;
            } else {
                return this.query.total() - this.count;
            }
        }

        @Override
        public void close() {
            if (this.exhausted) {
                return;
            }
            this.exhausted = true;

            CloseableIterator.closeIterator(this.entries);
        }

        @Override
        public Object metadata(String meta, Object... args) {
            E.checkState(this.entries instanceof Metadatable,
                         "Invalid iterator for Metadatable: %s",
                         this.entries.getClass());
            return ((Metadatable) this.entries).metadata(meta, args);
        }
    }
}
