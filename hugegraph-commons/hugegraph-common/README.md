# hugegraph-common

[![License](https://img.shields.io/badge/license-Apache%202-0E78BA.svg)](https://www.apache.org/licenses/LICENSE-2.0.html)
[![Build Status](https://travis-ci.org/hugegraph/hugegraph-common.svg?branch=master)](https://travis-ci.org/hugegraph/hugegraph-common)
[![codecov](https://codecov.io/gh/hugegraph/hugegraph-common/branch/master/graph/badge.svg)](https://codecov.io/gh/hugegraph/hugegraph-common)
[![Maven Central](https://maven-badges.herokuapp.com/maven-central/org.apache.hugegraph/hugegraph-common/badge.svg)](https://mvnrepository.com/artifact/org.apache.hugegraph/hugegraph-common)

hugegraph-common is a common module for [HugeGraph](https://github.com/apache/hugegraph) and its peripheral components.
hugegraph-common encapsulates locks, configurations, events, iterators, rest and some 
numeric or collection util classes to simplify the development of HugeGraph and 
its components.

## REST request encoding

The shared REST client encodes request bodies using the charset declared in
`Content-Type`, or UTF-8 when no charset is declared. JSON and text requests do
not depend on the JVM's default charset. Gzip compresses those same encoded bytes.

## HTTPS certificate verification

A custom trust store configures which certificate authorities or certificates the
REST client trusts. It does not disable server identity verification: the
certificate must also contain a Subject Alternative Name matching the requested
DNS name or IP address. Certificates with a different identity or no matching
Subject Alternative Name are rejected, including certificates explicitly trusted
by the configured store. This uses OkHttp's default hostname verifier.

## REST connection pool

The REST client uses OkHttp's connection pool defaults when both `idleTime`
and `maxIdleConns` are unset. When one option is supplied on its own, the
other defaults to 30 seconds for `idleTime` or 5 for `maxIdleConns`.

## Flat-map iterator cleanup

Closing a flat-map iterator attempts to close both its active mapped iterator
and the input iterator. If both closes fail, the input close error is suppressed
on the mapped iterator's close error.

## EventHub executor lifecycle

EventHub instances share one executor for asynchronous notifications. Initialization
reuses a running pool. During shutdown, the first initialization request selects a
replacement. The next initialization or asynchronous notification with listeners
can use it once the previous pool and its caller-run callbacks finish. A later
`destroy` cancels a waiting replacement.

`destroy(timeout)` stops accepting asynchronous notifications with listeners and
waits for submitted work, including callbacks running in the caller thread. The
pool keeps draining if the wait times out or is interrupted. A call to
`destroy` from an asynchronous notification callback requests shutdown and
returns `false` immediately so the callback can finish.

A notification with listeners throws `RejectedExecutionException` while the old
pool drains or when it has stopped without a replacement. Notifications without listeners
complete with `0`, and `notifySync` runs in the caller thread.

## Components

- Lock: atomic lock, key lock, lock group and lock manager
- Config: register and load config option with security check
- Event: listening and notification, do something asynchronously
- Iterator: some iterators with extra functions, map, filter, extend, etc.
- REST: OkHttp-based client for POST, PUT, GET and DELETE
- Util: Performance analyzer, version checker, numeric and Collection utils, log and exception utils, etc.

## Licence
The same as HugeGraph, hugegraph-common is also licensed under Apache 2.0 License.
