# Kafka macOS Client Design

## 1. Product Goal

Build a macOS Kafka desktop client inspired by Offset Explorer, but with lower memory usage, faster startup, and better responsiveness when browsing large topics.

Primary target users:

- Backend engineers
- SRE / platform engineers
- QA / data debugging users

Core product principles:

- Fast startup
- Bounded memory usage
- Large-topic friendly
- Safe by default
- Native-feeling macOS desktop app

## 2. Product Scope

### P0: MVP

- Save and manage Kafka connections
- Support `PLAINTEXT`, `SSL`, `SASL_PLAIN`, `SASL_SCRAM`
- Cluster overview
- Topic list, partitions, replicas, ISR
- Consumer group list and lag summary
- Message browser
- Browse by partition and page through offsets
- Filter the current message page by offset / key / value / headers
- Sort the active page by timestamp
- Produce messages
- View headers, key, value, metadata

### P1

- Schema Registry integration
- JSON / Avro / Protobuf decoding
- Bookmarks for common topics
- Diff between messages
- Export selected messages
- Topic config viewer

### P2

- ACL viewer
- Admin operations with confirmation
- Multi-cluster comparison
- SQL-like query layer for sampled messages

## 3. Recommended Stack

### Final recommendation

Use `Tauri 2 + Rust + Svelte` on macOS.

Why:

- Much lighter than Electron
- Far lighter than a JVM desktop app like Offset Explorer
- Rust is a strong fit for Kafka I/O, bounded memory, and background task control
- Tauri packages cleanly as a macOS app
- Svelte keeps the UI runtime smaller than React-based alternatives

### Kafka layer

- Rust `rdkafka` crate
- Underlying native `librdkafka`

Why:

- Mature Kafka protocol support
- Good performance
- Better operational stability than implementing Kafka logic yourself
- Straight path to SASL/SSL features

### Local storage

- `SQLite` for profiles, recent queries, bookmarks
- macOS Keychain for passwords, SASL secrets, certificates passphrases

## 4. Why Not Java / Electron

### Not Java desktop

Offset Explorer is feature-rich, but the JVM plus Swing/JavaFX model usually brings:

- Higher idle memory
- Slower cold start
- Larger distribution size

### Not Electron

Electron is easier to build, but for this use case it is the wrong tradeoff:

- Higher baseline memory from bundled Chromium
- Larger app package
- More overhead for large tables and live message streams

Tauri keeps the web UI model but removes the Chromium tax.

## 5. High-Level Architecture

```text
+------------------------------ macOS App ------------------------------+
|  Tauri Shell                                                     UI  |
|  Svelte screens: Connections / Topics / Groups / Browser / Produce   |
+-------------------------------|--------------------------------------+
                                |
                                v
+-------------------------- Rust Application Core ----------------------+
|  Command API                                                         |
|  Session Manager                                                     |
|  Topic Browser Service                                               |
|  Consumer Group Service                                              |
|  Producer Service                                                    |
|  Decode Service                                                      |
|  Cache + Memory Guard                                                |
|  Secret Adapter (Keychain)                                           |
|  SQLite Store                                                        |
+-------------------------------|--------------------------------------+
                                |
                                v
+----------------------------- Kafka Layer -----------------------------+
|  rdkafka / librdkafka                                                |
|  Admin client / consumer / producer                                  |
+----------------------------------------------------------------------+
```

## 6. Core Modules

### 6.1 Connection Manager

Responsibilities:

- Save cluster profiles
- Open and close Kafka sessions on demand
- Reuse clients where safe
- Keep metadata refresh bounded

Rules:

- Do not connect all clusters at startup
- Only establish a network session when a user opens a cluster
- Idle sessions auto-expire after a timeout

### 6.2 Topic Browser

Responsibilities:

- Lazy-load topic list
- Open one topic at a time
- Require an explicit active partition for browsing
- Read messages by page, not by full partition scan
- Seek by offset / timestamp

Rules:

- Default page size: `100`
- Max page size in UI: `1000`
- Only keep a few recent pages in memory
- Cancel previous read job when the user changes topic or seek condition
- Reset pagination cursors when switching topic or partition, because offsets are partition-local

### 6.3 Consumer Group Monitor

Responsibilities:

- List groups lazily
- Show lag summary
- Expand group details only when clicked

Rules:

- No full refresh loop on every screen
- Poll every `10-20s` only when the group page is visible

### 6.4 Producer

Responsibilities:

- Send text / JSON / binary payloads
- Optional headers
- Partition selection, defaulting to the partition currently selected in the browser
- Key input

Rules:

- Default safe mode with explicit confirmation for repeated sends
- Message templates stored locally

### 6.5 Decoder Layer

Responsibilities:

- Raw bytes view
- UTF-8 text
- JSON pretty-print
- Optional Avro / Protobuf / Schema Registry decoding

Rules:

- Decode on demand
- Large payload preview only shows first chunk
- Full payload expansion is explicit

## 7. Low-Memory Design Rules

This is the main design goal.

### 7.1 Bounded caches

- Use an `LRU` cache for message pages
- Cache by `(cluster, topic, partition, seek-mode, page)`
- Global cache cap by bytes, not only item count
- Initial cap: `64MB`

### 7.2 Virtualized tables

- Topic list
- Partition list
- Consumer group list
- Message table

The UI must render only visible rows.

### 7.3 No full-topic polling

Never:

- preload all partitions
- preload topic samples in the background
- auto-read entire partitions

Only issue reads triggered by user actions.

### 7.4 Streaming instead of accumulation

- Stream rows from Rust to UI in chunks
- Append only the current visible window
- Drop old rows outside the active buffer

### 7.5 Decode lazily

- Keep raw bytes in backend
- Decode key/value only when a row is selected or expanded
- JSON pretty-print only for the active message

### 7.6 Single active browse session

For each cluster:

- Prefer one active browser consumer per open tab
- Reuse it while switching pages inside the same topic context
- Close it when the tab becomes inactive

### 7.7 Backpressure and cancellation

- Every long-running read must be cancellable
- Only latest request is allowed to update the UI
- Use request tokens to ignore stale results

## 8. Expected Performance Budget

Target on Apple Silicon macOS:

- Cold start: `< 2s`
- Idle memory after launch: `80MB-150MB`
- One active cluster, browsing small pages: `120MB-220MB`
- Package size: `< 50MB` if possible

These are realistic with Tauri + Rust. They are much harder with Electron and usually worse with JVM desktop clients.

## 9. UX Design Direction

Reference Offset Explorer in information density, but not in old desktop interaction style.

### Layout

- Left sidebar: clusters
- Middle panel: entities like topics / groups / brokers
- Main content: table + detail drawer
- Bottom optional panel: raw payload / decoded payload / headers

### Key UX rules

- Dense tables, but readable
- Keyboard-first navigation
- Tabs for multiple topic views
- Sticky filters and seek state
- Clear loading / cancel / partial result states

### Important workflows

1. Open cluster
2. Search topic
3. Open partition
4. Seek by timestamp
5. Inspect message
6. Copy value or re-produce modified message

## 10. Security Model

- Secrets never stored in plain text config
- Use macOS Keychain
- Separate profile metadata from secrets
- Support certificate file references, not embedded blobs by default
- Admin actions require confirmation
- Read-only mode per cluster profile

## 11. macOS Packaging

Recommended:

- Tauri app bundle
- Sign with Apple Developer certificate
- Notarize for smooth install
- Ship universal binary for `arm64` + `x64`

Optional:

- Auto-update using Tauri updater

## 12. Suggested Project Structure

```text
kafka_desktop/
  src-tauri/
    src/
      app/
      kafka/
      services/
      storage/
      security/
      dto/
  ui/
    src/
      routes/
      components/
      features/
        connections/
        topics/
        groups/
        browser/
        produce/
      lib/
```

## 13. API Boundary Between UI and Rust

Keep the UI thin. Heavy logic stays in Rust.

Suggested commands/events:

- `list_connections()`
- `connect(connection_id)`
- `fetch_cluster_metadata(connection_id)`
- `list_topics(connection_id, query, page)`
- `list_consumer_groups(connection_id, query, page)`
- `browse_messages(connection_id, topic, partition, mode, cursor, limit)`
- `decode_message(message_id, format)`
- `produce_message(connection_id, request)`
- `cancel_request(request_id)`

## 14. Phase Plan

### Phase 1: Technical skeleton

- Tauri shell
- Rust Kafka service
- Connection storage
- Basic topic list

### Phase 2: Message browser

- Offset / timestamp seek
- Message table
- Detail drawer
- Produce panel

### Phase 3: Consumer groups

- Group list
- Lag view
- Partition assignment detail

### Phase 4: Decoder ecosystem

- JSON
- Schema Registry
- Avro / Protobuf

### Phase 5: Packaging and hardening

- Signing
- Notarization
- Crash logging
- Performance tuning

## 15. Key Engineering Risks

### Risk 1

Large payload rendering can still blow up memory if decoded eagerly.

Mitigation:

- Decode selected row only
- Truncate preview
- Bound the detail view size

### Risk 2

Consumer group lag refresh can create unnecessary broker pressure.

Mitigation:

- Visible-page polling only
- Manual refresh on hidden pages

### Risk 3

Schema Registry and multiple serialization formats increase complexity quickly.

Mitigation:

- Make decoder plugins optional
- Keep raw byte browsing available even without schema support

## 16. Final Recommendation

If the goal is:

- similar capability to Offset Explorer
- clearly lower memory use
- good macOS desktop delivery

then the best practical route is:

`Tauri 2 + Rust + Svelte + rdkafka + SQLite + Keychain`

This is the best balance between:

- development speed
- feature depth
- memory efficiency
- packaging quality

If you want the absolute most native macOS feel and are willing to accept higher development cost, the second option is:

`SwiftUI + Rust core via FFI`

But for MVP and long-term maintainability, Tauri is the better first build.
