# Shuffle Abstraction Plan for Apache DataFusion Comet

This document outlines a plan to abstract the shuffle reader and writer components in Apache DataFusion Comet. The goal is to enable custom shuffle implementations (e.g., network-based instead of file-based) and support configurable data formats beyond Arrow IPC.

## Project Overview

Apache DataFusion Comet is an accelerator for Apache Spark, designed to improve query performance by offloading parts of the Spark execution engine to native Rust code. It integrates with Spark through a Java Native Interface (JNI) bridge.

The project is generally laid out as follows:

*   **`native/`**: This directory contains the core Rust implementation of Comet.
    *   **`native/core/`**: Houses Comet's native operators and the JNI bridge for communication with the JVM.
    *   **`native/shuffle/`**: Contains the Rust implementation for native shuffle operations, including the `shuffle_writer.rs` and `writers/shuffle_block_writer.rs` which handle data partitioning, encoding, and writing.
*   **`docs/`**: This directory holds project documentation, including contributor guides that detail aspects like native and JVM shuffle (`native_shuffle.md`, `jvm_shuffle.md`).
*   **`benchmarks/`**: Contains performance benchmarks for Comet.

## Current Shuffle Mechanism Overview

Comet features two primary shuffle implementations:

1.  **Native Shuffle (`CometNativeShuffle`)**: This is a fully native Rust implementation (`native/shuffle/`) that takes columnar input directly from Comet native operators. It performs partitioning, encoding, and writing entirely in Rust, avoiding data conversion overhead. It writes data and index files, which are then committed via Spark's `IndexShuffleBlockResolver`.
2.  **JVM Shuffle (`CometColumnarShuffle`)**: This implementation primarily uses JVM code but leverages native encoding via JNI. It internally operates on rows (converting columnar input to rows if necessary) and utilizes Spark's partitioner. Data is buffered in memory pages and spilled to disk via native encoding.

The shuffle writer (`ShuffleWriterExec`) in Rust orchestrates the partitioning logic and uses a `ShuffleBlockWriter` to encode and compress data into Arrow IPC format. The shuffle reader (`ShuffleScanExec`) reads these compressed blocks from the JVM via JNI and decodes them natively.

## Abstraction Plan

The project aims to abstract the shuffle reader and writer to support network-based shuffle and configurable data formats. This plan is divided into several phases:

### Phase 1: Shuffle Writer Abstraction

*   **Goal:** Decouple data encoding from the data writing mechanism (file, network, etc.).
*   **Modify `ShuffleBlockWriter`**: The `write_batch` method in `ShuffleBlockWriter` will be changed to return a `Vec<u8>` (the encoded data block) instead of writing directly to a `Write + Seek` trait object. This makes `ShuffleBlockWriter` responsible solely for encoding to Arrow IPC and compression, and its output is a self-contained block of bytes.
*   **Update `ShuffleSink` trait**: The `write_data_block` method in the `ShuffleSink` trait will be updated to accept `Vec<u8>` directly, reflecting the change in `ShuffleBlockWriter`.
*   **Update `FileShuffleSink` implementation**: `FileShuffleSink`'s `write_data_block` will be adjusted to write the received `Vec<u8>` to the data file.
*   **Update `ShuffleWriterExec` and `ShufflePartitioner`**: These components will be modified to obtain the encoded `Vec<u8>` from `ShuffleBlockWriter` and then pass it to the `ShuffleSink`.

### Phase 2: Shuffle Reader Abstraction

*   **Goal:** Decouple data decoding from the data reading mechanism (file, network, etc.).
*   **New `ShuffleSource` trait**: Define a trait `ShuffleSource` with an `async fn next_block() -> Result<Option<Vec<u8>>>` method. This method will be responsible for providing raw, compressed data blocks.
*   **`JniShuffleSource` implementation**: Create a concrete `JniShuffleSource` that implements the `ShuffleSource` trait by wrapping the existing JNI calls to `CometShuffleBlockIterator` to fetch compressed blocks from the JVM.
*   **Modify `ShuffleScanExec`**: Introduce a `shuffle_source: Arc<dyn ShuffleSource>` field to `ShuffleScanExec`. The `get_next_batch` method will then use `shuffle_source.next_block()` to retrieve raw bytes, which will subsequently be decoded.
*   **Update `ShuffleScanStream`**: Ensure `ShuffleScanStream` properly integrates with the new `ShuffleSource` abstraction.

### Phase 3: Configurable Data Format

*   **Goal:** Allow flexibility in the on-disk/on-wire data format.
*   **Introduce `ShuffleFormat` enum**: Define an enum (e.g., `ArrowIpc`, `CustomFormatX`) to represent different data formats, making it configurable.
*   **Generalize Encoder/Decoder**:
    *   Introduce a `ShuffleBlockEncoder` trait with a method `fn encode_batch(batch: &RecordBatch) -> Result<Vec<u8>>`. `ShuffleBlockWriter` will be renamed and made to implement this trait for Arrow IPC.
    *   Create a `ShuffleBlockDecoder` trait with a method `fn decode_block(data: &[u8], schema: &SchemaRef) -> Result<RecordBatch>`. The existing `read_ipc_compressed` function will be integrated into an `ArrowIpcBlockDecoder` that implements this trait.
*   **Integrate `ShuffleFormat`**: Both `ShuffleWriterExec` and `ShuffleScanExec` will be updated to accept a `ShuffleFormat` configuration and use the appropriate `ShuffleBlockEncoder` or `ShuffleBlockDecoder` based on this setting.

### Phase 4: Network Shuffle Implementation (Future Work)

*   Once the core abstractions are in place, `NetworkShuffleSink` and `NetworkShuffleSource` implementations can be developed to handle network communication for shuffle data.

## Skeleton Traits

Here are the skeleton traits in Rust and Scala to achieve the desired abstraction:

### Rust Traits

```rust
// native/shuffle/src/writers/shuffle_sink.rs
use async_trait::async_trait;
use datafusion::error::Result;
use std::fmt::Debug;
use std::path::PathBuf;

/// Trait for abstracting shuffle output.
#[async_trait]
pub trait ShuffleSink: Send + Sync + Debug {
    /// Writes a data block for a specific partition. Returns the offset and length written.
    async fn write_data_block(&self, partition_id: usize, data: Vec<u8>) -> Result<(u64, u64)>;

    /// Commits the shuffle output, making it available for readers.
    async fn commit(&self, partition_lengths: &[u64]) -> Result<()>;

    /// Gets the path of the data file written by this sink.
    /// This is mainly for testing purposes and might not be applicable to all ShuffleSink
    /// implementations (e.g., network-based ones).
    fn data_file_path(&self) -> Option<PathBuf> {
        None
    }

    /// Gets the path of the index file written by this sink.
    /// This is mainly for testing purposes and might not be applicable to all ShuffleSink
    /// implementations (e.g., network-based ones).
    fn index_file_path(&self) -> Option<PathBuf> {
        None
    }
}


// native/core/src/execution/shuffle/shuffle_source.rs
use async_trait::async_trait;
use datafusion::error::Result;
use std::fmt::Debug;

/// Trait for abstracting shuffle input.
#[async_trait]
pub trait ShuffleSource: Send + Sync + Debug {
    /// Fetches the next compressed shuffle block as raw bytes.
    /// Returns `None` if the end of the stream is reached.
    async fn next_block(&self) -> Result<Option<Vec<u8>>>;
}


// native/shuffle/src/codec/shuffle_block_encoder.rs
use arrow::array::RecordBatch;
use datafusion::error::Result;
use std::fmt::Debug;

/// Trait for encoding a RecordBatch into a byte vector.
pub trait ShuffleBlockEncoder: Send + Sync + Debug {
    /// Encodes a RecordBatch into raw bytes (e.g., Arrow IPC with compression).
    fn encode_batch(&self, batch: &RecordBatch) -> Result<Vec<u8>>;
}


// native/shuffle/src/codec/shuffle_block_decoder.rs
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use std::fmt::Debug;

/// Trait for decoding raw bytes into a RecordBatch.
pub trait ShuffleBlockDecoder: Send + Sync + Debug {
    /// Decodes a byte slice into a RecordBatch.
    fn decode_block(&self, data: &[u8], schema: &SchemaRef) -> Result<RecordBatch>;
}


// native/shuffle/src/codec/mod.rs (for ShuffleFormat enum)
#[derive(Debug, Clone, PartialEq)]
pub enum ShuffleFormat {
    ArrowIpc(CompressionCodec),
    // Add other formats here as needed
}

// CompressionCodec enum and ShuffleBlockWriter (renamed to ArrowIpcBlockEncoder)
// would remain in native/shuffle/src/writers/shuffle_block_writer.rs and be adjusted
// to implement ShuffleBlockEncoder.
```

### Scala Interfaces

```scala
// spark/src/main/scala/com/github/spark_extension/shuffle/CometShuffleSink.scala
package com.github.spark_extension.shuffle

import java.nio.ByteBuffer

/**
 * Interface for a shuffle data sink in Comet.
 * This abstracts where shuffle data and index information are written.
 */
trait CometShuffleSink {
  /**
   * Writes a data block for a specific partition.
   *
   * @param partitionId The ID of the partition.
   * @param data The raw bytes of the data block.
   * @return A tuple of (offset, length) of the written data.
   */
  def writeDataBlock(partitionId: Int, data: Array[Byte]): (Long, Long)

  /**
   * Commits the shuffle output, making it available for readers.
   *
   * @param partitionLengths An array containing the total length of data for each partition.
   */
  def commit(partitionLengths: Array[Long]): Unit
}

// spark/src/main/scala/com/github/spark_extension/shuffle/CometShuffleSource.scala
package com.github.spark_extension.shuffle

import java.nio.ByteBuffer

/**
 * Interface for a shuffle data source in Comet.
 * This abstracts how compressed shuffle blocks are fetched.
 *
 * This largely corresponds to the existing CometShuffleBlockIterator.
 */
trait CometShuffleSource {
  /**
   * Checks if there is a next shuffle block available and reads its length.
   *
   * @return The length of the next block, or -1 if the end of stream is reached.
   */
  def hasNext(): Int

  /**
   * Returns a DirectByteBuffer containing the current compressed shuffle block.
   * This buffer is only valid after a successful `hasNext()` call.
   */
  def getBuffer(): ByteBuffer
}

// spark/src/main/scala/com/github/spark_extension/shuffle/CometShuffleFormat.scala
package com.github.spark_extension.shuffle

/**
 * Represents the configurable format for shuffle data.
 */
sealed trait CometShuffleFormat extends Serializable

object CometShuffleFormat {
  case class ArrowIpc(compressionCodec: String) extends CometShuffleFormat
  // Add other formats here, e.g.,
  // case class CustomFormatX(...) extends CometShuffleFormat
}
```

## Integration with Current Flow

The integration of the proposed Rust and Scala traits with the current Comet shuffle flow would involve modifying existing components to use these new abstractions. Here's how each set of traits would integrate:

### 1. `ShuffleSink` (Rust) and `CometShuffleSink` (Scala) Integration (Write Path)

*   **Current Flow:**
    *   On the Scala side, `CometNativeShuffleWriter` constructs a protobuf plan and triggers native execution via JNI.
    *   On the Rust side, `ShuffleWriterExec` and its partitioners (`MultiPartitionShuffleRepartitioner`, `SinglePartitionShufflePartitioner`, `EmptySchemaShufflePartitioner`) directly manage writing to local data and index files using `ShuffleBlockWriter` (which uses `std::fs::File` internally) and explicit file paths.
    *   The `ShuffleBlockWriter::write_batch` method currently takes a `std::io::Write` trait object (like a file handle) and writes compressed Arrow IPC bytes to it.
    *   After the native write, the Scala `CometNativeShuffleWriter` reads the generated index file to commit shuffle.

*   **Integration with `ShuffleSink`:**
    *   **Rust:**
        *   The `ShuffleWriterExec` struct will be updated to no longer directly hold `output_data_file` and `output_index_file` paths. Instead, it will hold an `Arc<dyn ShuffleSink>`.
        *   The existing `ShuffleBlockWriter::write_batch` method will be modified to return a `Vec<u8>` (the encoded data block), separating the encoding logic from the writing-to-a-target logic. It will effectively become an `ArrowIpcBlockEncoder`.
        *   The partitioners (e.g., `MultiPartitionShuffleRepartitioner`) will call the modified `ShuffleBlockWriter` to get the `Vec<u8>` data block and then pass this `Vec<u8>` along with the partition ID to `self.shuffle_sink.write_data_block()`.
        *   When a partition is fully written or spilled, the partitioners will collect the necessary metadata (offsets/lengths) and, during the final commit phase, pass the aggregated `partition_lengths` to `self.shuffle_sink.commit()`.
        *   The `FileShuffleSink` implementation will provide the concrete logic for writing these `Vec<u8>` blocks to local files and creating the index file, replicating the existing file-based behavior.
        *   A future `NetworkShuffleSink` would implement `write_data_block` to send the `Vec<u8>` over the network to a shuffle service.
    *   **Scala:**
        *   `CometNativeShuffleWriter` will be modified to instantiate and hold a `CometShuffleSink` implementation (e.g., `FileCometShuffleSink` or `NetworkCometShuffleSink`).
        *   During the JNI call to trigger Rust shuffle execution, `CometNativeShuffleWriter` will pass relevant information (e.g., the `CometShuffleSink` instance or its configuration) to the Rust side. The Rust side will then use its `ShuffleSink` trait object.

### 2. `ShuffleSource` (Rust) and `CometShuffleSource` (Scala) Integration (Read Path)

*   **Current Flow:**
    *   On the Scala side, `CometBlockStoreShuffleReader` fetches shuffle blocks using Spark's `ShuffleBlockFetcherIterator`.
    *   `NativeBatchDecoderIterator` reads compressed Arrow IPC data from the `InputStream` provided by the fetcher and then calls `Native.decodeShuffleBlock()` via JNI.
    *   On the Rust side, `ShuffleScanExec` makes JNI calls to `comet_shuffle_block_iterator.has_next()` to check for available blocks and `comet_shuffle_block_iterator.get_buffer()` to retrieve a `DirectByteBuffer` containing the compressed shuffle data.
    *   `ShuffleScanExec` then uses the `read_ipc_compressed` utility function to decode these raw bytes into an Arrow `RecordBatch`.

*   **Integration with `ShuffleSource`:**
    *   **Rust:**
        *   `ShuffleScanExec` will no longer contain `input_source` (a JNI `Global<JObject>`) or make direct JNI calls. Instead, it will have an `Arc<dyn ShuffleSource>`.
        *   The `ShuffleScanExec::get_next_batch()` method will invoke `self.shuffle_source.next_block()` to obtain an `Option<Vec<u8>>` (the raw, compressed data block).
        *   The `JniShuffleSource` concrete implementation will encapsulate the existing JNI calls (to `has_next()` and `get_buffer()`) to fetch the data from the JVM's `CometShuffleBlockIterator` and return it as a `Vec<u8>`.
        *   A future `NetworkShuffleSource` would implement `next_block()` to directly fetch data blocks from a network shuffle service.
    *   **Scala:**
        *   `CometBlockStoreShuffleReader` and `NativeBatchDecoderIterator` would be adapted to provide a `CometShuffleSource` implementation (e.g., `JniCometShuffleSource`) that interacts with the Rust `JniShuffleSource`. For network shuffle, a `NetworkCometShuffleSource` would directly fetch blocks.

### 3. `ShuffleBlockEncoder` / `ShuffleBlockDecoder` (Rust) and `CometShuffleFormat` (Scala) Integration

*   **Current Flow:**
    *   The data format is implicitly Arrow IPC, and the compression codec is configured via `CompressionCodec` enum in Rust.
    *   Encoding happens within `ShuffleBlockWriter::write_batch`.
    *   Decoding happens via `read_ipc_compressed`.

*   **Integration with new Codec Traits and `ShuffleFormat`:**
    *   **Rust (Encoder):**
        *   The `ShuffleBlockWriter` will be refactored/renamed (e.g., `ArrowIpcBlockEncoder`) to implement the `ShuffleBlockEncoder` trait, and its `encode_batch` method will produce a `Vec<u8>`.
        *   The `ShuffleWriterExec` (or more likely the partitioners) will receive a `ShuffleFormat` enum (e.g., `ShuffleFormat::ArrowIpc(CompressionCodec::Zstd(1))`) as configuration.
        *   Based on this `ShuffleFormat`, an appropriate `Arc<dyn ShuffleBlockEncoder>` (e.g., an `ArrowIpcBlockEncoder` instance) will be created and used to encode `RecordBatch`es before passing the `Vec<u8>` to the `ShuffleSink`.
    *   **Rust (Decoder):**
        *   The `read_ipc_compressed` function will be part of a new `ArrowIpcBlockDecoder` struct that implements the `ShuffleBlockDecoder` trait.
        *   `ShuffleScanExec` will also receive the `ShuffleFormat` configuration. It will instantiate the corresponding `Arc<dyn ShuffleBlockDecoder>` (e.g., `ArrowIpcBlockDecoder`) and use its `decode_block` method to convert the `Vec<u8>` obtained from `ShuffleSource` back into a `RecordBatch`.
    *   **Scala:**
        *   The `CometShuffleFormat` trait will be used on the Scala side to represent the desired data format and compression. This configuration will be passed to the native Rust layer via JNI (e.g., as part of the protobuf plan or as a direct parameter in JNI calls).

### Summary of Integration Points

*   **Configuration Flow:** Spark properties on the JVM side (`spark.comet.exec.shuffle.format`, `spark.comet.exec.shuffle.compression.codec`, etc.) will determine which concrete implementations of `CometShuffleSink`, `CometShuffleSource`, and `CometShuffleFormat` are chosen on the Scala side. This configuration is then passed via JNI to the Rust layer.
*   **Rust Dependency Injection:** `ShuffleWriterExec` will be injected with an `Arc<dyn ShuffleSink>` and an `Arc<dyn ShuffleBlockEncoder>`. `ShuffleScanExec` will be injected with an `Arc<dyn ShuffleSource>` and an `Arc<dyn ShuffleBlockDecoder>`.
*   **Decoupling:** This approach completely decouples the concerns of data transport/persistence (via `ShuffleSink`/`ShuffleSource`) from data encoding/decoding (via `ShuffleBlockEncoder`/`ShuffleBlockDecoder`), allowing independent evolution and customization.
