package org.apache.sysds.runtime.io;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.JobConf;
import org.apache.sysds.conf.ConfigurationManager;
import org.apache.sysds.runtime.DMLRuntimeException;
import org.apache.sysds.runtime.compress.CompressedMatrixBlock;
import org.apache.sysds.runtime.data.DenseBlock;
import org.apache.sysds.runtime.instructions.ooc.OOCStream;
import org.apache.sysds.runtime.instructions.spark.data.IndexedMatrixValue;
import org.apache.sysds.runtime.matrix.data.MatrixBlock;
import org.apache.sysds.runtime.util.HDFSTool;

import dev.zarr.zarrjava.ZarrException;
import dev.zarr.zarrjava.store.*;
import dev.zarr.zarrjava.store.StoreHandle;

import java.io.IOException;

public class WriterZarr extends MatrixWriter{

  public static final int DEFAULT_CHUNK_SIZE = 1000;

  protected final FileFormatPropertiesZarr _props;
  private final int _chunkSize;
  private final boolean _gzip;
  private final boolean _parallel; // TODO: Maybe remove based on if required

  public WriterZarr(FileFormatPropertiesZarr props) {
    this(props, DEFAULT_CHUNK_SIZE, false, false);
  }

  // TODO: Remove the Parallel if not manageable in time (for self-implementation)
  public WriterZarr(FileFormatPropertiesZarr props, int chunkSize, boolean gzip, boolean parallel) {
    if (chunkSize <= 0) {
      throw new IllegalArgumentException("Invalid zarr chunk size: " + chunkSize);
    }
    _props = props;
    _chunkSize = chunkSize;
    _gzip = gzip;
    _parallel = parallel;
  }

  /**
   * Writes a MatrixBlock of rlen x clen to HDFS as Zarr-array. First creating the Zarr-array (metadata, no chunks).
   * Distinguishing between sparse and dense blocks. For sparse blocks it writes one chunk-sized slice at a time.
   * For dense blocks it writes the block by calling the write function of the zarr library.
   *
   * @param src MatrixBlock to be stored as Zarr
   * @param fname file name
   * @param rlen row length
   * @param clen column length
   * @param blen number of rows/columns per block (= symetric block)
   * @param nnz number of non-zeros
   * @param diag diagonal write is not supported -> should be false
   * @throws IOException
   */
  @Override
  public void writeMatrixToHDFS(MatrixBlock src, String fname, long rlen, long clen, int blen, long nnz, boolean diag) throws IOException {
    if (src.getNumRows() != rlen || src.getNumColumns() != clen) {
      throw new IOException("Matrix dimensions mismatch with metadata: " + src.getNumRows() + "x"
        + src.getNumColumns() + " vs " + rlen + "x" + clen + ".");
    }
    if (diag) {
     throw new IOException("Diagonal write for zarr format not supported.");
    }

    if(src instanceof CompressedMatrixBlock)
      src = CompressedMatrixBlock.getUncompressed(src, "zarr write");

    int cr = chunkDim(rlen);
    int cc = chunkDim(clen);

    if(LOG.isDebugEnabled())
      LOG.debug("Zarr write " + fname + ": " + rlen + "x" + clen + ", chunks " + cr + "x" + cc
        + ", sparse=" + src.isInSparseFormat() + ", nnz=" + src.getNonZeros());

    if (src.isEmptyBlock(false)) {
      return;
    }

  }

  @Override
  public long writeMatrixFromStream(String fname, OOCStream<IndexedMatrixValue> stream, long rlen, long clen, int blen) throws IOException {
    // TODO: potentially implement this function, after all other functions a verified
    throw new UnsupportedOperationException("Writing from an OOC stream is not supported for the zarr format");
  }

  /**
   * Writes an empty rlen x clen matrix to a Zarr v3 array. Only the metadata is written and no chunk files.
   *
   * @param fname file name
   * @param rlen number of rows
   * @param clen number of columns
   * @param blen number of rows/cols in block
   * @throws IOException
   */
  @Override
  public void writeEmptyMatrixToHDFS(String fname, long rlen, long clen, int blen) throws IOException {
    // TODO: implement me...
  }

  private int chunkDim(long dim) {
    return (int) Math.max(1, Math.min(_chunkSize, dim));
  }


  private String getDatasetName() {
    String name = (_props != null) ? _props.getDatasetName() : null;
    return (name == null || name.isEmpty()) ? null : name;
  }

  private static ucar.ma2.Array wrap(double[] vals, int rows, int cols) {
    return ucar.ma2.Array.factory(ucar.ma2.DataType.DOUBLE, new int[] {rows, cols}, vals);
  }
}
