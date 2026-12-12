package org.apache.sysds.test.functions.io.zarr;

import org.apache.sysds.api.DMLScript;
import org.apache.sysds.common.Types.ExecMode;
import org.apache.sysds.conf.CompilerConfig;
import org.apache.sysds.runtime.io.FileFormatPropertiesZarr;
import org.apache.sysds.runtime.io.WriterZarr;
import org.apache.sysds.runtime.matrix.data.MatrixBlock;
import org.apache.sysds.runtime.matrix.data.MatrixValue;
import org.apache.sysds.runtime.util.DataConverter;
import org.apache.sysds.test.AutomatedTestBase;
import org.apache.sysds.test.TestConfiguration;
import org.apache.sysds.test.TestUtils;
import org.junit.Test;

import java.util.HashMap;

public class WriteZarrTest extends AutomatedTestBase {

  protected final static String TEST_DIR = "functions/io/zarr/";
  private final static String TEST_NAME = "WriteZarrTest";
  private final static String TEST_CLASS_DIR = TEST_DIR + WriteZarrTest.class.getSimpleName() + "/";
  private final static int BLEN = 1000;
  private final static String DATASET = new FileFormatPropertiesZarr().getDatasetName();

  // epsilon ε is used to compared floats |y - y'| ≤ ε
  private final static double epsilon = 1e-9;

  @Override
  public void setUp() {
    TestUtils.clearAssertionInformation();
    addTestConfiguration(TEST_NAME, new TestConfiguration(TEST_CLASS_DIR, TEST_NAME, new String[] {"Y"}));
  }

  @Test
  public void testZarr1_Seq_CP() {
    runWriteZarrRTest(ExecMode.SINGLE_NODE, false, 50, 50);
  }

  @Test
  public void testZarr2_Seq_CP() {
    runWriteZarrRTest(ExecMode.SINGLE_NODE, false, 500, 800);
  }

  @Test
  public void testZarr3_Seq_CP() {
    runWriteZarrRTest(ExecMode.SINGLE_NODE, false, 1200, 1100);
  }


  // TODO: Maybe remove parallel writer if not manageable in time!
  private void runWriteZarrRTest(ExecMode platform, boolean parallel, int rows, int cols) {
    ExecMode oldPlatform = rtplatform;
    boolean oldSparkConfig = DMLScript.USE_LOCAL_SPARK_CONFIG;
    boolean oldPar = CompilerConfig.FLAG_PARREADWRITE_TEXT;

    rtplatform = platform;
    if (rtplatform == ExecMode.SPARK)
      DMLScript.USE_LOCAL_SPARK_CONFIG = true;

    try {
      CompilerConfig.FLAG_PARREADWRITE_TEXT = parallel;

      TestConfiguration config = getTestConfiguration(TEST_NAME);
      loadTestConfiguration(config);

      String HOME = SCRIPT_DIR + TEST_DIR;
      String outZarr = "Z.zarr";

      double[][] A = getRandomMatrix(rows, cols, 0, 10, 1, 714);

      MatrixBlock mb = DataConverter.convertToMatrixBlock(A);
      WriterZarr w = new WriterZarr(new FileFormatPropertiesZarr(), BLEN, false, parallel)


      fullRScriptName = HOME + "WriterZarr_Verify.R";
      rCmd = "Rscript " + fullRScriptName + " " + outZarr + " " + DATASET + " "
        + rows + " " + cols + " " + expectedDir();

      runRScript(true);

      HashMap<MatrixValue.CellIndex, Double> YR = readRMatrixFromExpectedDir("Y");
      HashMap<MatrixValue.CellIndex, Double> YA = TestUtils.convert2DDoubleArrayToHashMap(A);
      TestUtils.compareMatrices(YR, YA, epsilon, "YR", "YA");

    } finally {
      rtplatform = oldPlatform;
      DMLScript.USE_LOCAL_SPARK_CONFIG = oldSparkConfig;
      CompilerConfig.FLAG_PARREADWRITE_TEXT = oldPar;
    }
  }
}
