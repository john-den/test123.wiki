

package com.hsbc.hca.pi.etl.scheduler.service

import java.io.ByteArrayInputStream
import java.io.PrintWriter
import java.io.StringWriter

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.IOUtils
import org.apache.spark.launcher.SparkAppHandle
import org.apache.spark.launcher.SparkLauncher

import com.hsbc.hca.pi.etl.scheduler.dao.SchedulerDAO
import com.hsbc.hca.util.MailUtil

import com.typesafe.config.ConfigFactory

import grizzled.slf4j.Logger


class SchedulerService {

  val logger = Logger[this.type]

  val HDFS_CONFIG = new Configuration

  /**
   * Uncomment this method to compute statistics
  def runETL(aInput: Any) {
    var start = System.currentTimeMillis
    SchedulerDAO.updateTableMetadata
    logger.info("Hive and Impala metadata refreshed in " + (System.currentTimeMillis - start) + " seconds..so copying the recon_refresh.done file")
    copyBytesToFile("RECON ETL Spark Job and Metadata updates completed", ConfigFactory.load.getString("recon.status.file.path"))
  }
  */
  
  /**
   * This method is called by the Database Poller (see db-integration.xml)
   */
  def runETL(aInput: Any) {
    logger.info("******** Starting PING ETL Jobs ..**************")

    // Copy a trigger file to HDFS to launch the KILL and FILL Job (45 tables) and Incremental (5 tables) load Job
    copyBytesToFile("Oracle DB refreshed", ConfigFactory.load.getString("oracle.status.file.path"))

    var start = System.currentTimeMillis
    
    try {
      val maxlastActionDteTime: String = SchedulerDAO.getMaxLastActionDate
      logger.info("Max Last ClaimAction Date " + maxlastActionDteTime + " retrieved in " + (System.currentTimeMillis - start))

      start = System.currentTimeMillis
      SchedulerDAO.loadStagingReconTables(maxlastActionDteTime, ConfigFactory.load.getInt("facets.oracledb.dop1"),
        ConfigFactory.load.getInt("facets.oracledb.dop2"), ConfigFactory.load.getInt("facets.oracledb.dop3"))
      logger.info("Staging tables loaded in " + (System.currentTimeMillis - start))
    } catch {
      case e: Exception => {
        logger.error(getStackTraceAsString(e))
        MailUtil.sendMail(s"ETLScheduler Error -> " + e.getMessage)
        throw new RuntimeException("runETL was terminated due to an Exception.")
      }
    }

    // Launch the RECON Load Job
    val sparkAppHandle = new SparkLauncher()
      .setSparkHome(ConfigFactory.load.getString("spark.home.location"))
      .setAppResource(ConfigFactory.load.getString("spark.resource.reconjar.location"))
      .setMainClass("com.hsbc.hca.pi.account.PIDriver")
      .setMaster("yarn-cluster")
      .setConf("spark.executor.memory", ConfigFactory.load.getString("spark.conf.executor.memory.recon"))
      .setConf("spark.executor.instances", ConfigFactory.load.getString("spark.conf.executor.instances.recon"))
      .setConf("spark.executor.cores", ConfigFactory.load.getString("spark.conf.executor.cores.recon"))
      .setConf("spark.yarn.queue", ConfigFactory.load.getString("spark.conf.queue.recon"))
      .setConf("spark.driver.memory", ConfigFactory.load.getString("spark.conf.driver.memory.recon"))
      .startApplication()

    sparkAppHandle.addListener(new SparkAppHandle.Listener() {
      @Override
      def stateChanged(handle: SparkAppHandle) = {
        // This method is called when the Application toggles between states (CONNECTED,SUBMITTED,RUNNING,FINISHED or FAILED or KILLED)
        val appState = handle.getState
        logger.info("stateChanged App ID " + handle.getAppId + ", State -> " + appState)

        if (appState.isFinal) {
          // Copy a trigger file to HDFS to launch the UBER Table load Job only if the App finished and did not fail or was not killed.
          if (appState == SparkAppHandle.State.FINISHED) {
            //Compute Stats and Invalidate Metadata
            start = System.currentTimeMillis
            SchedulerDAO.updateTableMetadata
            logger.info("Hive and Impala metadata refreshed in " + (System.currentTimeMillis - start) + " seconds..so copying the recon_refresh.done file")
            copyBytesToFile("RECON ETL Spark Job and Metadata updates completed", ConfigFactory.load.getString("recon.status.file.path"))
            logger.info("************** RECON ETL Spark Job and Metadata updates were completed successfully... **************")
          } else if (appState == SparkAppHandle.State.KILLED || appState == SparkAppHandle.State.FAILED || appState == SparkAppHandle.State.UNKNOWN) {
            MailUtil.sendMail(s"RECON Spark job did not complete, Application finished with status, " + appState)
            throw new RuntimeException("RECON Spark job did not complete, Application finished with status, " + appState)
          }
        }
      }

      @Override
      def infoChanged(handle: SparkAppHandle) = {
        // This method is called when the Application is assigned an ID after the Application is SUBMITTED 
        logger.info("infoChanged App ID " + handle.getAppId + ", State -> " + handle.getState)
      }
    });

  }

  def copyBytesToFile(aText: String, aHDFSPath: String) = {
    val dataops = FileSystem.get(HDFS_CONFIG).create(new Path(aHDFSPath), true)
    val byteips = new ByteArrayInputStream(aText.getBytes)
    IOUtils.copyBytes(byteips, dataops, HDFS_CONFIG)
  }

  def getStackTraceAsString(aThrowable: Throwable) = {
    val strWriter = new StringWriter
    aThrowable.printStackTrace(new PrintWriter(strWriter))
    strWriter.toString
  }
  
}