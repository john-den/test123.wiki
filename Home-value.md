
package com.hsbc.hca.pi.account


trait ImportTrait {

   /**
   * A generic method for importing Data from sources
   */
  def importData {}
  
}

================


package com.hsbc.hca.pi.accounts

import scala.collection.mutable.ListBuffer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.hive.HiveContext
import org.apache.spark.SparkConf

import org.apache.commons.lang3.RandomUtils
import com.hsbc.hca.util.DateUtil



class ETLStrategy {

  def getSparkContext(): SparkContext = {
    ETLStrategy.sparkContext
  }

  def getSQLContext(): SQLContext = {
    new SQLContext(ETLStrategy.sparkContext)
  }

  def getHiveContext(): HiveContext = {
    new HiveContext(ETLStrategy.sparkContext)
  }

  def getHadoopConfiguration: Configuration = {
    ETLStrategy.sparkContext.hadoopConfiguration
  }

  def getAllFilePathsfromHDFSFolder(aHDFSFolderName: String): Array[Path] = {
    val paths = new ListBuffer[Path]()

    try {
      val hdfs = FileSystem.get(getHadoopConfiguration)

      val fileStatusIterator = hdfs.listFiles(new Path(aHDFSFolderName), true);
      while (fileStatusIterator.hasNext) {
        val status = fileStatusIterator.next;
        if (status.isFile) {
          paths += new Path(aHDFSFolderName + "/" + status.getPath.getName)
        }
      }
    } catch {
      case _: Throwable => {
        throw new RuntimeException("Fatal Error while retrieving HDFS file paths")
      }
    }
    return paths.toArray
  }

  def getLoadLogKey: String = {
    LoadLogKeyFetcher.LoadLogKey
  }

  def insertLoadLogTable(hiveContext:HiveContext,loadlogaudittable:String,load_log_key:String,etltblname:String,load_strt_dtm:String,load_end_dtm:String,
      load_mthd_cd:String) = {
    hiveContext.sql("INSERT INTO TABLE " + loadlogaudittable + " SELECT " + load_log_key + ",'" + etltblname + "','" + load_strt_dtm + "','" + load_end_dtm + "','" + load_mthd_cd + "'")
  }
  
}

object ETLStrategy {
  val sparkContext: SparkContext = new SparkContext()
}

object LoadLogKeyFetcher {
  val LoadLogKey = {
    val currentdateTime = DateUtil.getCurrentDate("yyyyMMddHHmmss")
    currentdateTime.concat(RandomUtils.nextLong(1000L, 9000L).toString)
    
  }
}
  
  
  
