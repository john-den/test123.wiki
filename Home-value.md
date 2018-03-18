

package com.hsbc.pca.cdhupgrade.dao

import org.apache.spark.sql.SaveMode

import com.hsbc.hca.util.EncryptionUtil
import com.typesafe.config.ConfigFactory

import com.hsbc.pca.cdhupgrade.ETLStrategy
import com.hsbc.pca.cdhupgrade.ImportTrait


class OracleTesterDAO extends ETLStrategy with ImportTrait {

  override def importData() {
    //importAsParquet
    //importAsAvro
    importSeseServiceTableAsParquet 
  }
  
  /**
   * Obtain the Oracle table records as Parquet files
   */
  def importAsParquet() {

    val tblname = ConfigFactory.load().getString("facets.table1")

    var sqlStatement = "SELECT COUNT(*) FROM " + tblname
    sqlStatement = ("(").concat(sqlStatement).concat(") T")

    val dboptions: Map[String, String] = Map("url" -> ConfigFactory.load.getString("facets.oracledb.dbserverurl"),
      "driver" -> ConfigFactory.load.getString("facets.oracledb.jdbcdriver"),
      "user" -> ConfigFactory.load.getString("facets.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(ConfigFactory.load().getString("facets.oracledb.password")),
      "dbtable" -> sqlStatement)

    val sqlContext = getSQLContext

    var rowCount = sqlContext.read.format("jdbc").options(dboptions).load.first.getDecimal(0).longValue()

    val dboptions2: Map[String, String] = Map("url" -> ConfigFactory.load().getString("facets.oracledb.dbserverurl"),
      "driver" -> ConfigFactory.load().getString("facets.oracledb.jdbcdriver"),
      "user" -> ConfigFactory.load().getString("facets.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(ConfigFactory.load().getString("facets.oracledb.password")),
      "dbtable" -> tblname,
      "partitionColumn" -> "ROW_ID",
      "lowerBound" -> "1",
      "upperBound" -> rowCount.toString(),
      "numPartitions" -> "4")

    sqlContext.setConf("spark.sql.parquet.compression.codec", "snappy")

    var oracleDF = sqlContext.read.format("jdbc").options(dboptions2).load.limit(1000)
    oracleDF = oracleDF.selectExpr("CLCL_ID", "CAST(CLCL_LAST_ACT_DTM AS TIMESTAMP) CLCL_LAST_ACT_DTM", "CAST(MEME_CK AS INT) MEME_CK", "SYS_USUS_ID")
    oracleDF.write.mode(SaveMode.Overwrite).parquet(ConfigFactory.load().getString("hive.table1.oracle.parquet.hdfsfolder"))
  }

  def importSeseServiceTableAsParquet {
    val tblname = ConfigFactory.load().getString("facets.table2")

    var sqlStatement = "SELECT COUNT(*) FROM " + tblname
    sqlStatement = ("(").concat(sqlStatement).concat(") T")

    val dboptions: Map[String, String] = Map("url" -> ConfigFactory.load.getString("facets.oracledb.dbserverurl"),
      "driver" -> ConfigFactory.load.getString("facets.oracledb.jdbcdriver"),
      "user" -> ConfigFactory.load.getString("facets.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(ConfigFactory.load().getString("facets.oracledb.password")),
      "dbtable" -> tblname)

    val sqlContext = getSQLContext
    sqlContext.setConf("spark.sql.parquet.compression.codec", "snappy")

    var oracleDF = sqlContext.read.format("jdbc").options(dboptions).load.limit(1000)
    //oracleDF.printSchema()
    oracleDF = oracleDF.selectExpr("SESE_ID","SESE_RULE","SESE_DESC","SESE_CM_IND","SESE_PA_AMT_REQ","SESE_PA_UNIT_REQ",
   "SESE_PA_PROC_REQ",
   "SESE_VALID_SEX",
   "SESE_SEX_EXCD_ID",
   "CAST(SESE_MIN_AGE AS DECIMAL(5,0)) SESE_MIN_AGE",
   "CAST(SESE_MAX_AGE AS DECIMAL(5,0)) SESE_MAX_AGE",
   "SESE_AGE_EXCD_ID",
   "SESE_COV_TYPE",
   "SESE_COV_EXCD_ID",
   "SESE_RULE_TYPE",
   "SESE_CALC_IND",
   "SERL_REL_ID",
   "SESE_OPTS",
   "CAST(WMDS_SEQ_NO  AS DECIMAL(5,0)) WMDS_SEQ_NO",
   "SESE_ID_XLOW",
   "SESE_DESC_XLOW",
   "SESE_DIS_EXCD_ID",
   "CAST(SESE_MAX_CPAY_PCT  AS DECIMAL(18,4)) SESE_MAX_CPAY_PCT",
   "SESE_FSA_REIMB_IND",
   "SESE_HSA_REIMB_IND",
   "SESE_HRA_DED_IND",
   "CAST(SESE_LOCK_TOKEN AS DECIMAL(5,0)) SESE_LOCK_TOKEN",
   "CAST(ATXR_SOURCE_ID  AS TIMESTAMP) ATXR_SOURCE_ID",
   "CAST(SYS_LAST_UPD_DTM AS TIMESTAMP) SYS_LAST_UPD_DTM",
   "SYS_USUS_ID",
   "SYS_DBUSER_ID",
   "SESE_MAX_CPAY_ACT_NVL",
   "SESE_CPAY_EXCD_ID_NVL")
    
   oracleDF.write.mode(SaveMode.Overwrite).parquet(ConfigFactory.load().getString("hive.table2.oracle.parquet.hdfsfolder"))
  }
  
   /**
   * Obtain the Oracle table records as Avro files
   */
  def importAsAvro {
    val tblname = ConfigFactory.load().getString("facets.table1")

    val sqlContext = getSQLContext
    sqlContext.setConf("spark.sql.avro.compression.codec", "snappy")

    val dboptions2: Map[String, String] = Map("url" -> ConfigFactory.load().getString("facets.oracledb.dbserverurl"),
      "driver" -> ConfigFactory.load().getString("facets.oracledb.jdbcdriver"),
      "user" -> ConfigFactory.load().getString("facets.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(ConfigFactory.load().getString("facets.oracledb.password")),
      "dbtable" -> tblname)

    var oracleDF = sqlContext.read.format("jdbc").options(dboptions2).load.limit(1000)
    oracleDF = oracleDF.selectExpr("CLCL_ID", "CAST(CLCL_LAST_ACT_DTM AS STRING) CLCL_LAST_ACT_DTM", "CAST(MEME_CK AS INT) MEME_CK", "SYS_USUS_ID")

    oracleDF.write.format("com.databricks.spark.avro").mode(SaveMode.Overwrite).save(ConfigFactory.load().getString("hive.table1.oracle.avro.hdfsfolder"))
  }
}


=========================\

package com.hsbc.pca.cdhupgrade.dao

import org.apache.spark.sql.SaveMode

import com.hsbc.hca.util.EncryptionUtil
import com.typesafe.config.ConfigFactory

import com.hsbc.pca.cdhupgrade.ETLStrategy
import com.hsbc.pca.cdhupgrade.ImportTrait



class SQLServerTesterDAO extends ETLStrategy with ImportTrait {

  override def importData() {
    importAsParquet
    importAsAvro
  }

  /**
   * Obtain the SQLServer table records as Parquet files
   */
  def importAsParquet() {

    val lookBackDate = "2017-03-12";

    val connectionString: String = ConfigFactory.load().getString("complaints.sqlserverdb.dbserverurl").concat(";user=").concat(ConfigFactory.load().getString("complaints.sqlserverdb.userid")).
      concat(";password=").concat(EncryptionUtil.instance().decrypt(ConfigFactory.load().getString("complaints.sqlserverdb.password")))

    val dboptions: Map[String, String] = Map("url" -> connectionString,
      "driver" -> ConfigFactory.load().getString("complaints.sqlserverdb.jdbcdriver"),
      "dbtable" -> ConfigFactory.load().getString("complaints.sqlserverdb.table"))

    val grievancesDF = getSQLContext().read.format("jdbc").options(dboptions).load().limit(100)
    grievancesDF.selectExpr("PBP_ID AS pbp_id ", "cast(LastUpdateDateTime AS timestamp) lastupdte").
      write.mode(SaveMode.Overwrite).parquet(ConfigFactory.load().getString("hive.table.sqlserver.parquet.hdfsfolder"))
  }

  /**
   * Obtain the SQLServer table records as Avro files
   */
  def importAsAvro() {
    val connectionString: String = ConfigFactory.load().getString("complaints.sqlserverdb.dbserverurl").concat(";user=").concat(ConfigFactory.load().getString("complaints.sqlserverdb.userid")).
      concat(";password=").concat(EncryptionUtil.instance().decrypt(ConfigFactory.load().getString("complaints.sqlserverdb.password")))

    val dboptions: Map[String, String] = Map("url" -> connectionString,
      "driver" -> ConfigFactory.load().getString("complaints.sqlserverdb.jdbcdriver"),
      "dbtable" -> ConfigFactory.load().getString("complaints.sqlserverdb.table"))

    val grievancesDF = getSQLContext().read.format("jdbc").options(dboptions).load().limit(100)

    grievancesDF.selectExpr("PBP_ID AS pbp_id ", "cast(LastUpdateDateTime AS string) lastupdte").
      write.mode(SaveMode.Overwrite).format("com.databricks.spark.avro").save(ConfigFactory.load().getString("hive.table.sqlserver.avro.hdfsfolder"))
  }
}