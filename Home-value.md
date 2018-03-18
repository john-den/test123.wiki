package com.hsbc.gbd.pi.dao


import org.apache.commons.codec.digest.DigestUtils
import scala.collection.JavaConverters._
import org.apache.spark.sql.Row
import org.apache.spark.rdd.PairRDDFunctions
import org.apache.hadoop.hbase.client.Put
import org.apache.hadoop.hbase.util.Bytes
import org.joda.time.DateTime
import com.hsbc.etl.util.Utils
import com.hsbc.etl.config.DataSourceConfig
import com.hsbc.etl.dao.GenericDAO
import com.hsbc.etl.dao.JSONHolder
import com.hsbc.etl.dao.ETLStrategy
import com.hsbc.etl.dao.ImportTrait
import java.sql.Timestamp
import java.lang.Long
import java.text.SimpleDateFormat
import scala.collection.JavaConverters._
import org.apache.hadoop.hbase.HTableDescriptor
import org.apache.avro.LogicalTypes.Decimal
import org.apache.spark.rdd.PairRDDFunctions
import org.apache.spark.sql.Row
import java.sql.Timestamp
import scala.collection.Map
import org.apache.spark.sql.functions._
import org.apache.hadoop.hbase.HTableDescriptor
import org.apache.spark.sql.functions.unix_timestamp



class Provider extends ETLStrategy with ImportTrait with Serializable {

  override def importData(dataSrcCfg: DataSourceConfig) {
    val sparkContext = getSparkContext
    val sqlContext = getSQLContext
    import sqlContext.implicits._

    val dataSetCfg = dataSrcCfg.datasets.get(0)

    val provDF = getHiveContext.sql(dataSrcCfg.queryMap.asScala(dataSetCfg.src_query))

    val provDataSet = provDF.as[ProvRecord]

    val groupedProvDataSet = provDataSet.groupBy($"prprId", $"apraiIdNbr", $"apraiIdType",
      $"prcfMctrSpec", $"mctnId", $"prprEntity", $"prprMctrPrty",
      $"prprMctrType", $"prprName", $"prprNpi", $"prprSts", $"prprTaxonomyCd",
      $"prprTermDt", $"prcrId", $"mctrDesc", $"mctrEntity", $"mctrType", $"mctrValue",
      $"prsnEffDt", $"prsnTermDt")

    val groupedProvDataSet1 = groupedProvDataSet.mapGroups((k, iter) => {

      var prrglist = Set[PrrgReg]()
      var provaddrlist = Set[ProvAddress]()
      var nwprlist = Set[NwprRelation]()

      val aprai = ApraiData(k.getString(1), k.getString(2))

      val prov = Provider2(k.getString(3), k.getString(4), k.getString(5), k.getString(6), k.getString(7), k.getString(8), k.getString(9), k.getString(10),
        k.getString(11), k.getString(12), k.getString(13))

      val mctr = MctrTrans(k.getString(14), k.getString(15), k.getString(16), k.getString(17))

      val prsn = new PrsnSanction(k.getString(18), k.getString(19))

      val provall = iter.map(p => ProviderInfo(
        NwprRelation(
          String.valueOf(p.productElement(20)),
          String.valueOf(p.productElement(21)),
          String.valueOf(p.productElement(22))),
        ProvAddress(
          String.valueOf(p.productElement(23)),
          String.valueOf(p.productElement(24)),
          String.valueOf(p.productElement(25)),
          String.valueOf(p.productElement(26))),
        PrrgReg(
          String.valueOf(p.productElement(27)),
          String.valueOf(p.productElement(28)),
          String.valueOf(p.productElement(29))))).toArray

      for (z <- provall) {
        nwprlist += z.a
        provaddrlist += z.b
        prrglist += z.c
      }

      val provinfo = ProviderFinal(k.getString(0),
        aprai,
        prov,
        mctr,
        prsn,
        nwprlist.toArray,
        provaddrlist.toArray,
        prrglist.toArray)

      (k.getString(0), provinfo)

    })

    val columnFamily = dataSetCfg.hbase_table_columnfamily
    val columnName = dataSetCfg.hbase_table_columnname
    val putRDD = groupedProvDataSet1.rdd.map({
      case (key, value) => {
        val digest = DigestUtils.md5Hex(String.valueOf(key))
        val rowKey = new StringBuilder(digest.substring(0, 8)).append(key).toString()
        val holder = new JSONHolder(Utils.asJSONString(value))
        val p = new Put(Bytes.toBytes(rowKey))
        p.addColumn(Bytes.toBytes(columnFamily), Bytes.toBytes(columnName), Utils.serialize(holder))

        (new org.apache.hadoop.hbase.io.ImmutableBytesWritable, p)

      }
    })

    val hbaseTable = dataSetCfg.hbase_schema.concat(":").concat(dataSetCfg.hbase_table_name)

    new PairRDDFunctions(putRDD).saveAsNewAPIHadoopDataset(getMapReduceJobConfiguration(hbaseTable))

  }
}

case class ProviderInfo(a: NwprRelation, b: ProvAddress, c: PrrgReg)

case class ApraiData(apraiIdNbr: String, apraiIdType: String)

case class ProviderFinal(prprId: String, aprai: ApraiData, prov: Provider2, mctr: MctrTrans, prsn: PrsnSanction, nwpr: Array[NwprRelation], provaddrlist: Array[ProvAddress], prrglist: Array[PrrgReg])

case class Provider2(prcfMctrSpec: String, mctnId: String, prprEntity: String, prprMctrPrty: String, prprMctrType: String, prprName: String, prprNpi: String,
  prprSts: String, prprTaxonomyCd: String, prprTermDt: String, prcrId: String)

case class ProvAddress(pradId: String, pradEffDt: String, pradTermDt: String, pradState: String)

case class MctrTrans(mctrDesc: String, mctrEntity: String, mctrType: String, mctrValue: String)

case class NwprRelation(nwnwId: String, nwprEffDt: String, nwprTermDt: String)

case class PrrgReg(prrgMctrType: String, prrgEffDt: String, prrgTermDt: String)

case class PrsnSanction(prsnEffDt: String, prsnTermDt: String)

class ProvRecord(
  prprId: String,
  apraiIdNbr: String,
  apraiIdType: String,
  prcfMctrSpec: String,
  mctnId: String,
  prprEntity: String,
  prprMctrPrty: String,
  prprMctrType: String,
  prprName: String,
  prprNpi: String,
  prprSts: String,
  prprTaxonomyCd: String,
  prprTermDt: String,
  prcrId: String,
  mctrDesc: String,
  mctrEntity: String,
  mctrType: String,
  mctrValue: String,
  prsnEffDt: String,
  prsnTermDt: String,
  nwnwId: String,
  nwprEffDt: String,
  nwprTermDt: String,
  pradId: String,
  pradEffDt: String,
  pradTermDt: String,
  pradState: String,
  prrgMctrType: String,
  prrgEffDt: String,
  prrgTermDt: String)
    extends Product
    with Serializable {
  def canEqual(that: Any) = that.isInstanceOf[ProvRecord]
  def productArity = 29
  def productElement(idx: Int) = idx match {
    case 0 => prprId
    case 1 => apraiIdNbr
    case 2 => apraiIdType
    case 3 => prcfMctrSpec
    case 4 => mctnId
    case 5 => prprEntity
    case 6 => prprMctrPrty
    case 7 => prprMctrType
    case 8 => prprName
    case 9 => prprNpi
    case 10 => prprSts
    case 11 => prprTaxonomyCd
    case 12 => prprTermDt
    case 13 => prcrId
    case 14 => mctrDesc
    case 15 => mctrEntity
    case 16 => mctrType
    case 17 => mctrValue
    case 18 => prsnEffDt
    case 19 => prsnTermDt
    case 20 => nwnwId
    case 21 => nwprEffDt
    case 22 => nwprTermDt
    case 23 => pradId
    case 24 => pradEffDt
    case 25 => pradTermDt
    case 26 => pradState
    case 27 => prrgMctrType
    case 28 => prrgEffDt
    case 29 => prrgTermDt
  }
}
        




        


