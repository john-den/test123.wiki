
package com.hsbc.hca.pi.account

import org.apache.commons.lang3.RandomUtils
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.functions.rank

import com.hsbc.hca.util.DateUtil
import com.typesafe.config.ConfigFactory


class ClaimsAggregator extends ETLStrategy with ImportTrait {

  override def importData() {
    val currentloadTime = DateUtil.getCurrentDate("yyyyMMddHHmmss")
    val sor_cd = "1104"
    val scrty_lvl_cd = "NULL"
    val load_log_key = getLoadLogKey
    val load_dt = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")
    val tblname = ConfigFactory.load().getString("claimh.db.table.name")
    val load_strt_dtm = load_dt
    val loadlogaudittable = ConfigFactory.load().getString("pgmintgt.audt.load.log.db.table.name")
    val claimheadertblname = tblname.split("""\.""").last

    val hiveContext = getHiveContext()
    import hiveContext.implicits._

    var inputDF = getInput(hiveContext)
    inputDF = inputDF.withColumn("sor_cd", lit(sor_cd)).withColumn("scrty_lvl_cd", lit(scrty_lvl_cd)).withColumn("load_log_key", lit(load_log_key)).withColumn("load_dt", lit(load_dt))

    var hiveDF = hiveContext.sql("SELECT * FROM " + tblname)

    // Retain only those INPUT records whose clcl_last_act_dtm is greater than the clcl_last_act_dtm of Hive records
    inputDF = inputDF.as("input").join(hiveDF.as("hive"), $"input.clcl_id" === $"hive.clcl_id", "left").filter($"input.clcl_last_act_dtm" >= $"hive.clcl_last_act_dtm" || $"hive.clcl_id".isNull).
      selectExpr("input.clcl_id", "CAST(input.meme_ck AS decimal(10,0))", "CAST(input.grgr_ck AS decimal(10,0))", "CAST(input.sbsb_ck AS decimal(10,0))", "CAST(input.sgsg_ck AS decimal(10,0))", "input.clcl_cl_type", "input.clcl_cl_sub_type", "input.clcl_pre_price_ind", "input.clcl_cur_sts", "input.clst_mctr_reas", "cast(input.clst_seq_no AS Decimal(5,0))", "input.clcl_site", "input.clcl_last_act_dtm", "input.clcl_input_dt", "input.clcl_recd_dt", "input.clcl_acpt_dtm", "input.clcl_paid_dt", "input.clcl_next_rev_dt", "input.clcl_low_svc_dt", "input.clcl_high_svc_dt", "input.clcl_id_adj_to", "input.clcl_id_adj_from", "input.clcl_id_crte_from", "input.cspd_cat", "input.pzap_id", "input.cscs_id", "input.cspi_id", "input.pdpd_id", "input.mepe_fi", "input.mepe_plan_entry_dt", "input.clcl_cobra_ind", "CAST(input.clcl_me_age AS decimal(5,0))", "input.meme_rel", "input.meme_sex", "input.meme_record_no", "input.meme_hicn", "input.nwpe_pfx", "input.nwpr_pfx", "input.nwcr_pfx", "input.pdbc_pfx_nppr", "input.pdbc_pfx_sedf", "input.prac_pfx", "input.pcag_pfx", "input.mdpc_pfx", "input.nwnw_id", "input.agag_id", "input.clcl_med_assgn_ind", "input.clcl_pay_pr_ind", "input.clcl_payee_pr_id", "input.clcl_rel_info_ind", "input.clcl_other_bn_ind", "input.clcl_acd_ind", "input.clcl_acd_state", "input.clcl_acd_dt", "CAST(input.clcl_acd_amt AS decimal(18,4))", "input.clcl_curr_ill_dt", "input.clcl_simi_ill_dt", "input.prpr_id", "input.clcl_pr_ss_ein_ind", "input.clcl_ntwk_ind", "input.clcl_pcp_ind", "input.clcl_prpr_id_pcp", "input.clcl_prpr_id_ref", "input.clcl_pa_acct_no", "input.clcl_ext_auth_no", "CAST(input.clcl_pa_paid_amt AS decimal(18,4))", "CAST(input.clcl_tot_chg AS decimal(18,4))", "CAST(input.clcl_tot_payable AS decimal(18,4))", "input.clcl_drag_or_ind", "input.clcl_drag_dt", "input.clcl_input_meth", "input.clcl_aiai_eob_ind", "input.clcl_eob_excd_id", "input.clcl_batch_id", "input.clcl_batch_action", "input.clcl_ce_ind", "input.clcl_cap_ind", "input.clcl_ag_source", "input.pdds_prod_type", "input.pdds_mctr_bcat", "input.clcl_micro_id", "input.clcl_unabl_from_dt", "input.clcl_unabl_to_dt", "input.clcl_relhp_from_dt", "input.clcl_relhp_to_dt", "input.clcl_out_lab_ind", "input.clcl_mecd_resub_no", "input.prad_type", "input.clcl_pca_ind", "input.clcl_ooa_ind", "input.clcl_ext_ref_ind", "input.clcl_rad_enc_ind", "input.clcl_rec_enc_ind", "input.clcl_cob_eob_ind", "input.clcl_pap_eob_ind", "input.clcl_hsa_ind", "input.clcl_rel_clcl_id", "input.usus_id", "CAST(input.clcl_lock_token AS decimal(5,0))", "input.atxr_source_id", "input.clcl_sec_adjud_nvl", "input.sor_cd", "input.scrty_lvl_cd", "cast(input.load_log_key AS BIGINT)", "cast(input.load_dt AS timestamp)")

    // Determine the Hive records that need to be updated (purged)
    val updateDF = hiveDF.as("hive").join(inputDF.as("input"), $"hive.clcl_id" === $"input.clcl_id", "inner").select("hive.clcl_id", "hive.meme_ck", "hive.grgr_ck", "hive.sbsb_ck", "hive.sgsg_ck", "hive.clcl_cl_type", "hive.clcl_cl_sub_type", "hive.clcl_pre_price_ind", "hive.clcl_cur_sts", "hive.clst_mctr_reas", "hive.clst_seq_no", "hive.clcl_site", "hive.clcl_last_act_dtm", "hive.clcl_input_dt", "hive.clcl_recd_dt", "hive.clcl_acpt_dtm", "hive.clcl_paid_dt", "hive.clcl_next_rev_dt", "hive.clcl_low_svc_dt", "hive.clcl_high_svc_dt", "hive.clcl_id_adj_to", "hive.clcl_id_adj_from", "hive.clcl_id_crte_from", "hive.cspd_cat", "hive.pzap_id", "hive.cscs_id", "hive.cspi_id", "hive.pdpd_id", "hive.mepe_fi", "hive.mepe_plan_entry_dt", "hive.clcl_cobra_ind", "hive.clcl_me_age", "hive.meme_rel", "hive.meme_sex", "hive.meme_record_no", "hive.meme_hicn", "hive.nwpe_pfx", "hive.nwpr_pfx", "hive.nwcr_pfx", "hive.pdbc_pfx_nppr", "hive.pdbc_pfx_sedf", "hive.prac_pfx", "hive.pcag_pfx", "hive.mdpc_pfx", "hive.nwnw_id", "hive.agag_id", "hive.clcl_med_assgn_ind", "hive.clcl_pay_pr_ind", "hive.clcl_payee_pr_id", "hive.clcl_rel_info_ind", "hive.clcl_other_bn_ind", "hive.clcl_acd_ind", "hive.clcl_acd_state", "hive.clcl_acd_dt", "hive.clcl_acd_amt", "hive.clcl_curr_ill_dt", "hive.clcl_simi_ill_dt", "hive.prpr_id", "hive.clcl_pr_ss_ein_ind", "hive.clcl_ntwk_ind", "hive.clcl_pcp_ind", "hive.clcl_prpr_id_pcp", "hive.clcl_prpr_id_ref", "hive.clcl_pa_acct_no", "hive.clcl_ext_auth_no", "hive.clcl_pa_paid_amt", "hive.clcl_tot_chg", "hive.clcl_tot_payable", "hive.clcl_drag_or_ind", "hive.clcl_drag_dt", "hive.clcl_input_meth", "hive.clcl_aiai_eob_ind", "hive.clcl_eob_excd_id", "hive.clcl_batch_id", "hive.clcl_batch_action", "hive.clcl_ce_ind", "hive.clcl_cap_ind", "hive.clcl_ag_source", "hive.pdds_prod_type", "hive.pdds_mctr_bcat", "hive.clcl_micro_id", "hive.clcl_unabl_from_dt", "hive.clcl_unabl_to_dt", "hive.clcl_relhp_from_dt", "hive.clcl_relhp_to_dt", "hive.clcl_out_lab_ind", "hive.clcl_mecd_resub_no", "hive.prad_type", "hive.clcl_pca_ind", "hive.clcl_ooa_ind", "hive.clcl_ext_ref_ind", "hive.clcl_rad_enc_ind", "hive.clcl_rec_enc_ind", "hive.clcl_cob_eob_ind", "hive.clcl_pap_eob_ind", "hive.clcl_hsa_ind", "hive.clcl_rel_clcl_id", "hive.usus_id", "hive.clcl_lock_token", "hive.atxr_source_id", "hive.clcl_sec_adjud_nvl", "hive.sor_cd", "hive.scrty_lvl_cd", "hive.load_log_key", "hive.load_dt")
    hiveDF = hiveDF.except(updateDF).unionAll(inputDF).repartition(1500)

    val newTargetHivefolder = ConfigFactory.load().getString("claimh.db.table.hdfs.folder").concat(currentloadTime)
    val hdfs = FileSystem.get(getHadoopConfiguration)
    hdfs.mkdirs(new Path(newTargetHivefolder))

    hiveContext.setConf("spark.sql.parquet.compression.codec", "snappy")
    hiveDF.write.mode(SaveMode.Overwrite).parquet(newTargetHivefolder)

    val alterTblSql = String.format("ALTER TABLE %s SET LOCATION \'%s\'", tblname, newTargetHivefolder)
    hiveContext.sql(alterTblSql)

    val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

    // Identify the type of ETL Load process and insert into audit table
    if (this.isInstanceOf[com.hsbc.hca.pi.account.recon.ReconTrait]) {
      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, claimheadertblname, load_strt_dtm, load_end_dtm, "R")
    } else if (this.isInstanceOf[com.hsbc.hca.pi.account.ImportTrait]) {
      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, claimheadertblname, load_strt_dtm, load_end_dtm, "A")
    }

  }

  /**
   * Obtain the JSON records as Input
   */
  def getInput(sqlContext: org.apache.spark.sql.hive.HiveContext) = {
    var inputDF = sqlContext.read.json(ConfigFactory.load().getString("json.hdfs.folder"))
    val orderby = Window.partitionBy("clcl_id").orderBy(inputDF("clcl_last_act_dtm").desc)
    inputDF = inputDF.withColumn("rank", rank().over(orderby)).filter("rank=1")
    inputDF = inputDF.selectExpr("clcl_id", "cast(meme_ck AS Decimal(10,0)) meme_ck", "cast(grgr_ck AS Decimal(10,0)) grgr_ck", "cast(sbsb_ck AS Decimal(10,0)) sbsb_ck", "cast(sgsg_ck AS Decimal(10,0)) sgsg_ck", "clcl_cl_type", "clcl_cl_sub_type", "clcl_pre_price_ind", "clcl_cur_sts", "clst_mctr_reas", "cast(clst_seq_no AS Decimal(5,0)) clst_seq_no", "clcl_site", "cast(clcl_last_act_dtm AS timestamp) clcl_last_act_dtm", "cast(clcl_input_dt AS timestamp) clcl_input_dt", "cast(clcl_recd_dt AS timestamp) clcl_recd_dt", "cast(clcl_acpt_dtm AS timestamp) clcl_acpt_dtm", "cast(clcl_paid_dt AS timestamp) clcl_paid_dt", "cast(clcl_next_rev_dt AS timestamp) clcl_next_rev_dt", "cast(clcl_low_svc_dt AS timestamp) clcl_low_svc_dt", "cast(clcl_high_svc_dt AS timestamp) clcl_high_svc_dt", "clcl_id_adj_to", "clcl_id_adj_from", "clcl_id_crte_from", "cspd_cat", "pzap_id", "cscs_id", "cspi_id", "pdpd_id", "mepe_fi", "cast(mepe_plan_entry_dt AS timestamp) mepe_plan_entry_dt", "clcl_cobra_ind", "cast(clcl_me_age AS Decimal(5,0)) clcl_me_age", "meme_rel", "meme_sex", "meme_record_no", "meme_hicn", "nwpe_pfx", "nwpr_pfx", "nwcr_pfx", "pdbc_pfx_nppr", "pdbc_pfx_sedf", "prac_pfx", "pcag_pfx", "mdpc_pfx", "nwnw_id", "agag_id", "clcl_med_assgn_ind", "clcl_pay_pr_ind", "clcl_payee_pr_id", "clcl_rel_info_ind", "clcl_other_bn_ind", "clcl_acd_ind", "clcl_acd_state", "cast(clcl_acd_dt AS timestamp) clcl_acd_dt", "cast(clcl_acd_amt AS Decimal(18,4)) clcl_acd_amt", "cast(clcl_curr_ill_dt AS timestamp) clcl_curr_ill_dt", "cast(clcl_simi_ill_dt AS timestamp) clcl_simi_ill_dt", "prpr_id", "clcl_pr_ss_ein_ind", "clcl_ntwk_ind", "clcl_pcp_ind", "clcl_prpr_id_pcp", "clcl_prpr_id_ref", "clcl_pa_acct_no", "clcl_ext_auth_no", "cast(clcl_pa_paid_amt AS Decimal(18,4)) clcl_pa_paid_amt", "cast(clcl_tot_chg AS Decimal(18,4)) clcl_tot_chg", "cast(clcl_tot_payable AS Decimal(18,4)) clcl_tot_payable", "clcl_drag_or_ind", "cast(clcl_drag_dt AS timestamp) clcl_drag_dt", "clcl_input_meth", "clcl_aiai_eob_ind", "clcl_eob_excd_id", "clcl_batch_id", "clcl_batch_action", "clcl_ce_ind", "clcl_cap_ind", "clcl_ag_source", "pdds_prod_type", "pdds_mctr_bcat", "clcl_micro_id", "cast(clcl_unabl_from_dt AS timestamp) clcl_unabl_from_dt", "cast(clcl_unabl_to_dt AS timestamp) clcl_unabl_to_dt", "cast(clcl_relhp_from_dt AS timestamp) clcl_relhp_from_dt", "cast(clcl_relhp_to_dt AS timestamp) clcl_relhp_to_dt", "clcl_out_lab_ind", "clcl_mecd_resub_no", "prad_type", "clcl_pca_ind", "clcl_ooa_ind", "clcl_ext_ref_ind", "clcl_rad_enc_ind", "clcl_rec_enc_ind", "clcl_cob_eob_ind", "clcl_pap_eob_ind", "clcl_hsa_ind", "clcl_rel_clcl_id", "usus_id", "cast(clcl_lock_token AS Decimal(5,0)) clcl_lock_token", "cast(atxr_source_id AS timestamp) atxr_source_id", "clcl_sec_adjud_nvl")

    inputDF
  }

}
===========================================================


