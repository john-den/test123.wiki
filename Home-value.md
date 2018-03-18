# ORACLE FACETS PROD
facets.oracledb.dbserverurl=jdbc:oracle:thin:@va22plporc006.corp.agp.ads:1558:FAC1H
facets.oracledb.userid=APP_PPHD
facets.oracledb.password=gczH03l1NNrYqehaBMXalOFh9duJucRV
facets.oracledb.jdbcdriver=oracle.jdbc.driver.OracleDriver

facets.oracledb.dop1=4
facets.oracledb.dop2=8
facets.oracledb.dop3=16

#HADOOP PRODUCTION-CLUSTER HIVE
facets.hivedb.dbserverurl=jdbc:hive2://dwbdprod1r2m.wellpoint.com:10000/pinnga1ph_pr_prd_wh_gbd;AuthMech=1;KrbRealm=US.AD.WELLPOINT.COM;KrbHostFQDN=dwbdprod1r2m.wellpoint.com;KrbServiceName=hive
facets.hivedb.jdbcdriver=com.cloudera.hive.jdbc41.HS2Driver
facets.hivedb.schemaname=pinnga1ph_pr_prd_wh_gbd

kerberos.principal=srcpinnga1bthpr@US.AD.WELLPOINT.COM
kerberos.config=/etc/krb5.conf
kerberos.keytab=/home/srcpinnga1bthpr/srcpinnga1bthpr.keytab

#HADOOP PRODUCTION-CLUSTER IMPALA
facets.impaladb.dbserverurl=jdbc:impala://dwbdprod1r1w1.wellpoint.com:21050/pinnga1ph_pr_prd_wh_gbd;AuthMech=1;SSL=1;SSLTrustStore=/opt/cloudera/security/jks/truststore.jks;KrbRealm=US.AD.WELLPOINT.COM;KrbHostFQDN=dwbdprod1r1w1.wellpoint.com;KrbServiceName=impala
facets.impaladb.jdbcdriver=com.cloudera.impala.jdbc41.Driver

# HIVE PRODUCTION CLAIM HEADER
project.db.table.claimh.name=pinnga1ph_pr_prd_wh_gbd.cmc_clcl_claim

#RECON TABLE NAMES
project.db.tables.name=pinnga1ph_pr_prd_wh_gbd.cmc_clcl_claim,pinnga1ph_pr_prd_wh_gbd.cmc_cdml_cl_line,pinnga1ph_pr_prd_wh_gbd.cmc_clhc_cond_code,pinnga1ph_pr_prd_wh_gbd.cmc_clor_cl_ovr,pinnga1ph_pr_prd_wh_gbd.cmc_clcb_cl_cob,pinnga1ph_pr_prd_wh_gbd.cmc_clmd_diag,pinnga1ph_pr_prd_wh_gbd.cmc_cdcb_li_cob,pinnga1ph_pr_prd_wh_gbd.cmc_cdor_li_ovr,pinnga1ph_pr_prd_wh_gbd.cmc_clmf_mult_func,pinnga1ph_pr_prd_wh_gbd.cmc_clhp_hosp,pinnga1ph_pr_prd_wh_gbd.cmc_cdnp_nwx_prcng

#PRODUCTION EMAIL CONFIG
mail.username=srcpinnga1bthpr@us.ad.wellpoint.com
mail.userpwd=csVOL0jmsimBT7TtSumM+kQDE3WbZx9c
mail.smtp.host=smtpinternal.wellpoint.com
mail.smtp.port=25
mail.sender=srcpinnga1bthpr@us.ad.wellpoint.com
mail.recipient=dl-pi_data_foundation@hsbc.com
mail.subject=ETL Scheduler Failed - Program Integrity (PRODUCTION CLUSTER)

#SPARK LAUNCHER CONFIG
spark.home.location=/opt/cloudera/parcels/CDH/lib/spark
spark.resource.projectjar.location=/app/pin/nga1/pr/prd/etl/jars/piclaimsaggregator-1.0.0.jar
spark.conf.queue.project=root.ping_pool
spark.conf.executor.instances.project=40
spark.conf.executor.memory.project=35G
spark.conf.executor.cores.project=4
spark.conf.driver.memory.project=24G

#TRIGGER FILE FOR Kill and Fill,Incremental and Audit
oracle.status.file.path=/hdfsapp/pin/nga1/phi/all_lob/bin/pr/trg/oracle_refresh.done
#TRIGGER FILE FOR Uber table
project.status.file.path=/hdfsapp/pin/nga1/phi/all_lob/bin/pr/trg/project_refresh.done
