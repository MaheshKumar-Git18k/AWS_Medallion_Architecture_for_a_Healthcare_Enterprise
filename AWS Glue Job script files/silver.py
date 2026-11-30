import sys
from pyspark.sql.functions import *
from pyspark.sql.types import *
from functools import reduce
from operator import or_,and_
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME','appbronze','billbronze','branchbronze','doctbronze','labbronze','patbronze','prescbronze','surbronze','jobwatermark','apptempdir','billtempdir','branchtempdir','docttempdir','labtempdir','pattempdir','presctempdir','surtempdir'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

print("Job is running")

#s3 bronze path
appointmentsbronze=args['appbronze']
billingbronze=args['billbronze']
branchesbronze=args['branchbronze']
doctorsbronze=args['doctbronze']
labreportsbronze=args['labbronze']
patientsbronze=args['patbronze']
prescriptionsbronze=args['prescbronze']
surgeriesbronze=args['surbronze']

#s3 temp directory for redshift write/copy
app_tempdir=args['apptempdir']
bill_tempdir=args['billtempdir']
branch_tempdir=args['branchtempdir']
doct_tempdir=args['docttempdir']
lab_tempdir=args['labtempdir']
pat_tempdir=args['pattempdir']
presc_tempdir=args['presctempdir']
sur_tempdir=args['surtempdir']

#job watermark (s3) to track the read and unread data from bronze layer
watermark=args['jobwatermark']

#read s3 job wtermark file
silver_watermark=spark.read.format("delta").load(watermark)

#1.read appointments data from bronze layer,data transformation and write it in redshift (silver layer) via AWS glue JDBC connection
app_watermark=silver_watermark.select("app").collect()
app_ts=lit(app_watermark[0]["app"])

app_subset=["Case_ID","Patient_ID","Branch_ID","Date_of_Consultation","Requested_Doctor_ID","Consulted_Doctor_ID",
            "Reason_for_Visit","Diagnosis","Prescribed_Medication","Followup_Required","Nutritionist_Recommended"]

app_silver_df=spark.read.format("delta").load(appointmentsbronze).filter(col("ingested_at")>=app_ts).drop_duplicates(subset=app_subset)

app_clean_df=app_silver_df.withColumn("Serial_No", trim(col("Serial_No")).try_cast(IntegerType()))\
    .withColumn("Case_ID", trim(col("Case_ID")).try_cast(IntegerType()))\
    .withColumn("Patient_ID", upper(trim(col("Patient_ID"))))\
    .withColumn("Branch_ID", upper(trim(col("Branch_ID"))))\
    .withColumn("Date_of_Consultation", try_to_date(trim(col("Date_of_Consultation")),"M/d/yyyy"))\
    .withColumn("Requested_Doctor_ID", upper(trim(col("Requested_Doctor_ID"))))\
    .withColumn("Consulted_Doctor_ID", upper(trim(col("Consulted_Doctor_ID"))))\
    .withColumn("Reason_for_Visit", initcap(trim(col("Reason_for_Visit"))))\
    .withColumn("Diagnosis", initcap(trim(col("Diagnosis"))))\
    .withColumn("Prescribed_Medication", initcap(trim(col("Prescribed_Medication"))))\
    .withColumn("Followup_Required", initcap(trim(col("Followup_Required"))))\
    .withColumn("Nutritionist_Recommended", initcap(trim(col("Nutritionist_Recommended"))))
    
app_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
appkeycolumn=["Case_ID","Patient_ID","Date_of_Consultation"]
appnonkeycolumn=["Branch_ID","Requested_Doctor_ID","Consulted_Doctor_ID",
              "Reason_for_Visit","Diagnosis","Prescribed_Medication","Followup_Required","Nutritionist_Recommended"]

appkey=reduce(or_,[col(c).isNull() for c in appkeycolumn],lit(False))
appnonkey=reduce(or_,[col(nk).isNull() for nk in appnonkeycolumn],lit(False))

app_cleaned=app_clean_df.withColumn("Patient_ID", when(col("Patient_ID").isin(app_null),lit(None)).otherwise(col("Patient_ID")))\
    .withColumn("Branch_ID", when(col("Branch_ID").isin(app_null),lit(None)).otherwise(col("Branch_ID")))\
    .withColumn("Requested_Doctor_ID", when(col("Requested_Doctor_ID").isin(app_null),lit(None)).otherwise(col("Requested_Doctor_ID")))\
    .withColumn("Consulted_Doctor_ID", when(col("Consulted_Doctor_ID").isin(app_null),lit(None)).otherwise(col("Consulted_Doctor_ID")))\
    .withColumn("Reason_for_Visit", when(col("Reason_for_Visit").isin(app_null),lit(None)).otherwise(col("Reason_for_Visit")))\
    .withColumn("Diagnosis", when(col("Diagnosis").isin(app_null),lit(None)).otherwise(col("Diagnosis")))\
    .withColumn("Prescribed_Medication", when(col("Prescribed_Medication").isin(app_null),lit(None)).otherwise(col("Prescribed_Medication")))\
    .withColumn("Followup_Required", when(col("Followup_Required").isin(app_null),lit(None)).otherwise(col("Followup_Required")))\
    .withColumn("Nutritionist_Recommended", when(col("Nutritionist_Recommended").isin(app_null),lit(None)).otherwise(col("Nutritionist_Recommended")))\
    .withColumn("isnullcol", when(appkey, when(appnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
app_dyf=DynamicFrame.fromDF(app_cleaned,glueContext,"app_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
app_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_app;
CREATE TABLE dbschema.stg_app (LIKE dbschema.appointments);
"""

# 2. Post-action: Merge staging into target and clean up staging
app_post_query = """
MERGE INTO dbschema.appointments
USING dbschema.stg_app AS app_stage
ON dbschema.appointments.Case_ID=app_stage.Case_ID
AND dbschema.appointments.Patient_ID=app_stage.Patient_ID
AND dbschema.appointments.Date_of_Consultation=app_stage.Date_of_Consultation
WHEN MATCHED THEN
    UPDATE SET 
        Serial_No=app_stage.Serial_No,
        Branch_ID=app_stage.Branch_ID,
        Requested_Doctor_ID=app_stage.Requested_Doctor_ID,
        Consulted_Doctor_ID=app_stage.Consulted_Doctor_ID,
        Reason_for_Visit=app_stage.Reason_for_Visit,
        Diagnosis=app_stage.Diagnosis,
        Prescribed_Medication=app_stage.Prescribed_Medication,
        Followup_Required=app_stage.Followup_Required,
        Nutritionist_Recommended=app_stage.Nutritionist_Recommended,
        Source_file_name=app_stage.Source_file_name,
        ingested_at=app_stage.ingested_at,
        isnullcol=app_stage.isnullcol,
        updated_at=app_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Serial_No,Case_ID,Patient_ID,Branch_ID,Date_of_Consultation,Requested_Doctor_ID,Consulted_Doctor_ID,
    Reason_for_Visit,Diagnosis,Prescribed_Medication,Followup_Required,Nutritionist_Recommended,Source_file_name,ingested_at,isnullcol)
    
    VALUES (app_stage.Serial_No,app_stage.Case_ID,app_stage.Patient_ID,app_stage.Branch_ID,app_stage.Date_of_Consultation,app_stage.Requested_Doctor_ID,app_stage.Consulted_Doctor_ID,
    app_stage.Reason_for_Visit,app_stage.Diagnosis,app_stage.Prescribed_Medication,app_stage.Followup_Required,app_stage.Nutritionist_Recommended,app_stage.Source_file_name,
    app_stage.ingested_at,app_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_app;
"""

# 3. Connection options pointing dbtable to the STAGING table
app_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_app",
    "preactions": app_pre_query,
    "postactions": app_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=app_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=app_connection_options,
    redshift_tmp_dir=app_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("app", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)
print("appointments data updated in redshift table")

#2.read billings data from bronze layer,data transformation and write it in redshift(silver layer) via AWS glue JDBC connection
bill_watermark=silver_watermark.select("bill").collect()
bill_ts=lit(bill_watermark[0]["bill"])

bill_subset=["Claim_ID","Patient_ID","Case_ID","Branch_ID","Total_Bill","Insurance_Provider","Amount_Covered","Out_of_Pocket_Expenses","Claim_Status"]

bill_silver_df=spark.read.format("delta").load(billingbronze).filter(col("ingested_at")>=bill_ts).drop_duplicates(subset=bill_subset)

bill_clean_df=bill_silver_df.withColumn("Serial_No", trim(col("Serial_No")).try_cast(IntegerType()))\
    .withColumn("Claim_ID",trim(col("Claim_ID")).try_cast(LongType()))\
    .withColumn("Patient_ID", upper(trim(col("Patient_ID"))))\
    .withColumn("Case_ID", trim(col("Case_ID")).try_cast(IntegerType()))\
    .withColumn("Branch_ID", upper(trim(col("Branch_ID"))))\
    .withColumn("Total_Bill", trim(col("Total_Bill")).try_cast(DoubleType()))\
    .withColumn("Insurance_Provider", initcap(trim(col("Insurance_Provider"))))\
    .withColumn("Amount_Covered",trim(col("Amount_Covered")).try_cast(DoubleType()))\
    .withColumn("Out_of_Pocket_Expenses", trim(col("Out_of_Pocket_Expenses")).try_cast(DoubleType()))\
    .withColumn("Claim_Status", initcap(trim(col("Claim_Status"))))
    
bill_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
billkeycolumn=["Claim_ID","Patient_ID","Case_ID","Branch_ID","Total_Bill","Insurance_Provider","Amount_Covered","Out_of_Pocket_Expenses","Claim_Status"]
billnonkeycolumn=["Serial_No"]

billkey=reduce(or_,[col(bk).isNull() for bk in billkeycolumn],lit(False))
billnonkey=reduce(or_,[col(bnk).isNull() for bnk in billnonkeycolumn],lit(False))

bill_cleaned=bill_clean_df.withColumn("Patient_ID", when(col("Patient_ID").isin(bill_null),lit(None)).otherwise(col("Patient_ID")))\
    .withColumn("Branch_ID", when(col("Branch_ID").isin(bill_null),lit(None)).otherwise(col("Branch_ID")))\
    .withColumn("Insurance_Provider", when(col("Insurance_Provider").isin(bill_null),lit(None)).otherwise(col("Insurance_Provider")))\
    .withColumn("Claim_Status", when(col("Claim_Status").isin(bill_null),lit(None)).otherwise(col("Claim_Status")))\
    .withColumn("isnullcol", when(billkey, when(billnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
bill_dyf=DynamicFrame.fromDF(bill_cleaned,glueContext,"bill_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
bill_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_bill;
CREATE TABLE dbschema.stg_bill (LIKE dbschema.billings);
"""

# 2. Post-action: Merge staging into target and clean up staging
bill_post_query = """
MERGE INTO dbschema.billings
USING dbschema.stg_bill AS bill_stage
ON dbschema.billings.Claim_ID=bill_stage.Claim_ID
AND dbschema.billings.Patient_ID=bill_stage.Patient_ID
AND dbschema.billings.Case_ID=bill_stage.Case_ID
AND dbschema.billings.Total_Bill=bill_stage.Total_Bill
AND dbschema.billings.Claim_Status=bill_stage.Claim_Status

WHEN MATCHED THEN
    UPDATE SET 
        Serial_No=bill_stage.Serial_No,
        Branch_ID=bill_stage.Branch_ID,
        Insurance_Provider=bill_stage.Insurance_Provider,
        Amount_Covered=bill_stage.Amount_Covered,
        Out_of_Pocket_Expenses=bill_stage.Out_of_Pocket_Expenses,
        Source_file_name=bill_stage.Source_file_name,
        ingested_at=bill_stage.ingested_at,
        isnullcol=bill_stage.isnullcol,
        updated_at=bill_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Serial_No,Claim_ID,Patient_ID,Case_ID,Branch_ID,Total_Bill,Insurance_Provider,Amount_Covered,
    Out_of_Pocket_Expenses,Claim_Status,Source_file_name,ingested_at,isnullcol)
    
    VALUES (bill_stage.Serial_No,bill_stage.Claim_ID,bill_stage.Patient_ID,bill_stage.Case_ID,bill_stage.Branch_ID,bill_stage.Total_Bill,bill_stage.Insurance_Provider,
    bill_stage.Amount_Covered,bill_stage.Out_of_Pocket_Expenses,bill_stage.Claim_Status,bill_stage.Source_file_name,bill_stage.ingested_at,bill_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_bill;
"""

# 3. Connection options pointing dbtable to the STAGING table
bill_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_bill",
    "preactions": bill_pre_query,
    "postactions": bill_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=bill_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=bill_connection_options,
    redshift_tmp_dir=bill_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("bill", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)
print("billing data updated in redshift")

#3.read branches data from bronze layer,data transformation and write it in redshift(silver layer) via AWS glue JDBC connection
branch_watermark=silver_watermark.select("branch").collect()
branch_ts=lit(branch_watermark[0]["branch"])

branch_subset=["Branch_ID","Location"]

branch_silver_df=spark.read.format("delta").load(branchesbronze).filter(col("ingested_at")>=branch_ts).drop_duplicates(subset=branch_subset)

branch_clean_df=branch_silver_df.withColumn("Sl_No", trim(col("Sl_No")).try_cast(IntegerType()))\
    .withColumn("Branch_ID", upper(trim(col("Branch_ID"))))\
    .withColumn("Location", initcap(trim(col("Location"))))\
    .withColumn("OT_Available", initcap(trim(col("OT_Available"))))\
    .withColumn("Inhouse_Anesthetician", initcap(trim(col("Inhouse_Anesthetician"))))\
    .withColumn("No_of_OTs", trim(col("No_of_OTs")).try_cast(IntegerType()))\
    .withColumn("Inhouse_Pharmacy", initcap(trim(col("Inhouse_Pharmacy"))))\
    .withColumn("Inhouse_Nutritionist", initcap(trim(col("Inhouse_Nutritionist"))))\
    .withColumn("Inpatient_Rooms",trim(col("Inpatient_Rooms")).try_cast(IntegerType()))\
    .withColumn("Luxury_Suite_Rooms", initcap(trim(col("Luxury_Suite_Rooms"))))\
    .withColumn("Prayer_Room", initcap(trim(col("Prayer_Room"))))\
    .withColumn("Kids_Play_Area", initcap(trim(col("Kids_Play_Area"))))

branch_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
branchkeycolumn=["Branch_ID","Location"]
branchnonkeycolumn=["Sl_No",'OT_Available','Inhouse_Anesthetician','No_of_OTs','Inhouse_Pharmacy','Inhouse_Nutritionist',
                    'Inpatient_Rooms','Luxury_Suite_Rooms','Prayer_Room','Kids_Play_Area']

branchkey=reduce(or_,[col(brk).isNull() for brk in branchkeycolumn],lit(False))
branchnonkey=reduce(or_,[col(brnk).isNull() for brnk in branchnonkeycolumn],lit(False))

branch_cleaned=branch_clean_df.withColumn("Branch_ID", when(col("Branch_ID").isin(branch_null),lit(None)).otherwise(col("Branch_ID")))\
    .withColumn("Location", when(col("Location").isin(branch_null),lit(None)).otherwise(col("Location")))\
    .withColumn("OT_Available", when(col("OT_Available").isin(branch_null),lit(None)).otherwise(col("OT_Available")))\
    .withColumn("Inhouse_Anesthetician", when(col("Inhouse_Anesthetician").isin(branch_null),lit(None)).otherwise(col("Inhouse_Anesthetician")))\
    .withColumn("Inhouse_Pharmacy", when(col("Inhouse_Pharmacy").isin(branch_null),lit(None)).otherwise(col("Inhouse_Pharmacy")))\
    .withColumn("Inhouse_Nutritionist", when(col("Inhouse_Nutritionist").isin(branch_null),lit(None)).otherwise(col("Inhouse_Nutritionist")))\
    .withColumn("Luxury_Suite_Rooms", when(col("Luxury_Suite_Rooms").isin(branch_null),lit(None)).otherwise(col("Luxury_Suite_Rooms")))\
    .withColumn("Prayer_Room", when(col("Prayer_Room").isin(branch_null),lit(None)).otherwise(col("Prayer_Room")))\
    .withColumn("Kids_Play_Area", when(col("Kids_Play_Area").isin(branch_null),lit(None)).otherwise(col("Kids_Play_Area")))\
    .withColumn("isnullcol", when(branchkey, when(branchnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
branch_dyf=DynamicFrame.fromDF(branch_cleaned,glueContext,"branch_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
branch_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_branch;
CREATE TABLE dbschema.stg_branch (LIKE dbschema.branches);
"""

# 2. Post-action: Merge staging into target and clean up staging
branch_post_query = """
MERGE INTO dbschema.branches
USING dbschema.stg_branch AS branch_stage
ON dbschema.branches.Branch_ID=branch_stage.Branch_ID
AND dbschema.branches.Location=branch_stage.Location

WHEN MATCHED THEN
    UPDATE SET 
        Sl_No=branch_stage.Sl_No,
        OT_Available=branch_stage.OT_Available,
        Inhouse_Anesthetician=branch_stage.Inhouse_Anesthetician,
        No_of_OTs=branch_stage.No_of_OTs,
        Inhouse_Pharmacy=branch_stage.Inhouse_Pharmacy,
        Inhouse_Nutritionist=branch_stage.Inhouse_Nutritionist,
        Inpatient_Rooms=branch_stage.Inpatient_Rooms,
        Luxury_Suite_Rooms=branch_stage.Luxury_Suite_Rooms,
        Prayer_Room=branch_stage.Prayer_Room,
        Kids_Play_Area=branch_stage.Kids_Play_Area,
        Source_file_name=branch_stage.Source_file_name,
        ingested_at=branch_stage.ingested_at,
        isnullcol=branch_stage.isnullcol,
        updated_at=branch_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Sl_No,Branch_ID,Location,OT_Available,Inhouse_Anesthetician,No_of_OTs,Inhouse_Pharmacy,Inhouse_Nutritionist,Inpatient_Rooms,
    Luxury_Suite_Rooms,Prayer_Room,Kids_Play_Area,Source_file_name,ingested_at,isnullcol)
    
    VALUES (branch_stage.Sl_No,branch_stage.Branch_ID,branch_stage.Location,branch_stage.OT_Available,branch_stage.Inhouse_Anesthetician,branch_stage.No_of_OTs,
    branch_stage.Inhouse_Pharmacy,branch_stage.Inhouse_Nutritionist,branch_stage.Inpatient_Rooms,branch_stage.Luxury_Suite_Rooms,
    branch_stage.Prayer_Room,branch_stage.Kids_Play_Area,branch_stage.Source_file_name,branch_stage.ingested_at,branch_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_branch;
"""

# 3. Connection options pointing dbtable to the STAGING table
branch_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_branch",
    "preactions": branch_pre_query,
    "postactions": branch_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=branch_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=branch_connection_options,
    redshift_tmp_dir=branch_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("branch", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)
print("branches data update in redshift")

#4.read doctors data from bronze layer,data transformation and write it in redshift(silver layer) via AWS glue JDBC connection
doct_watermark=silver_watermark.select("doct").collect()
doct_ts=lit(doct_watermark[0]["doct"])

doct_subset=["Doctor_ID"]

doct_silver_df=spark.read.format("delta").load(doctorsbronze).filter(col("ingested_at")>=doct_ts).drop_duplicates(subset=doct_subset)

doct_clean_df=doct_silver_df.withColumn("Sl_No", trim(col("Sl_No")).try_cast(IntegerType()))\
    .withColumn("Doctor_Name", initcap(trim(col("Doctor_Name"))))\
    .withColumn("Doctor_ID", upper(trim(col("Doctor_ID"))))\
    .withColumn("Specialization", initcap(trim(col("Specialization"))))\
    .withColumn("Qualification", initcap(trim(col("Qualification"))))\
    .withColumn("Surgery_Experience", trim(col("Surgery_Experience")).try_cast(IntegerType()))\
    .withColumn("Practicing_Branch", upper(trim(col("Practicing_Branch"))))\
    .withColumn("Other_Branches_Visited", upper(trim(col("Other_Branches_Visited"))))
    
doct_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
doctkeycolumn=["Doctor_ID"]
doctnonkeycolumn=['Sl_No', 'Doctor_Name', 'Specialization', 'Qualification', 'Surgery_Experience',
                  'Practicing_Branch', 'Other_Branches_Visited']

doctkey=reduce(or_,[col(dk).isNull() for dk in doctkeycolumn],lit(False))
doctnonkey=reduce(or_,[col(dnk).isNull() for dnk in doctnonkeycolumn],lit(False))

doct_cleaned=doct_clean_df.withColumn("Doctor_Name", when(col("Doctor_Name").isin(doct_null),lit(None)).otherwise(col("Doctor_Name")))\
    .withColumn("Doctor_ID", when(col("Doctor_ID").isin(doct_null),lit(None)).otherwise(col("Doctor_ID")))\
    .withColumn("Specialization", when(col("Specialization").isin(doct_null),lit(None)).otherwise(col("Specialization")))\
    .withColumn("Qualification", when(col("Qualification").isin(doct_null),lit(None)).otherwise(col("Qualification")))\
    .withColumn("Practicing_Branch", when(col("Practicing_Branch").isin(doct_null),lit(None)).otherwise(col("Practicing_Branch")))\
    .withColumn("Other_Branches_Visited", when(col("Other_Branches_Visited").isin(doct_null),lit(None)).otherwise(col("Other_Branches_Visited")))\
    .withColumn("isnullcol", when(doctkey, when(doctnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
doct_dyf=DynamicFrame.fromDF(doct_cleaned,glueContext,"doct_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
doct_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_doct;
CREATE TABLE dbschema.stg_doct (LIKE dbschema.doctors);
"""

# 2. Post-action: Merge staging into target and clean up staging
doct_post_query = """
MERGE INTO dbschema.doctors
USING dbschema.stg_doct AS doct_stage
ON dbschema.doctors.Doctor_ID=doct_stage.Doctor_ID

WHEN MATCHED THEN
    UPDATE SET 
        Sl_No=doct_stage.Sl_No,
        Doctor_Name=doct_stage.Doctor_Name,
        Specialization=doct_stage.Specialization,
        Qualification=doct_stage.Qualification,
        Surgery_Experience=doct_stage.Surgery_Experience,
        Practicing_Branch=doct_stage.Practicing_Branch,
        Other_Branches_Visited=doct_stage.Other_Branches_Visited,
        Source_file_name=doct_stage.Source_file_name,
        ingested_at=doct_stage.ingested_at,
        isnullcol=doct_stage.isnullcol,
        updated_at=doct_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Sl_No,Doctor_Name,Doctor_ID,Specialization,Qualification,Surgery_Experience,
    Practicing_Branch,Other_Branches_Visited,Source_file_name,ingested_at,isnullcol)
    
    VALUES (doct_stage.Sl_No,doct_stage.Doctor_Name,doct_stage.Doctor_ID,doct_stage.Specialization,doct_stage.Qualification,doct_stage.Surgery_Experience,
    doct_stage.Practicing_Branch,doct_stage.Other_Branches_Visited,doct_stage.Source_file_name,doct_stage.ingested_at,doct_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_doct;
"""

# 3. Connection options pointing dbtable to the STAGING table
doct_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_doct",
    "preactions": doct_pre_query,
    "postactions": doct_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=doct_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=doct_connection_options,
    redshift_tmp_dir=doct_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("doct", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)
print("doctors data updated in redshift")

#5.read lab reports data from bronze layer,data transformation and write it in redshift(silver layer) via AWS glue JDBC connection
lab_watermark=silver_watermark.select("lab").collect()
lab_ts=lit(lab_watermark[0]["lab"])

lab_subset=["Report_ID"]

lab_silver_df=spark.read.format("delta").load(labreportsbronze).filter(col("ingested_at")>=lab_ts).drop_duplicates(subset=lab_subset)

lab_clean_df=lab_silver_df.withColumn("Serial_No", trim(col("Serial_No")).try_cast(IntegerType()))\
    .withColumn("Report_ID", trim(col("Report_ID")).try_cast(LongType()))\
    .withColumn("Case_ID", trim(col("Case_ID")).try_cast(IntegerType()))\
    .withColumn("Patient_ID", upper(trim(col("Patient_ID"))))\
    .withColumn("Branch_ID", upper(trim(col("Branch_ID"))))\
    .withColumn("Test_Name", upper(trim(col("Test_Name"))))\
    .withColumn("Test_Date", try_to_date(trim(col("Test_Date")),"M/d/yyyy"))\
    .withColumn("Result", upper(trim(col("Result"))))
    
lab_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
labkeycolumn=["Report_ID"]
labnonkeycolumn=['Serial_No', 'Case_ID', 'Patient_ID', 'Branch_ID', 'Test_Name',
                  'Test_Date', 'Result']

labkey=reduce(or_,[col(lk).isNull() for lk in labkeycolumn],lit(False))
labnonkey=reduce(or_,[col(lnk).isNull() for lnk in labnonkeycolumn],lit(False))

lab_cleaned=lab_clean_df.withColumn("Patient_ID", when(col("Patient_ID").isin(lab_null),lit(None)).otherwise(col("Patient_ID")))\
    .withColumn("Branch_ID", when(col("Branch_ID").isin(lab_null),lit(None)).otherwise(col("Branch_ID")))\
    .withColumn("Test_Name", when(col("Test_Name").isin(lab_null),lit(None)).otherwise(col("Test_Name")))\
    .withColumn("Result", when(col("Result").isin(lab_null),lit(None)).otherwise(col("Result")))\
    .withColumn("isnullcol", when(labkey, when(labnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
lab_dyf=DynamicFrame.fromDF(lab_cleaned,glueContext,"lab_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
lab_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_lab;
CREATE TABLE dbschema.stg_lab (LIKE dbschema.labreports);
"""

# 2. Post-action: Merge staging into target and clean up staging
lab_post_query = """
MERGE INTO dbschema.labreports
USING dbschema.stg_lab AS lab_stage
ON dbschema.labreports.Report_ID=lab_stage.Report_ID

WHEN MATCHED THEN
    UPDATE SET 
        Serial_No=lab_stage.Serial_No,
        Case_ID=lab_stage.Case_ID,
        Patient_ID=lab_stage.Patient_ID,
        Branch_ID=lab_stage.Branch_ID,
        Test_Name=lab_stage.Test_Name,
        Test_Date=lab_stage.Test_Date,
        Result=lab_stage.Result,
        Source_file_name=lab_stage.Source_file_name,
        ingested_at=lab_stage.ingested_at,
        isnullcol=lab_stage.isnullcol,
        updated_at=lab_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Serial_No,Report_ID,Case_ID,Patient_ID,Branch_ID,Test_Name,Test_Date,Result,Source_file_name,ingested_at,isnullcol)
    
    VALUES (lab_stage.Serial_No,lab_stage.Report_ID,lab_stage.Case_ID,lab_stage.Patient_ID,lab_stage.Branch_ID,lab_stage.Test_Name,
    lab_stage.Test_Date,lab_stage.Result,lab_stage.Source_file_name,lab_stage.ingested_at,lab_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_lab;
"""

# 3. Connection options pointing dbtable to the STAGING table
lab_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_lab",
    "preactions": lab_pre_query,
    "postactions": lab_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=lab_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=lab_connection_options,
    redshift_tmp_dir=lab_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("lab", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)
print("lapreports data updated in redshift")

#6.read patients data from bronze layer,data transformation and write it in redshift(silver layer) via AWS glue JDBC connection
pat_watermark=silver_watermark.select("pat").collect()
pat_ts=lit(pat_watermark[0]["pat"])

pat_subset=["Patient_ID"]

pat_silver_df=spark.read.format("delta").load(patientsbronze).filter(col("ingested_at")>=pat_ts).drop_duplicates(subset=pat_subset)

pat_clean_df=pat_silver_df.withColumn("Sl_No", trim(col("Sl_No")).try_cast(IntegerType()))\
    .withColumn("Patient_ID", upper(trim(col("Patient_ID"))))\
    .withColumn("Date_of_Registration", try_to_date(trim(col("Date_of_Registration")),"M/d/yyyy"))\
    .withColumn("Date_of_First_Consultation", try_to_date(trim(col("Date_of_First_Consultation")),"M/d/yyyy"))\
    .withColumn("Date_of_Latest_Consultation", try_to_date(trim(col("Date_of_Latest_Consultation")),"M/d/yyyy"))\
    .withColumn("Overall_Satisfaction_Rating", trim(col("Overall_Satisfaction_Rating")).try_cast(IntegerType()))\
    .withColumn("Admission", initcap(trim(col("Admission"))))\
    .withColumn("Surgery_Underwent", initcap(trim(col("Surgery_Underwent"))))\
    .withColumn("Total_Number_of_Visits", trim(col("Total_Number_of_Visits")).try_cast(IntegerType()))
    
pat_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
patkeycolumn=["Patient_ID"]
patnonkeycolumn=['Sl_No', 'Date_of_Registration', 'Date_of_First_Consultation', 'Date_of_Latest_Consultation', 'Overall_Satisfaction_Rating',
                  'Admission', 'Surgery_Underwent','Total_Number_of_Visits']

patkey=reduce(or_,[col(lk).isNull() for lk in patkeycolumn],lit(False))
patnonkey=reduce(or_,[col(lnk).isNull() for lnk in patnonkeycolumn],lit(False))

pat_cleaned=pat_clean_df.withColumn("Patient_ID", when(col("Patient_ID").isin(pat_null),lit(None)).otherwise(col("Patient_ID")))\
    .withColumn("Admission", when(col("Admission").isin(pat_null),lit(None)).otherwise(col("Admission")))\
    .withColumn("Surgery_Underwent", when(col("Surgery_Underwent").isin(pat_null),lit(None)).otherwise(col("Surgery_Underwent")))\
    .withColumn("isnullcol", when(patkey, when(patnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
pat_dyf=DynamicFrame.fromDF(pat_cleaned,glueContext,"pat_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
pat_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_pat;
CREATE TABLE dbschema.stg_pat (LIKE dbschema.patients);
"""

# 2. Post-action: Merge staging into target and clean up staging
pat_post_query = """
MERGE INTO dbschema.patients
USING dbschema.stg_pat AS pat_stage
ON dbschema.patients.Patient_ID=pat_stage.Patient_ID

WHEN MATCHED THEN
    UPDATE SET 
        Sl_No=pat_stage.Sl_No,
        Date_of_Registration=pat_stage.Date_of_Registration,
        Date_of_First_Consultation=pat_stage.Date_of_First_Consultation,
        Date_of_Latest_Consultation=pat_stage.Date_of_Latest_Consultation,
        Overall_Satisfaction_Rating=pat_stage.Overall_Satisfaction_Rating,
        Admission=pat_stage.Admission,
        Surgery_Underwent=pat_stage.Surgery_Underwent,
        Total_Number_of_Visits=pat_stage.Total_Number_of_Visits,
        Source_file_name=pat_stage.Source_file_name,
        ingested_at=pat_stage.ingested_at,
        isnullcol=pat_stage.isnullcol,
        updated_at=pat_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Sl_No,Patient_ID,Date_of_Registration,Date_of_First_Consultation,Date_of_Latest_Consultation,Overall_Satisfaction_Rating,
            Admission,Surgery_Underwent,Total_Number_of_Visits,isnullcol)
    
    VALUES (pat_stage.Sl_No,pat_stage.Patient_ID,pat_stage.Date_of_Registration,pat_stage.Date_of_First_Consultation,pat_stage.Date_of_Latest_Consultation,
    pat_stage.Overall_Satisfaction_Rating,pat_stage.Admission,pat_stage.Surgery_Underwent,pat_stage.Total_Number_of_Visits,pat_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_pat;
"""

# 3. Connection options pointing dbtable to the STAGING table
pat_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_pat",
    "preactions": pat_pre_query,
    "postactions": pat_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=pat_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=pat_connection_options,
    redshift_tmp_dir=pat_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("pat", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)
print("patients data updated in redshift")

#7.read prescriptions data from bronze layer,data transformation and write it in redshift(silver layer) via AWS glue JDBC connection
presc_watermark=silver_watermark.select("presc").collect()
presc_ts=lit(presc_watermark[0]["presc"])

presc_subset=["Bill_ID"]

presc_silver_df=spark.read.format("delta").load(prescriptionsbronze).filter(col("ingested_at")>=presc_ts).drop_duplicates(subset=presc_subset)

presc_clean_df=presc_silver_df.withColumn("Serial_No", trim(col("Serial_No")).try_cast(IntegerType()))\
    .withColumn("Bill_ID", trim(col("Bill_ID")).try_cast(LongType()))\
    .withColumn("Patient_ID", upper(trim(col("Patient_ID"))))\
    .withColumn("Doctor_ID", upper(trim(col("Doctor_ID"))))\
    .withColumn("Medication_Name", initcap(trim(col("Medication_Name"))))\
    .withColumn("Dosage", upper(trim(col("Dosage"))))\
    .withColumn("Quantity", trim(col("Quantity")).try_cast(IntegerType()))\
    .withColumn("Pharmacy_Availability", initcap(trim(col("Pharmacy_Availability"))))\
    .withColumn("Issued_Date", try_to_date(trim(col("Issued_Date")),"M/d/yyyy"))
    
presc_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
presckeycolumn=["Bill_ID"]
prescnonkeycolumn=['Serial_No', 'Patient_ID', 'Doctor_ID', 'Medication_Name', 'Dosage',
                  'Quantity', 'Pharmacy_Availability','Issued_Date']

presckey=reduce(or_,[col(pk).isNull() for pk in presckeycolumn],lit(False))
prescnonkey=reduce(or_,[col(pnk).isNull() for pnk in prescnonkeycolumn],lit(False))

presc_cleaned=presc_clean_df.withColumn("Patient_ID", when(col("Patient_ID").isin(presc_null),lit(None)).otherwise(col("Patient_ID")))\
    .withColumn("Doctor_ID", when(col("Doctor_ID").isin(presc_null),lit(None)).otherwise(col("Doctor_ID")))\
    .withColumn("Medication_Name", when(col("Medication_Name").isin(presc_null),lit(None)).otherwise(col("Medication_Name")))\
    .withColumn("Dosage", when(col("Dosage").isin(presc_null),lit(None)).otherwise(col("Dosage")))\
    .withColumn("Pharmacy_Availability", when(col("Pharmacy_Availability").isin(presc_null),lit(None)).otherwise(col("Pharmacy_Availability")))\
    .withColumn("isnullcol", when(presckey, when(prescnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
presc_dyf=DynamicFrame.fromDF(presc_cleaned,glueContext,"presc_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
presc_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_presc;
CREATE TABLE dbschema.stg_presc (LIKE dbschema.prescriptions);
"""

# 2. Post-action: Merge staging into target and clean up staging
presc_post_query = """
MERGE INTO dbschema.prescriptions
USING dbschema.stg_presc AS presc_stage
ON dbschema.prescriptions.Bill_ID=presc_stage.Bill_ID

WHEN MATCHED THEN
    UPDATE SET 
        Serial_No=presc_stage.Serial_No,
        Patient_ID=presc_stage.Patient_ID,
        Doctor_ID=presc_stage.Doctor_ID,
        Medication_Name=presc_stage.Medication_Name,
        Dosage=presc_stage.Dosage,
        Quantity=presc_stage.Quantity,
        Pharmacy_Availability=presc_stage.Pharmacy_Availability,
        Issued_Date=presc_stage.Issued_Date,
        Source_file_name=presc_stage.Source_file_name,
        ingested_at=presc_stage.ingested_at,
        isnullcol=presc_stage.isnullcol,
        updated_at=presc_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Serial_No,Bill_ID,Patient_ID,Doctor_ID,Medication_Name,Dosage,Quantity,
    Pharmacy_Availability,Issued_Date,Source_file_name,ingested_at,isnullcol)
    
    VALUES (presc_stage.Serial_No,presc_stage.Bill_ID,presc_stage.Patient_ID,presc_stage.Doctor_ID,presc_stage.Medication_Name,presc_stage.Dosage,presc_stage.Quantity,
    presc_stage.Pharmacy_Availability,presc_stage.Issued_Date,presc_stage.Source_file_name,presc_stage.ingested_at,presc_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_presc;
"""

# 3. Connection options pointing dbtable to the STAGING table
presc_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_presc",
    "preactions": presc_pre_query,
    "postactions": presc_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=presc_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=presc_connection_options,
    redshift_tmp_dir=presc_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("presc", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)
print("prescriptions data update in redshift")

#8.read surgeries data from bronze layer,data transformation and write it in redshift(silver layer) via AWS glue JDBC connection
sur_watermark=silver_watermark.select("sur").collect()
sur_ts=lit(sur_watermark[0]["sur"])

sur_subset=["Case_ID","Surgery_Date"]

sur_silver_df=spark.read.format("delta").load(surgeriesbronze).filter(col("ingested_at")>=sur_ts).drop_duplicates(subset=sur_subset)

sur_clean_df=sur_silver_df.withColumn("Serial_No", trim(col("Serial_No")).try_cast(IntegerType()))\
    .withColumn("Case_ID", trim(col("Case_ID")).try_cast(IntegerType()))\
    .withColumn("Patient_ID", upper(trim(col("Patient_ID"))))\
    .withColumn("Doctor_ID", upper(trim(col("Doctor_ID"))))\
    .withColumn("Branch_ID", upper(trim(col("Branch_ID"))))\
    .withColumn("Surgery_Type", initcap(trim(col("Surgery_Type"))))\
    .withColumn("Surgery_Date", try_to_date(trim(col("Surgery_Date")),"M/d/yyyy"))\
    .withColumn("Anesthesia_Type", initcap(trim(col("Anesthesia_Type"))))\
    .withColumn("Surgery_Outcome", initcap(trim(col("Surgery_Outcome"))))\
    .withColumn("Surgery_Duration_hours", trim(col("Surgery_Duration_hours")).try_cast(IntegerType()))\
    .withColumn("Recovery_Period_days", trim(col("Recovery_Period_days")).try_cast(IntegerType()))
    
sur_null=["NULL","Null"," ","","NAN","Nan","NaN","N/A","N/a","n/a","None","NONE","none","-"]
surkeycolumn=["Case_ID","Patient_ID","Doctor_ID","Surgery_Type","Surgery_Date"]
surnonkeycolumn=['Serial_No','Branch_ID','Anesthesia_Type','Surgery_Outcome',
                 'Surgery_Duration_hours','Recovery_Period_days','Source_file_name', 'ingested_at']

surkey=reduce(or_,[col(sk).isNull() for sk in surkeycolumn],lit(False))
surnonkey=reduce(or_,[col(snk).isNull() for snk in surnonkeycolumn],lit(False))

sur_cleaned=sur_clean_df.withColumn("Patient_ID", when(col("Patient_ID").isin(sur_null),lit(None)).otherwise(col("Patient_ID")))\
    .withColumn("Doctor_ID", when(col("Doctor_ID").isin(sur_null),lit(None)).otherwise(col("Doctor_ID")))\
    .withColumn("Branch_ID", when(col("Branch_ID").isin(sur_null),lit(None)).otherwise(col("Branch_ID")))\
    .withColumn("Surgery_Type", when(col("Surgery_Type").isin(sur_null),lit(None)).otherwise(col("Surgery_Type")))\
    .withColumn("Anesthesia_Type", when(col("Anesthesia_Type").isin(sur_null),lit(None)).otherwise(col("Anesthesia_Type")))\
    .withColumn("Surgery_Outcome", when(col("Surgery_Outcome").isin(sur_null),lit(None)).otherwise(col("Surgery_Outcome")))\
    .withColumn("isnullcol", when(surkey, when(surnonkey,lit("NullCol")).otherwise(lit("KeyColumnNull"))).otherwise(lit("NoNull")))
    
sur_dyf=DynamicFrame.fromDF(sur_cleaned,glueContext,"sur_dyf")

# 1. Pre-action: Create a fresh staging table matching the target schema
sur_pre_query = """
DROP TABLE IF EXISTS dbschema.stg_sur;
CREATE TABLE dbschema.stg_sur (LIKE dbschema.surgeries);
"""

# 2. Post-action: Merge staging into target and clean up staging
sur_post_query = """
MERGE INTO dbschema.surgeries
USING dbschema.stg_sur AS sur_stage
ON dbschema.surgeries.Case_ID=sur_stage.Case_ID
AND dbschema.surgeries.Patient_ID=sur_stage.Patient_ID
AND dbschema.surgeries.Surgery_Date=sur_stage.Surgery_Type
AND dbschema.surgeries.Surgery_Date=sur_stage.Surgery_Date

WHEN MATCHED THEN
    UPDATE SET 
        Serial_No=sur_stage.Serial_No,
        Doctor_ID=sur_stage.Doctor_ID,
        Branch_ID=sur_stage.Branch_ID,
        Anesthesia_Type=sur_stage.Anesthesia_Type,
        Surgery_Outcome=sur_stage.Surgery_Outcome,
        Surgery_Duration_hours=sur_stage.Surgery_Duration_hours,
        Recovery_Period_days=sur_stage.Recovery_Period_days,
        Source_file_name=sur_stage.Source_file_name,
        ingested_at=sur_stage.ingested_at,
        isnullcol=sur_stage.isnullcol,
        updated_at=sur_stage.silver_ts
WHEN NOT MATCHED THEN
    INSERT (Serial_No,Case_ID,Patient_ID,Doctor_ID,Branch_ID,Surgery_Type,Surgery_Date,Anesthesia_Type,Surgery_Outcome,
    Surgery_Duration_hours,Recovery_Period_days,Source_file_name,ingested_at,isnullcol)
    
    VALUES (sur_stage.Serial_No,sur_stage.Case_ID,sur_stage.Patient_ID,sur_stage.Doctor_ID,
    sur_stage.Branch_ID,sur_stage.Surgery_Type,sur_stage.Surgery_Date,sur_stage.Anesthesia_Type,sur_stage.Surgery_Outcome,
    sur_stage.Surgery_Duration_hours,sur_stage.Recovery_Period_days,sur_stage.Source_file_name,sur_stage.ingested_at,sur_stage.isnullcol);

DROP TABLE IF EXISTS dbschema.stg_sur;
"""

# 3. Connection options pointing dbtable to the STAGING table
sur_connection_options = {
    "database": "hospitaldb",
    "dbtable": "dbschema.stg_sur",
    "preactions": sur_pre_query,
    "postactions": sur_post_query,
}

# 4. Execute write (Stages to S3 -> COPY to stg_target_table -> Runs postactions)
glueContext.write_dynamic_frame.from_jdbc_conf(
    frame=sur_dyf,
    catalog_connection="Jdbcredshiftconnection",
    connection_options=sur_connection_options,
    redshift_tmp_dir=sur_tempdir,
)

#update job watermark to read only the new data from bronze layer
silver_watermark.withColumn("sur", current_timestamp()).write.format("delta").mode("overwrite").save(watermark)

print("surgeries data updated in redshift")

print("silver job completed")

job.commit()