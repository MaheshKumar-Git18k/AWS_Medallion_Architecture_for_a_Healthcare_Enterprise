import sys
from pyspark.sql.functions import *
from pyspark.sql.types import *
import re
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME','appointmentssource','billingsource','branchessource','doctorssource','labreportssource','patientssource','prescriptionssource','surgeriessource','appointmentsbronze','billingbronze','branchesbronze','doctorsbronze','labreportsbronze','patientsbronze','prescriptionsbronze','surgeriesbronze','watermark'
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

print("Bronze job is running")

# source s3 bucket path from job parameters

appointmentsbucket=args['appointmentssource']
billingbucket=args['billingsource']
branchesbucket=args['branchessource']
doctorsbucket=args['doctorssource']
labreportsbucket=args['labreportssource']
patientsbucket=args['patientssource']
prescriptionsbucket=args['prescriptionssource']
surgeriesbucket=args['surgeriessource']

# bronze layer: s3 bucket path from job parameters

appbronze=args['appointmentsbronze']
billbronze=args['billingbronze']
branchbronze=args['branchesbronze']
doctbronze=args['doctorsbronze']
labbronze=args['labreportsbronze']
patbronze=args['patientsbronze']
prescbronze=args['prescriptionsbronze']
surbronze=args['surgeriesbronze']

#watermark: s3 bucket path
watermarks=args['watermark']

#Read watermark file from s3

'''#ts1=[("2026-11-27 06:00:00","2026-11-27 06:00:00","2026-11-27 06:00:00","2026-11-27 06:00:00","2026-11-27 06:00:00","2026-11-27 06:00:00","2026-11-27 06:00:00","2026-11-27 06:00:00")]
#file=["app","bill","branch","doct","lab","pat","presc","sur"]

#df=spark.createDataFrame(ts,file)

#df_ts = df.select([
#    to_timestamp(col(c), "yyyy-MM-dd HH:mm:ss").alias(c) for c in file
#])

#df_ts.coalesce(1).write.format("delta").mode("overwrite").save(watermark)'''

bronze_watermark=spark.read.format("delta").load(watermarks)

# incrementally read files using Glue DynamicFrame + transformation_ctx (job bookmark)
# based on data volume and velocity, process the data as separate task(separate read and write code) or separate job(for each data read and write process) not process the each task in for loop

# 1.appointments data
appointments_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[appointmentsbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_appointments"
)

print("total appointments records:",appointments_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)

if appointments_dyf.count()>0:
    app_df=appointments_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", c).strip("_") 
    for c in app_df.columns
]
    app_renamed_df=app_df.toDF(*clean_columns)
    
    app_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(appbronze)
    
    print("Total appointments records processed to s3 bronze:",app_renamed_df.count())
    
    bronze_watermark.withColumn("app",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No appointments records found, 0 records processed")
    
# 2.billing data
billing_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[billingbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_billing"
)

print("Total billing records:",billing_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)

if billing_dyf.count()>0:
    bill_df=billing_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    bill_clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", bill).strip("_") 
    for bill in bill_df.columns
]
    bill_renamed_df=bill_df.toDF(*bill_clean_columns)
    
    bill_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(billbronze)
    
    print("Total billing records processed to s3 bronze:",bill_renamed_df.count())
    
    bronze_watermark.withColumn("bill",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No billing records found, 0 records processed")
    
# 3.branches data
branches_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[branchesbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_branches"
)

print("Total branches records:",branches_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)

if branches_dyf.count()>0:
    branch_df=branches_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    branch_clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", branch).strip("_") 
    for branch in branch_df.columns
]
    branch_renamed_df=branch_df.toDF(*branch_clean_columns)
    
    branch_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(branchbronze)
    
    print("Total billing records processed to s3 bronze:",branch_renamed_df.count())
    
    bronze_watermark.withColumn("branch",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No billing records found, 0 records processed")
    
# 4.doctors data
doctors_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[doctorsbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_doctors"
)

print("Total doctors records:",doctors_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)

if doctors_dyf.count()>0:
    doctor_df=doctors_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    doctor_clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", doctor).strip("_") 
    for doctor in doctor_df.columns
]
    doctor_renamed_df=doctor_df.toDF(*doctor_clean_columns)
    
    doctor_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(doctbronze)
    
    print("Total doctors records processed to s3 bronze:",doctor_renamed_df.count())
    
    bronze_watermark.withColumn("doct",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No doctors records found, 0 records processed")
    
# 5.lab reports data
lab_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[labreportsbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_lab"
)

print("Total lab reports records processed:",lab_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)

if lab_dyf.count()>0:
    lr_df=lab_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    lab_clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", lab).strip("_") 
    for lab in lr_df.columns
]
    lab_renamed_df=lr_df.toDF(*lab_clean_columns)
    
    lab_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(labbronze)
    
    print("Total lab reports records processed to s3 bronze:",lab_renamed_df.count())
    
    bronze_watermark.withColumn("lab",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No lab reports records found, 0 records processed")
    
# 6.patients data
patients_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[patientsbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_patients"
)

print("Total patients records processed:",patients_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)
if patients_dyf.count()>0:
    pat_df=patients_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    pat_clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", pat).strip("_") 
    for pat in pat_df.columns
]
    pat_renamed_df=pat_df.toDF(*pat_clean_columns)
    
    pat_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(patbronze)
    
    print("Total patients records processed to s3 bronze:",pat_renamed_df.count())
    
    bronze_watermark.withColumn("pat",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No patients records found, 0 records processed")
    
# 7.prescriptions data
presc_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[prescriptionsbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_prescriptions"
)

print("Total prescriptions records processed:",presc_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)
if presc_dyf.count()>0:
    prescription_df=presc_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    prescription_clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", presc).strip("_") 
    for presc in prescription_df.columns
]
    prescription_renamed_df=prescription_df.toDF(*prescription_clean_columns)
    
    prescription_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(prescbronze)
    
    print("Total prescription records processed to s3 bronze:",prescription_renamed_df.count())
    
    bronze_watermark.withColumn("presc",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No prescription records found, 0 records processed")
    
# 8.surgeries data
surgeries_dyf=glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={
        "paths":[surgeriesbucket],
        "recurse":True
    },
    format="csv",
    format_options={
        "withHeader":True,
        "attachFilename":"full_path"
    },
    transformation_ctx="csv_surgeries"
)

print("Total surgeries records processed:",surgeries_dyf.count())

# DynamicFrame to Spark DataFrame only if new records exist, then append to Delta with schema evolution in bronze layer (s3 bucket)
if surgeries_dyf.count()>0:
    sur_df=surgeries_dyf.toDF()\
    .withColumn("Source_file_name", substring_index(col("full_path"),"/",-1))\
    .withColumn("ingested_at",current_timestamp())\
    .drop("full_path")
    
    sur_clean_columns = [
    re.sub(r"[^a-zA-Z0-9_]+", "_", sur).strip("_") 
    for sur in sur_df.columns
]
    sur_renamed_df=sur_df.toDF(*sur_clean_columns)
    
    sur_renamed_df.write.format("delta").mode("append").option("mergeSchema","true").save(surbronze)
    
    print("Total surgeries records processed to s3 bronze:",sur_renamed_df.count())
    
    bronze_watermark.withColumn("sur",current_timestamp()).coalesce(1).write.format("delta").mode("overwrite").save(watermarks)

else:
    print("No surgeries records found, 0 records processed")
    
print("bronze job completed")

job.commit()