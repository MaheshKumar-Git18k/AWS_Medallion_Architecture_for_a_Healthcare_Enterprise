import json
import os
from datetime import *
import awswrangler as wr
import redshift_connector

def lambda_handler(event, context):

  print("lambda function running",flush=True)
  glue_connection_name = os.environ["glue_conn"]
  s3_bucket = os.environ["s3path"]

  sql_query="""with CTE as (select app.date_of_consultation as Date_of_consultation,app.case_id as ID,app.diagnosis as Diagnosis,bill.total_bill as Bill,
count(diagnosis) over(PARTITION by date_of_consultation,diagnosis) as count_of_diagnosis,
count(app.case_id) over(PARTITION by date_of_consultation) as total_patient_visits,
sum(bill.total_bill) over(PARTITION by date_of_consultation) as Total_revenue
from dbschema.appointments as app
join dbschema.billings as bill
on app.case_id = bill.case_id
where app.date_of_consultation=CURRENT_DATE-1),

CTE2 as (select *,rank() over (PARTITION by Date_of_consultation ORDER BY count_of_diagnosis desc) as rn from CTE)

select DISTINCT Date_of_consultation,total_patient_visits,Diagnosis as common_diagnosis,count_of_diagnosis,total_revenue from CTE2
where rn =1
order by Date_of_consultation;"""

  print("Connecting to Redshift...", flush=True)
  s3_path = f"{s3_bucket}daily_report_{datetime.today()}.csv"

  print("Connect & query Redshift", flush=True)
  con = redshift_connector.connect(
    host=os.environ["REDSHIFT_HOST"],
    database=os.environ["REDSHIFT_DB"],
    user=os.environ["REDSHIFT_USER"],
    password=os.environ["REDSHIFT_PASSWORD"],
    port=5439,
    timeout=15)

  try:
    df = wr.redshift.read_sql_query(sql=sql_query, con=con)
  finally:
    con.close()

  print("Export single CSV to S3",flush=True)
  wr.s3.to_csv(df=df, path=s3_path, index=False, dataset=False)

  return {
      "statusCode": 200,
      "body": f"Exported {len(df)} rows to {s3_path}",
  }

