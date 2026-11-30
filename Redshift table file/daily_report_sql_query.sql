with CTE as (select app.date_of_consultation as Date_of_consultation,app.case_id as ID,app.diagnosis as Diagnosis,bill.total_bill as Bill,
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
order by Date_of_consultation;