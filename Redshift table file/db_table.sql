create table dbschema.appointments (
    Serial_No INT,
    Case_ID INT,
    Patient_ID varchar(20),
    Branch_ID varchar(10),
    Date_of_Consultation DATE,
    Requested_Doctor_ID varchar(20),
    Consulted_Doctor_ID varchar(20),
    Reason_for_Visit varchar(50),
    Diagnosis varchar(50),
    Prescribed_Medication varchar(50),
    Followup_Required varchar(10),
    Nutritionist_Recommended varchar(10),
    Source_file_name varchar(50),
    ingested_at TIMESTAMP,
    isNullCol varchar(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);

create table dbschema.billings (
    Serial_No INT,
    Claim_ID BIGINT,
    Patient_ID varchar(20),
    Case_ID INT,
    Branch_ID varchar(20),
    Total_Bill FLOAT8,
    Insurance_Provider varchar(50),
    Amount_Covered FLOAT8,
    Out_of_Pocket_Expenses FLOAT8,
    Claim_Status varchar(10),
    Source_file_name varchar(50),
    ingested_at TIMESTAMP,
    isNullCol varchar(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);

create table dbschema.branches (
    Sl_No INT,
    Branch_ID VARCHAR(20),
    Location VARCHAR(25),
    OT_Available VARCHAR(10),
    Inhouse_Anesthetician VARCHAR(10),
    No_of_OTs INT,
    Inhouse_Pharmacy VARCHAR(10),
    Inhouse_Nutritionist VARCHAR(10),
    Inpatient_Rooms INT,
    Luxury_Suite_Rooms VARCHAR(10),
    Prayer_Room VARCHAR(10),
    Kids_Play_Area VARCHAR(10),
    Source_file_name VARCHAR(50),
    ingested_at TIMESTAMP,
    isnullcol VARCHAR(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);

create table dbschema.doctors (
    Sl_No INT,
    Doctor_Name VARCHAR(25),
    Doctor_ID VARCHAR(25),
    Specialization VARCHAR(20),
    Qualification VARCHAR(20),
    Surgery_Experience INT,
    Practicing_Branch VARCHAR(20),
    Other_Branches_Visited VARCHAR(50),
    Source_file_name VARCHAR(50),
    ingested_at TIMESTAMP,
    isnullcol VARCHAR(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);

create table dbschema.labreports (
    Serial_No INT,
    Report_ID BIGINT,
    Case_ID INT,
    Patient_ID VARCHAR(25),
    Branch_ID VARCHAR(20),
    Test_Name VARCHAR(50),
    Test_Date DATE,
    Result VARCHAR(50),
    Source_file_name VARCHAR(50),
    ingested_at TIMESTAMP,
    isnullcol VARCHAR(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);

create table dbschema.patients (
    Sl_No INT,
    Patient_ID VARCHAR(25),
    Date_of_Registration DATE,
    Date_of_First_Consultation DATE,
    Date_of_Latest_Consultation DATE,
    Overall_Satisfaction_Rating INT,
    Admission VARCHAR(20),
    Surgery_Underwent VARCHAR(20),
    Total_Number_of_Visits INT,
    Source_file_name VARCHAR(50),
    ingested_at TIMESTAMP,
    isnullcol VARCHAR(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);

create table dbschema.prescriptions (
    Serial_No INT,
    Bill_ID BIGINT,
    Patient_ID VARCHAR(25),
    Doctor_ID VARCHAR(20),
    Medication_Name VARCHAR(50),
    Dosage VARCHAR(20),
    Quantity INT,
    Pharmacy_Availability VARCHAR(20),
    Issued_Date DATE,
    Source_file_name VARCHAR(50),
    ingested_at TIMESTAMP,
    isnullcol VARCHAR(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);

create table dbschema.surgeries (
    Serial_No INT,
    Case_ID INT,
    Patient_ID VARCHAR(25),
    Doctor_ID VARCHAR(20),
    Branch_ID VARCHAR(20),
    Surgery_Type VARCHAR(50),
    Surgery_Date DATE,
    Anesthesia_Type VARCHAR(25),
    Surgery_Outcome VARCHAR(20),
    Surgery_Duration_hours INT,
    Recovery_Period_days INT,
    Source_file_name VARCHAR(50),
    ingested_at TIMESTAMP,
    isnullcol VARCHAR(20),
    silver_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT NULL
);