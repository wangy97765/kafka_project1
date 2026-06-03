import json
import time
import pandas as pd
from kafka import KafkaProducer

CSV_PATH = "resources/Employee_Salaries.csv"
TOPIC_NAME = "employee-salaries"
BOOTSTRAP_SERVER = "localhost:9092"

TARGET_DEPARTMENTS = {"ECC", "CIT", "EMS"}

def main():
    print("Starting producer...")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8")
    )

    df = pd.read_csv(CSV_PATH)

    # Convert hire date to datetime
    df["Initial Hire Date"] = pd.to_datetime(df["Initial Hire Date"], errors="coerce")

    # Clean salary: remove symbols if any, convert to number, then round down by int()
    df["Salary"] = (
        df["Salary"]
        .astype(str)
        .str.replace("$", "", regex=False)
        .str.replace(",", "", regex=False)
    )
    df["Salary"] = pd.to_numeric(df["Salary"], errors="coerce")

    # Filter required records
    filtered_df = df[
        (df["Department"].isin(TARGET_DEPARTMENTS)) &
        (df["Initial Hire Date"].dt.year > 2010) &
        (df["Salary"].notna())
    ]

    print(f"Total rows in CSV: {len(df)}")
    print(f"Rows after filtering: {len(filtered_df)}")

    sent_count = 0

    for _, row in filtered_df.iterrows():
        message = {
            "department": row["Department"],
            "department_division": row["Department Division"],
            "position_title": row["Position Title"],
            "hire_date": row["Initial Hire Date"].strftime("%Y-%m-%d"),
            "salary": int(float(row["Salary"]))
        }

        producer.send(
            TOPIC_NAME,
            key=message["department"],
            value=message
        )

        sent_count += 1

    producer.flush()
    producer.close()

    print(f"Successfully sent {sent_count} messages to Kafka topic: {TOPIC_NAME}")

if __name__ == "__main__":
    main()
