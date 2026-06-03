import json
import psycopg2
from kafka import KafkaConsumer

TOPIC_NAME = "employee-salaries"
BOOTSTRAP_SERVER = "localhost:9092"

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "database": "kafka_project",
    "user": "postgres",
    "password": "postgres"
}

def main():
    print("Starting consumer...")

    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="employee-salary-consumer-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=15000
    )

    inserted_count = 0

    for message in consumer:
        e = message.value

        cur.execute(
            """
            INSERT INTO department_employee
            (department, department_division, position_title, hire_date, salary)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                e["department"],
                e["department_division"],
                e["position_title"],
                e["hire_date"],
                e["salary"]
            )
        )

        cur.execute(
            """
            INSERT INTO department_employee_salary (department, total_salary)
            VALUES (%s, %s)
            ON CONFLICT(department)
            DO UPDATE SET total_salary = department_employee_salary.total_salary + %s
            """,
            (
                e["department"],
                int(float(e["salary"])),
                int(float(e["salary"]))
            )
        )

        conn.commit()
        inserted_count += 1

        if inserted_count % 100 == 0:
            print(f"Inserted {inserted_count} records...")

    print(f"Consumer finished. Total inserted records: {inserted_count}")

    consumer.close()
    cur.close()
    conn.close()

if __name__ == "__main__":
    main()
