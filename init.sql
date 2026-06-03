DROP TABLE IF EXISTS department_employee;
DROP TABLE IF EXISTS department_employee_salary;

CREATE TABLE department_employee(
    department VARCHAR(200),
    department_division VARCHAR(200),
    position_title VARCHAR(200),
    hire_date DATE,
    salary decimal
);

CREATE TABLE department_employee_salary (
    department VARCHAR(200) NOT NULL,
    total_salary INT NULL,
    CONSTRAINT department_employee_salary_pk PRIMARY KEY (department)
);
