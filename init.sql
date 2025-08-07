CREATE SCHEMA IF NOT EXISTS school;

CREATE TABLE IF NOT EXISTS school.students (
    id SERIAL PRIMARY KEY,
    name TEXT,
    age INT
);