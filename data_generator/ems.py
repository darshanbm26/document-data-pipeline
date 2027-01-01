"""EMS (Employee Management System): departments and employees.

Departments are generated first, then employees, and department heads are
appointed only after employees exist (architecture sections 3 and 13).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

from faker import Faker

from data_generator.common import (
    derive_seed,
    entity_rng,
    make_id,
    random_datetime,
    reference_datetime,
)

DEPARTMENT_FIELDS = (
    "department_id",
    "department_name",
    "business_unit",
    "department_head_id",
    "location",
    "department_status",
    "created_date",
    "last_updated",
)
EMPLOYEE_FIELDS = (
    "employee_id",
    "employee_name",
    "department_id",
    "designation",
    "location",
    "joining_date",
    "employment_status",
    "exit_date",
    "last_updated",
)

DEPARTMENT_ID_WIDTH = 3  # DEP001, as in the demo fixture
EMPLOYEE_ID_WIDTH = 5  # EMP00001

# (short name, business unit). Combined with the functions below this gives
# 50 unique department names, the scale profile's department count.
BUSINESS_UNITS = (
    ("Life", "Life Insurance"),
    ("Health", "Health Insurance"),
    ("Motor", "Motor Insurance"),
    ("Property", "Property and Casualty"),
    ("Corporate", "Corporate Services"),
)
FUNCTIONS = (
    "Underwriting",
    "Claims",
    "Policy Servicing",
    "Actuarial",
    "Compliance",
    "Finance",
    "HR",
    "IT",
    "Legal",
    "Customer Service",
)
OFFICE_LOCATIONS = (
    "Mumbai",
    "Pune",
    "Bengaluru",
    "Chennai",
    "Hyderabad",
    "New Delhi",
    "Kolkata",
    "Ahmedabad",
)
DESIGNATIONS = (
    "Underwriter",
    "Senior Underwriter",
    "Claims Officer",
    "Claims Manager",
    "Actuarial Analyst",
    "Compliance Officer",
    "Policy Administrator",
    "Relationship Manager",
    "Team Lead",
    "Department Manager",
)

DEPARTMENT_STATUSES = ("ACTIVE", "INACTIVE")
EMPLOYMENT_STATUSES = ("ACTIVE", "RESIGNED", "TERMINATED")
EMPLOYMENT_STATUS_WEIGHTS = (0.85, 0.10, 0.05)
ACTIVE = "ACTIVE"

# Time windows, in days before the reference date. Departments exist before
# anyone joins, and everyone joins before the oldest document (3 years back),
# so every actor in the clean fixture was employed when they acted.
DEPARTMENT_CREATED_DAYS = (5_500, 7_300)
JOINING_DAYS = (1_100, 5_475)
MINIMUM_SERVICE_DAYS = 180
FAKER_LOCALE = "en_IN"

MAX_DEPARTMENTS = len(BUSINESS_UNITS) * len(FUNCTIONS)


@dataclass(frozen=True)
class EmsIndex:
    """Lookups that DMS and WMS generation need from the EMS data."""

    department_ids: tuple[str, ...]
    active_by_department: dict[str, tuple[str, ...]]
    head_by_department: dict[str, str | None]
    active_employee_ids: tuple[str, ...]
    status_by_employee: dict[str, str]

    @classmethod
    def build(
        cls, departments: list[dict[str, Any]], employees: list[dict[str, Any]]
    ) -> EmsIndex:
        active: dict[str, list[str]] = {d["department_id"]: [] for d in departments}
        for employee in employees:
            if employee["employment_status"] == ACTIVE:
                active[employee["department_id"]].append(employee["employee_id"])
        return cls(
            department_ids=tuple(d["department_id"] for d in departments),
            active_by_department={k: tuple(v) for k, v in active.items()},
            head_by_department={
                d["department_id"]: d["department_head_id"] for d in departments
            },
            active_employee_ids=tuple(
                e["employee_id"] for e in employees if e["employment_status"] == ACTIVE
            ),
            status_by_employee={
                e["employee_id"]: e["employment_status"] for e in employees
            },
        )


def generate_departments(
    count: int, seed: int, reference_date: date
) -> list[dict[str, Any]]:
    """Generate departments without heads (heads need employees first)."""
    if not 1 <= count <= MAX_DEPARTMENTS:
        raise ValueError(f"departments must be between 1 and {MAX_DEPARTMENTS}")
    rng = entity_rng(seed, "departments")
    reference = reference_datetime(reference_date)
    combinations = [
        (unit, function) for unit in BUSINESS_UNITS for function in FUNCTIONS
    ]
    rng.shuffle(combinations)

    departments = []
    for number, ((short_unit, business_unit), function) in enumerate(
        combinations[:count], start=1
    ):
        departments.append(
            {
                "department_id": make_id("DEP", number, DEPARTMENT_ID_WIDTH),
                "department_name": f"{short_unit} {function}",
                "business_unit": business_unit,
                "department_head_id": None,
                "location": rng.choice(OFFICE_LOCATIONS),
                "department_status": ACTIVE,
                "created_date": reference_date
                - timedelta(days=rng.randint(*DEPARTMENT_CREATED_DAYS)),
                "last_updated": random_datetime(
                    rng, reference - timedelta(days=365), reference
                ),
            }
        )
    return departments


def generate_employees(
    count: int, departments: list[dict[str, Any]], seed: int, reference_date: date
) -> list[dict[str, Any]]:
    """Generate employees that reference existing departments.

    The first employee of each department is always active, so every
    department has at least one active employee who can become its head and
    own its documents.
    """
    if count < len(departments):
        raise ValueError("employees must be at least the number of departments")
    rng = entity_rng(seed, "employees")
    fake = Faker(FAKER_LOCALE)
    fake.seed_instance(derive_seed(seed, "employee-names"))
    reference = reference_datetime(reference_date)
    latest_exit = reference_date - timedelta(days=1)

    employees = []
    for number in range(1, count + 1):
        if number <= len(departments):
            department = departments[number - 1]
            status = ACTIVE
        else:
            department = rng.choice(departments)
            status = rng.choices(EMPLOYMENT_STATUSES, EMPLOYMENT_STATUS_WEIGHTS)[0]
        joining_date = reference_date - timedelta(days=rng.randint(*JOINING_DAYS))
        exit_date = None
        if status == ACTIVE:
            last_updated = random_datetime(
                rng, datetime.combine(joining_date, datetime.min.time()), reference
            )
        else:
            earliest_exit = joining_date + timedelta(days=MINIMUM_SERVICE_DAYS)
            exit_date = earliest_exit + timedelta(
                days=rng.randint(0, (latest_exit - earliest_exit).days)
            )
            exit_start = datetime.combine(exit_date, datetime.min.time())
            last_updated = random_datetime(
                rng, exit_start, min(exit_start + timedelta(days=6), reference)
            )
        employees.append(
            {
                "employee_id": make_id("EMP", number, EMPLOYEE_ID_WIDTH),
                "employee_name": fake.name(),
                "department_id": department["department_id"],
                "designation": rng.choice(DESIGNATIONS),
                "location": department["location"],
                "joining_date": joining_date,
                "employment_status": status,
                "exit_date": exit_date,
                "last_updated": last_updated,
            }
        )
    return employees


def assign_department_heads(
    departments: list[dict[str, Any]], employees: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Appoint the longest-serving active employee of each department as head."""
    heads: dict[str, tuple[date, str]] = {}
    for employee in employees:
        if employee["employment_status"] != ACTIVE:
            continue
        candidate = (employee["joining_date"], employee["employee_id"])
        current = heads.get(employee["department_id"])
        if current is None or candidate < current:
            heads[employee["department_id"]] = candidate
    return [
        {
            **department,
            "department_head_id": heads.get(department["department_id"], (None, None))[
                1
            ],
        }
        for department in departments
    ]


def generate_ems(
    department_count: int, employee_count: int, seed: int, reference_date: date
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    departments = generate_departments(department_count, seed, reference_date)
    employees = generate_employees(employee_count, departments, seed, reference_date)
    return assign_department_heads(departments, employees), employees
