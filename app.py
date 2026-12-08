
import hashlib
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from flask import Flask, flash, redirect, render_template, request, url_for

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "race.db"
SEED_PATH = BASE_DIR / "seed_data.json"
FINISH_TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d:[0-5]\d$")


USE_POSTGRES = bool(os.environ.get("DB_NAME"))
if USE_POSTGRES:
    import psycopg2
    import psycopg2.extras

    DB_ERRORS_INTEGRITY = (sqlite3.IntegrityError, psycopg2.IntegrityError)
    DB_ERRORS_OPERATIONAL = (sqlite3.OperationalError, psycopg2.OperationalError)
else:
    DB_ERRORS_INTEGRITY = (sqlite3.IntegrityError,)
    DB_ERRORS_OPERATIONAL = (sqlite3.OperationalError,)

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "cs348-race-registration")


SCHEMA = """
CREATE TABLE IF NOT EXISTS Runners (
    runner_id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    age INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS Race (
    race_id INTEGER PRIMARY KEY AUTOINCREMENT,
    distance REAL NOT NULL,
    date TEXT NOT NULL,
    time TEXT NOT NULL,
    location TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS Registration (
    registration_id INTEGER PRIMARY KEY AUTOINCREMENT,
    runner_id INTEGER NOT NULL,
    race_id INTEGER NOT NULL,
    registration_date TEXT NOT NULL,
    bib_number INTEGER NOT NULL,
    FOREIGN KEY (runner_id) REFERENCES Runners (runner_id),
    FOREIGN KEY (race_id) REFERENCES Race (race_id)
);

CREATE TABLE IF NOT EXISTS RaceResults (
    result_id INTEGER PRIMARY KEY AUTOINCREMENT,
    registration_id INTEGER NOT NULL,
    finish_time TEXT NOT NULL,
    overall_place INTEGER NOT NULL,
    age_group_place INTEGER NOT NULL,
    FOREIGN KEY (registration_id) REFERENCES Registration (registration_id)
);
"""


PRELOADED_RACES = [
    (5, "2026-11-08", "08:30", "Riverside Park"),
    (10, "2026-11-08", "09:00", "Riverside Park"),
    (15, "2026-11-15", "08:00", "Memorial Stadium"),
    (20, "2026-11-22", "07:30", "Lakeside Trail"),
]


INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_runner_name ON Runners(name)",
    "CREATE INDEX IF NOT EXISTS idx_runner_age ON Runners(age)",
    "CREATE INDEX IF NOT EXISTS idx_race_date ON Race(date)",
    "CREATE INDEX IF NOT EXISTS idx_race_location_date ON Race(location, date)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_registration_runner_race ON Registration(runner_id, race_id)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_registration_race_bib ON Registration(race_id, bib_number)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_result_registration ON RaceResults(registration_id)",
)


def schema_sql():
    if not USE_POSTGRES:
        return SCHEMA

    return SCHEMA.replace(
        "INTEGER PRIMARY KEY AUTOINCREMENT", "SERIAL PRIMARY KEY"
    ).replace("REAL NOT NULL", "DOUBLE PRECISION NOT NULL")


SEED_TABLES = (
    ("Runners", "runner_id", ("runner_id", "name", "age")),
    ("Race", "race_id", ("race_id", "distance", "date", "time", "location")),
    (
        "Registration",
        "registration_id",
        ("registration_id", "runner_id", "race_id", "registration_date", "bib_number"),
    ),
    (
        "RaceResults",
        "result_id",
        ("result_id", "registration_id", "finish_time", "overall_place", "age_group_place"),
    ),
)


def load_seed_data(conn):
    """Copy the records exported from race.db into an empty cloud database."""
    if not SEED_PATH.exists():
        return
    if conn.execute("SELECT 1 FROM Race LIMIT 1").fetchone():
        return
    seed = json.loads(SEED_PATH.read_text())
    for table, id_column, columns in SEED_TABLES:
        placeholders = ", ".join("?" for _ in columns)
        for row in seed.get(table, []):
            conn.execute(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})",
                tuple(row[c] for c in columns),
            )
        conn.execute(
            f"""
            SELECT setval(pg_get_serial_sequence('{table.lower()}', '{id_column}'),
                          COALESCE(MAX({id_column}), 1), MAX({id_column}) IS NOT NULL)
            FROM {table}
            """
        )


def init_db():
    with db_conn(write=True) as conn:

        for statement in schema_sql().split(";"):
            if statement.strip():
                conn.execute(statement)
        if USE_POSTGRES:
            load_seed_data(conn)
        else:
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(Race)")}
            if "location" not in columns:
                conn.execute("ALTER TABLE Race ADD COLUMN location TEXT")
        conn.execute(
            """
            UPDATE Race
            SET location = 'Memorial Stadium'
            WHERE location IS NULL OR location = ''
            """
        )
        for statement in INDEXES:
            conn.execute(statement)
        for distance, date, start_time, location in PRELOADED_RACES:
            existing = conn.execute(
                """
                SELECT race_id
                FROM Race
                WHERE distance = ? AND date = ? AND time = ? AND location = ?
                """,
                (distance, date, start_time, location),
            ).fetchone()
            if existing is None:
                conn.execute(
                    """
                    INSERT INTO Race (distance, date, time, location)
                    VALUES (?, ?, ?, ?)
                    """,
                    (distance, date, start_time, location),
                )


class PostgresConnection:
    """Small adapter so the existing sqlite3-style code runs on PostgreSQL.

    Queries keep their ? placeholders (converted to %s here) and values are
    still passed separately, so parameter binding is unchanged.
    """

    WRITE_LOCK_ID = 348348

    def __init__(self):
        host = os.environ.get("DB_HOST")
        instance = os.environ.get("INSTANCE_CONNECTION_NAME")
        if not host and instance:
            host = f"/cloudsql/{instance}"
        self.raw = psycopg2.connect(
            host=host or "localhost",
            port=os.environ.get("DB_PORT", "5432"),
            dbname=os.environ["DB_NAME"],
            user=os.environ.get("DB_USER", "postgres"),
            password=os.environ.get("DB_PASS", ""),
            connect_timeout=10,
        )
        self.raw.autocommit = True

    def execute(self, sql, params=()):
        cursor = self.raw.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cursor.execute(sql.replace("?", "%s"), params)
        return cursor

    def begin(self, write):
        if write:

            self.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
            self.execute("SELECT pg_advisory_xact_lock(?)", (self.WRITE_LOCK_ID,))
        else:
            self.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")

    def commit(self):
        self.execute("COMMIT")

    def rollback(self):
        if not self.raw.closed:
            try:
                self.execute("ROLLBACK")
            except psycopg2.Error:
                pass

    def close(self):
        self.raw.close()


def insert_returning_id(conn, sql, params, id_column):
    """INSERT one row and return its new id on either database."""
    if USE_POSTGRES:
        return conn.execute(f"{sql} RETURNING {id_column}", params).fetchone()[id_column]
    return conn.execute(sql, params).lastrowid


@contextmanager
def db_conn(write=False):
    if USE_POSTGRES:
        conn = PostgresConnection()
        try:
            conn.begin(write)
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return


    conn = sqlite3.connect(DB_PATH, timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    try:
        conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def format_seconds(seconds):
    if seconds is None:
        return None
    total = int(round(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def distance_value(distance):
    value = float(distance)
    if value.is_integer():
        return str(int(value))
    return f"{value:g}"


@app.template_filter("km")
def format_km(distance):
    return f"{distance_value(distance)} km"


@app.template_filter("distance_value")
def format_distance_value(distance):
    if distance is None or distance == "":
        return ""
    return distance_value(distance)


def parse_distance(value):
    cleaned = value.lower().replace("km", "").strip()
    try:
        distance = float(cleaned)
    except ValueError:
        return None
    if not 0 < distance < float("inf"):
        return None
    return distance


def parse_clock_time(value):
    parts = value.split(":")
    if len(parts) == 2:
        hours, minutes = parts
        seconds = "0"
    elif len(parts) == 3:
        hours, minutes, seconds = parts
    else:
        return None
    if not (hours.isdigit() and minutes.isdigit() and seconds.isdigit()):
        return None
    hours, minutes, seconds = int(hours), int(minutes), int(seconds)
    if hours > 23 or minutes > 59 or seconds > 59:
        return None
    if seconds:
        return f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    return f"{hours:02d}:{minutes:02d}"


def parse_registration(form):
    errors = []
    runner_name = form.get("runner_name", "").strip()
    runner_age = form.get("runner_age", "").strip()
    distance_text = form.get("distance", "").strip()
    location = form.get("location", "").strip()
    race_date = form.get("race_date", "").strip()
    race_time = form.get("race_time", "").strip()
    registration_date = form.get("registration_date", "").strip()
    bib_number = form.get("bib_number", "").strip()
    finish_time = form.get("finish_time", "").strip()
    overall_place = form.get("overall_place", "").strip()
    age_group_place = form.get("age_group_place", "").strip()
    distance = parse_distance(distance_text)
    start_time = parse_clock_time(race_time)

    if not runner_name:
        errors.append("Enter a runner name.")
    if not runner_age.isdigit() or int(runner_age) < 1:
        errors.append("Age must be a whole number.")
    if distance is None:
        errors.append("Choose a distance from the list.")
    if not location:
        errors.append("Choose a location from the list.")
    if not race_date:
        errors.append("Choose a race date from the list.")
    if start_time is None:
        errors.append("Choose a start time from the list.")
    if not registration_date:
        errors.append("Enter a registration date.")
    if not bib_number.isdigit():
        errors.append("Bib number must be a whole number.")

    result_fields = [finish_time, overall_place, age_group_place]
    has_result = any(result_fields)
    if has_result and not all(result_fields):
        errors.append(
            "Enter finish time, overall place, and age-group place together, or leave all three blank."
        )
    if finish_time and not FINISH_TIME_RE.fullmatch(finish_time):
        errors.append("Finish time must look like 00:25:30.")
    if overall_place and not overall_place.isdigit():
        errors.append("Overall place must be a whole number.")
    if age_group_place and not age_group_place.isdigit():
        errors.append("Age-group place must be a whole number.")

    data = {
        "runner_name": runner_name,
        "runner_age": int(runner_age) if runner_age.isdigit() else None,
        "distance": distance if distance is not None else distance_text,
        "location": location,
        "race_date": race_date,
        "race_time": start_time or race_time,
        "registration_date": registration_date,
        "bib_number": int(bib_number) if bib_number.isdigit() else None,
        "finish_time": finish_time,
        "overall_place": int(overall_place) if overall_place.isdigit() else None,
        "age_group_place": int(age_group_place) if age_group_place.isdigit() else None,
    }
    return data, errors


def load_race_choices(conn):
    distances = [
        distance_value(row["distance"])
        for row in conn.execute(
            "SELECT DISTINCT distance FROM Race WHERE distance IS NOT NULL ORDER BY distance"
        )
    ]
    locations = [
        row["location"]
        for row in conn.execute(
            """
            SELECT DISTINCT location
            FROM Race
            WHERE location IS NOT NULL AND location != ''
            ORDER BY location
            """
        )
    ]
    times = [
        row["time"]
        for row in conn.execute(
            """
            SELECT DISTINCT time
            FROM Race
            WHERE time IS NOT NULL AND time != ''
            ORDER BY time
            """
        )
    ]
    dates = [
        row["date"]
        for row in conn.execute(
            """
            SELECT DISTINCT date
            FROM Race
            WHERE date IS NOT NULL AND date != ''
            ORDER BY date
            """
        )
    ]
    return distances, locations, times, dates


def stored_start_time(conn, submitted):
    row = conn.execute(
        "SELECT time FROM Race WHERE time = ? LIMIT 1",
        (submitted,),
    ).fetchone()
    if row:
        return row["time"]
    normalized = parse_clock_time(submitted)
    if normalized and normalized != submitted:
        row = conn.execute(
            "SELECT time FROM Race WHERE time = ? LIMIT 1",
            (normalized,),
        ).fetchone()
        if row:
            return row["time"]
    return None


def ensure_race_choices(conn, data):
    errors = []
    if not conn.execute(
        "SELECT 1 FROM Race WHERE distance = ? LIMIT 1",
        (data["distance"],),
    ).fetchone():
        errors.append("Choose a distance from the list.")
    if not conn.execute(
        "SELECT 1 FROM Race WHERE location = ? LIMIT 1",
        (data["location"],),
    ).fetchone():
        errors.append("Choose a location from the list.")
    if not conn.execute(
        "SELECT 1 FROM Race WHERE date = ? LIMIT 1",
        (data["race_date"],),
    ).fetchone():
        errors.append("Choose a race date from the list.")
    stored_time = stored_start_time(conn, data["race_time"])
    if stored_time is None:
        errors.append("Choose a start time from the list.")
    else:
        data["race_time"] = stored_time
    return errors


def resolve_runner_and_race(conn, data, registration_id=None):
    runner = conn.execute(
        "SELECT runner_id FROM Runners WHERE name = ?",
        (data["runner_name"],),
    ).fetchone()
    race = conn.execute(
        """
        SELECT race_id
        FROM Race
        WHERE distance = ? AND date = ? AND time = ? AND location = ?
        """,
        (data["distance"], data["race_date"], data["race_time"], data["location"]),
    ).fetchone()
    runner_id = runner["runner_id"] if runner else None
    race_id = race["race_id"] if race else None

    if race_id:
        conflict = registration_conflict(
            conn,
            {"runner_id": runner_id, "race_id": race_id, "bib_number": data["bib_number"]},
            registration_id,
        )
        if conflict:
            return conflict

    if runner_id:
        conn.execute(
            "UPDATE Runners SET age = ? WHERE runner_id = ?",
            (data["runner_age"], runner_id),
        )
    else:
        runner_id = insert_returning_id(
            conn,
            "INSERT INTO Runners (name, age) VALUES (?, ?)",
            (data["runner_name"], data["runner_age"]),
            "runner_id",
        )

    if race_id is None:
        race_id = insert_returning_id(
            conn,
            "INSERT INTO Race (distance, date, time, location) VALUES (?, ?, ?, ?)",
            (data["distance"], data["race_date"], data["race_time"], data["location"]),
            "race_id",
        )

    data["runner_id"] = runner_id
    data["race_id"] = race_id
    return None


def registration_conflict(conn, data, registration_id=None):
    same_runner = conn.execute(
        """
        SELECT registration_id
        FROM Registration
        WHERE runner_id = ? AND race_id = ?
          AND (? IS NULL OR registration_id != ?)
        """,
        (data["runner_id"], data["race_id"], registration_id, registration_id),
    ).fetchone()
    if same_runner:
        return "That runner is already registered for this race."

    same_bib = conn.execute(
        """
        SELECT registration_id
        FROM Registration
        WHERE race_id = ? AND bib_number = ?
          AND (? IS NULL OR registration_id != ?)
        """,
        (data["race_id"], data["bib_number"], registration_id, registration_id),
    ).fetchone()
    if same_bib:
        return "That bib number is already used in this race."
    return None


def save_registration(conn, data, registration_id=None):
    if registration_id is None:
        registration_id = insert_returning_id(
            conn,
            """
            INSERT INTO Registration
                (runner_id, race_id, registration_date, bib_number)
            VALUES (?, ?, ?, ?)
            """,
            (
                data["runner_id"],
                data["race_id"],
                data["registration_date"],
                data["bib_number"],
            ),
            "registration_id",
        )
    else:
        conn.execute(
            """
            UPDATE Registration
            SET runner_id = ?, race_id = ?, registration_date = ?, bib_number = ?
            WHERE registration_id = ?
            """,
            (
                data["runner_id"],
                data["race_id"],
                data["registration_date"],
                data["bib_number"],
                registration_id,
            ),
        )
        conn.execute(
            "DELETE FROM RaceResults WHERE registration_id = ?",
            (registration_id,),
        )

    if data["finish_time"]:
        conn.execute(
            """
            INSERT INTO RaceResults
                (registration_id, finish_time, overall_place, age_group_place)
            VALUES (?, ?, ?, ?)
            """,
            (
                registration_id,
                data["finish_time"],
                data["overall_place"],
                data["age_group_place"],
            ),
        )
    return registration_id


def registration_revision(row):
    """Detect edits made since the form loaded, including shared runner changes."""
    return hashlib.sha256(json.dumps(dict(row), sort_keys=True).encode()).hexdigest()


def load_registration(conn, registration_id):
    return conn.execute(
        """
        SELECT reg.registration_id, reg.runner_id, reg.race_id,
               reg.registration_date, reg.bib_number,
               r.name AS runner_name, r.age AS runner_age,
               ra.distance, ra.location, ra.date AS race_date, ra.time AS race_time,
               res.finish_time, res.overall_place, res.age_group_place
        FROM Registration reg
        JOIN Runners r ON r.runner_id = reg.runner_id
        JOIN Race ra ON ra.race_id = reg.race_id
        LEFT JOIN RaceResults res ON res.registration_id = reg.registration_id
        WHERE reg.registration_id = ?
        """,
        (registration_id,),
    ).fetchone()


def integrity_error(error):
    return "The change conflicts with existing data. Reload and check the runner and bib number.", 409


def database_error(error):
    if "locked" in str(error).lower() or "busy" in str(error).lower():
        return "The database is busy. Please retry your change shortly.", 503, {"Retry-After": "1"}
    app.logger.exception("Database operation failed")
    return "The database operation failed.", 500


for _error_type in DB_ERRORS_INTEGRITY:
    app.register_error_handler(_error_type, integrity_error)
for _error_type in DB_ERRORS_OPERATIONAL:
    app.register_error_handler(_error_type, database_error)


@app.route("/")
def home():
    return redirect(url_for("registrations"))


@app.route("/registrations")
def registrations():
    with db_conn() as conn:
        rows = conn.execute(
            """
            SELECT reg.registration_id, r.name AS runner_name, r.age,
                   ra.distance, ra.location, ra.date AS race_date, ra.time AS race_time,
                   reg.registration_date, reg.bib_number, res.finish_time
            FROM Registration reg
            JOIN Runners r ON r.runner_id = reg.runner_id
            JOIN Race ra ON ra.race_id = reg.race_id
            LEFT JOIN RaceResults res ON res.registration_id = reg.registration_id
            ORDER BY ra.date, reg.bib_number
            """
        ).fetchall()
    return render_template("registrations.html", rows=rows)


@app.route("/registrations/new", methods=["GET", "POST"])
def new_registration():
    data = None
    if request.method == "POST":
        data, errors = parse_registration(request.form)
        if not errors:
            with db_conn(write=True) as conn:
                errors.extend(ensure_race_choices(conn, data))
                if not errors:
                    conflict = resolve_runner_and_race(conn, data)
                    if conflict:
                        errors.append(conflict)
                    else:
                        save_registration(conn, data)
            if not errors:
                flash("Registration added.")
                return redirect(url_for("registrations"))
        for error in errors:
            flash(error)

    with db_conn() as conn:
        distances, locations, times, dates = load_race_choices(conn)
    return render_template(
        "registration_form.html",
        title="Add registration",
        registration=data,
        distances=distances,
        locations=locations,
        times=times,
        dates=dates,
    )


@app.route("/registrations/<int:registration_id>/edit", methods=["GET", "POST"])
def edit_registration(registration_id):
    with db_conn() as conn:
        existing = load_registration(conn, registration_id)
    if existing is None:
        flash("That registration was not found.")
        return redirect(url_for("registrations"))

    registration = existing
    if request.method == "POST":
        data, errors = parse_registration(request.form)
        if not errors:
            with db_conn(write=True) as conn:
                current = load_registration(conn, registration_id)
                if current is None or request.form.get("revision") != registration_revision(current):
                    errors.append("This registration changed or was deleted. Reload the edit page before saving.")
                errors.extend(ensure_race_choices(conn, data))
                if not errors:
                    conflict = resolve_runner_and_race(conn, data, registration_id)
                    if conflict:
                        errors.append(conflict)
                    else:
                        save_registration(conn, data, registration_id)
            if not errors:
                flash("Registration updated.")
                return redirect(url_for("registrations"))
        for error in errors:
            flash(error)
        registration = {**data, "registration_id": registration_id}

    with db_conn() as conn:
        distances, locations, times, dates = load_race_choices(conn)
    return render_template(
        "registration_form.html",
        title="Edit registration",
        revision=request.form.get("revision") if request.method == "POST" else registration_revision(existing),
        registration=registration,
        distances=distances,
        locations=locations,
        times=times,
        dates=dates,
    )


@app.post("/registrations/<int:registration_id>/delete")
def delete_registration(registration_id):
    with db_conn(write=True) as conn:
        conn.execute(
            "DELETE FROM RaceResults WHERE registration_id = ?",
            (registration_id,),
        )
        deleted = conn.execute(
            "DELETE FROM Registration WHERE registration_id = ?",
            (registration_id,),
        ).rowcount
    if deleted:
        flash("Registration deleted.")
    else:
        flash("That registration was not found.")
    return redirect(url_for("registrations"))


def report_clause(args):
    clauses = []
    params = []
    date_from = args.get("date_from", "").strip()
    date_to = args.get("date_to", "").strip()
    location = args.get("location", "").strip()
    start_time = args.get("start_time", "").strip()
    age_from = args.get("age_from", "").strip()
    age_to = args.get("age_to", "").strip()
    errors = []

    if date_from:
        clauses.append("ra.date >= ?")
        params.append(date_from)
    if date_to:
        clauses.append("ra.date <= ?")
        params.append(date_to)
    if date_from and date_to and date_from > date_to:
        errors.append("The start date must be on or before the end date.")
    if location:
        clauses.append("ra.location = ?")
        params.append(location)
    if start_time:
        clauses.append("ra.time = ?")
        params.append(start_time)
    if age_from:
        if not age_from.isdigit():
            errors.append("Minimum age must be a whole number.")
        else:
            clauses.append("r.age >= ?")
            params.append(int(age_from))
    if age_to:
        if not age_to.isdigit():
            errors.append("Maximum age must be a whole number.")
        else:
            clauses.append("r.age <= ?")
            params.append(int(age_to))
    if age_from.isdigit() and age_to.isdigit() and int(age_from) > int(age_to):
        errors.append("Minimum age must be less than or equal to maximum age.")

    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    filters = {
        "date_from": date_from,
        "date_to": date_to,
        "location": location,
        "start_time": start_time,
        "age_from": age_from,
        "age_to": age_to,
    }
    return where, params, filters, errors


REPORT_FROM = """
FROM Registration reg
JOIN Runners r ON r.runner_id = reg.runner_id
JOIN Race ra ON ra.race_id = reg.race_id
LEFT JOIN RaceResults res ON res.registration_id = reg.registration_id
"""

FINISH_SECONDS = """
(
    CAST(substr(res.finish_time, 1, 2) AS INTEGER) * 3600
    + CAST(substr(res.finish_time, 4, 2) AS INTEGER) * 60
    + CAST(substr(res.finish_time, 7, 2) AS INTEGER)
)
"""


@app.route("/report")
def report():
    where, params, filters, errors = report_clause(request.args)
    for error in errors:
        flash(error)

    rows = []
    stats = None
    with db_conn() as conn:
        locations = conn.execute(
            """
            SELECT DISTINCT location
            FROM Race
            WHERE location IS NOT NULL AND location != ''
            ORDER BY location
            """
        ).fetchall()
        start_times = conn.execute(
            """
            SELECT DISTINCT time
            FROM Race
            WHERE time IS NOT NULL AND time != ''
            ORDER BY time
            """
        ).fetchall()
        if not errors:
            rows = conn.execute(
                f"""
                SELECT r.name AS runner_name, r.age, ra.distance, ra.location,
                       ra.date AS race_date, ra.time AS race_time,
                       reg.bib_number, res.finish_time,
                       res.overall_place, res.age_group_place
                {REPORT_FROM}
                {where}
                ORDER BY ra.date, res.overall_place, reg.bib_number
                """,
                params,
            ).fetchall()
            stats_row = conn.execute(
                f"""
                SELECT COUNT(reg.registration_id) AS registration_count,
                       COUNT(res.result_id) AS result_count,
                       AVG({FINISH_SECONDS}) AS avg_finish_seconds,
                       AVG(res.overall_place) AS avg_overall_place
                {REPORT_FROM}
                {where}
                """,
                params,
            ).fetchone()
            registration_count = stats_row["registration_count"]
            result_count = stats_row["result_count"]
            recorded_share = None
            if registration_count:
                recorded_share = round(100 * result_count / registration_count, 1)
            avg_place = stats_row["avg_overall_place"]
            stats = {
                "registration_count": registration_count,
                "result_count": result_count,
                "avg_finish_time": format_seconds(stats_row["avg_finish_seconds"]),
                "avg_overall_place": None if avg_place is None else round(avg_place, 1),
                "recorded_share": recorded_share,
            }

    return render_template(
        "report.html",
        locations=locations,
        start_times=start_times,
        filters=filters,
        rows=rows,
        stats=stats,
    )


_db_ready = False


@app.before_request
def ensure_db():
    global _db_ready
    if not _db_ready:
        init_db()
        _db_ready = True


if __name__ == "__main__":
    init_db()
    app.run(debug=True, port=int(os.environ.get("PORT", 5001)))
