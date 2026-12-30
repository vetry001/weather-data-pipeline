import os
import sys

import psycopg2

from dotenv import load_dotenv


load_dotenv()


DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "127.0.0.1"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "dbname": os.getenv("POSTGRES_DB", "weather"),
    "user": os.getenv("POSTGRES_USER", "weather"),
    "password": os.getenv(
        "POSTGRES_PASSWORD",
        "weather_dev_only"
    ),
    "gssencmode": "disable"
}


CHECKS = {

    "Missing city": """
        SELECT COUNT(*)
        FROM weather_observations
        WHERE city IS NULL OR TRIM(city) = ''
    """,

    "Invalid temperature": """
        SELECT COUNT(*)
        FROM weather_observations
        WHERE temperature_c IS NULL
           OR temperature_c NOT BETWEEN -100 AND 70
    """,

    "Invalid humidity": """
        SELECT COUNT(*)
        FROM weather_observations
        WHERE humidity_pct IS NOT NULL
          AND humidity_pct NOT BETWEEN 0 AND 100
    """,

    "Invalid wind speed": """
        SELECT COUNT(*)
        FROM weather_observations
        WHERE wind_speed_kmh < 0
    """,

    "Missing timestamps": """
        SELECT COUNT(*)
        FROM weather_observations
        WHERE observed_at IS NULL
           OR ingested_at IS NULL
    """,

    "Duplicate observations": """
        SELECT COUNT(*)
        FROM (
            SELECT city, observed_at
            FROM weather_observations
            GROUP BY city, observed_at
            HAVING COUNT(*) > 1
        ) duplicates
    """
}


def main():

    failures = 0

    with psycopg2.connect(**DB_CONFIG) as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                "SELECT COUNT(*) FROM weather_observations"
            )

            total_records = cursor.fetchone()[0]

            print(f"Total weather records: {total_records}")

            if total_records == 0:
                print("FAIL: No weather records available")
                sys.exit(1)

            for check_name, query in CHECKS.items():

                cursor.execute(query)

                invalid_count = cursor.fetchone()[0]

                if invalid_count == 0:

                    print(f"PASS: {check_name}")

                else:

                    print(
                        f"FAIL: {check_name} "
                        f"({invalid_count} invalid records)"
                    )

                    failures += 1

    if failures:
        print(f"\n{failures} data quality checks failed")
        sys.exit(1)

    print("\nAll data quality checks passed")


if __name__ == "__main__":
    main()