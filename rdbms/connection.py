import logging
import os
import time

import psycopg

log = logging.getLogger("dnse.rdbms")


def connect(dsn=None, retry_seconds=5):
    """Kết nối PostgreSQL, thử lại đến khi được.

    Session luôn chạy ở UTC để kết quả không phụ thuộc máy nào kết nối:
    cột timestamptz đọc về là datetime UTC có múi giờ.
    """
    dsn = dsn or os.environ["DATABASE_URL"]
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True, options="-c timezone=UTC")
        except psycopg.OperationalError as error:
            log.error("Chưa kết nối được DB: %s. Thử lại sau %ss", error, retry_seconds)
            time.sleep(retry_seconds)